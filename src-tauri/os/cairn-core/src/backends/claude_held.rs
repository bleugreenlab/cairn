//! A Claude process prepared for a message replacement and held, without any
//! input, across the replacement's installation.
//!
//! Claude's verified rewind (`--resume S --resume-session-at U`) cuts the
//! conversation only when the first message is delivered into the very process
//! opened with it; an ordinary resume before that still replays the uncut tip
//! (`RewindTakesEffect::OnFirstTurn`). So while a replacement is reserved its
//! process is opened here for the successor run, whose id is minted before its
//! row exists, and kept: no input, no transcript row, no registration. The
//! launch of the installed turn adopts that exact process
//! ([`super::claude::ClaudeBackend`]'s start, keyed by [`HeldKey`]) and gives it
//! the corrected message as its first input.
//!
//! A held process lives only in this runner's memory. Whatever loses it (a
//! restart, its exit, a launch on another key) leaves the installed turn to its
//! fallback, a fresh conversation seeded with the recorded safe prefix; it is
//! never reopened with the rewind and never resumed. A replacement that fails
//! before installation [`discard`]s it, which also revokes the bearer minted
//! for the run that will now never exist; so does a launch of the installed
//! turn that the funnel puts on a run other than the prepared one, or the
//! prepared run ending without starting ([`retire_unused`]), since nothing can
//! adopt the process after that. The registry is process-local: after a
//! restart it is empty, so no launch can adopt a process held before it, and
//! the startup abandonment of reserved operations leaves nothing to adopt.
//! Nothing here establishes that a process held when the runner stopped has
//! itself exited.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use cairn_models::interface::rewind::{RewindProvider, RewindTakesEffect};

use super::claude::{open_claude, ClaudeOpenConfig, OpenedClaude};
use crate::backends::SessionStart;
use crate::orchestrator::Orchestrator;

/// Exactly which held process a launch may adopt: the replacement that
/// prepared it, its job, and the successor run it was opened for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct HeldKey {
    pub(crate) operation_id: String,
    pub(crate) job_id: String,
    pub(crate) run_id: String,
}

/// The installed replacement whose held process the start of its successor
/// run may adopt, read from the durable operation at that start.
#[derive(Debug, Clone)]
pub(crate) struct HeldReplacementStart {
    pub(crate) operation_id: String,
    pub(crate) job_id: String,
    /// The successor turn, where the start records what it did.
    pub(crate) turn_id: String,
    /// Prepended to the launch's composed message when the process is gone.
    pub(crate) fallback_seed: String,
}

/// What the actual start of a held replacement's successor run delivers.
/// Either way the launch's own composed message (effects notice, corrected
/// text, every image and attachment the funnel resolved) is delivered whole
/// and exactly once; nothing is stripped from it.
pub(crate) enum HeldLaunch<P> {
    /// Adopt the held process; this is its first input, so the cut lands.
    Adopt(P, crate::agent_process::stdin::MessageContent),
    /// The held process is gone: a fresh conversation whose first input is the
    /// recorded safe prefix followed by the composed message.
    Fallback(crate::agent_process::stdin::MessageContent),
}

impl HeldReplacementStart {
    pub(crate) fn key(&self, run_id: &str) -> HeldKey {
        HeldKey {
            operation_id: self.operation_id.clone(),
            job_id: self.job_id.clone(),
            run_id: run_id.to_string(),
        }
    }
}

/// What the registry needs of a held process; the opened Claude process in
/// production, a stand-in in tests.
trait HeldProcess {
    /// Whether it is still running, so adopting it can deliver the cut.
    fn alive(&mut self) -> bool;
    fn stop(self);
}

impl HeldProcess for OpenedClaude {
    fn alive(&mut self) -> bool {
        let Ok(mut process) = self.launched.process.lock() else {
            return false;
        };
        process
            .as_mut()
            .is_some_and(|child| matches!(child.try_wait(), Ok(None)))
    }

    fn stop(self) {
        stop_opened(self);
    }
}

/// At most one held process per job, since a replacement fences its job.
struct Registry<P> {
    held: HashMap<String, (HeldKey, P)>,
}

impl<P: HeldProcess> Registry<P> {
    fn new() -> Self {
        Self {
            held: HashMap::new(),
        }
    }

    fn hold(&mut self, key: HeldKey, process: P) -> Result<(), (String, P)> {
        if let Some((existing, _)) = self.held.get(&key.job_id) {
            return Err((
                format!(
                    "job {} already holds a prepared process for replacement {}",
                    key.job_id, existing.operation_id
                ),
                process,
            ));
        }
        self.held.insert(key.job_id.clone(), (key, process));
        Ok(())
    }

    /// The process held under exactly `key`, if it is still running. Whatever
    /// the job held under another key, or held but dead, is stopped: nothing
    /// else may ever adopt it.
    fn take(&mut self, key: &HeldKey) -> Option<P> {
        let (held_key, mut process) = self.held.remove(&key.job_id)?;
        if held_key != *key {
            log::warn!(
                "held Claude process for replacement {} (run {}) does not match the launch of run {}; stopping it",
                held_key.operation_id,
                held_key.run_id,
                key.run_id
            );
            process.stop();
            return None;
        }
        if !process.alive() {
            process.stop();
            return None;
        }
        Some(process)
    }

    fn launch(
        &mut self,
        start: &HeldReplacementStart,
        run_id: &str,
        composed: &crate::agent_process::stdin::MessageContent,
    ) -> HeldLaunch<P> {
        match self.take(&start.key(run_id)) {
            Some(process) => HeldLaunch::Adopt(process, composed.clone()),
            None => HeldLaunch::Fallback(crate::agent_process::stdin::MessageContent {
                text: format!("{}\n\n{}", start.fallback_seed, composed.text),
                images: composed.images.clone(),
            }),
        }
    }

    /// Remove and return what is held under exactly `key`: the same job,
    /// operation and run. Whatever else the job holds stays held.
    fn remove_exact(&mut self, key: &HeldKey) -> Option<P> {
        match self.held.get(&key.job_id) {
            Some((held, _)) if held == key => {
                self.held.remove(&key.job_id).map(|(_, process)| process)
            }
            _ => None,
        }
    }

    /// Remove and return what `operation_id` holds for `job_id`.
    fn remove(&mut self, job_id: &str, operation_id: &str) -> Option<(HeldKey, P)> {
        match self.held.get(job_id) {
            Some((key, _)) if key.operation_id == operation_id => self.held.remove(job_id),
            _ => None,
        }
    }
}

static HELD: LazyLock<Mutex<Registry<OpenedClaude>>> =
    LazyLock::new(|| Mutex::new(Registry::new()));

fn registry() -> std::sync::MutexGuard<'static, Registry<OpenedClaude>> {
    HELD.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Open and hold the process a reserved replacement's successor run will
/// adopt. `open` must be an interactive Claude rewind for `key.run_id`, with
/// its bearer minted for that run, and `segments` the original launch's
/// recorded prompt. Nothing is sent to the process. On failure nothing is
/// held, and the run's bearers stay: the replacement may still install cold,
/// and that run must be able to mint its own.
pub(crate) fn open(
    orch: &Orchestrator,
    key: HeldKey,
    open: ClaudeOpenConfig,
    segments: Vec<crate::orchestrator::session::PromptSegment>,
) -> Result<(), String> {
    let refused = |reason: String| Err(reason);
    if open.run_id != key.run_id {
        return refused(format!(
            "a held process is opened for run {}, not {}",
            key.run_id, open.run_id
        ));
    }
    if open.one_shot_prompt.is_some() {
        return refused("a held process takes its first input over stdin".to_string());
    }
    match &open.session_start {
        SessionStart::Rewind { rewind, .. }
            if rewind.provider() == RewindProvider::Claude
                && rewind.takes_effect() == RewindTakesEffect::OnFirstTurn => {}
        _ => return refused("only a Claude rewind is held for its first input".to_string()),
    }
    let opened = match open_claude(orch, &open, segments, std::time::Instant::now()) {
        Ok(opened) => opened,
        Err(failure) => return refused(failure.to_string()),
    };
    if let Err((reason, opened)) = registry().hold(key.clone(), opened) {
        opened.stop();
        return refused(reason);
    }
    log::info!(
        "holding a prepared Claude process for replacement {} (job {}, run {})",
        key.operation_id,
        key.job_id,
        key.run_id
    );
    Ok(())
}

/// Decide the actual start of `run_id`, the successor `start` was held for:
/// adopt its process, or fall back to the recorded seed.
pub(crate) fn launch(
    start: &HeldReplacementStart,
    run_id: &str,
    composed: &crate::agent_process::stdin::MessageContent,
) -> HeldLaunch<OpenedClaude> {
    registry().launch(start, run_id, composed)
}

/// Abandon what a replacement that will never install holds for `job_id`:
/// stop the process and revoke the bearer of the run that will never exist.
/// Safe to call when nothing is held, and when the run's rows never were.
/// Never called once the replacement has installed: that run is real, and its
/// launch falls back on its own when nothing is held.
pub(crate) fn discard(orch: &Orchestrator, job_id: &str, operation_id: &str) -> bool {
    let Some((key, opened)) = registry().remove(job_id, operation_id) else {
        return false;
    };
    opened.stop();
    orch.run_bearers
        .revoke_run(&key.run_id, "its replacement was abandoned");
    log::info!(
        "discarded the prepared Claude process of replacement {} (job {}, run {})",
        key.operation_id,
        key.job_id,
        key.run_id
    );
    true
}

/// Retire what is held for `key.run_id` once the launch funnel has started its
/// installed turn on another run: the prepared run will never start, so nothing
/// can adopt the process. Only exactly `key` is removed, under the lock
/// adoption takes, so an adopted process, another job's hold, or a later hold
/// on this job is never touched. The idle process is sent a kill without
/// waiting for it to exit, and only the prepared run's bearer is revoked.
/// Returns whether anything was held.
pub(crate) fn retire_unused(orch: &Orchestrator, key: &HeldKey) -> bool {
    let Some(opened) = registry().remove_exact(key) else {
        return false;
    };
    stop_opened(opened);
    orch.run_bearers.revoke_run(
        &key.run_id,
        "its prepared replacement process was never adopted",
    );
    log::info!(
        "retired the unused prepared Claude process of replacement {} (job {}, run {})",
        key.operation_id,
        key.job_id,
        key.run_id
    );
    true
}

/// Stop a process that was opened but never attached. Its stdin closes as the
/// control drops; the kill ends it if it has not already exited.
pub(crate) fn stop_opened(opened: OpenedClaude) {
    let process = opened.launched.process.clone();
    drop(opened);
    let Ok(mut process) = process.lock() else {
        return;
    };
    if let Some(mut child) = process.take() {
        if !matches!(child.try_wait(), Ok(Some(_))) {
            if let Err(error) = child.kill() {
                log::warn!("could not stop a held Claude process: {error}");
            }
            let _ = child.try_wait();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct Fake {
        alive: bool,
        stopped: Arc<AtomicBool>,
    }

    impl HeldProcess for Fake {
        fn alive(&mut self) -> bool {
            self.alive
        }
        fn stop(self) {
            self.stopped.store(true, Ordering::SeqCst);
        }
    }

    fn key(operation: &str, run: &str) -> HeldKey {
        HeldKey {
            operation_id: operation.to_string(),
            job_id: "job".to_string(),
            run_id: run.to_string(),
        }
    }

    fn fake(alive: bool) -> (Fake, Arc<AtomicBool>) {
        let stopped = Arc::new(AtomicBool::new(false));
        (
            Fake {
                alive,
                stopped: stopped.clone(),
            },
            stopped,
        )
    }

    #[test]
    fn only_the_exact_operation_and_run_adopt_and_anything_else_is_stopped() {
        let mut registry = Registry::new();
        let (process, stopped) = fake(true);
        registry.hold(key("op", "run"), process).ok().unwrap();
        assert!(registry.take(&key("op", "run")).is_some());
        assert!(registry.take(&key("op", "run")).is_none(), "adopted once");
        assert!(!stopped.load(Ordering::SeqCst));

        for wrong in [key("other-op", "run"), key("op", "other-run")] {
            let (process, stopped) = fake(true);
            registry.hold(key("op", "run"), process).ok().unwrap();
            assert!(registry.take(&wrong).is_none());
            assert!(stopped.load(Ordering::SeqCst), "{wrong:?} stops it");
            assert!(registry.take(&key("op", "run")).is_none(), "and it is gone");
        }
    }

    // The adopted process's first input is the launch's composed message
    // exactly as the funnel resolved it, images included, with no seed: the
    // rewind already keeps the prefix.
    #[test]
    fn an_adopted_process_takes_the_composed_message_whole() {
        use crate::agent_process::stdin::{MessageContent, MessageImage};
        let mut registry = Registry::new();
        let (process, stopped) = fake(true);
        registry.hold(key("op", "run"), process).ok().unwrap();
        let start = HeldReplacementStart {
            operation_id: "op".to_string(),
            job_id: "job".to_string(),
            turn_id: "turn".to_string(),
            fallback_seed: "SAFE PREFIX".to_string(),
        };
        let composed = MessageContent {
            text: "notice\n\nfixed".to_string(),
            images: vec![MessageImage {
                mime_type: "image/jpeg".to_string(),
                bytes: vec![9, 9],
                stored_uri: None,
            }],
        };
        let HeldLaunch::Adopt(_, first) = registry.launch(&start, "run", &composed) else {
            panic!("the held process is alive under this key");
        };
        assert_eq!(first.text, composed.text);
        assert!(!first.text.contains("SAFE PREFIX"));
        assert_eq!(first.images.len(), 1);
        assert_eq!(first.images[0].bytes, vec![9, 9]);
        assert!(!stopped.load(Ordering::SeqCst));
    }

    #[test]
    fn a_dead_held_process_is_not_adopted() {
        let mut registry = Registry::new();
        let (process, stopped) = fake(false);
        registry.hold(key("op", "run"), process).ok().unwrap();
        assert!(registry.take(&key("op", "run")).is_none());
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[test]
    fn retirement_removes_only_the_exact_hold() {
        let mut registry = Registry::new();
        let (process, stopped) = fake(true);
        registry.hold(key("op", "run"), process).ok().unwrap();
        assert!(registry.remove_exact(&key("op", "other-run")).is_none());
        assert!(registry.remove_exact(&key("other-op", "run")).is_none());
        assert!(
            !stopped.load(Ordering::SeqCst),
            "a mismatched key stops nothing"
        );
        assert!(registry.remove_exact(&key("op", "run")).is_some());
        assert!(registry.take(&key("op", "run")).is_none(), "and it is gone");
        let (next, _) = fake(true);
        assert!(registry.hold(key("op-2", "run-2"), next).is_ok());
    }

    #[test]
    fn a_job_holds_one_process_and_discard_names_its_operation() {
        let mut registry = Registry::new();
        let (first, _) = fake(true);
        registry.hold(key("op", "run"), first).ok().unwrap();
        let (second, _) = fake(true);
        assert!(registry.hold(key("op-2", "run-2"), second).is_err());
        assert!(registry.remove("job", "op-2").is_none());
        assert_eq!(
            registry.remove("job", "op").map(|(key, _)| key),
            Some(key("op", "run"))
        );
        assert!(registry.take(&key("op", "run")).is_none());
    }
}
