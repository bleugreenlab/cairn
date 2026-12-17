//! A stack sample of a Codex app-server whose request is about to time out.
//!
//! A request Cairn gives up on says only that it timed out, and the app-server
//! logs nothing about where it was parked. So once a request has waited
//! [`SAMPLE_AFTER`], its server's stacks are sampled on a thread of their own,
//! within a limit of their own: the full report is written under the Codex
//! home's `log` directory (where Codex keeps its own logs), and the timeout
//! error carries an excerpt of at most [`EXCERPT_BYTES`]. Sampling never
//! delays the timeout: a sample still running when the request gives up is
//! reported as running, and a sampler that fails or is missing changes
//! nothing but the note.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::stack_sample::StackSampler;
use crossbeam_channel::{bounded, Receiver};

/// How long a request waits before its server's stacks are sampled.
pub const SAMPLE_AFTER: Duration = Duration::from_secs(30);
/// How many seconds of the server's stacks one sample covers.
const SAMPLE_SECONDS: u32 = 5;
/// What one sample may take, macOS `sample`'s five seconds of sampling and
/// its symbolication included.
const SAMPLE_LIMIT: Duration = Duration::from_secs(20);
/// The most of a sample a timeout error carries.
pub const EXCERPT_BYTES: usize = 4096;

/// The sample of a request that has waited [`SAMPLE_AFTER`].
pub(crate) struct PendingSample(Sample);

enum Sample {
    Running {
        pid: u32,
        file: Option<PathBuf>,
        done: Receiver<String>,
    },
    Skipped(String),
}

impl PendingSample {
    /// Start sampling `pid`, the server `method` is waiting on, on a thread
    /// of its own; `log_dir` is where the full report goes.
    pub(crate) fn start(
        sampler: Arc<dyn StackSampler>,
        pid: Option<u32>,
        log_dir: Option<&Path>,
        method: &str,
        waited: Duration,
    ) -> Self {
        let Some(pid) = pid else {
            log::warn!(
                "codex app-server request {method} still pending after {}s; no process to take a stack sample of",
                waited.as_secs()
            );
            return Self(Sample::Skipped(
                "no stack sample was taken: no app-server process".to_string(),
            ));
        };
        log::warn!(
            "codex app-server request {method} still pending after {}s; sampling the stacks of pid {pid}",
            waited.as_secs()
        );
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs())
            .unwrap_or_default();
        let file = log_dir.map(|dir| dir.join(format!("app-server-stack-{pid}-{stamp}.txt")));
        let target = file.clone();
        let (tx, done) = bounded(1);
        let spawned = thread::Builder::new()
            .name("codex-stack-sample".to_string())
            .spawn(move || {
                let _ = tx.send(take(sampler.as_ref(), pid, target.as_deref()));
            });
        match spawned {
            Ok(_) => Self(Sample::Running { pid, file, done }),
            Err(error) => Self(Sample::Skipped(format!(
                "no stack sample was taken of pid {pid}: {error}"
            ))),
        }
    }

    /// What the timeout error says about the sample, now, without waiting.
    pub(crate) fn report(&self) -> String {
        match &self.0 {
            Sample::Skipped(note) => note.clone(),
            Sample::Running { pid, file, done } => done.try_recv().unwrap_or_else(|_| {
                let destination = file
                    .as_ref()
                    .map(|file| format!("; it will be written to {}", file.display()))
                    .unwrap_or_default();
                format!("the stack sample of pid {pid} was still running{destination}")
            }),
        }
    }
}

/// Take the sample, save it whole to `file`, and say what the timeout error
/// carries of it.
fn take(sampler: &dyn StackSampler, pid: u32, file: Option<&Path>) -> String {
    let report = match sampler.sample(pid, SAMPLE_SECONDS, SAMPLE_LIMIT) {
        Ok(report) => report,
        Err(reason) => {
            log::warn!("No stack sample was taken of codex app-server pid {pid}: {reason}");
            return format!("no stack sample was taken of pid {pid}: {reason}");
        }
    };
    let saved = match file {
        Some(file) => match save(file, &report) {
            Ok(()) => {
                log::warn!(
                    "Stack sample of codex app-server pid {pid} written to {}",
                    file.display()
                );
                format!("full output: {}", file.display())
            }
            Err(error) => format!("full output not saved: {error}"),
        },
        None => "full output not saved: the server has no Codex home".to_string(),
    };
    format!("stack sample of pid {pid} ({saved}):\n{}", excerpt(&report))
}

fn save(file: &Path, report: &str) -> std::io::Result<()> {
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(file, report)
}

/// The head of `report`, at most [`EXCERPT_BYTES`] of it.
fn excerpt(report: &str) -> String {
    if report.len() <= EXCERPT_BYTES {
        return report.to_string();
    }
    let mut end = EXCERPT_BYTES;
    while !report.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n[{} more bytes in the full output]",
        &report[..end],
        report.len() - end
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_excerpt_is_capped_on_a_character_boundary() {
        let report = "é".repeat(EXCERPT_BYTES);
        let cut = excerpt(&report);
        assert!(cut.len() < EXCERPT_BYTES + 64, "{}", cut.len());
        assert_eq!(excerpt("short"), "short");
    }
}
