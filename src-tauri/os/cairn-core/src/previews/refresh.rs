//! The preview seed refresh: the installed runner owes the sanitized seed
//! (`docs/previews.md`, "The seed").
//!
//! A runner owes a refresh when no seed exists, when the newest was made by
//! another build ([`SeedManifest::build_id`]), or when the newest is a day
//! old ([`seed_refresh_owed`]). It looks every [`SEED_LOAD_CHECK`] and starts
//! the census window only when the host's load admits it, by the rule the
//! integrity sweep uses ([`crate::pressure::load_admission`]). The window
//! keeps every rule of its own (free space and write headroom throughout,
//! one lease, deletion by its deadline), and a refusal from it is a
//! postponement shown on the preview resource, never a silent skip.
//!
//! Only the installed production runner refreshes: it is always a build of
//! main, and the window script and clone helper are embedded in that same
//! binary ([`WINDOW_SCRIPT`], [`CLONE_HELPER_SOURCE`]) and written to a seed
//! kit under the previews root, so script, helper and copier
//! (`cairn-orch preview-seed`, this executable) all come from one commit and
//! nothing reads a checkout a rebuild could be rewriting.
//!
//! What lives here is in memory ([`SeedRefreshState`]): a restart derives
//! "owed" again from the seeds on disk.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use cairn_common::process_identity::process_is_alive;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::watch;
use tokio::time::Instant;

use super::lifecycle::newest_seed;
use super::seed::{progress_path, SeedManifest, SeedProgress};
use crate::fleet::runner_events::{RunnerEvent, RunnerEventKind};
use crate::orchestrator::Orchestrator;
use crate::pressure::load_admission::{host_load_admission, logical_cores, PostponedLine};

/// How often an owed refresh looks at the host again.
pub const SEED_LOAD_CHECK: Duration = Duration::from_secs(5 * 60);

/// A seed this old is owed a refresh even when this build made it.
pub const SEED_STALE_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// After a window that failed for a reason other than a gate, the wait before
/// the next attempt, so a systematic failure does not open a window every
/// check.
const FAILED_BACKOFF: Duration = Duration::from_secs(60 * 60);

/// The longest one window may run. The window deletes its clone by 900 s;
/// past this it is stopped and the attempt counts as failed.
const WINDOW_BOUND: Duration = Duration::from_secs(20 * 60);

/// The window aborts when the runner's log rotates under it, which happens at
/// UTC midnight. No window starts this close to that boundary on either side,
/// a margin that covers the window's own 15 minutes.
const ROTATION_MARGIN_MS: u64 = 20 * 60 * 1000;

/// Past this age of the newest seed, a postponement line is a WARN.
const OVERDUE_AFTER_MS: u64 = 3 * 24 * 60 * 60 * 1000;

/// A copy that used this much of its budget is logged as a WARN: the next
/// growth of the database may push it past the window's deadline.
const COPY_WARN_FRACTION: f64 = 0.8;

/// Finished seeds kept; preview homes clone a seed, so removing an older one
/// never removes a running preview's database.
const KEEP_SEEDS: usize = 2;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

/// The seed kit's directory under the previews root, one per build.
pub const KIT_DIR: &str = "seed-kit";
/// Where a window's copier writes, under the previews root and outside
/// `seeds/`: nothing reads a seed there, and only a completed window's
/// output is promoted into `seeds/`.
pub const PENDING_DIR: &str = "seed-pending";
const WINDOW_SCRIPT_NAME: &str = "db-census-window.ts";
const HELPER_SOURCE_NAME: &str = "db-census-clone.c";
const HELPER_NAME: &str = "db-census-clone";

/// The census window, run from the seed kit with no repository beside it;
/// `scripts/db-census-window.test.ts` holds it to node builtins only.
pub const WINDOW_SCRIPT: &str = include_str!("../../../../../scripts/db-census-window.ts");
/// The strict APFS clone helper the window uses, compiled once per kit.
pub const CLONE_HELPER_SOURCE: &str = include_str!("../../../../../scripts/db-census-clone.c");

/// Why a refresh is owed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwedBecause {
    NoSeed,
    /// The newest seed names another build, or none.
    OtherBuild,
    /// The newest seed is [`SEED_STALE_AFTER`] old.
    Stale,
}

impl OwedBecause {
    pub fn phrase(self) -> &'static str {
        match self {
            Self::NoSeed => "no seed",
            Self::OtherBuild => "other build",
            Self::Stale => "a day old",
        }
    }
}

/// Whether a runner of build `build_id` owes a refresh at `now_ms`, given the
/// newest finished seed.
pub fn seed_refresh_owed(
    newest: Option<&SeedManifest>,
    build_id: &str,
    now_ms: u64,
) -> Option<OwedBecause> {
    let Some(seed) = newest else {
        return Some(OwedBecause::NoSeed);
    };
    if seed.build_id.as_deref() != Some(build_id) {
        return Some(OwedBecause::OtherBuild);
    }
    (now_ms.saturating_sub(seed.built_at_unix_ms) >= SEED_STALE_AFTER.as_millis() as u64)
        .then_some(OwedBecause::Stale)
}

/// What the installed runner needs to refresh the seed. Present only on the
/// installed production runner, never on a dev instance or a preview.
#[derive(Debug, Clone)]
pub struct RefreshHost {
    /// The runner's bundled bun, which runs the window.
    pub bun: PathBuf,
    /// This executable: the window's copier, `<copier> preview-seed`.
    pub copier: PathBuf,
    /// This executable's content identity, as `/api/health` reports it.
    pub build_id: String,
    /// The Cairn home: the live database's directory, the window's source.
    pub cairn_home: PathBuf,
    /// Where the runner writes its daily `cairn-orch.<date>.jsonl`.
    pub log_dir: PathBuf,
}

/// How the last attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptOutcome {
    Refreshed,
    Postponed,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RefreshAttempt {
    pub at_unix_ms: u64,
    pub outcome: AttemptOutcome,
    pub detail: String,
}

/// The refresh as the preview resource shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeedRefreshStatus {
    pub owed_because: Option<OwedBecause>,
    /// When this process first found the refresh owed.
    pub owed_since_unix_ms: Option<u64>,
    pub last_check_unix_ms: Option<u64>,
    /// Why the owed refresh is not running, while it is not.
    pub postponed: Option<String>,
    pub last_attempt: Option<RefreshAttempt>,
    pub check_every_secs: u64,
}

/// The orchestrator's handle on the refresh: whether this runner refreshes at
/// all, and what it last found.
#[derive(Debug, Default)]
pub struct SeedRefreshState {
    host: OnceLock<RefreshHost>,
    status: Mutex<SeedRefreshStatus>,
}

impl SeedRefreshState {
    /// Make this runner the one that owes the seed. The host calls this only
    /// when it is the installed production service.
    pub fn enable(&self, host: RefreshHost) {
        if self.host.set(host).is_err() {
            log::warn!("preview seed refresh enabled twice; keeping the first host");
        }
    }

    pub fn host(&self) -> Option<&RefreshHost> {
        self.host.get()
    }

    /// The refresh's state, or `None` on a runner that does not refresh.
    pub fn status(&self) -> Option<SeedRefreshStatus> {
        self.host.get()?;
        Some(
            self.status
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        )
    }

    fn update(&self, change: impl FnOnce(&mut SeedRefreshStatus)) {
        change(&mut self.status.lock().unwrap_or_else(|e| e.into_inner()));
    }
}

/// One window the loop asks for: the seed directory it should create.
#[derive(Debug, Clone)]
pub(crate) struct WindowPlan {
    pub root: PathBuf,
    pub out: PathBuf,
    pub stamp: String,
}

/// What running one window produced.
#[derive(Debug)]
pub(crate) enum WindowRun {
    /// The window ran and wrote its report here.
    Report(PathBuf),
    /// The window never started, for a reason that clears on its own or by
    /// the operator's hand (no C compiler for the helper).
    NotStarted(String),
    /// The window could not run, or left no report.
    Failed(String),
}

pub(crate) type WindowFuture = Pin<Box<dyn Future<Output = WindowRun> + Send>>;

/// Everything the loop reads or does outside itself, so a test can drive it.
pub(crate) struct RefreshDeps {
    pub build_id: String,
    pub check_every: Duration,
    pub cores: usize,
    pub now_ms: Box<dyn Fn() -> u64 + Send + Sync>,
    pub load: Box<dyn FnMut() -> Option<[f64; 3]> + Send>,
    pub previews_root: Box<dyn Fn() -> Result<PathBuf, String> + Send + Sync>,
    pub run_window: Box<dyn FnMut(WindowPlan) -> WindowFuture + Send>,
    pub record: Box<dyn Fn(RunnerEvent) + Send + Sync>,
}

/// What one check did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckOutcome {
    NotOwed,
    /// A failed attempt's backoff has not run out.
    BackingOff,
    Postponed(String),
    Refreshed,
    Failed(String),
}

/// What a check carries to the next.
#[derive(Debug, Default)]
pub(crate) struct RefreshMemory {
    line: PostponedLine,
    owed_since_ms: Option<u64>,
    retry_after_ms: Option<u64>,
    no_root_logged: bool,
}

/// The production entry point: refresh for the life of the process, on a
/// runner that owes the seed. Staleness arrives with time, so the loop never
/// ends on its own.
pub(crate) async fn run(orch: Orchestrator, mut shutdown: watch::Receiver<bool>) {
    let Some(host) = orch.seed_refresh.host().cloned() else {
        return;
    };
    let deps = RefreshDeps {
        build_id: host.build_id.clone(),
        check_every: SEED_LOAD_CHECK,
        cores: logical_cores(),
        now_ms: Box::new(now_ms),
        load: Box::new(crate::pressure::platform::host_load_average),
        previews_root: {
            let orch = orch.clone();
            Box::new(move || super::lifecycle::previews_root_of(&orch))
        },
        run_window: Box::new(move |plan| Box::pin(run_census_window(host.clone(), plan))),
        record: {
            let orch = orch.clone();
            Box::new(move |event| orch.fleet.runner_events().record(event))
        },
    };
    refresh_when_host_allows(deps, &orch.seed_refresh, &mut shutdown).await;
}

/// Check every `deps.check_every` until shutdown.
pub(crate) async fn refresh_when_host_allows(
    mut deps: RefreshDeps,
    state: &SeedRefreshState,
    shutdown: &mut watch::Receiver<bool>,
) {
    let mut memory = RefreshMemory::default();
    loop {
        if *shutdown.borrow() {
            return;
        }
        // A window in flight is left to its own watchdog: dropping this
        // future does not kill it.
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = check_once(&mut deps, state, &mut memory) => {}
        }
        tokio::select! {
            _ = shutdown.changed() => return,
            _ = tokio::time::sleep(deps.check_every) => {}
        }
    }
}

/// One check: is a refresh owed, and does the host let it run now?
pub(crate) async fn check_once(
    deps: &mut RefreshDeps,
    state: &SeedRefreshState,
    memory: &mut RefreshMemory,
) -> CheckOutcome {
    let now = (deps.now_ms)();
    let check_every = deps.check_every;
    state.update(|status| {
        status.last_check_unix_ms = Some(now);
        status.check_every_secs = check_every.as_secs();
    });
    let root = match (deps.previews_root)() {
        Ok(root) => root,
        Err(why) => {
            if !memory.no_root_logged {
                memory.no_root_logged = true;
                log::info!("preview seed refresh cannot run: {why}");
            }
            let reason = format!("no previews root: {why}");
            state.update(|status| status.postponed = Some(reason.clone()));
            return CheckOutcome::Postponed(reason);
        }
    };
    let newest = newest_seed(&root).map(|(_, manifest)| manifest);
    let Some(because) = seed_refresh_owed(newest.as_ref(), &deps.build_id, now) else {
        memory.owed_since_ms = None;
        memory.line.reset();
        state.update(|status| {
            status.owed_because = None;
            status.owed_since_unix_ms = None;
            status.postponed = None;
        });
        return CheckOutcome::NotOwed;
    };
    let since = *memory.owed_since_ms.get_or_insert(now);
    state.update(|status| {
        status.owed_because = Some(because);
        status.owed_since_unix_ms = Some(since);
    });
    if let Some(after) = memory.retry_after_ms {
        if now < after {
            return CheckOutcome::BackingOff;
        }
        memory.retry_after_ms = None;
    }
    let seed_age_ms = newest
        .as_ref()
        .map(|seed| now.saturating_sub(seed.built_at_unix_ms));
    let postponing = |memory: &mut RefreshMemory, reason: String| {
        postpone(state, memory, because, seed_age_ms, reason, check_every)
    };
    if near_log_rotation(now) {
        return postponing(
            memory,
            "within 20 minutes of the runner's daily log rotation".into(),
        );
    }
    let admission = host_load_admission((deps.load)(), deps.cores);
    if let Some(load) = admission.postponement() {
        return postponing(memory, load);
    }

    let stamp = seed_stamp(now);
    let pending = root.join(PENDING_DIR).join(&stamp);
    let out = root.join("seeds").join(&stamp);
    log::info!(
        "preview seed refresh started ({}): {admission:?}; writing {}",
        because.phrase(),
        pending.display()
    );
    let run = (deps.run_window)(WindowPlan {
        root: root.clone(),
        out: pending.clone(),
        stamp,
    })
    .await;
    // The copier publishes its output before the window's last checks, so an
    // output becomes a seed only once the window's report says it completed.
    let classified = match classify(run, &pending) {
        Classified::Refreshed {
            manifest,
            report,
            budget_ms,
        } => match promote(&pending, &out) {
            Ok(()) => Classified::Refreshed {
                manifest,
                report,
                budget_ms,
            },
            Err(reason) => Classified::Failed {
                cause: FailCause::Window,
                reason,
                report: Some(report),
            },
        },
        other => other,
    };
    // Progress is read only for a failed copy, and never outlives the attempt.
    let progress = std::fs::read(progress_path(&pending))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<SeedProgress>(&bytes).ok());
    clear_pending(&root.join(PENDING_DIR));
    let finished = (deps.now_ms)();
    match classified {
        Classified::Refreshed {
            manifest,
            report,
            budget_ms,
        } => {
            let headroom_ms = budget_ms as i64 - manifest.copy_ms as i64;
            let line = format!(
                "preview seed refreshed ({}): {} rows, {} bytes, copy {} ms of a {} ms budget",
                because.phrase(),
                manifest.rows,
                manifest.bytes,
                manifest.copy_ms,
                budget_ms
            );
            if manifest.copy_ms as f64 >= budget_ms as f64 * COPY_WARN_FRACTION {
                log::warn!(
                    "{line}; {headroom_ms} ms headroom: the copy used over {}% of its budget, and an overrun aborts the refresh and keeps the previous seed",
                    (COPY_WARN_FRACTION * 100.0) as u32
                );
            } else {
                log::info!("{line}");
            }
            (deps.record)(
                RunnerEvent::new(RunnerEventKind::PreviewSeedRefreshed)
                    .at(finished)
                    .cause(line.clone())
                    .detail(json!({
                        "seed": out,
                        "owed_because": because,
                        "build_id": manifest.build_id,
                        "source_commit": manifest.source_commit,
                        "rows": manifest.rows,
                        "bytes": manifest.bytes,
                        "dest_bytes": manifest.dest_bytes,
                        "copy_ms": manifest.copy_ms,
                        "copy_budget_ms": budget_ms,
                        "copy_headroom_ms": headroom_ms,
                        "load_start": manifest.load_start,
                        "load_end": manifest.load_end,
                        "report": report,
                    })),
            );
            prune_seeds(&root.join("seeds"));
            memory.line.reset();
            state.update(|status| {
                status.postponed = None;
                status.last_attempt = Some(RefreshAttempt {
                    at_unix_ms: finished,
                    outcome: AttemptOutcome::Refreshed,
                    detail: line,
                });
            });
            CheckOutcome::Refreshed
        }
        Classified::Postponed(reason) => {
            state.update(|status| {
                status.last_attempt = Some(RefreshAttempt {
                    at_unix_ms: finished,
                    outcome: AttemptOutcome::Postponed,
                    detail: reason.clone(),
                });
            });
            postponing(memory, reason)
        }
        Classified::Failed {
            cause,
            reason,
            report,
        } => {
            let reference = newest.as_ref().map(|seed| (seed.rows, seed.bytes));
            let copied_percent = match (&progress, reference) {
                (Some(progress), Some((_, bytes))) if bytes > 0 => Some(
                    (progress.bytes as f64 * 100.0 / bytes as f64)
                        .min(100.0)
                        .round() as u64,
                ),
                _ => None,
            };
            let summary = match (cause, copied_percent) {
                (FailCause::Budget, Some(percent)) => {
                    format!("budget, {percent}% copied: {reason}")
                }
                (cause, _) => format!("{}: {reason}", cause.as_str()),
            };
            let line = format!(
                "preview seed refresh failed ({}): {summary}; next attempt in {} min",
                because.phrase(),
                FAILED_BACKOFF.as_secs() / 60
            );
            log::warn!("{line}");
            (deps.record)(
                RunnerEvent::new(RunnerEventKind::PreviewSeedFailed)
                    .at(finished)
                    .cause(line.clone())
                    .detail(json!({
                        "cause": cause.as_str(),
                        "reason": reason,
                        "owed_because": because,
                        "report": report,
                        "progress": progress,
                        "reference": reference.map(|(rows, bytes)| json!({ "rows": rows, "bytes": bytes })),
                        "copied_percent": copied_percent,
                    })),
            );
            prune_seeds(&root.join("seeds"));
            memory.retry_after_ms = Some(finished + FAILED_BACKOFF.as_millis() as u64);
            state.update(|status| {
                status.postponed = Some(format!(
                    "the last attempt failed ({summary}); the next waits {} min",
                    FAILED_BACKOFF.as_secs() / 60
                ));
                status.last_attempt = Some(RefreshAttempt {
                    at_unix_ms: finished,
                    outcome: AttemptOutcome::Failed,
                    detail: summary.clone(),
                });
            });
            CheckOutcome::Failed(summary)
        }
    }
}

fn postpone(
    state: &SeedRefreshState,
    memory: &mut RefreshMemory,
    because: OwedBecause,
    seed_age_ms: Option<u64>,
    reason: String,
    check_every: Duration,
) -> CheckOutcome {
    state.update(|status| status.postponed = Some(reason.clone()));
    if memory.line.due(Instant::now()) {
        let line = format!(
            "preview seed refresh owed ({}); postponed: {reason}; checking every {}s",
            because.phrase(),
            check_every.as_secs()
        );
        match seed_age_ms.filter(|age| *age > OVERDUE_AFTER_MS) {
            Some(age) => log::warn!("{line}; the newest seed is {} days old", age / DAY_MS),
            None => log::info!("{line}"),
        }
    }
    CheckOutcome::Postponed(reason)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailCause {
    /// The copy ran into the window's deadline.
    Budget,
    /// Anything else: a checkpoint budget, the consumer's exit, cleanup.
    Window,
}

impl FailCause {
    fn as_str(self) -> &'static str {
        match self {
            Self::Budget => "budget",
            Self::Window => "window",
        }
    }
}

#[derive(Debug)]
enum Classified {
    Refreshed {
        manifest: SeedManifest,
        report: PathBuf,
        budget_ms: u64,
    },
    Postponed(String),
    Failed {
        cause: FailCause,
        reason: String,
        report: Option<PathBuf>,
    },
}

/// The fields of the window's report JSON the refresh reads.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WindowReport {
    #[serde(default)]
    status: String,
    abort_reason: Option<String>,
    /// When the clone directory was made; absent while the window was still
    /// being admitted, including its arming sample.
    clone_created_utc: Option<String>,
    cores: Option<f64>,
    #[serde(default)]
    samples: Vec<WindowSample>,
    limits: Option<WindowLimits>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WindowSample {
    #[serde(default)]
    load: Vec<f64>,
    free_bytes: Option<f64>,
    /// Whether the sample applied the write-headroom floor.
    #[serde(default)]
    writing: bool,
}

/// JavaScript numbers: read as floats, whatever their written form.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WindowLimits {
    window_ms: f64,
    reserve_ms: f64,
    free_bytes: f64,
    #[serde(default)]
    write_headroom_bytes: f64,
}

/// What the window's report says happened. Classified from the report's
/// fields, never from its stderr.
fn classify(run: WindowRun, out: &Path) -> Classified {
    let report_path = match run {
        WindowRun::Report(path) => path,
        WindowRun::NotStarted(reason) => return Classified::Postponed(reason),
        WindowRun::Failed(reason) => {
            return Classified::Failed {
                cause: FailCause::Window,
                reason,
                report: None,
            }
        }
    };
    let failed = |reason: String| Classified::Failed {
        cause: FailCause::Window,
        reason,
        report: Some(report_path.clone()),
    };
    let report: WindowReport = match std::fs::read(&report_path)
        .map_err(|error| error.to_string())
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|error| error.to_string()))
    {
        Ok(report) => report,
        Err(error) => {
            return failed(format!(
                "the window's report {} is unreadable: {error}",
                report_path.display()
            ))
        }
    };
    let reason = report.abort_reason.clone().unwrap_or_default();
    match report.status.as_str() {
        "completed" => {
            let Some(manifest) = SeedManifest::read(out) else {
                return failed(format!(
                    "the window completed but {} holds no finished seed",
                    out.display()
                ));
            };
            let budget_ms = report.limits.as_ref().map_or(0, |limits| {
                (limits.window_ms - limits.reserve_ms).max(0.0) as u64
            });
            Classified::Refreshed {
                manifest,
                report: report_path,
                budget_ms,
            }
        }
        "refused" => Classified::Postponed("another census window holds the lease".to_string()),
        // preview-seed checks load only through its arming sample, so a load
        // refusal always comes before any copying.
        "aborted" if reason.contains("load gate refused") => {
            let load = report
                .samples
                .last()
                .filter(|sample| sample.load.len() >= 2)
                .map(|sample| format!("load 1m={:.1} 5m={:.1}", sample.load[0], sample.load[1]))
                .unwrap_or_else(|| "load".to_string());
            let cores = report
                .cores
                .map_or(String::new(), |cores| format!(" not under {cores} cores"));
            Classified::Postponed(format!("{load}{cores} at the window's admission"))
        }
        "aborted"
            if reason.contains("free-space gate refused") && report.clone_created_utc.is_none() =>
        {
            // Refused before any clone existed: at preflight (60 GiB) or at
            // the arming sample, which adds the write headroom (61 GiB).
            let last = report.samples.last();
            let free = last.and_then(|sample| sample.free_bytes);
            let writing = last.is_some_and(|sample| sample.writing);
            let floor = report.limits.as_ref().map(|limits| {
                limits.free_bytes
                    + if writing {
                        limits.write_headroom_bytes
                    } else {
                        0.0
                    }
            });
            Classified::Postponed(match (free, floor) {
                (Some(free), Some(floor)) => {
                    format!("free space {} below the {} floor", gib(free), gib(floor))
                }
                _ => "free space below the census window's floor".to_string(),
            })
        }
        "aborted"
            if reason.contains("consumer deadline reserve reached")
                || reason.contains("deletion deadline exceeded") =>
        {
            Classified::Failed {
                cause: FailCause::Budget,
                reason,
                report: Some(report_path),
            }
        }
        "aborted" => failed(reason),
        other => failed(format!("the window ended `{other}`: {reason}")),
    }
}

fn gib(bytes: f64) -> String {
    let gib = bytes / (1024.0 * 1024.0 * 1024.0);
    if (gib - gib.round()).abs() < 0.05 {
        format!("{} GiB", gib.round() as u64)
    } else {
        format!("{gib:.1} GiB")
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

fn utc(ms: u64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(ms as i64).unwrap_or_default()
}

/// A new seed's directory name: its UTC start, to the second.
fn seed_stamp(now_ms: u64) -> String {
    utc(now_ms).format("%Y%m%dT%H%M%SZ").to_string()
}

/// Whether `now_ms` is within [`ROTATION_MARGIN_MS`] of a UTC midnight, when
/// the runner's daily log rolls over.
fn near_log_rotation(now_ms: u64) -> bool {
    let into_day = now_ms % DAY_MS;
    into_day < ROTATION_MARGIN_MS || DAY_MS - into_day <= ROTATION_MARGIN_MS
}

/// Move a completed window's output into `seeds/`.
fn promote(pending: &Path, out: &Path) -> Result<(), String> {
    if let Some(seeds) = out.parent() {
        std::fs::create_dir_all(seeds)
            .map_err(|error| format!("creating {}: {error}", seeds.display()))?;
    }
    std::fs::rename(pending, out).map_err(|error| {
        format!(
            "promoting {} to {}: {error}",
            pending.display(),
            out.display()
        )
    })
}

/// After an attempt, remove what the window left under [`PENDING_DIR`]: an
/// output that was never promoted, its progress file, and staging whose
/// copier has exited. A live copier's staging stays.
pub(crate) fn clear_pending(pending: &Path) {
    let Ok(entries) = std::fs::read_dir(pending) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix(".staging-") {
            let pid = rest
                .rsplit('-')
                .next()
                .and_then(|pid| pid.parse::<u32>().ok());
            if pid.is_some_and(process_is_alive) {
                continue;
            }
        }
        let removed = if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        if removed.is_ok() {
            log::info!("preview seed refresh cleared {}", path.display());
        }
    }
}

/// Keep the newest [`KEEP_SEEDS`] finished seeds by their manifests, and
/// remove staging directories whose copier is gone. Returns what it removed.
pub(crate) fn prune_seeds(seeds: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(seeds) else {
        return Vec::new();
    };
    let mut finished = Vec::new();
    let mut removed = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if !kind.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(rest) = name.strip_prefix(".staging-") {
            // `.staging-<seed>-<pid>` (seed::build_seed).
            let pid = rest
                .rsplit('-')
                .next()
                .and_then(|pid| pid.parse::<u32>().ok());
            if pid.is_some_and(|pid| !process_is_alive(pid))
                && std::fs::remove_dir_all(&path).is_ok()
            {
                removed.push(path);
            }
            continue;
        }
        if let Some(manifest) = SeedManifest::read(&path) {
            finished.push((manifest.built_at_unix_ms, path));
        }
    }
    finished.sort_by(|a, b| b.cmp(a));
    for (_, path) in finished.into_iter().skip(KEEP_SEEDS) {
        if std::fs::remove_dir_all(&path).is_ok() {
            removed.push(path);
        }
    }
    for path in &removed {
        log::info!("preview seed pruned: {}", path.display());
    }
    removed
}

/// Why a seed kit could not be made ready.
enum KitError {
    Postpone(String),
    Fail(String),
}

fn kit_name(build_id: &str) -> String {
    let name: String = build_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    if name.is_empty() {
        "unknown".into()
    } else {
        name
    }
}

/// `<root>/seed-kit/<build>/`: the embedded window and helper source, and the
/// helper compiled once with `cc`. Kits of other builds are removed.
fn prepare_kit(root: &Path, build_id: &str) -> Result<PathBuf, KitError> {
    let kits = root.join(KIT_DIR);
    let name = kit_name(build_id);
    let kit = kits.join(&name);
    let fail = |what: &str, error: std::io::Error| {
        KitError::Fail(format!("{what} in the seed kit {}: {error}", kit.display()))
    };
    std::fs::create_dir_all(kit.join("reports")).map_err(|e| fail("creating", e))?;
    for (file, content) in [
        (WINDOW_SCRIPT_NAME, WINDOW_SCRIPT),
        (HELPER_SOURCE_NAME, CLONE_HELPER_SOURCE),
    ] {
        let path = kit.join(file);
        if std::fs::read_to_string(&path).ok().as_deref() != Some(content) {
            std::fs::write(&path, content).map_err(|e| fail("writing", e))?;
        }
    }
    let helper = kit.join(HELPER_NAME);
    if !helper.is_file() {
        let staged = kit.join(format!(".{HELPER_NAME}.{}", std::process::id()));
        let output = std::process::Command::new("cc")
            .args(["-O2", "-Wall", "-Wextra"])
            .arg(kit.join(HELPER_SOURCE_NAME))
            .arg("-o")
            .arg(&staged)
            .output();
        match output {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(KitError::Postpone(
                    "no C compiler (`cc`) to build the census clone helper; install the Xcode command line tools".into(),
                ));
            }
            Err(error) => return Err(fail("running cc", error)),
            Ok(output) if !output.status.success() => {
                let _ = std::fs::remove_file(&staged);
                return Err(KitError::Fail(format!(
                    "compiling the census clone helper failed ({}): {}",
                    output.status,
                    tail(&output.stderr)
                )));
            }
            Ok(_) => {
                std::fs::rename(&staged, &helper).map_err(|e| fail("placing the helper", e))?
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir(&kits) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy() != name.as_str() {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }
    Ok(kit)
}

fn tail(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim();
    let start = text.char_indices().rev().nth(1_000).map_or(0, |(at, _)| at);
    text[start..].to_string()
}

/// Run the census window for one seed, from the kit, under [`WINDOW_BOUND`].
async fn run_census_window(host: RefreshHost, plan: WindowPlan) -> WindowRun {
    let kit = {
        let (root, build_id) = (plan.root.clone(), host.build_id.clone());
        match tokio::task::spawn_blocking(move || prepare_kit(&root, &build_id)).await {
            Ok(Ok(kit)) => kit,
            Ok(Err(KitError::Postpone(reason))) => return WindowRun::NotStarted(reason),
            Ok(Err(KitError::Fail(reason))) => return WindowRun::Failed(reason),
            Err(error) => return WindowRun::Failed(format!("preparing the seed kit: {error}")),
        }
    };
    if let Some(seeds) = plan.out.parent() {
        if let Err(error) = std::fs::create_dir_all(seeds) {
            return WindowRun::Failed(format!("creating {}: {error}", seeds.display()));
        }
    }
    let report = kit.join("reports").join(format!("{}.json", plan.stamp));
    let log = host.log_dir.join(format!(
        "cairn-orch.{}.jsonl",
        utc(now_ms()).format("%Y-%m-%d")
    ));
    let mut command = tokio::process::Command::new(&host.bun);
    command
        .current_dir(&kit)
        .arg(kit.join(WINDOW_SCRIPT_NAME))
        .args(["--kind", "preview-seed", "--source"])
        .arg(&host.cairn_home)
        .arg("--log")
        .arg(&log)
        .arg("--report")
        .arg(&report)
        .arg("--clone-helper")
        .arg(kit.join(HELPER_NAME))
        .arg("--")
        .arg(&host.copier)
        .args(["preview-seed", "--source", "{clone}", "--out"])
        .arg(&plan.out)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            return WindowRun::Failed(format!(
                "starting the census window with {}: {error}",
                host.bun.display()
            ))
        }
    };
    let pid = child.id();
    match tokio::time::timeout(WINDOW_BOUND, child.wait_with_output()).await {
        Ok(Ok(output)) if report.is_file() => {
            if !output.status.success() {
                log::debug!(
                    "census window exited {}: {}",
                    output.status,
                    tail(&output.stderr)
                );
            }
            WindowRun::Report(report)
        }
        Ok(Ok(output)) => WindowRun::Failed(format!(
            "the census window exited {} without a report: {}",
            output.status,
            tail(&output.stderr)
        )),
        Ok(Err(error)) => WindowRun::Failed(format!("waiting for the census window: {error}")),
        Err(_) => {
            // The window cleans up on TERM; its watchdog covers the rest.
            #[cfg(unix)]
            if let Some(pid) = pid {
                // SAFETY: signalling a pid this process spawned; no memory is touched.
                unsafe {
                    libc::kill(pid as libc::pid_t, libc::SIGTERM);
                }
            }
            #[cfg(not(unix))]
            let _ = pid;
            WindowRun::Failed(format!(
                "the census window ran past {} minutes and was stopped; its report is {}",
                WINDOW_BOUND.as_secs() / 60,
                report.display()
            ))
        }
    }
}

#[cfg(test)]
mod tests;
