use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use cairn_db::turso::params;

use super::pacing::acquire_gate;
use super::progress::{self, Progress};
use crate::storage::history_pack::thread_range::{self, RangeCandidate};
use crate::storage::{fold_if_due, FoldTally};
#[path = "pack_threads.rs"]
mod threads;
use crate::storage::content_store::ContentStore;
use crate::storage::history_pack::catalog::{publish_to, PublishError, PublishFacts};
use crate::storage::history_pack::write::{BuiltPack, HistoryPacker, PackBuildError, PackUnit};
use crate::storage::history_pack::{PackError, ReconstructionTally, FRAME_RAW_BYTES};
use crate::storage::{DbResult, LocalDb, RowExt, FOLD_AT_LOG_BYTES};

pub const PACK_FIRST_PASS_DELAY: Duration = Duration::from_secs(30 * 60);

pub const PACK_ENV: &str = "CAIRN_HISTORY_PACK";

pub const PACK_MAX_BYTES: u64 = 1024 * 1024 * 1024;

pub const FALLBACK_BYTES_PER_EVENT_ROW: u64 = 2_323;

const CANDIDATE_PAGE: i64 = 50;

const REMAINING_PROBE: usize = 1_000;

const NAMES_REPORTED: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackBudget {
    pub pass_time: Duration,
    pub max_pack_bytes: u64,
    pub fold_at_log_bytes: u64,
    pub floor_free_bytes: u64,
    pub floor_free_pct: u64,
    pub max_executions: usize,
}

impl PackBudget {
    pub const PRODUCTION: Self = Self {
        pass_time: Duration::from_secs(30 * 60),
        max_pack_bytes: PACK_MAX_BYTES,
        fold_at_log_bytes: FOLD_AT_LOG_BYTES,
        floor_free_bytes: 4 * PACK_MAX_BYTES,
        floor_free_pct: 1,
        max_executions: usize::MAX,
    };

    pub fn floor_for(&self, total_bytes: u64) -> u64 {
        self.floor_free_bytes
            .max(total_bytes / 100 * self.floor_free_pct)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackPolicy {
    pub window_secs: i64,
    pub bytes_per_row: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Passed {
    pub scope_id: String,
    pub reason: String,
}

#[derive(Debug, Default, Clone)]
pub struct SourceReport {
    pub packed: usize,
    pub skipped: usize,
    pub failed: usize,
    pub remaining: Option<usize>,
    pub duration: Duration,
}

#[derive(Debug, Default, Clone)]
pub struct PackReport {
    pub executions: SourceReport,
    pub threads: SourceReport,
    pub staleness_probes: usize,
    pub stale_ranges: usize,
    pub packed: usize,
    pub pack_bytes: u64,
    pub hot_bytes: u64,
    pub hot_estimate_bytes: u64,
    pub event_rows: u64,
    pub bytes_per_row: u64,
    pub skipped: Vec<Passed>,
    pub failed: Vec<Passed>,
    pub pages: u64,
    pub reconstruction: ReconstructionTally,
    pub write_ms: Vec<u64>,
    pub gate_wait: Duration,
    pub gate_wait_max: Duration,
    pub hold_max: Duration,
    pub hold_max_scope: Option<String>,
    pub largest: Option<(String, u64)>,
    pub fold: FoldTally,
    pub remaining: Option<usize>,
    pub stopped: Option<String>,
    pub halted: bool,
    pub duration: Duration,
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn names(passed: &[Passed]) -> String {
    let mut out = passed
        .iter()
        .take(NAMES_REPORTED)
        .map(|p| format!("{} ({})", p.scope_id, p.reason))
        .collect::<Vec<_>>()
        .join(", ");
    if passed.len() > NAMES_REPORTED {
        out.push_str(&format!(", and {} more", passed.len() - NAMES_REPORTED));
    }
    out
}

impl PackReport {
    pub fn has_sha_mismatches(&self) -> bool {
        self.reconstruction.unverified > 0
    }

    fn write_percentile(&self, pct: usize) -> u64 {
        if self.write_ms.is_empty() {
            return 0;
        }
        let mut sorted = self.write_ms.clone();
        sorted.sort_unstable();
        sorted[(sorted.len() - 1) * pct / 100]
    }
}

impl fmt::Display for PackReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} scopes packed ({} packed vs {} hot, estimate {} at {} B/row, {} events), \
             {} skipped, {} failed in {} pages; \
             reconstruction: sha mismatches={}, degraded={}, legacy-verified={}; \
             catalog writes p50 {} ms, max {} ms; \
             gate wait {} ms (max {} ms), held max {} ms",
            self.packed,
            mib(self.pack_bytes),
            mib(self.hot_bytes),
            mib(self.hot_estimate_bytes),
            self.bytes_per_row,
            self.event_rows,
            self.skipped.len(),
            self.failed.len(),
            self.pages,
            self.reconstruction.unverified,
            self.reconstruction.unresolved(),
            self.reconstruction.restored_legacy,
            self.write_percentile(50),
            self.write_percentile(100),
            self.gate_wait.as_millis(),
            self.gate_wait_max.as_millis(),
            self.hold_max.as_millis(),
        )?;
        if let Some(scope) = &self.hold_max_scope {
            write!(f, " ({scope})")?;
        }
        if let Some((scope, bytes)) = &self.largest {
            write!(f, "; largest {} ({scope})", mib(*bytes))?;
        }
        write!(
            f,
            "; {} folds (max {} ms, {} skipped, {} failed); log peak {}; remaining {} candidates; {:.1} s",
            self.fold.folds,
            self.fold.max.as_millis(),
            self.fold.skipped,
            self.fold.failed,
            mib(self.fold.log_peak_bytes),
            match self.remaining {
                Some(n) if n > REMAINING_PROBE => format!("more than {REMAINING_PROBE}"),
                Some(n) => n.to_string(),
                None => "unknown".to_string(),
            },
            self.duration.as_secs_f64(),
        )?;
        for (name, source) in [
            ("executions", &self.executions),
            ("thread ranges", &self.threads),
        ] {
            write!(
                f,
                "; {name}: {} packed, {} skipped, {} failed, remaining {}, budget {:.1} s",
                source.packed,
                source.skipped,
                source.failed,
                source
                    .remaining
                    .map_or("unknown".into(), |n| if n > REMAINING_PROBE {
                        format!("more than {REMAINING_PROBE}")
                    } else {
                        n.to_string()
                    }),
                source.duration.as_secs_f64()
            )?;
        }
        write!(
            f,
            "; staleness probes {}, invalidated {}",
            self.staleness_probes, self.stale_ranges
        )?;
        if !self.skipped.is_empty() {
            write!(f, "; skipped: {}", names(&self.skipped))?;
        }
        if !self.failed.is_empty() {
            write!(f, "; failed: {}", names(&self.failed))?;
        }
        if let Some(stopped) = &self.stopped {
            write!(f, "; stopped: {stopped}")?;
        }
        Ok(())
    }
}

static PASS_LOCKS: LazyLock<std::sync::Mutex<HashMap<u64, Arc<tokio::sync::Mutex<()>>>>> =
    LazyLock::new(Default::default);

type StandingSkips = HashMap<(u64, String), (i64, String)>;
static STANDING_SKIPS: LazyLock<std::sync::Mutex<StandingSkips>> = LazyLock::new(Default::default);

fn pass_lock(db: &LocalDb) -> Arc<tokio::sync::Mutex<()>> {
    PASS_LOCKS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(db.instance())
        .or_default()
        .clone()
}

fn standing_skip(db: &LocalDb, scope_id: &str, resolved_at: i64) -> Option<String> {
    STANDING_SKIPS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&(db.instance(), scope_id.to_string()))
        .filter(|(skipped_at, _)| *skipped_at == resolved_at)
        .map(|(_, reason)| reason.clone())
}

fn remember_skip(db: &LocalDb, scope_id: &str, resolved_at: i64, reason: &str) {
    STANDING_SKIPS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(
            (db.instance(), scope_id.to_string()),
            (resolved_at, reason.to_string()),
        );
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Candidate {
    completed_at: i64,
    execution_id: String,
}

enum ExecutionError {
    Skip { reason: String, standing: bool },
    Fail(String),
    Halt(String),
}

pub async fn run_pack_pass(db: &LocalDb, policy: PackPolicy, budget: PackBudget) -> PackReport {
    run_pack_pass_at(db, chrono::Utc::now().timestamp(), policy, budget).await
}

pub async fn run_pack_pass_at(
    db: &LocalDb,
    now: i64,
    policy: PackPolicy,
    budget: PackBudget,
) -> PackReport {
    let started = Instant::now();
    let mut report = PackReport::default();
    report.fold.observe(db);
    let cutoff = now.saturating_sub(policy.window_secs);
    let lock = pass_lock(db);
    let _serialized = lock.lock().await;
    match db.content_store().cloned() {
        None => {
            report.stopped = Some("this database has no archive store".into());
            report.halted = true;
        }
        Some(store) => {
            report.bytes_per_row = bytes_per_row(db, policy).await;
            if let Err(stop) = walk(
                db,
                store.as_ref(),
                now,
                cutoff,
                budget,
                started,
                &mut report,
            )
            .await
            {
                report.stopped = Some(stop.reason);
                report.halted = stop.halted;
            }
        }
    }
    report.executions.remaining = probe_remaining(db, cutoff).await;
    report.threads.remaining = threads::probe_remaining(
        db,
        cutoff,
        budget,
        report.bytes_per_row,
        report.stopped.is_none(),
    )
    .await;
    report.remaining = report
        .executions
        .remaining
        .zip(report.threads.remaining)
        .map(|(executions, threads)| executions.saturating_add(threads));
    report.duration = started.elapsed();
    report
}

struct Stop {
    reason: String,
    halted: bool,
}

impl Stop {
    fn halt(reason: impl Into<String>) -> Self {
        Stop {
            reason: reason.into(),
            halted: true,
        }
    }

    fn budget(reason: impl Into<String>) -> Self {
        Stop {
            reason: reason.into(),
            halted: false,
        }
    }
}

async fn bytes_per_row(db: &LocalDb, policy: PackPolicy) -> u64 {
    if let Some(explicit) = policy.bytes_per_row {
        return explicit;
    }
    match crate::storage::census::latest_bytes_per_event_row(db).await {
        Ok(Some((per_row, _))) if per_row.is_finite() && per_row > 0.0 => per_row.round() as u64,
        _ => FALLBACK_BYTES_PER_EVENT_ROW,
    }
}

async fn walk(
    db: &LocalDb,
    store: &dyn ContentStore,
    now: i64,
    cutoff: i64,
    budget: PackBudget,
    started: Instant,
    report: &mut PackReport,
) -> Result<(), Stop> {
    check_archive(store, budget).await?;
    let phase = Instant::now();
    let result = walk_executions(
        db,
        store,
        now,
        cutoff,
        budget,
        started + execution_deadline(budget.pass_time),
        report,
    )
    .await;
    report.executions.duration += phase.elapsed();
    let executions_done = result?;
    let phase = Instant::now();
    let result = threads::walk(db, store, now, cutoff, budget, started, report).await;
    report.threads.duration += phase.elapsed();
    let threads_done = result?;
    let mut executions_done = executions_done;
    if !executions_done && threads_done && started.elapsed() < budget.pass_time {
        let phase = Instant::now();
        let result = walk_executions(
            db,
            store,
            now,
            cutoff,
            budget,
            started + budget.pass_time,
            report,
        )
        .await;
        report.executions.duration += phase.elapsed();
        executions_done = result?;
    }
    if !executions_done || !threads_done {
        return Err(Stop::budget(format!(
            "pass budget of {} s spent; both cursors resume next pass",
            budget.pass_time.as_secs()
        )));
    }
    Ok(())
}

fn execution_deadline(pass_time: Duration) -> Duration {
    pass_time - pass_time / 3
}

async fn walk_executions(
    db: &LocalDb,
    store: &dyn ContentStore,
    now: i64,
    cutoff: i64,
    budget: PackBudget,
    deadline: Instant,
    report: &mut PackReport,
) -> Result<bool, Stop> {
    let saved = progress::load(db, progress::PACK)
        .await
        .map_err(|error| Stop::halt(format!("loading the pack cursor: {error}")))?;
    let mut after = match (saved.watermark, saved.cursor) {
        (Some(completed_at), Some(execution_id)) => Some(Candidate {
            completed_at,
            execution_id,
        }),
        _ => None,
    };
    loop {
        let page = load_candidates(db, cutoff, after.as_ref())
            .await
            .map_err(|error| Stop::halt(format!("loading pack candidates: {error}")))?;
        if page.is_empty() {
            save_cursor(db, None).await?;
            return Ok(true);
        }
        for candidate in page {
            if Instant::now() >= deadline {
                return Ok(false);
            }
            check_archive(store, budget).await?;
            let before = (report.packed, report.skipped.len(), report.failed.len());
            pack_candidate(db, store, now, budget, &candidate, report).await?;
            report.executions.packed += report.packed - before.0;
            report.executions.skipped += report.skipped.len() - before.1;
            report.executions.failed += report.failed.len() - before.2;
            save_cursor(db, Some(&candidate)).await?;
            after = Some(candidate);
            tokio::task::yield_now().await;
            fold_if_due(
                db,
                budget.fold_at_log_bytes,
                &mut report.fold,
                "history pack",
            )
            .await;
            if report.packed >= budget.max_executions {
                return Err(Stop::budget(format!(
                    "the limit of {} executions is reached",
                    budget.max_executions
                )));
            }
        }
    }
}

async fn pack_candidate(
    db: &LocalDb,
    store: &dyn ContentStore,
    now: i64,
    budget: PackBudget,
    candidate: &Candidate,
    report: &mut PackReport,
) -> Result<(), Stop> {
    pack_unit_candidate(
        db,
        store,
        now,
        budget,
        &WorkUnit {
            unit: PackUnit::Execution(candidate.execution_id.clone()),
            resolved_at: candidate.completed_at,
            thread: None,
            label: format!("execution {}", candidate.execution_id),
        },
        report,
    )
    .await
}

struct WorkUnit {
    unit: PackUnit,
    resolved_at: i64,
    thread: Option<RangeCandidate>,
    label: String,
}

async fn pack_unit_candidate(
    db: &LocalDb,
    store: &dyn ContentStore,
    now: i64,
    budget: PackBudget,
    work: &WorkUnit,
    report: &mut PackReport,
) -> Result<(), Stop> {
    let execution_id = work.unit.scope().id;
    let resolved_at = work.resolved_at;
    let label = &work.label;
    if let Some(reason) = standing_skip(db, &execution_id, resolved_at) {
        report.skipped.push(Passed {
            scope_id: execution_id,
            reason,
        });
        return Ok(());
    }
    let mut gate_wait = Duration::ZERO;
    let permit = acquire_gate(&mut gate_wait).await.map_err(Stop::halt)?;
    let held_since = Instant::now();
    let outcome = pack_unit(db, store, now, budget, work, report).await;
    drop(permit);
    let held = held_since.elapsed();
    report.gate_wait += gate_wait;
    report.gate_wait_max = report.gate_wait_max.max(gate_wait);
    if held > report.hold_max {
        report.hold_max = held;
        report.hold_max_scope = Some(execution_id.clone());
    }
    match outcome {
        Ok(packed) => {
            let tally = &packed.reconstruction;
            let flagged = if tally.unverified > 0 || tally.unresolved() > 0 {
                format!(
                    ", sha mismatches={} degraded={}",
                    tally.unverified,
                    tally.unresolved()
                )
            } else {
                String::new()
            };
            log::info!(
                "history pack: {label} {} runs, {} events: {} packed vs {} hot (estimate {} at {} B/row) in {} ms, {} pages, gate wait {} ms, held {} ms{flagged}",
                packed.runs,
                packed.event_rows,
                mib(packed.bytes),
                mib(packed.hot_bytes),
                mib(packed.hot_estimate),
                report.bytes_per_row,
                packed.took.as_millis(),
                packed.pages,
                gate_wait.as_millis(),
                held.as_millis(),
            );
            report.reconstruction.add(tally);
            report.packed += 1;
            report.pack_bytes += packed.bytes;
            report.hot_bytes += packed.hot_bytes;
            report.hot_estimate_bytes += packed.hot_estimate;
            report.event_rows += packed.event_rows;
            if report
                .largest
                .as_ref()
                .is_none_or(|(_, largest)| packed.bytes > *largest)
            {
                report.largest = Some((execution_id, packed.bytes));
            }
            Ok(())
        }
        Err(ExecutionError::Skip { reason, standing }) => {
            log::info!("history pack: {label} skipped: {reason}");
            if standing {
                remember_skip(db, &execution_id, resolved_at, &reason);
            }
            report.skipped.push(Passed {
                scope_id: execution_id,
                reason,
            });
            Ok(())
        }
        Err(ExecutionError::Fail(reason)) => {
            log::warn!("history pack: {label} not packed: {reason}");
            report.failed.push(Passed {
                scope_id: execution_id,
                reason,
            });
            Ok(())
        }
        Err(ExecutionError::Halt(reason)) => Err(Stop::halt(format!("{execution_id}: {reason}"))),
    }
}

struct Packed {
    runs: usize,
    event_rows: u64,
    bytes: u64,
    hot_bytes: u64,
    hot_estimate: u64,
    pages: u64,
    took: Duration,
    reconstruction: ReconstructionTally,
}

async fn pack_unit(
    db: &LocalDb,
    store: &dyn ContentStore,
    now: i64,
    budget: PackBudget,
    work: &WorkUnit,
    report: &mut PackReport,
) -> Result<Packed, ExecutionError> {
    let started = Instant::now();
    let unit = &work.unit;
    if let Some(candidate) = &work.thread {
        validate_range(db, candidate, None).await?;
    }
    if let PackUnit::Execution(execution_id) = unit {
        if has_live_run(db, execution_id)
            .await
            .map_err(|error| ExecutionError::Halt(format!("checking for live runs: {error}")))?
        {
            return Err(ExecutionError::Skip {
                reason: "a run is still live".into(),
                standing: false,
            });
        }
        // WHY: an owed answer is a hot row this pack would lack, and nothing repacks the execution
        // at the same resolution, so eviction would refuse it forever.
        if owes_call_answers(db, execution_id).await.map_err(|error| {
            ExecutionError::Halt(format!("checking for owed call answers: {error}"))
        })? {
            return Err(ExecutionError::Skip {
                reason: "a cancelled turn is still owed answers to its calls".into(),
                standing: false,
            });
        }
    }
    ensure_online(store).await?;
    let mut packer = match HistoryPacker::start(db, unit).await {
        Ok(packer) => packer,
        Err(PackBuildError::NotFound(_)) => {
            return Err(ExecutionError::Skip {
                reason: "its scope owner row is gone".into(),
                standing: false,
            })
        }
        Err(PackBuildError::Db(error)) => {
            return Err(ExecutionError::Halt(format!(
                "reading its skeleton: {error}"
            )))
        }
        Err(PackBuildError::Pack(error)) => return Err(pack_error(error)),
    };
    let mut pages = 0u64;
    while let Some(page) = packer
        .read_next(db)
        .await
        .map_err(|error| ExecutionError::Halt(format!("reading a page: {error}")))?
    {
        pages += 1;
        let (returned, absorbed) = tokio::task::spawn_blocking(move || {
            let _region = cairn_platform::runtime_regions::enter("archival/pack");
            let absorbed = packer.absorb(page);
            (packer, absorbed)
        })
        .await
        .map_err(|error| ExecutionError::Fail(format!("the page task failed: {error}")))?;
        packer = returned;
        absorbed.map_err(pack_error)?;
        if packer.held_bytes() > budget.max_pack_bytes {
            return Err(oversize(budget, packer.held_bytes(), pages));
        }
        report.fold.observe(db);
        tokio::task::yield_now().await;
    }
    report.pages += pages;
    // WHY: Reconstruction stubs a body whose store read fails, so the archive
    // is re-checked after the reads as well as before.
    ensure_online(store).await?;
    let runs = packer.run_count();
    let built: BuiltPack = tokio::task::spawn_blocking(move || {
        let _region = cairn_platform::runtime_regions::enter("archival/pack");
        packer.finish()
    })
    .await
    .map_err(|error| ExecutionError::Fail(format!("the assembly task failed: {error}")))?
    .map_err(pack_error)?;
    let bytes = built.bytes.len() as u64;
    if bytes > budget.max_pack_bytes {
        return Err(oversize(budget, bytes, pages));
    }
    if let Some(candidate) = &work.thread {
        validate_range(db, candidate, Some(&built.manifest)).await?;
    }
    let event_rows = built.stats.event_rows();
    let hot_estimate = event_rows.saturating_mul(report.bytes_per_row);
    let published = publish_to(
        db,
        store,
        &built,
        PublishFacts {
            hot_bytes_estimate: i64::try_from(hot_estimate).unwrap_or(i64::MAX),
            resolved_at: work.resolved_at,
            packed_at: now,
        },
    )
    .await
    .map_err(publish_error)?;
    report.write_ms.extend(
        published
            .catalog_writes
            .iter()
            .map(|write| write.as_millis() as u64),
    );
    Ok(Packed {
        runs,
        event_rows,
        bytes,
        hot_bytes: built.stats.hot_event_bytes,
        hot_estimate,
        pages,
        took: started.elapsed(),
        reconstruction: built.stats.reconstruction.clone(),
    })
}

async fn validate_range(
    db: &LocalDb,
    candidate: &RangeCandidate,
    manifest: Option<&crate::storage::history_pack::Manifest>,
) -> Result<(), ExecutionError> {
    match thread_range::validate_candidate(db, candidate, manifest).await {
        Ok(None) => Ok(()),
        Ok(Some(reason)) => Err(ExecutionError::Skip {
            reason,
            standing: manifest.is_some(),
        }),
        Err(error) => Err(ExecutionError::Halt(format!(
            "checking thread range closure: {error}"
        ))),
    }
}

fn oversize(budget: PackBudget, bytes: u64, pages: u64) -> ExecutionError {
    ExecutionError::Skip {
        reason: format!(
            "over the {} pack bound ({} after {pages} pages)",
            mib(budget.max_pack_bytes),
            mib(bytes)
        ),
        standing: true,
    }
}

fn pack_error(error: PackError) -> ExecutionError {
    match error {
        PackError::Offline { .. } => ExecutionError::Halt(error.to_string()),
        PackError::Corrupt(message) if message.contains("exceeds FRAME_RAW_BYTES") => {
            ExecutionError::Skip {
                reason: format!(
                    "a row is larger than one frame ({} of JSONL): {message}",
                    mib(FRAME_RAW_BYTES as u64)
                ),
                standing: true,
            }
        }
        other => ExecutionError::Fail(other.to_string()),
    }
}

fn publish_error(error: PublishError) -> ExecutionError {
    match error {
        PublishError::Evicted { .. } | PublishError::Claimed { .. } => ExecutionError::Skip {
            reason: error.to_string(),
            standing: false,
        },
        PublishError::Pack(PackError::Offline { .. })
        | PublishError::NoStore
        | PublishError::Db(_) => ExecutionError::Halt(error.to_string()),
        PublishError::ReadBackMissing | PublishError::Mismatch(_) | PublishError::Pack(_) => {
            ExecutionError::Fail(error.to_string())
        }
    }
}

const PROBE_KEY: &str = "0000000000000000000000000000000000000000000000000000000000000000";

async fn ensure_online(store: &dyn ContentStore) -> Result<(), ExecutionError> {
    store
        .get(PROBE_KEY)
        .await
        .map(drop)
        .map_err(|error| ExecutionError::Halt(error.to_string()))
}

// WHY: `volume::space` measures the nearest existing ancestor, so liveness
// is checked first or an unmounted root reads as under its floor.
async fn check_archive(store: &dyn ContentStore, budget: PackBudget) -> Result<(), Stop> {
    store
        .get(PROBE_KEY)
        .await
        .map_err(|error| Stop::halt(error.to_string()))?;
    let Some(root) = store.local_root() else {
        return Ok(());
    };
    let root: PathBuf = root.to_path_buf();
    let probed = root.clone();
    let space = tokio::task::spawn_blocking(move || present_root_space(&probed))
        .await
        .map_err(|error| Stop::halt(format!("the free-space probe failed: {error}")))?
        .map_err(|error| {
            Stop::halt(format!("reading free space at {}: {error}", root.display()))
        })?;
    match space {
        Some(space) => floor_verdict(&root, space, budget),
        None => Err(Stop::halt(format!("archive offline: {}", root.display()))),
    }
}

fn present_root_space(root: &Path) -> std::io::Result<Option<cairn_common::volume::VolumeSpace>> {
    if !root.is_dir() {
        return Ok(None);
    }
    cairn_common::volume::space(root).map(Some)
}

fn floor_verdict(
    root: &Path,
    space: cairn_common::volume::VolumeSpace,
    budget: PackBudget,
) -> Result<(), Stop> {
    let floor = budget.floor_for(space.total_bytes);
    if space.free_bytes < floor {
        return Err(Stop::budget(format!(
            "archive volume under its floor: {} free of {} at {}, the pass keeps {} free (the larger of {}% and {}); \
             nothing more is packed until the volume has room or archive.path names another volume",
            gib(space.free_bytes),
            gib(space.total_bytes),
            root.display(),
            gib(floor),
            budget.floor_free_pct,
            gib(budget.floor_free_bytes),
        )));
    }
    Ok(())
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

async fn save_cursor(db: &LocalDb, at: Option<&Candidate>) -> Result<(), Stop> {
    progress::save(
        db,
        progress::PACK,
        &Progress {
            watermark: at.map(|candidate| candidate.completed_at),
            cursor: at.map(|candidate| candidate.execution_id.clone()),
        },
    )
    .await
    .map_err(|error| Stop::halt(format!("saving the pack cursor: {error}")))
}

pub(crate) const CANDIDATES_SQL: &str = concat!(
    "SELECT DISTINCT i.completed_at, j.execution_id
     FROM issues i JOIN jobs j ON j.issue_id = i.id
     WHERE i.status IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
       AND i.completed_at IS NOT NULL
       AND i.completed_at < ?1
       AND (i.completed_at > ?2 OR (i.completed_at = ?2 AND j.execution_id > ?3))
       AND j.execution_id IS NOT NULL
       AND NOT EXISTS (
           SELECT 1 FROM history_tier t
           WHERE t.scope_id = j.execution_id
             AND ((t.resolved_at >= i.completed_at AND t.reconstruction_unverified IS NOT NULL)
                  OR t.evicted_at IS NOT NULL))
     ORDER BY i.completed_at ASC, j.execution_id ASC
     LIMIT ?4"
);

async fn load_candidates(
    db: &LocalDb,
    cutoff: i64,
    after: Option<&Candidate>,
) -> DbResult<Vec<Candidate>> {
    let (after_at, after_execution) = match after {
        Some(candidate) => (candidate.completed_at, candidate.execution_id.clone()),
        None => (i64::MIN, String::new()),
    };
    db.query_all(
        CANDIDATES_SQL,
        params![cutoff, after_at, after_execution, CANDIDATE_PAGE],
        |row| {
            Ok(Candidate {
                completed_at: row.i64(0)?,
                execution_id: row.text(1)?,
            })
        },
    )
    .await
}

async fn probe_remaining(db: &LocalDb, cutoff: i64) -> Option<usize> {
    db.query_all(
        CANDIDATES_SQL,
        params![cutoff, i64::MIN, "", (REMAINING_PROBE + 1) as i64],
        |row| row.text(1),
    )
    .await
    .ok()
    .map(|rows| rows.len())
}

pub(crate) const LIVE_RUN_SQL: &str = "SELECT 1 FROM jobs j
     WHERE j.execution_id = ?1
       AND EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id AND r.status IN ('starting', 'live'))
     LIMIT 1";

async fn has_live_run(db: &LocalDb, execution_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(LIVE_RUN_SQL, (execution_id.to_string(),), |row| row.i64(0))
        .await?
        .is_some())
}

pub(crate) const OWED_ANSWERS_SQL: &str = concat!(
    "SELECT 1 FROM jobs j WHERE j.execution_id = ?1 AND ",
    cairn_db::job_owes_call_answers_sql!(),
    " LIMIT 1"
);

async fn owes_call_answers(db: &LocalDb, execution_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(OWED_ANSWERS_SQL, (execution_id.to_string(),), |row| {
            row.i64(0)
        })
        .await?
        .is_some())
}

#[cfg(test)]
#[path = "pack_tests.rs"]
mod tests;
