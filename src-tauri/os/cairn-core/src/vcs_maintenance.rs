use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cairn_db::turso::params;
use serde_json::json;

use crate::orchestrator::Orchestrator;
use cairn_core_base::jj::{
    ObjectStoreCensus, ObjectStoreCompaction, OperationLogTruncation, PackedRefs, RefStoreCensus,
    RefTarget, StoreGarbageCollection,
};
use cairn_core_base::storage::{LocalDb, RowExt};

#[doc(hidden)]
pub const DAY: u64 = 24 * 60 * 60;

pub const RETENTION: Duration = Duration::from_secs(30 * DAY);

pub const OP_LOG_WINDOW: Duration = Duration::from_secs(7 * DAY);

const OP_STORE_GC_GRACE: Duration = Duration::from_secs(60 * 60);

// WHY: measured: rewriting 33,306 retained operations took 182 s on a copy of the Cairn
// store, about 5.7 ms per retained operation.
const TRUNCATION_BUDGET: Duration = Duration::from_secs(10 * 60);

// WHY: a ceiling, not an estimate: the swap rewrites at most `LOCKED_CATCH_UP_LIMIT`
// operations, about 1.2 s.
const LOCKED_BUDGET: Duration = Duration::from_secs(30);

const FINISH_ATTEMPTS: u32 = 3;

// WHY: a prepared truncation's operations are unreachable until its head swap, so the
// collection's grace must outlive every prepared truncation.
const _: () = assert!(
    TRUNCATION_BUDGET.as_secs() <= cairn_core_base::jj::PREPARED_TRUNCATION_LIFETIME.as_secs()
        && cairn_core_base::jj::PREPARED_TRUNCATION_LIFETIME.as_secs()
            < OP_STORE_GC_GRACE.as_secs()
);

const BOOKMARK_HOLD: Duration = Duration::from_secs(60);
const BOOKMARK_BUDGET: Duration = Duration::from_secs(15 * 60);
const BOOKMARK_SLICE: usize = 100;
const BOOKMARK_RESERVE_WAIT: Duration = Duration::from_millis(200);

// WHY: a superseded metadata segment holds nothing its successor lacks, and an index link is
// useless without its operation, so this only has to outlast a process still opening one.
const SEGMENT_GRACE: Duration = Duration::from_secs(DAY);

const KEEP_REF_GRACE: Duration = Duration::from_secs(60 * 60);

const CHECK_REF_GRACE: Duration = Duration::from_secs(60 * 60);

pub(crate) const MEASURE_INTERVAL: Duration = Duration::from_secs(60 * 60);
pub const PRUNE_INTERVAL: Duration = Duration::from_secs(DAY);
pub const TRUNCATION_OVERDUE: Duration = Duration::from_secs(2 * DAY);
pub const PRUNE_OVERDUE: Duration = Duration::from_secs(2 * DAY);

pub const KEEP_REF_THRESHOLD: u64 = 50_000;
pub const PACKED_BYTES_THRESHOLD: u64 = 4 * 1024 * 1024;

// WHY: `gc.autoPackLimit`'s default. Past it the operator's own `git gc --auto` repacks
// everything into one pack (28 minutes on the Cairn project). git does not count kept
// packs, and neither does this.
pub const PACK_LIMIT: u64 = 50;
// WHY: `gc.auto`'s default, past which `git gc --auto` runs.
pub const LOOSE_OBJECT_LIMIT: u64 = 6_700;
pub const RECLAIM_INTERVAL: Duration = RETENTION;
#[doc(hidden)]
pub const RECLAIM_SETTLE: Duration = Duration::from_secs(5 * 60);
const STALE_LOCK: Duration = Duration::from_secs(600);
// WHY: git's own rule: a `gc.pid` older than twelve hours belongs to a gc that died.
const STALE_GC_PID: Duration = Duration::from_secs(12 * 60 * 60);

const STORE_LOCK_WAIT: Duration = Duration::from_secs(600);

const VIEW_SWEEP_GRACE: Duration = Duration::from_secs(60 * 60);

const FINISHED_BRANCH_GRACE: Duration = Duration::from_secs(60 * 60);

const TRACKING_REMOTE: &str = "origin";

const CHECK_PREFIX: &str = "refs/cairn/checks/";
const STRANDED_PREFIX: &str = "refs/cairn/stranded/";
const RESCUED_PREFIX: &str = "refs/cairn/rescued/";

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ProjectStore {
    pub project_id: String,
    pub store: PathBuf,
    pub base_branches: Vec<String>,
}

pub(crate) async fn run_pass(orch: &Orchestrator) {
    run_pass_with_settle(orch, RECLAIM_SETTLE).await;
}

pub(crate) async fn run_pass_with_settle(orch: &Orchestrator, settle: Duration) {
    for project in project_stores(orch).await {
        let pending =
            crate::operator_requests::resolution::reconcile_pending(orch, &project.project_id)
                .await;
        if let Some(error) = &pending.reclaim_deferred {
            log::warn!(
                "Object reclamation deferred for {}: {error}",
                project.project_id
            );
        }
        if let Ok(repo) =
            crate::runs::branch::project_repository_path(orch, &project.project_id).await
        {
            let db = &orch.db.local;
            if let Err(error) = crate::operator_requests::fenced_command::commit_pin::reconcile(
                &repo,
                |pin| async move {
                    cairn_db::storage::requests::run_commit_is_held(
                        db,
                        &pin.request_id,
                        &pin.acceptance_id,
                        &pin.commit,
                    )
                    .await
                    .map_err(|error| error.to_string())
                },
            )
            .await
            {
                log::warn!(
                    "Retained run request commit cleanup deferred for {}: {error}",
                    repo.display()
                );
            }
        }
        retire_unheld_check_refs(&project).await;
        prune_landed_receipts(orch, &project).await;
        let started = unix_now();
        let (census, objects) = match census_store(&project.store).await {
            Ok(Some((_, census, objects))) => (census, objects),
            Ok(None) => continue,
            Err(error) => {
                log::warn!(
                    "ref-store census of {} failed: {error}",
                    project.store.display()
                );
                continue;
            }
        };
        let db = &orch.db.local;
        record_measurement(db, &project, &census, &objects, started).await;
        let last_ok = last_successful_prune(db, &project.store).await;
        let gate = prune_gate(
            prune_policy(db, &project.store).await,
            last_ok.is_some(),
            &census,
        );
        match gate {
            PruneGate::OptedOut => {}
            PruneGate::AwaitingConfirmation => record_awaiting_confirmation(db, &project).await,
            PruneGate::Open => {
                let collected = last_collection(db, &project.store).await;
                if pending.reclaim_deferred.is_none()
                    && prune_is_due(&census, collected, last_ok, unix_now())
                {
                    prune(orch, &project, settle).await;
                }
            }
        }
        if compaction_allowed(gate) {
            compact_if_due(db, &project).await;
        }
    }
}

async fn prune_landed_receipts(orch: &Orchestrator, project: &ProjectStore) {
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = project.store.clone();
    match blocking(move || cairn_core_base::jj::prune_landed_receipts(&jj, &store)).await {
        Ok(0) => {}
        Ok(pruned) => log::info!(
            "landed receipts of {}: {pruned} no longer needed by any branch",
            project.store.display()
        ),
        Err(error) => log::warn!(
            "landed receipts of {} were not pruned: {error}",
            project.store.display()
        ),
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn run_pass_with_settle_for_test(orch: &Orchestrator, settle: Duration) {
    run_pass_with_settle(orch, settle).await
}

#[doc(hidden)]
pub fn compaction_allowed(gate: PruneGate) -> bool {
    gate != PruneGate::OptedOut
}

#[doc(hidden)]
pub fn compaction_due(census: &ObjectStoreCensus) -> bool {
    census.packs.saturating_sub(census.kept_packs) > PACK_LIMIT
        || census.loose_objects > LOOSE_OBJECT_LIMIT
}

#[doc(hidden)]
pub fn reclaim_is_due(last_reclaim: Option<i64>, now: i64) -> bool {
    last_reclaim.is_none_or(|last| now - last >= RECLAIM_INTERVAL.as_secs() as i64)
}

async fn compact_if_due(db: &LocalDb, project: &ProjectStore) {
    let store = project.store.clone();
    let census = blocking(move || {
        let git_dir = cairn_core_base::jj::store_git_dir(&store)
            .ok_or_else(|| "the store has no git repository behind it".to_string())?;
        let census = cairn_core_base::jj::census_object_store(&git_dir)?;
        Ok((git_dir, census))
    })
    .await;
    match census {
        Ok((git_dir, census)) if compaction_due(&census) => {
            compact(db, project, &git_dir, census).await
        }
        Ok(_) => {}
        Err(error) => log::warn!(
            "object-store census of {} failed: {error}",
            project.store.display()
        ),
    }
}

pub(crate) async fn compact(
    db: &LocalDb,
    project: &ProjectStore,
    git_dir: &Path,
    before: ObjectStoreCensus,
) {
    let started = unix_now();
    let result = match object_store_busy(git_dir, SystemTime::now()) {
        Some(lock) => Err(format!("skipped:operator-git-busy:{lock}")),
        None => blocking({
            let git_dir = git_dir.to_path_buf();
            move || cairn_core_base::jj::compact_object_store(&git_dir)
        })
        .await
        .map_err(|error| {
            if error.starts_with(cairn_core_base::jj::RECLAMATION_DEFERRED) {
                format!("skipped:{error}")
            } else {
                failed(error)
            }
        }),
    };
    log_object_step(&project.store, "compaction", &result);
    record_compaction(db, project, started, &result, &before).await;
}

#[doc(hidden)]
pub fn object_store_busy(git_dir: &Path, now: SystemTime) -> Option<String> {
    let age = |lock: &str| {
        let meta = git_dir.join(lock).metadata().ok()?;
        Some(
            meta.modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok())
                .unwrap_or_default(),
        )
    };
    let held = |lock: &str, age: Duration| {
        format!(
            "{lock} ({} old)",
            crate::clock::format_elapsed(age.as_secs() as i64)
        )
    };
    for (lock, stale) in [
        ("gc.pid", STALE_GC_PID),
        ("index.lock", STALE_LOCK),
        ("packed-refs.lock", STALE_LOCK),
    ] {
        match age(lock) {
            Some(age) if age < stale => return Some(held(lock, age)),
            Some(age) => log::warn!(
                "{} holds a leftover {}; object maintenance does not wait for it",
                git_dir.display(),
                held(lock, age)
            ),
            None => {}
        }
    }
    None
}

fn log_object_step(store: &Path, mode: &str, result: &Result<ObjectStoreCompaction, String>) {
    match result {
        Ok(step) => log::info!(
            "object-store {mode} of {}: {} packs to {}, {} to {} pack bytes, about {} to {} loose \
             objects, in {:.1}s",
            store.display(),
            step.before.packs,
            step.after.packs,
            step.before.pack_bytes,
            step.after.pack_bytes,
            step.before.loose_objects,
            step.after.loose_objects,
            step.duration.as_secs_f64(),
        ),
        Err(outcome) => log::warn!("object-store {mode} of {}: {outcome}", store.display()),
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PrunePolicy {
    #[default]
    Default,
    Confirmed,
    OptedOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum PruneGate {
    Open,
    AwaitingConfirmation,
    OptedOut,
}

pub(crate) const AWAITING_CONFIRMATION: &str = "skipped:awaiting-first-prune-confirmation";

#[doc(hidden)]
pub fn prune_gate(policy: PrunePolicy, ever_pruned: bool, census: &RefStoreCensus) -> PruneGate {
    match policy {
        PrunePolicy::OptedOut => PruneGate::OptedOut,
        PrunePolicy::Confirmed => PruneGate::Open,
        PrunePolicy::Default if ever_pruned || !RefStoreSize::of(census).over_threshold() => {
            PruneGate::Open
        }
        PrunePolicy::Default => PruneGate::AwaitingConfirmation,
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RefStoreSize {
    pub keep_refs: u64,
    pub packed_bytes: u64,
}

impl RefStoreSize {
    fn of(census: &RefStoreCensus) -> Self {
        Self {
            keep_refs: keep_refs(census),
            packed_bytes: census.packed_bytes,
        }
    }

    // WHY: a collection recreates a keep ref for every head of jj's append-only commit index and
    // spares recent ones, so the size it leaves is a floor no prune can go below.
    pub fn growth_since(self, collected: Option<Self>) -> Self {
        let floor = collected.unwrap_or_default();
        Self {
            keep_refs: self.keep_refs.saturating_sub(floor.keep_refs),
            packed_bytes: self.packed_bytes.saturating_sub(floor.packed_bytes),
        }
    }

    pub fn over_keep_refs(self) -> bool {
        self.keep_refs > KEEP_REF_THRESHOLD
    }

    pub fn over_packed_bytes(self) -> bool {
        self.packed_bytes > PACKED_BYTES_THRESHOLD
    }

    fn over_threshold(self) -> bool {
        self.over_keep_refs() || self.over_packed_bytes()
    }
}

async fn record_awaiting_confirmation(db: &LocalDb, project: &ProjectStore) {
    let now = unix_now();
    let recent = db
        .query_opt(
            "SELECT 1 FROM ref_store_samples
             WHERE store_path = ?1 AND kind = 'prune' AND outcome = ?2 AND started_at > ?3
             LIMIT 1",
            params![
                store_key(&project.store),
                AWAITING_CONFIRMATION,
                now - PRUNE_INTERVAL.as_secs() as i64
            ],
            |row| row.i64(0),
        )
        .await;
    if matches!(recent, Ok(None)) {
        record_prune(
            db,
            project,
            now,
            AWAITING_CONFIRMATION,
            &PruneReport::default(),
        )
        .await;
    }
}

async fn project_stores(orch: &Orchestrator) -> Vec<ProjectStore> {
    let mut stores: Vec<ProjectStore> = Vec::new();
    for db in orch.db.all_dbs().await {
        let Ok(rows) = db
            .query_all(
                "SELECT id, repo_path, COALESCE(default_branch, '') FROM projects
                 WHERE repo_path != ''",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
        else {
            continue;
        };
        for (project_id, repo_path, base) in rows {
            let store =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
            if !store.join(".jj").is_dir() {
                continue;
            }
            let index = match stores.iter().position(|known| known.store == store) {
                Some(index) => index,
                None => {
                    stores.push(ProjectStore {
                        project_id,
                        store,
                        base_branches: Vec::new(),
                    });
                    stores.len() - 1
                }
            };
            let bases = &mut stores[index].base_branches;
            if !base.is_empty() && !bases.contains(&base) {
                bases.push(base);
            }
        }
    }
    stores
}

async fn census_store(
    store: &Path,
) -> Result<Option<(PathBuf, RefStoreCensus, ObjectStoreCensus)>, String> {
    let store = store.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let Some(git_dir) = cairn_core_base::jj::store_git_dir(&store) else {
            return Ok(None);
        };
        let census = cairn_core_base::jj::census_ref_store(&git_dir)?;
        let objects = cairn_core_base::jj::census_object_store(&git_dir)?;
        Ok(Some((git_dir, census, objects)))
    })
    .await
    .map_err(|error| format!("census task failed: {error}"))?
}

#[doc(hidden)]
pub fn store_key(store: &Path) -> String {
    store.to_string_lossy().into_owned()
}

fn namespaces_json(census: &RefStoreCensus) -> String {
    let map: serde_json::Map<String, serde_json::Value> = census
        .namespaces
        .iter()
        .map(|(namespace, refs)| {
            (
                namespace.clone(),
                json!({ "packed": refs.packed, "loose": refs.loose }),
            )
        })
        .collect();
    serde_json::Value::Object(map).to_string()
}

fn keep_refs(census: &RefStoreCensus) -> u64 {
    census
        .namespaces
        .get("jj/keep")
        .map(|refs| refs.packed + refs.loose)
        .unwrap_or(0)
}

fn objects_json(census: &ObjectStoreCensus) -> serde_json::Value {
    json!({
        "packs": census.packs,
        "kept_packs": census.kept_packs,
        "cruft_packs": census.cruft_packs,
        "pack_bytes": census.pack_bytes,
        "loose_objects": census.loose_objects,
        "multi_pack_index": census.multi_pack_index,
    })
}

fn objects_from_json(value: &serde_json::Value) -> Option<ObjectStoreCensus> {
    let count = |key: &str| value.get(key).and_then(serde_json::Value::as_u64);
    Some(ObjectStoreCensus {
        packs: count("packs")?,
        kept_packs: count("kept_packs").unwrap_or(0),
        cruft_packs: count("cruft_packs").unwrap_or(0),
        pack_bytes: count("pack_bytes").unwrap_or(0),
        loose_objects: count("loose_objects").unwrap_or(0),
        multi_pack_index: value
            .get("multi_pack_index")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
    })
}

async fn record_measurement(
    db: &LocalDb,
    project: &ProjectStore,
    census: &RefStoreCensus,
    objects: &ObjectStoreCensus,
    started: i64,
) {
    let finished = unix_now();
    let result = db
        .execute(
            "INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome,
                packed_bytes, packed_entries, loose_refs, ref_locks, namespaces_json, duration_ms,
                packs, kept_packs, pack_bytes, loose_objects, multi_pack_index)
             VALUES (?1, ?2, ?3, 'measure', ?4, ?5, 'ok', ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                     ?14, ?15, ?16)",
            params![
                uuid::Uuid::new_v4().to_string(),
                project.project_id.as_str(),
                store_key(&project.store),
                started,
                finished,
                census.packed_bytes as i64,
                census.packed_entries as i64,
                census.loose_refs as i64,
                census.ref_locks as i64,
                namespaces_json(census),
                (finished - started) * 1000,
                objects.packs as i64,
                objects.kept_packs as i64,
                objects.pack_bytes as i64,
                objects.loose_objects as i64,
                i64::from(objects.multi_pack_index)
            ],
        )
        .await;
    if let Err(error) = result {
        log::warn!("failed to record a ref-store measurement: {error}");
    }
    let cutoff = finished - RETENTION.as_secs() as i64;
    if let Err(error) = db
        .execute(
            "DELETE FROM ref_store_samples WHERE kind = 'measure' AND started_at < ?1",
            params![cutoff],
        )
        .await
    {
        log::warn!("failed to trim old ref-store measurements: {error}");
    }
}

pub(crate) async fn prune_policy(db: &LocalDb, store: &Path) -> PrunePolicy {
    let policy = db
        .query_opt(
            "SELECT prune_policy FROM ref_store_maintenance WHERE store_path = ?1",
            params![store_key(store)],
            |row| row.text(0),
        )
        .await
        .ok()
        .flatten();
    match policy.as_deref() {
        Some("confirmed") => PrunePolicy::Confirmed,
        Some("opted_out") => PrunePolicy::OptedOut,
        _ => PrunePolicy::Default,
    }
}

pub async fn set_prune_confirmed(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    confirmed: bool,
) -> Result<(), String> {
    let policy = if confirmed { "confirmed" } else { "opted_out" };
    db.execute(
        "INSERT INTO ref_store_maintenance (store_path, project_id, prune_policy, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (store_path) DO UPDATE SET
           project_id = excluded.project_id,
           prune_policy = excluded.prune_policy,
           updated_at = excluded.updated_at",
        params![store_key(store), project_id, policy, unix_now()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record the ref-store prune setting: {error}"))
}

async fn last_successful_prune(db: &LocalDb, store: &Path) -> Option<i64> {
    db.query_opt(
        "SELECT MAX(started_at) FROM ref_store_samples
         WHERE store_path = ?1 AND kind = 'prune'
           AND (outcome = 'ok' OR outcome LIKE 'partial:%')",
        params![store_key(store)],
        |row| row.opt_i64(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
}

async fn last_collection(db: &LocalDb, store: &Path) -> Option<RefStoreSize> {
    db.query_opt(
        format!(
            "SELECT {SAMPLE_COLUMNS} FROM ref_store_samples
             WHERE store_path = ?1 AND kind = 'prune' AND removed_keep_refs IS NOT NULL
               AND packed_bytes IS NOT NULL AND namespaces_json IS NOT NULL
               AND (outcome = 'ok' OR outcome LIKE 'partial:%')
             ORDER BY started_at DESC, rowid DESC LIMIT 1"
        ),
        params![store_key(store)],
        |row| sample_from_row(row).map(|sample| sample.size()),
    )
    .await
    .ok()
    .flatten()
}

async fn last_truncation(db: &LocalDb, store: &Path) -> Option<i64> {
    db.query_opt(
        "SELECT MAX(started_at) FROM ref_store_samples
         WHERE store_path = ?1 AND kind = 'prune' AND ops_reparented IS NOT NULL
           AND (outcome = 'ok' OR outcome LIKE 'partial:%')",
        params![store_key(store)],
        |row| row.opt_i64(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
}

#[doc(hidden)]
pub async fn last_successful_reclaim(db: &LocalDb, store: &Path) -> Option<i64> {
    db.query_opt(
        "SELECT MAX(started_at) FROM ref_store_samples
         WHERE store_path = ?1 AND kind = 'prune' AND reclaimed_bytes IS NOT NULL
           AND (outcome = 'ok' OR outcome LIKE 'partial:%')",
        params![store_key(store)],
        |row| row.opt_i64(0),
    )
    .await
    .ok()
    .flatten()
    .flatten()
}

#[doc(hidden)]
pub fn prune_is_due(
    census: &RefStoreCensus,
    collected: Option<RefStoreSize>,
    last_ok_prune: Option<i64>,
    now: i64,
) -> bool {
    RefStoreSize::of(census)
        .growth_since(collected)
        .over_threshold()
        || last_ok_prune.is_none_or(|last| now - last >= PRUNE_INTERVAL.as_secs() as i64)
}

#[derive(Debug, Default)]
struct PruneReport {
    before: Option<RefStoreCensus>,
    after: Option<RefStoreCensus>,
    store_bytes_before: Option<u64>,
    store_bytes_after: Option<u64>,
    cairn: CairnRefSweep,
    bookmarks: Option<Result<BookmarkRetirements, String>>,
    tracking_refs: Option<Result<cairn_core_base::jj::RetiredTrackingRefs, String>>,
    view: Option<cairn_core_base::jj::StoreViewSweep>,
    truncation_cutoff: Option<i64>,
    truncation: Option<OperationLogTruncation>,
    truncation_refusal: Option<String>,
    gc: Option<StoreGarbageCollection>,
    collection_deferred: Option<String>,
    reclaim: Option<ObjectStoreCompaction>,
    reclaim_skipped: Option<String>,
    reclaim_failed: Option<String>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CairnRefSweep {
    pub(crate) checks: u64,
    pub(crate) stranded: u64,
    pub(crate) rescued: u64,
    pub(crate) stranded_unattributed: u64,
    pub(crate) locked: u64,
}

impl CairnRefSweep {
    fn removed(&self) -> u64 {
        self.checks + self.stranded + self.rescued
    }
}

pub(crate) async fn prune(orch: &Orchestrator, project: &ProjectStore, settle: Duration) {
    let started = unix_now();
    let mut report = PruneReport::default();
    let outcome = match run_prune(orch, project, &mut report, settle).await {
        Ok(()) => match (
            &report.truncation_refusal,
            &report.collection_deferred,
            &report.reclaim_failed,
        ) {
            (Some(refusal), _, _) => format!("partial:{refusal}"),
            (None, Some(deferral), _) => format!("partial:{deferral}"),
            (None, None, Some(error)) => format!("partial:reclaim-failed:{error}"),
            (None, None, None) => "ok".to_string(),
        },
        Err(outcome) => outcome,
    };
    if outcome != "ok" {
        log::warn!("ref-store prune of {}: {outcome}", project.store.display());
    }
    record_prune(&orch.db.local, project, started, &outcome, &report).await;
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn prune_for_test(orch: &Orchestrator, project: &ProjectStore, settle: Duration) {
    prune(orch, project, settle).await
}

async fn run_prune(
    orch: &Orchestrator,
    project: &ProjectStore,
    report: &mut PruneReport,
    settle: Duration,
) -> Result<(), String> {
    let store = project.store.clone();
    let git_dir = cairn_core_base::jj::store_git_dir(&store)
        .ok_or_else(|| "failed:the store has no git repository behind it".to_string())?;
    if reconcile_in_flight(orch, &store).await {
        return Err("skipped:reconcile-in-flight".into());
    }
    if operator_git_busy(&git_dir) {
        return Err("skipped:operator-git-busy".into());
    }

    let (census, bytes) = blocking({
        let (git_dir, store) = (git_dir.clone(), store.clone());
        move || {
            Ok((
                cairn_core_base::jj::census_ref_store(&git_dir)?,
                directory_bytes(&store.join(".jj")),
            ))
        }
    })
    .await
    .map_err(failed)?;
    report.before = Some(census);
    report.store_bytes_before = Some(bytes);

    report.cairn = sweep_cairn_refs(orch, &store, &git_dir)
        .await
        .map_err(failed)?;

    // WHY: ahead of the view sweep, so the commits a retired bookmark alone kept visible are
    // hidden by this same prune.
    let bookmarks = retire_finished_bookmarks(orch, project).await;
    if let Err(error) = &bookmarks {
        log::warn!(
            "ref-store prune of {}: retiring finished branches' bookmarks: {error}",
            store.display()
        );
    }
    report.bookmarks = Some(bookmarks);

    match sweep_view(orch, project).await {
        Ok((tracking, sweep)) => {
            match &tracking {
                Ok(retired) if !retired.refs.is_empty() => log::info!(
                    "store view sweep of {}: retired the origin tracking refs of {} finished \
                     branch(es) ({}); undo point: operation {}, then re-create each ref at \
                     the object named",
                    store.display(),
                    retired.refs.len(),
                    retired
                        .refs
                        .iter()
                        .map(|target| format!("{} {}", target.name, target.oid))
                        .collect::<Vec<_>>()
                        .join(", "),
                    retired.operation_before
                ),
                Ok(_) => {}
                Err(error) => log::warn!(
                    "store view sweep of {}: retiring finished branches' tracking refs: {error}",
                    store.display()
                ),
            }
            report.tracking_refs = Some(tracking);
            report.view = Some(sweep.clone());
            if sweep.commits_hidden > 0 || !sweep.bookmarks_resolved.is_empty() {
                log::info!(
                    "store view sweep of {}: hid {} head(s) and {} commit(s), settled {} \
                     replayed-twin bookmark(s) ({}); undo point: operation {}",
                    store.display(),
                    sweep.heads_hidden,
                    sweep.commits_hidden,
                    sweep.bookmarks_resolved.len(),
                    sweep
                        .bookmarks_resolved
                        .iter()
                        .map(|settled| format!("{} -> {}", settled.bookmark, settled.kept))
                        .collect::<Vec<_>>()
                        .join(", "),
                    sweep.operation_before
                );
            }
        }
        Err(outcome) => log::warn!("store view sweep of {}: {outcome}", store.display()),
    }

    let cutoff = SystemTime::now() - OP_LOG_WINDOW;
    report.truncation_cutoff = Some(unix_of(cutoff));
    match truncate_operation_log(orch, &store, cutoff).await? {
        Ok(truncation) => report.truncation = Some(truncation),
        Err(error) if error.contains("refused") => report.truncation_refusal = Some(error),
        Err(error) => return Err(failed(error)),
    }

    // WHY: outside the store lock: a writer's operation the collection's heads do not name yet
    // was written after it started, and `OP_STORE_GC_GRACE` spares it.
    let gc = blocking({
        let store = store.clone();
        move || {
            let now = SystemTime::now();
            cairn_core_base::jj::collect_store_garbage(
                &store,
                now - OP_STORE_GC_GRACE,
                now - SEGMENT_GRACE,
                now - KEEP_REF_GRACE,
            )
        }
    })
    .await;
    match gc {
        Ok(gc) => report.gc = Some(gc),
        Err(error) if error.starts_with(cairn_core_base::jj::RECLAMATION_DEFERRED) => {
            report.collection_deferred = Some(error);
        }
        Err(error) => return Err(failed(error)),
    }
    log::info!("{}", prune_summary(&store, report));

    // WHY: only after a collection recreated the keep refs, so every hidden commit inside the
    // window is reachable when the repack walks; outside every Cairn lock, because it rewrites
    // the base pack and takes as long as a full gc.
    if report.gc.is_some()
        && reclaim_is_due(
            last_successful_reclaim(&orch.db.local, &store).await,
            unix_now(),
        )
    {
        match object_store_busy(&git_dir, SystemTime::now()) {
            Some(lock) => {
                let reason = format!("operator-git-busy:{lock}");
                log_object_step(&store, "reclaim", &Err(format!("skipped:{reason}")));
                report.reclaim_skipped = Some(reason);
            }
            None => {
                let reclaim = blocking({
                    let git_dir = git_dir.clone();
                    move || {
                        cairn_core_base::jj::reclaim_unreachable_objects(
                            &git_dir,
                            SystemTime::now() - RETENTION,
                            settle,
                        )
                    }
                })
                .await;
                match reclaim {
                    Ok(step) => {
                        log_object_step(&store, "reclaim", &Ok(step));
                        report.reclaim = Some(step);
                    }
                    Err(error)
                        if error.starts_with(cairn_core_base::jj::RECLAMATION_DEFERRED)
                            || error.starts_with(cairn_core_base::jj::RECLAIM_SKIPPED) =>
                    {
                        log_object_step(&store, "reclaim", &Err(format!("skipped:{error}")));
                        report.reclaim_skipped = Some(error);
                    }
                    Err(error) => {
                        log_object_step(&store, "reclaim", &Err(failed(error.clone())));
                        report.reclaim_failed = Some(error);
                    }
                }
            }
        }
    }

    let (census, bytes) = blocking(move || {
        Ok((
            cairn_core_base::jj::census_ref_store(&git_dir)?,
            directory_bytes(&store.join(".jj")),
        ))
    })
    .await
    .map_err(failed)?;
    report.after = Some(census);
    report.store_bytes_after = Some(bytes);
    Ok(())
}

async fn truncate_operation_log(
    orch: &Orchestrator,
    store: &Path,
    cutoff: SystemTime,
) -> Result<Result<OperationLogTruncation, String>, String> {
    let prepared = blocking({
        let store = store.to_owned();
        move || {
            cairn_core_base::jj::prepare_operation_log_truncation(
                &store,
                cutoff,
                Instant::now() + TRUNCATION_BUDGET,
            )
        }
    })
    .await;
    let mut prepared = match prepared {
        Ok(Some(prepared)) => prepared,
        Ok(None) => return Ok(Ok(OperationLogTruncation::default())),
        Err(error) => return Ok(Err(error)),
    };
    let mut attempt = 1;
    loop {
        let Ok(guard) = orch
            .acquire_jj_store_lock_with_timeout(
                store,
                crate::orchestrator::StoreLockClass::Background,
                "ref-store maintenance: truncate the operation log",
                Some(STORE_LOCK_WAIT),
            )
            .await
        else {
            return Err("skipped:store-busy".into());
        };
        // WHY: every reconcile takes this lock, so the answer cannot change until the head swap
        // is done.
        if reconcile_in_flight(orch, store).await {
            return Err("skipped:reconcile-in-flight".into());
        }
        let deadline = Instant::now() + LOCKED_BUDGET;
        let result = cairn_core_base::jj::in_place_blocking(|| {
            truncate_under_lock(&guard, &mut prepared, deadline)
        });
        drop(guard);
        match result {
            Err(error)
                if error.starts_with(cairn_core_base::jj::TRUNCATION_BUSY)
                    && attempt < FINISH_ATTEMPTS =>
            {
                attempt += 1;
                let catch_up = move || {
                    let mut prepared = prepared;
                    prepared.catch_up().map(|()| prepared)
                };
                prepared = match blocking(catch_up).await {
                    Ok(prepared) => prepared,
                    Err(error) => return Ok(Err(error)),
                };
            }
            result => return Ok(result),
        }
    }
}

pub(crate) fn truncate_under_lock(
    guard: &crate::orchestrator::JjStoreGuard,
    prepared: &mut cairn_core_base::jj::PreparedTruncation,
    deadline: Instant,
) -> Result<OperationLogTruncation, String> {
    // WHY: the swap gives every retained operation a new id, so without the store lock it
    // could cross a landing that snapshotted one for rollback.
    if !guard.covers(prepared.store()) {
        return Err(format!(
            "operation-log truncation refused: it needs the lock of {}, which this caller does \
             not hold; nothing was changed",
            prepared.store().display()
        ));
    }
    prepared.finish(deadline, guard)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn truncate_under_lock_for_test(
    guard: &crate::orchestrator::JjStoreGuard,
    prepared: &mut cairn_core_base::jj::PreparedTruncation,
    deadline: Instant,
) -> Result<OperationLogTruncation, String> {
    truncate_under_lock(guard, prepared, deadline)
}

impl cairn_core_base::jj::TruncationPhases for crate::orchestrator::JjStoreGuard {
    fn phase<T>(&self, name: &'static str, work: impl FnOnce() -> T) -> T {
        self.blocking_phase(name, work)
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn prune_summary(store: &Path, report: &PruneReport) -> String {
    let mut parts = Vec::new();
    match &report.bookmarks {
        Some(Ok(bookmarks)) if bookmarks.candidates > 0 => parts.push(format!(
            "retired {} of {} finished branch bookmark(s) in {} lock hold(s) (longest {:.1}s, \
             {:.1}s in all), kept {}, {} left for the next prune",
            bookmarks.retired.len(),
            bookmarks.candidates,
            bookmarks.holds,
            bookmarks.longest_hold.as_secs_f64(),
            bookmarks.duration.as_secs_f64(),
            if bookmarks.kept.is_empty() {
                "none".to_string()
            } else {
                bookmarks
                    .kept
                    .iter()
                    .map(|(reason, count)| format!("{count} {reason}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            },
            bookmarks.remaining
        )),
        _ => {}
    }
    let cutoff = report
        .truncation_cutoff
        .and_then(|cutoff| chrono::DateTime::<chrono::Utc>::from_timestamp(cutoff, 0))
        .map(|cutoff| cutoff.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| "-".to_string());
    match (&report.truncation, &report.truncation_refusal) {
        (Some(truncation), _) => parts.push(format!(
            "truncated the operation log at {cutoff}: rewrote {} off the lock in {:.1}s (caught \
             up {} in {} round(s)), carried the index in {:.1}s; held the store lock {:.1}s \
             (caught up {})",
            truncation
                .reparented
                .saturating_sub(truncation.caught_up_locked),
            truncation.prepare.as_secs_f64(),
            truncation.caught_up,
            truncation.catch_up_rounds,
            truncation.index_carry.as_secs_f64(),
            truncation.locked.as_secs_f64(),
            truncation.caught_up_locked
        )),
        (None, Some(refusal)) => parts.push(format!("did not truncate: {refusal}")),
        (None, None) => {}
    }
    if let Some(deferral) = &report.collection_deferred {
        parts.push(format!("did not collect: {deferral}"));
    }
    if let Some(gc) = &report.gc {
        parts.push(format!(
            "abandoned {} operation(s), deleted {} view(s) freeing {}, {} metadata file(s) freeing \
             {} and {} index link(s) (op-store gc {:.1}s, keep refs {:.1}s, metadata \
             and index {:.1}s, without the lock)",
            gc.operations_before.saturating_sub(gc.operations_after),
            gc.views_before.saturating_sub(gc.views_after),
            mib(gc
                .op_store_bytes_before
                .saturating_sub(gc.op_store_bytes_after)),
            gc.metadata_before
                .files
                .saturating_sub(gc.metadata_after.files),
            mib(gc
                .metadata_before
                .bytes
                .saturating_sub(gc.metadata_after.bytes)),
            gc.index_links_removed,
            gc.op_store_gc.as_secs_f64(),
            gc.ref_phase.as_secs_f64(),
            gc.segment_phase.as_secs_f64()
        ));
    }
    format!(
        "ref-store prune of {}: {}",
        store.display(),
        parts.join("; ")
    )
}

#[derive(Debug, Default, Clone)]
#[doc(hidden)]
pub struct BookmarkRetirements {
    pub candidates: u64,
    pub retired: Vec<String>,
    pub(crate) partial: u64,
    pub kept: BTreeMap<String, u64>,
    pub remaining: u64,
    pub holds: u64,
    pub(crate) longest_hold: Duration,
    pub(crate) duration: Duration,
}

impl BookmarkRetirements {
    fn keep(&mut self, reason: &str) {
        *self.kept.entry(reason.to_string()).or_default() += 1;
    }
}

async fn retire_finished_bookmarks(
    orch: &Orchestrator,
    project: &ProjectStore,
) -> Result<BookmarkRetirements, String> {
    let started = Instant::now();
    let store = project.store.clone();
    let cutoff = unix_now() - FINISHED_BRANCH_GRACE.as_secs() as i64;
    let finished = finished_branches(orch, project, cutoff).await?;
    let local = blocking({
        let store = store.clone();
        move || {
            let _lease = cairn_core_base::jj::StoreObjectLease::for_store(&store)?;
            cairn_core_base::jj::local_bookmark_names(&store)
        }
    })
    .await?;
    let mut report = BookmarkRetirements::default();
    let mut queue: VecDeque<(String, Option<BranchOwner>)> = finished
        .into_iter()
        .filter(|branch| local.contains(&branch.name))
        .map(|branch| (branch.name, branch.owner))
        .collect();
    report.candidates = queue.len() as u64;

    while !queue.is_empty() && started.elapsed() < BOOKMARK_BUDGET {
        // WHY: reservations are taken before the store lock, never under it.
        let mut slice = Vec::new();
        while slice.len() < BOOKMARK_SLICE {
            let Some((name, owner)) = queue.pop_front() else {
                break;
            };
            let Some(owner) = owner else {
                report.keep("no-resolved-issue");
                continue;
            };
            match orch
                .reserve_branches(
                    &store,
                    &[name.as_str()],
                    "retire a finished branch's bookmark",
                    BOOKMARK_RESERVE_WAIT,
                )
                .await
            {
                Ok(reservation) => slice.push((name, owner, reservation)),
                Err(_) => report.keep("reserved"),
            }
        }
        if slice.is_empty() {
            continue;
        }
        let Ok(guard) = orch
            .acquire_jj_store_lock_with_timeout(
                &store,
                crate::orchestrator::StoreLockClass::Background,
                "ref-store maintenance: retire finished branches' bookmarks",
                Some(STORE_LOCK_WAIT),
            )
            .await
        else {
            requeue(&mut queue, slice);
            break;
        };
        if reconcile_in_flight(orch, &store).await {
            requeue(&mut queue, slice);
            break;
        }
        let held = Instant::now();
        let mut unreached = Vec::new();
        let mut attempted = 0;
        for (name, owner, reservation) in slice {
            // WHY: one retirement per hold while anyone waits, so a writer queued behind upkeep
            // waits for one jj transaction, as it would behind any other writer.
            let yielding = attempted > 0 && orch.jj_store_lock_contended(&store);
            if yielding || held.elapsed() >= BOOKMARK_HOLD {
                unreached.push((name, owner, reservation));
                continue;
            }
            attempted += 1;
            let merge_target = if owner.merged {
                match crate::execution::teardown::resolve_merge_target_for_source(
                    &owner.db,
                    &owner.issue_id,
                    &name,
                    &owner.job_ids,
                )
                .await
                {
                    Some(target) => Some(target),
                    None => {
                        report.keep("merge-target-unresolved");
                        continue;
                    }
                }
            } else {
                None
            };
            let outcome = crate::execution::teardown::retire_local_copies(
                orch,
                &owner.db,
                &guard,
                &reservation,
                &owner.project_id,
                &name,
                &owner.issue_id,
                merge_target.as_deref(),
            )
            .await;
            match outcome {
                Ok(crate::execution::teardown::LocalRetirement::Retired { .. }) => {
                    report.retired.push(name)
                }
                Ok(crate::execution::teardown::LocalRetirement::Partial(why)) => {
                    log::warn!("ref-store prune of {}: {why}", store.display());
                    report.partial += 1;
                }
                Ok(crate::execution::teardown::LocalRetirement::Kept(_)) => {
                    report.keep("not-proven")
                }
                Err(kept) => report.keep(kept.reason),
            }
        }
        drop(guard);
        let hold = held.elapsed();
        report.holds += 1;
        report.longest_hold = report.longest_hold.max(hold);
        requeue(&mut queue, unreached);
    }
    report.remaining = queue.len() as u64;
    report.duration = started.elapsed();
    Ok(report)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn retire_finished_bookmarks_for_test(
    orch: &Orchestrator,
    project: &ProjectStore,
) -> Result<BookmarkRetirements, String> {
    retire_finished_bookmarks(orch, project).await
}

fn requeue(
    queue: &mut VecDeque<(String, Option<BranchOwner>)>,
    slice: Vec<(String, BranchOwner, crate::orchestrator::BranchReservation)>,
) {
    for (name, owner, _reservation) in slice.into_iter().rev() {
        queue.push_front((name, Some(owner)));
    }
}

async fn sweep_view(
    orch: &Orchestrator,
    project: &ProjectStore,
) -> Result<
    (
        Result<cairn_core_base::jj::RetiredTrackingRefs, String>,
        cairn_core_base::jj::StoreViewSweep,
    ),
    String,
> {
    // WHY: every reconcile and replay takes the store lock, so no rewrite lands between
    // naming a commit and anchoring it.
    let Ok(guard) = orch
        .acquire_jj_store_lock_with_timeout(
            &project.store,
            crate::orchestrator::StoreLockClass::Background,
            "ref-store maintenance: sweep the store view",
            Some(STORE_LOCK_WAIT),
        )
        .await
    else {
        return Err("skipped:store-busy".into());
    };
    if reconcile_in_flight(orch, &project.store).await {
        return Err("skipped:reconcile-in-flight".into());
    }
    let cutoff = unix_now() - FINISHED_BRANCH_GRACE.as_secs() as i64;
    let finished = finished_branches(orch, project, cutoff)
        .await
        .map(|finished| {
            finished
                .into_iter()
                .map(|branch| branch.name)
                .collect::<Vec<_>>()
        });
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = project.store.clone();
    let bases = project.base_branches.clone();
    let swept = blocking(move || {
        let tracking = finished.and_then(|finished| {
            cairn_core_base::jj::retire_remote_tracking_refs(
                &jj,
                &store,
                TRACKING_REMOTE,
                &finished,
            )
        });
        let sweep = cairn_core_base::jj::sweep_store_view(&jj, &store, &bases, VIEW_SWEEP_GRACE)?;
        Ok((tracking, sweep))
    })
    .await
    .map_err(failed);
    match cairn_core_base::routing::owning_db_for_project(&orch.db, &project.project_id).await {
        Ok(db) => {
            crate::projects::crud::announce_recorded_settings(
                orch,
                &db,
                &project.project_id,
                &guard,
            )
            .await
        }
        Err(error) => log::debug!(
            "recorded Settings of project {} were not compared: {error}",
            project.project_id
        ),
    }
    swept
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct BranchLifecycle {
    pub(crate) finished_at: Option<i64>,
    pub(crate) held: bool,
}

impl BranchLifecycle {
    #[doc(hidden)]
    pub fn job(&mut self, status: &str, issue: Option<(&str, i64)>) {
        if !matches!(status, "complete" | "failed" | "cancelled") {
            self.held = true;
        }
        self.issue(issue);
    }

    #[doc(hidden)]
    pub fn pull_request(
        &mut self,
        status: &str,
        github_state: Option<&str>,
        published: bool,
        settled_at: i64,
        issue: Option<(&str, i64)>,
    ) {
        // WHY: Cairn's status and GitHub's observed state each lag the other in recorded
        // history, so either one saying merged or closed is terminal.
        let terminal = is_resolution(status)
            || github_state.is_some_and(|state| is_resolution(&state.to_ascii_lowercase()));
        if terminal {
            self.finish(settled_at);
        } else if published {
            self.held = true;
        }
        self.issue(issue);
    }

    fn issue(&mut self, issue: Option<(&str, i64)>) {
        match issue {
            Some((status, resolved_at)) if is_resolution(status) => self.finish(resolved_at),
            Some(_) => self.held = true,
            None => {}
        }
    }

    fn finish(&mut self, at: i64) {
        self.finished_at = Some(self.finished_at.map_or(at, |known| known.max(at)));
    }

    #[doc(hidden)]
    pub fn finished_by(&self, cutoff: i64) -> bool {
        !self.held && self.finished_at.is_some_and(|at| at <= cutoff)
    }
}

fn is_resolution(status: &str) -> bool {
    matches!(status, "merged" | "closed" | "done")
}

#[derive(Clone)]
struct FinishedBranch {
    name: String,
    owner: Option<BranchOwner>,
}

#[derive(Clone)]
struct BranchOwner {
    db: Arc<LocalDb>,
    project_id: String,
    issue_id: String,
    merged: bool,
    resolved_at: i64,
    job_ids: Vec<String>,
}

impl BranchOwner {
    fn offer(slot: &mut Option<BranchOwner>, candidate: BranchOwner) {
        match slot {
            Some(known) if known.issue_id == candidate.issue_id => {
                known.job_ids.extend(candidate.job_ids);
            }
            Some(known)
                if (known.merged, known.resolved_at)
                    >= (candidate.merged, candidate.resolved_at) => {}
            _ => *slot = Some(candidate),
        }
    }
}

async fn finished_branches(
    orch: &Orchestrator,
    project: &ProjectStore,
    cutoff: i64,
) -> Result<Vec<FinishedBranch>, String> {
    let mut serves_store = std::collections::HashMap::<String, bool>::new();
    let mut on_store = |repo_path: &str| {
        *serves_store
            .entry(repo_path.to_string())
            .or_insert_with(|| {
                cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path))
                    == project.store
            })
    };
    let mut branches =
        std::collections::BTreeMap::<String, (BranchLifecycle, Option<BranchOwner>)>::new();
    for db in orch.db.all_dbs().await {
        let owner = |project_id: String,
                     issue_id: Option<String>,
                     issue_status: Option<&str>,
                     resolved_at: Option<i64>,
                     job_id: Option<String>| {
            let issue_id = issue_id?;
            let merged = match issue_status? {
                "merged" => true,
                "closed" => false,
                _ => return None,
            };
            Some(BranchOwner {
                db: db.clone(),
                project_id,
                issue_id,
                merged,
                resolved_at: resolved_at.unwrap_or(0),
                job_ids: job_id.into_iter().collect(),
            })
        };
        let jobs = db
            .query_all(
                "SELECT p.repo_path, j.branch, j.status, i.status,
                        COALESCE(i.merged_at, i.closed_at, i.done_at, i.updated_at),
                        j.id, j.project_id, j.issue_id
                 FROM jobs j
                 JOIN projects p ON p.id = j.project_id
                 LEFT JOIN issues i ON i.id = j.issue_id
                 WHERE j.branch LIKE 'agent/%'",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.opt_text(3)?,
                        row.opt_i64(4)?,
                        row.text(5)?,
                        row.text(6)?,
                        row.opt_text(7)?,
                    ))
                },
            )
            .await
            .map_err(|error| format!("read the nodes on agent branches: {error}"))?;
        for (repo_path, branch, status, issue_status, resolved_at, job_id, project_id, issue_id) in
            jobs
        {
            if on_store(&repo_path) {
                let issue = issue_status
                    .as_deref()
                    .map(|s| (s, resolved_at.unwrap_or(0)));
                let entry = branches.entry(branch).or_default();
                entry.0.job(&status, issue);
                if let Some(candidate) = owner(
                    project_id,
                    issue_id,
                    issue_status.as_deref(),
                    resolved_at,
                    Some(job_id),
                ) {
                    BranchOwner::offer(&mut entry.1, candidate);
                }
            }
        }

        let pull_requests = db
            .query_all(
                "SELECT p.repo_path, m.source_branch, m.status, m.github_state,
                        m.github_pr_number IS NOT NULL,
                        COALESCE(m.merged_at, m.closed_at, m.updated_at),
                        i.status, COALESCE(i.merged_at, i.closed_at, i.done_at, i.updated_at),
                        m.project_id, m.issue_id
                 FROM merge_requests m
                 JOIN projects p ON p.id = m.project_id
                 LEFT JOIN issues i ON i.id = m.issue_id
                 WHERE m.source_branch LIKE 'agent/%'",
                (),
                |row| {
                    Ok((
                        (
                            row.text(0)?,
                            row.text(1)?,
                            row.text(2)?,
                            row.opt_text(3)?,
                            row.i64(4)? != 0,
                            row.i64(5)?,
                        ),
                        (
                            row.opt_text(6)?,
                            row.opt_i64(7)?,
                            row.text(8)?,
                            row.opt_text(9)?,
                        ),
                    ))
                },
            )
            .await
            .map_err(|error| format!("read the pull requests from agent branches: {error}"))?;
        for (
            (repo_path, branch, status, github_state, published, settled_at),
            (issue_status, resolved_at, project_id, issue_id),
        ) in pull_requests
        {
            if on_store(&repo_path) {
                let issue = issue_status
                    .as_deref()
                    .map(|s| (s, resolved_at.unwrap_or(0)));
                let entry = branches.entry(branch).or_default();
                entry.0.pull_request(
                    &status,
                    github_state.as_deref(),
                    published,
                    settled_at,
                    issue,
                );
                if let Some(candidate) = owner(
                    project_id,
                    issue_id,
                    issue_status.as_deref(),
                    resolved_at,
                    None,
                ) {
                    BranchOwner::offer(&mut entry.1, candidate);
                }
            }
        }
    }
    Ok(branches
        .into_iter()
        .filter(|(branch, (lifecycle, _))| {
            lifecycle.finished_by(cutoff) && !project.base_branches.contains(branch)
        })
        .map(|(name, (_, owner))| FinishedBranch { name, owner })
        .collect())
}

fn failed(error: String) -> String {
    format!("failed:{error}")
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| format!("maintenance task failed: {error}"))?
}

async fn reconcile_in_flight(orch: &Orchestrator, store: &Path) -> bool {
    let key = store_key(store);
    for db in orch.db.all_dbs().await {
        let pending = db
            .query_opt(
                "SELECT 1 FROM jj_reconcile_intents
                 WHERE store_path = ?1 AND status IN ('pending', 'running') LIMIT 1",
                params![key.as_str()],
                |row| row.i64(0),
            )
            .await;
        if !matches!(pending, Ok(None)) {
            return true;
        }
    }
    false
}

fn operator_git_busy(git_dir: &Path) -> bool {
    git_dir.join("index.lock").exists() || git_dir.join("packed-refs.lock").exists()
}

fn directory_bytes(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| match entry.file_type() {
            Ok(kind) if kind.is_dir() => directory_bytes(&entry.path()),
            Ok(kind) if kind.is_file() => entry.metadata().map(|meta| meta.len()).unwrap_or(0),
            _ => 0,
        })
        .sum()
}

async fn sweep_cairn_refs(
    orch: &Orchestrator,
    store: &Path,
    git_dir: &Path,
) -> Result<CairnRefSweep, String> {
    let (checks, stranded, rescued) = blocking({
        let git_dir = git_dir.to_path_buf();
        move || {
            Ok((
                cairn_core_base::jj::list_refs(&git_dir, CHECK_PREFIX)?,
                cairn_core_base::jj::list_refs(&git_dir, STRANDED_PREFIX)?,
                cairn_core_base::jj::list_refs(&git_dir, RESCUED_PREFIX)?,
            ))
        }
    })
    .await?;
    let now = SystemTime::now();
    let mut sweep = CairnRefSweep::default();

    let expired_checks = unheld_check_refs(git_dir, checks, now);

    let mut expired_stranded = Vec::new();
    for target in stranded {
        match stranded_ref_resolution(orch, &target.name).await {
            StrandedOwner::Unattributed => sweep.stranded_unattributed += 1,
            StrandedOwner::Open => {}
            StrandedOwner::ResolvedAt(resolved) => {
                if resolved < unix_of(now - RETENTION) {
                    expired_stranded.push(target);
                }
            }
        }
    }

    let rescued_cutoff_ms = unix_of(now - RETENTION) * 1000;
    let expired_rescued: Vec<RefTarget> = rescued
        .into_iter()
        .filter(|target| rescued_ref_millis(&target.name).is_some_and(|ms| ms < rescued_cutoff_ms))
        .collect();

    for (expired, count) in [
        (expired_checks, &mut sweep.checks),
        (expired_stranded, &mut sweep.stranded),
        (expired_rescued, &mut sweep.rescued),
    ] {
        if expired.is_empty() {
            continue;
        }
        let retired = blocking({
            let (store, git_dir) = (store.to_path_buf(), git_dir.to_path_buf());
            move || {
                cairn_core_base::jj::retire_refs(PackedRefs::JjStore(&store), &git_dir, &expired)
            }
        })
        .await?;
        *count = retired.removed;
        sweep.locked += retired.locked;
    }
    Ok(sweep)
}

fn unheld_check_refs(git_dir: &Path, checks: Vec<RefTarget>, now: SystemTime) -> Vec<RefTarget> {
    checks
        .into_iter()
        .filter(|target| {
            !crate::execution::checks::check_ref_is_held(&target.name)
                && ref_older_than(git_dir, &target.name, now - CHECK_REF_GRACE)
        })
        .collect()
}

async fn retire_unheld_check_refs(project: &ProjectStore) {
    let store = project.store.clone();
    let retired = blocking(move || {
        let Some(git_dir) = cairn_core_base::jj::store_git_dir(&store) else {
            return Ok(None);
        };
        if operator_git_busy(&git_dir) {
            return Ok(None);
        }
        let checks = cairn_core_base::jj::list_refs(&git_dir, CHECK_PREFIX)?;
        let expired = unheld_check_refs(&git_dir, checks, SystemTime::now());
        if expired.is_empty() {
            return Ok(None);
        }
        cairn_core_base::jj::retire_refs(PackedRefs::JjStore(&store), &git_dir, &expired).map(Some)
    })
    .await;
    match retired {
        Ok(Some(retired)) => log::info!(
            "ref store {}: retired {} check ref(s) no check batch holds; {} left in place \
             behind a leftover ref lock",
            project.store.display(),
            retired.removed,
            retired.locked
        ),
        Ok(None) => {}
        Err(error) => log::warn!(
            "ref store {}: retiring check refs no check batch holds failed: {error}",
            project.store.display()
        ),
    }
}

// WHY: a packed ref has no file of its own to date, and it was packed long after it was
// written, so it counts as old.
fn ref_older_than(git_dir: &Path, name: &str, cutoff: SystemTime) -> bool {
    git_dir
        .join(name)
        .metadata()
        .and_then(|meta| meta.modified())
        .map_or(true, |modified| modified < cutoff)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StrandedOwner {
    Unattributed,
    Open,
    ResolvedAt(i64),
}

// WHY: a flat `refs/cairn/stranded/<attempt>` ref predates job attribution and names no job.
pub(crate) fn stranded_ref_job(name: &str) -> Option<&str> {
    let rest = name.strip_prefix(STRANDED_PREFIX)?;
    let (job, attempt) = rest.split_once('/')?;
    (!job.is_empty() && !attempt.is_empty()).then_some(job)
}

async fn stranded_ref_resolution(orch: &Orchestrator, name: &str) -> StrandedOwner {
    let Some(job) = stranded_ref_job(name) else {
        return StrandedOwner::Unattributed;
    };
    for db in orch.db.all_dbs().await {
        let row = db
            .query_opt(
                "SELECT i.status, COALESCE(i.merged_at, i.closed_at, i.done_at)
                 FROM jobs j JOIN issues i ON i.id = j.issue_id
                 WHERE j.id = ?1",
                params![job],
                |row| Ok((row.text(0)?, row.opt_i64(1)?)),
            )
            .await;
        match row {
            Ok(Some((status, Some(resolved)))) if status == "merged" || status == "closed" => {
                return StrandedOwner::ResolvedAt(resolved)
            }
            Ok(Some(_)) => return StrandedOwner::Open,
            _ => {}
        }
    }
    StrandedOwner::Unattributed
}

#[doc(hidden)]
pub fn rescued_ref_millis(name: &str) -> Option<i64> {
    name.strip_prefix(RESCUED_PREFIX)?
        .rsplit('/')
        .next()?
        .parse()
        .ok()
}

async fn record_prune(
    db: &LocalDb,
    project: &ProjectStore,
    started: i64,
    outcome: &str,
    report: &PruneReport,
) {
    let finished = unix_now();
    let census = report.after.as_ref().or(report.before.as_ref());
    let detail = json!({
        "before": report.before.as_ref().map(|census| json!({
            "packed_bytes": census.packed_bytes,
            "packed_entries": census.packed_entries,
            "loose_refs": census.loose_refs,
            "keep_refs": keep_refs(census),
        })),
        "jj_store_bytes_before": report.store_bytes_before,
        "cairn_refs": {
            "checks": report.cairn.checks,
            "stranded": report.cairn.stranded,
            "rescued": report.cairn.rescued,
            "stranded_unattributed": report.cairn.stranded_unattributed,
            "locked": report.cairn.locked,
        },
        "bookmarks": match &report.bookmarks {
            Some(Ok(bookmarks)) => json!({
                "candidates": bookmarks.candidates,
                "retired": bookmarks.retired.len(),
                "partial": bookmarks.partial,
                "kept": bookmarks.kept,
                "remaining": bookmarks.remaining,
                "holds": bookmarks.holds,
                "longest_hold_ms": bookmarks.longest_hold.as_millis() as u64,
                "duration_ms": bookmarks.duration.as_millis() as u64,
                "branches": bookmarks.retired,
            }),
            Some(Err(error)) => json!({ "failed": error }),
            None => serde_json::Value::Null,
        },
        "origin_tracking_refs": match &report.tracking_refs {
            // WHY: deleting a ref deletes its reflog, so the refs and objects recorded here are the
            // only way to re-create them.
            Some(Ok(retired)) => json!({
                "retired": retired.refs.len(),
                "locked": retired.locked,
                "operation_before": retired.operation_before,
                "refs": retired.refs.iter()
                    .map(|target| json!({ "ref": target.name, "oid": target.oid }))
                    .collect::<Vec<_>>(),
            }),
            Some(Err(error)) => json!({ "failed": error }),
            None => serde_json::Value::Null,
        },
        "view_sweep": report.view.as_ref().map(|sweep| json!({
            "operation_before": sweep.operation_before,
            "heads_hidden": sweep.heads_hidden,
            "commits_hidden": sweep.commits_hidden,
            "bookmarks_settled": sweep.bookmarks_resolved.len(),
        })),
        "truncation": report.truncation.as_ref().map(|truncation| json!({
            "cutoff": report.truncation_cutoff,
            "reparented": truncation.reparented,
            "caught_up": truncation.caught_up,
            "catch_up_rounds": truncation.catch_up_rounds,
            "caught_up_locked": truncation.caught_up_locked,
            "prepare_ms": truncation.prepare.as_millis() as u64,
            "index_carry_ms": truncation.index_carry.as_millis() as u64,
            "locked_ms": truncation.locked.as_millis() as u64,
        })),
        "truncation_refusal": report.truncation_refusal,
        "collection_deferred": report.collection_deferred,
        "gc": report.gc.as_ref().map(|gc| json!({
            "index_heads": gc.index_heads,
            "keep_refs_before": gc.keep_refs_before,
            "keep_refs_created": gc.keep_refs_created,
            "keep_refs_locked": gc.keep_refs_locked,
            "operations_before": gc.operations_before,
            "operations_after": gc.operations_after,
            "views_before": gc.views_before,
            "views_after": gc.views_after,
            "op_store_bytes_before": gc.op_store_bytes_before,
            "op_store_bytes_after": gc.op_store_bytes_after,
            "op_store_gc_ms": gc.op_store_gc.as_millis() as u64,
            "ref_phase_ms": gc.ref_phase.as_millis() as u64,
            "metadata_files_before": gc.metadata_before.files,
            "metadata_files_after": gc.metadata_after.files,
            "metadata_bytes_before": gc.metadata_before.bytes,
            "metadata_bytes_after": gc.metadata_after.bytes,
            "index_files_before": gc.index_before.files,
            "index_files_after": gc.index_after.files,
            "index_bytes_before": gc.index_before.bytes,
            "index_bytes_after": gc.index_after.bytes,
            "index_links_removed": gc.index_links_removed,
            "segment_phase_ms": gc.segment_phase.as_millis() as u64,
        })),
        "objects": match (&report.reclaim, &report.reclaim_skipped, &report.reclaim_failed) {
            (Some(reclaim), _, _) => json!({
                "before": objects_json(&reclaim.before),
                "after": objects_json(&reclaim.after),
                "duration_ms": reclaim.duration.as_millis() as u64,
            }),
            (None, Some(reason), _) => json!({ "skipped": reason }),
            (None, None, Some(error)) => json!({ "failed": error }),
            (None, None, None) => serde_json::Value::Null,
        },
    });
    let objects = report.reclaim.as_ref().map(|reclaim| reclaim.after);
    let result = db
        .execute(
            "INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome,
                packed_bytes, packed_entries, loose_refs, ref_locks, namespaces_json,
                jj_store_bytes, removed_keep_refs, removed_cairn_refs, ops_abandoned,
                ops_reparented, detail_json, duration_ms, packs, kept_packs, pack_bytes,
                loose_objects, multi_pack_index, reclaimed_bytes)
             VALUES (?1, ?2, ?3, 'prune', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                     ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24)",
            params![
                uuid::Uuid::new_v4().to_string(),
                project.project_id.as_str(),
                store_key(&project.store),
                started,
                finished,
                outcome,
                census.map(|census| census.packed_bytes as i64),
                census.map(|census| census.packed_entries as i64),
                census.map(|census| census.loose_refs as i64),
                census.map(|census| census.ref_locks as i64),
                census.map(namespaces_json),
                report
                    .store_bytes_after
                    .or(report.store_bytes_before)
                    .map(|bytes| bytes as i64),
                report.gc.as_ref().map(|gc| gc.keep_refs_removed as i64),
                Some(report.cairn.removed() as i64),
                report
                    .gc
                    .as_ref()
                    .map(|gc| gc.operations_before.saturating_sub(gc.operations_after) as i64),
                report
                    .truncation
                    .as_ref()
                    .map(|truncation| truncation.reparented as i64),
                detail.to_string(),
                (finished - started) * 1000,
                objects.map(|objects| objects.packs as i64),
                objects.map(|objects| objects.kept_packs as i64),
                objects.map(|objects| objects.pack_bytes as i64),
                objects.map(|objects| objects.loose_objects as i64),
                objects.map(|objects| i64::from(objects.multi_pack_index)),
                report.reclaim.as_ref().map(|reclaim| reclaim
                    .before
                    .pack_bytes
                    .saturating_sub(reclaim.after.pack_bytes)
                    as i64)
            ],
        )
        .await;
    if let Err(error) = result {
        log::warn!("failed to record a ref-store prune: {error}");
    }
}

async fn record_compaction(
    db: &LocalDb,
    project: &ProjectStore,
    started: i64,
    result: &Result<ObjectStoreCompaction, String>,
    before: &ObjectStoreCensus,
) {
    let finished = unix_now();
    let (outcome, census, detail, duration_ms) = match result {
        Ok(step) => (
            "ok".to_string(),
            step.after,
            json!({
                "mode": "geometric",
                "before": objects_json(&step.before),
                "after": objects_json(&step.after),
            }),
            step.duration.as_millis() as i64,
        ),
        Err(outcome) => (
            outcome.clone(),
            *before,
            json!({ "mode": "geometric", "before": objects_json(before) }),
            (finished - started) * 1000,
        ),
    };
    let key = store_key(&project.store);
    let result = db
        .execute(
            "INSERT INTO ref_store_samples
               (id, project_id, store_path, kind, started_at, finished_at, outcome,
                detail_json, duration_ms, packs, kept_packs, pack_bytes, loose_objects,
                multi_pack_index)
             VALUES (?1, ?2, ?3, 'compact', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                uuid::Uuid::new_v4().to_string(),
                project.project_id.as_str(),
                key.as_str(),
                started,
                finished,
                outcome,
                detail.to_string(),
                duration_ms,
                census.packs as i64,
                census.kept_packs as i64,
                census.pack_bytes as i64,
                census.loose_objects as i64,
                i64::from(census.multi_pack_index)
            ],
        )
        .await;
    if let Err(error) = result {
        log::warn!("failed to record an object-store compaction: {error}");
    }
    if let Err(error) = db
        .execute(
            "DELETE FROM ref_store_samples
             WHERE kind = 'compact' AND store_path = ?1 AND started_at < ?2
               AND started_at < (SELECT MAX(started_at) FROM ref_store_samples
                                 WHERE kind = 'compact' AND store_path = ?1)",
            params![key.as_str(), finished - RETENTION.as_secs() as i64],
        )
        .await
    {
        log::warn!("failed to trim old object-store compactions: {error}");
    }
}

#[derive(Debug, Clone, Default)]
pub struct RefStoreOverview {
    pub policy: PrunePolicy,
    pub latest: Option<RefStoreSample>,
    pub day_ago: Option<RefStoreSample>,
    pub week_ago: Option<RefStoreSample>,
    pub last_prune: Option<PruneSample>,
    pub last_ok_prune_at: Option<i64>,
    pub last_collection: Option<RefStoreSize>,
    pub last_truncation_at: Option<i64>,
    pub objects: Option<ObjectStoreCensus>,
    pub last_compaction: Option<ObjectStepSample>,
    pub last_reclaim: Option<ObjectStepSample>,
}

#[derive(Debug, Clone, Default)]
pub struct ObjectStepSample {
    pub started_at: i64,
    pub outcome: String,
    pub duration_ms: i64,
    pub before: Option<ObjectStoreCensus>,
    pub after: Option<ObjectStoreCensus>,
}

#[derive(Debug, Clone, Default)]
pub struct RefStoreSample {
    pub at: i64,
    pub packed_bytes: u64,
    pub packed_entries: u64,
    pub loose_refs: u64,
    pub ref_locks: u64,
    pub namespaces: Vec<(String, u64, u64)>,
}

impl RefStoreSample {
    pub fn total_refs(&self) -> u64 {
        self.packed_entries + self.loose_refs
    }

    pub fn size(&self) -> RefStoreSize {
        let (packed, loose) = self.namespace("jj/keep");
        RefStoreSize {
            keep_refs: packed + loose,
            packed_bytes: self.packed_bytes,
        }
    }

    pub fn namespace(&self, name: &str) -> (u64, u64) {
        self.namespaces
            .iter()
            .find(|(namespace, _, _)| namespace == name)
            .map(|(_, packed, loose)| (*packed, *loose))
            .unwrap_or((0, 0))
    }
}

#[derive(Debug, Clone, Default)]
pub struct PruneSample {
    pub started_at: i64,
    pub outcome: String,
    pub duration_ms: i64,
    pub removed_keep_refs: Option<i64>,
    pub removed_cairn_refs: Option<i64>,
    pub ops_abandoned: Option<i64>,
    pub truncated: bool,
    pub views_deleted: Option<u64>,
    pub op_store_bytes_freed: Option<u64>,
    pub bookmarks_retired: Option<u64>,
    pub bookmarks_remaining: Option<u64>,
    pub reclaim_skipped: Option<String>,
    pub reclaim_failed: Option<String>,
}

const SAMPLE_COLUMNS: &str =
    "finished_at, packed_bytes, packed_entries, loose_refs, ref_locks, namespaces_json";

fn sample_from_row(
    row: &cairn_db::turso::Row,
) -> cairn_core_base::storage::DbResult<RefStoreSample> {
    let namespaces = row
        .opt_text(5)?
        .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
        .and_then(|value| value.as_object().cloned())
        .map(|map| {
            map.into_iter()
                .map(|(namespace, refs)| {
                    let count = |key| {
                        refs.get(key)
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or(0)
                    };
                    (namespace, count("packed"), count("loose"))
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(RefStoreSample {
        at: row.i64(0)?,
        packed_bytes: row.i64(1)? as u64,
        packed_entries: row.i64(2)? as u64,
        loose_refs: row.i64(3)? as u64,
        ref_locks: row.opt_i64(4)?.unwrap_or(0) as u64,
        namespaces,
    })
}

async fn sample_at_or_before(db: &LocalDb, project_id: &str, at: i64) -> Option<RefStoreSample> {
    db.query_opt(
        format!(
            "SELECT {SAMPLE_COLUMNS} FROM ref_store_samples
             WHERE project_id = ?1 AND packed_entries IS NOT NULL AND finished_at <= ?2
             ORDER BY finished_at DESC, rowid DESC LIMIT 1"
        ),
        params![project_id, at],
        sample_from_row,
    )
    .await
    .ok()
    .flatten()
}

pub async fn ref_store_overview(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &Path,
) -> RefStoreOverview {
    let db = &orch.db.local;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo_path);
    let now = unix_now();
    let last_prune = db
        .query_opt(
            "SELECT started_at, outcome, duration_ms, removed_keep_refs, removed_cairn_refs,
                    ops_abandoned, ops_reparented, detail_json
             FROM ref_store_samples
             WHERE project_id = ?1 AND kind = 'prune'
             ORDER BY started_at DESC, rowid DESC LIMIT 1",
            params![project_id],
            |row| {
                let detail = detail(row.opt_text(7)?);
                let objects = |key: &str| {
                    detail
                        .as_ref()?
                        .pointer(&format!("/objects/{key}"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                };
                let reclaim_skipped = objects("skipped");
                let reclaim_failed = objects("failed");
                let count = |pointer: &str| {
                    detail
                        .as_ref()?
                        .pointer(pointer)
                        .and_then(serde_json::Value::as_u64)
                };
                let drop =
                    |before: &str, after: &str| Some(count(before)?.saturating_sub(count(after)?));
                Ok(PruneSample {
                    started_at: row.i64(0)?,
                    outcome: row.text(1)?,
                    duration_ms: row.i64(2)?,
                    removed_keep_refs: row.opt_i64(3)?,
                    removed_cairn_refs: row.opt_i64(4)?,
                    ops_abandoned: row.opt_i64(5)?,
                    truncated: row.opt_i64(6)?.is_some(),
                    views_deleted: drop("/gc/views_before", "/gc/views_after"),
                    op_store_bytes_freed: drop(
                        "/gc/op_store_bytes_before",
                        "/gc/op_store_bytes_after",
                    ),
                    bookmarks_retired: count("/bookmarks/retired"),
                    bookmarks_remaining: count("/bookmarks/remaining"),
                    reclaim_skipped,
                    reclaim_failed,
                })
            },
        )
        .await
        .ok()
        .flatten();
    let objects = db
        .query_opt(
            "SELECT packs, kept_packs, pack_bytes, loose_objects, multi_pack_index
             FROM ref_store_samples
             WHERE project_id = ?1 AND packs IS NOT NULL
             ORDER BY finished_at DESC, rowid DESC LIMIT 1",
            params![project_id],
            |row| {
                Ok(ObjectStoreCensus {
                    packs: row.i64(0)? as u64,
                    kept_packs: row.opt_i64(1)?.unwrap_or(0) as u64,
                    cruft_packs: 0,
                    pack_bytes: row.opt_i64(2)?.unwrap_or(0) as u64,
                    loose_objects: row.opt_i64(3)?.unwrap_or(0) as u64,
                    multi_pack_index: row.opt_i64(4)?.unwrap_or(0) != 0,
                })
            },
        )
        .await
        .ok()
        .flatten();
    let last_compaction = object_step(
        db,
        "SELECT started_at, outcome, duration_ms, detail_json FROM ref_store_samples
         WHERE project_id = ?1 AND kind = 'compact'
         ORDER BY started_at DESC, rowid DESC LIMIT 1",
        project_id,
        "",
    )
    .await;
    let last_reclaim = object_step(
        db,
        "SELECT started_at, outcome, duration_ms, detail_json FROM ref_store_samples
         WHERE project_id = ?1 AND kind = 'prune' AND reclaimed_bytes IS NOT NULL
           AND (outcome = 'ok' OR outcome LIKE 'partial:%')
         ORDER BY started_at DESC, rowid DESC LIMIT 1",
        project_id,
        "/objects",
    )
    .await;
    RefStoreOverview {
        policy: prune_policy(db, &store).await,
        latest: sample_at_or_before(db, project_id, now).await,
        day_ago: sample_at_or_before(db, project_id, now - DAY as i64).await,
        week_ago: sample_at_or_before(db, project_id, now - 7 * DAY as i64).await,
        last_prune,
        last_ok_prune_at: last_successful_prune(db, &store).await,
        last_collection: last_collection(db, &store).await,
        last_truncation_at: last_truncation(db, &store).await,
        objects,
        last_compaction,
        last_reclaim,
    }
}

fn detail(text: Option<String>) -> Option<serde_json::Value> {
    serde_json::from_str(&text?).ok()
}

async fn object_step(
    db: &LocalDb,
    sql: &str,
    project_id: &str,
    pointer: &'static str,
) -> Option<ObjectStepSample> {
    db.query_opt(sql, params![project_id], move |row| {
        let detail = detail(row.opt_text(3)?);
        let census = |key: &str| {
            detail
                .as_ref()?
                .pointer(&format!("{pointer}/{key}"))
                .and_then(objects_from_json)
        };
        Ok(ObjectStepSample {
            started_at: row.i64(0)?,
            outcome: row.text(1)?,
            duration_ms: row.i64(2)?,
            before: census("before"),
            after: census("after"),
        })
    })
    .await
    .ok()
    .flatten()
}

fn unix_of(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

#[doc(hidden)]
pub fn unix_now() -> i64 {
    unix_of(SystemTime::now())
}
