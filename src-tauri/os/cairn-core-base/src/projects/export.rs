use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::future::Future;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_db::turso::{Row, Value};
use serde_json::{json, Map, Value as Json};

use futures_util::future::BoxFuture;

use super::migrate::{
    owned, owner, spec, OwnerSet, TableCopySpec, CHANNEL_KEY_ADDRESSED, COPY_ORDER,
};
use super::thread_objects::{encode_cell, inventory, ThreadObject};
use crate::storage::content_store::content_hash;
use crate::storage::events::columns::event_from_row;
use crate::storage::events::history::archived_run_sql;
use crate::storage::history_pack::encode::{
    event_columns_object, finish_event_object, json_value, stored_value,
};
use crate::storage::history_pack::write::event_column_order;
use crate::storage::history_pack::{decode_event_row, HistoryPack, Section};
use crate::storage::quarantine::withhold_pack_rows_reporting;
use crate::storage::reclaim::RowAddress;
use crate::storage::retention::thread_object_name;
use crate::storage::{
    reconstruct_events_reporting, DbError, LocalDb, Reconstruction, RowExt, TrackedConnection,
    RECONSTRUCT_BATCH_BYTES, RECONSTRUCT_BATCH_ROWS,
};
use cairn_domain::Event;

const FORMAT_VERSION: u32 = 3;

const WRITE_CHUNK_BYTES: usize = 8 * 1024 * 1024;

const DATABASE_LABEL: &str = "private";

const fn export_only(table: &'static str, predicate: &'static str) -> TableCopySpec {
    spec(table, predicate)
}

// WHY: COPY_ORDER's labels entry is `1 = 0` because the workspace label vocabulary is not
// project-owned; the export takes the labels the project's issues carry.
const EXPORT_LABELS: TableCopySpec = export_only(
    "labels",
    "id IN (SELECT label_id FROM issue_labels WHERE issue_id IN (SELECT id FROM issues WHERE project_id = ?1))",
);

const EXPORT_ONLY: &[TableCopySpec] = &[
    export_only("issue_endorsements", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    export_only("issue_endorsement_events", "issue_id IN (SELECT id FROM issues WHERE project_id = ?1)"),
    export_only("execution_gates", "execution_id IN (SELECT id FROM executions WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1))"),
    export_only("ask_conditions", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1)"),
    export_only("placement_defaults", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)"),
    export_only("js_cell_state", "job_id IN (SELECT id FROM jobs WHERE project_id = ?1) OR thread_id IN (SELECT id FROM threads WHERE project_id = ?1)"),
    export_only("pr_resolution_attributions", "merge_request_id IN (SELECT id FROM merge_requests WHERE project_id = ?1 OR issue_id IN (SELECT id FROM issues WHERE project_id = ?1) OR job_id IN (SELECT id FROM jobs WHERE project_id = ?1))"),
    export_only("write_check_waves", "project_id = ?1"),
    export_only("branch_conflict_episodes", "project_id = ?1"),
    owned("authorization_events", &[owner(OwnerSet::Runs, "run_id IN {ids}")]),
    owned("runtime_admission_requests", &[owner(OwnerSet::Jobs, "request_id IN (SELECT request_id FROM prepared_ordinary_launches WHERE job_id IN {ids})"), owner(OwnerSet::Runs, "request_id IN (SELECT request_id FROM prepared_runtime_calls WHERE run_id IN {ids})")]),
    owned("session_rollovers", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("thread_compaction_entries", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("thread_compaction_marks", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("thread_compactions", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("thread_era_children", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("thread_eras", &[owner(OwnerSet::Jobs, "job_id IN {ids}")]),
    owned("write_replay_ledger", &[owner(OwnerSet::Runs, "run_id IN {ids}")]),
];

const EXPORT_KEYED: &[(&str, &str)] = &[];

const EXPORT_EXCLUDED: &[(&str, &str)] = &[
    ("merge_intents", "this install's deferred landing authorization and pending delivery destination must not be replayed by an importing host"),
    ("batch_merge_members", "this install's landing authorization for pull requests waiting in a batch, which an importing host must not replay"),
    ("merge_batches", "this install's merge batches in progress, whose branches, checks and landing authorization belong to this install"),
    ("project_config_boot_observations", "this runner's last observation of a project configuration, tied to the build that parsed it; a destination runner makes its own observations"),
    ("thread_store_imports", "this install's receipt that a thread's old database file was copied in; the copied rows are exported themselves"),
    ("search_source_cursors", "this install's search-index state: what its index last ingested from each source; a destination indexes from scratch"),
    ("outbound_calls", "install-local egress audit, evicted after 90 days"),
    ("object_grant_events", "install-local authorization evidence about this runner's object grants and mirrors, evicted after 14 days"),
    ("issue_filing_lookups", "this runner's filing-receipt telemetry, evicted after 180 days; a destination's own filings record their own"),
    ("issue_filing_candidates", "the candidates of this runner's filing-receipt telemetry, deleted with their lookup"),
    ("tenet_launch_lookups", "this runner's record of the tenets its launches looked up, evicted after 180 days; a destination's own launches record their own"),
    ("tenet_launch_candidates", "the shortlisted tenets of this runner's launch lookups, deleted with their lookup"),
    ("skill_launch_lookups", "this runner's record of the skills its launches looked up, evicted after 180 days; a destination's own launches record their own"),
    ("skill_launch_candidates", "the scored skills of this runner's launch lookups, deleted with their lookup"),
    ("search_reads", "install-local search telemetry and stored searches (cairn/9051): addressed by this runner's own ids, evicted after 30 days"),
    ("search_results", "the result addresses of this runner's stored searches, evicted with them after 30 days"),
    ("upstream_sync_episodes", "this runner's record of its own attempts to sync the fork with upstream: the next poll derives a blocked sync again, and the Sync with upstream issue it opened travels as an issue"),
    ("preview_captures", "this runner's index of each branch's published preview screenshots; the images travel as issue images"),
    ("run_queue", "runner-local membership and rank keys, not portable queue authority"),
    ("project_linear_connections", "this install's connection to a Linear app: its endpoint and tokens stay on this install, so a destination connects its own"),
    ("linear_sessions", "Linear agent sessions bound to this install's connection; only the app that owns a session can post to it"),
    ("linear_inbound", "this install's queue of Linear deliveries still to route"),
    ("linear_outbound", "this install's queue of activities for Linear; a destination must not send them again"),
    ("js_cell_state_owners", "a write guard holding only a timestamp per owner; the next store recreates it"),
    ("bucket_uploads", "transient upload leases, this install's runtime state"),
    ("executor_leases", "whole-machine holds and capacity reservations are local to this runner's executors and do not travel"),
    ("tool_calls", "a cache of the calls the exported transcript already carries (under its disclosure quarantine), evicted within 14 days"),
    ("run_batch_payloads", "a 14-day re-run cache of the run calls the exported transcript already carries (under its disclosure quarantine)"),
    ("host_offline_relaunches", "this runner's recovery debt for starts its own network outage cut off; the successor runs and turns travel"),
    ("queue_placement_jobs", "runner-local leases and throttle state; durable results are in placements"),
    ("queue_position_locks", "runner-local membership protection, not portable ordering authority"),
    ("queue_seat_losses", "this runner's seat-loss evidence, keyed to its own queue_decisions, which do not travel"),
    ("check_in_risk_evaluations", "shadow Check-In risk evaluation and localization telemetry bound to local store commit IDs"),
    ("check_in_risk_outcomes", "append-only Check-In outcome witnesses bound to local observation IDs"),
    ("queue_thread_pressure", "this runner's per-thread seat pressure, keyed to its own queue_decisions, which do not travel"),
    ("queue_unseated_wakes", "this runner's wait cycles for unseated wakes, keyed to its own queue_decisions, which do not travel"),
    ("queue_turn_stop_outbox", "this runner's undelivered turn-stop evidence, bound for its own private ledger"),
    ("queue_turn_stops", "this runner's ledger of turns its queue stopped; a destination runner's queue keeps its own"),
    ("session_skyline_cache", "derived skyline data stamped with the source database clock; rebuild from imported events and vibes"),
    ("session_skyline_cache_chunks", "derived skyline data stamped with the source database clock; rebuild from imported events and vibes"),
    ("job_skyline_cache", "rebuildable job skyline header"),
    ("job_skyline_cache_chunks", "rebuildable job skyline chunks"),
    ("job_skyline_vibe_mutations", "database-local color change journal for a derived skyline"),
    ("job_skyline_watermarks", "database-local job event summary; destination inserts maintain their own summary"),
    ("session_skyline_watermarks", "database-local event/vibe summaries and ABA tombstones; destination inserts maintain their own summaries"),
    ("skyline_vibe_mutations", "database-local vibe mutation journal including deletion tombstones; destination vibe inserts maintain their own journal"),
    ("requests", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("grant_uses", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_requesters", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_waiting", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_cohorts", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_cohort_members", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_attempts", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_scratch_snapshot_blobs", "install-local scratch pins owned by accepted attempts; released by blob GC after settlement"),
    ("request_attempt_members", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_facts", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_outbox", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_report_receipts", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_chains", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("request_attempt_carries", "install-local operator authorization/runtime evidence; must not export or delete with project"),
    ("upstream_contribution_fork_pushes", "install-local evidence of what an accepted `open` act put on the fork; it guards this runner's replays and must not export or delete with project"),
    ("upstream_contribution_drafts", "install-local: the agent's title and body (or reply) an `open`, `update` or `comment` request's acceptance rendered, keyed by request only; kept with the request, and must not export or delete with project"),
    ("upstream_contribution_field_supplies", "install-local operator authorization evidence: the operator's field text, principal, appearance and verification an `open`, `update` or `comment` acceptance names as authors, keyed by request only; must not export or delete with project"),
    ("upstream_contribution_stack_choices", "install-local: the operator's stack or wait choice an `open` acceptance binds, keyed by request only; kept with the request, and must not export or delete with project"),
    (
        "ci_logs_cache",
        "its run_id is a GitHub Actions run id, not a Cairn run; a refetchable cache of CI logs",
    ),
    (
        "main_cadence_interruptions",
        "this runner's own restart-cancelled main-cadence pass: written as the runner stops, read back and deleted by its next boot; it describes the runner, not shared project state, and a deletion sweep has nothing to do because the next boot consumes it",
    ),
    (
        "turn_end_tails_owed",
        "this runner's own turn-end tails not yet run: written by a provider reader, deleted when the tail ends, and replayed or dropped by the next boot; it describes the runner's in-flight work, not project state",
    ),
    (
        "main_cadence_restart_streaks",
        "how many times running this runner's own restarts cancelled one main-cadence lane, naming this install's builds and machines; a destination runner has neither, and the lane's next complete row there is what would clear it",
    ),
    (
        "check_lane_adoptions",
        "this runner's claim on a remote check attempt it was granted: it names this install's executor, request and attempt ids, and only the granting runner can adopt it at boot; a destination has no such attempt to join, and the observation a claim records exports in its own table",
    ),
    (
        "check_lane_adoption_waiters",
        "the consumers waiting on one of this runner's adoption claims, deleted with the claim; like the claim, meaningless to a destination runner",
    ),
    (
        "workspace_config_cadence",
        "this install's main-cadence cursor over the project's Workspace configuration store, which an export does not carry; a destination reconciles its own cursor from the store it holds",
    ),
    (
        "workspace_config_cadence_passes",
        "which code and Workspace store revisions this install's main passes covered; the rows name store revisions of a configuration store an export does not carry, so a destination could not replay them",
    ),
    (
        "node_scratches",
        "a node scratch's head and owner describe temporary work that ends with its node",
    ),
    (
        "node_scratch_manifests",
        "path manifests describe temporary files owned by a node",
    ),
    (
        "node_scratch_blob_refs",
        "content references belong to a temporary node scratch, not a durable bucket",
    ),
    (
        "bucket_projection_pins",
        "pins protect queued or running batch inputs only on the source runner",
    ),
    (
        "node_scratch_blob_pins",
        "transfer pins protect in-flight scratch bytes only on the source runner",
    ),
    (
        "node_scratch_replicas",
        "replica rows describe executor-local copies that do not travel with the project",
    ),
    (
        "execution_outputs",
        "execution capture locators and eviction metadata belong to this runner; exports do not carry the files",
    ),
    (
        "operator_notification_dismissals",
        "one operator's closes in their notification center on this install, keyed by derived entry keys; it describes the operator, not the project, and an entry with no dismissal is simply open again",
    ),
    (
        "operator_upgrade_notices",
        "one install's notices about locally upgraded configuration; project exports do not carry upgrade or dismissal history",
    ),
    (
        "project_library_trust",
        "the operator's trust in this checkout's library definitions on this install; a destination's operator decides for themselves, so an imported project starts untrusted",
    ),
    (
        "page_calls",
        "an audit trail of what this install's viewers opened and what their open page frames read; it describes the viewers, not the project, and pages themselves export as artifacts",
    ),
    (
        "service_log",
        "what this runner's service processes did: lifecycle transitions, stderr lines, and call records keyed to this runner's process generations; a destination runner starts its own processes, and the log is pruned to the newest rows per service anyway",
    ),
    (
        "inference_generations",
        "a profile generation on this runner's inference machines: its private authorization ledger names a bound job and ordinary issue, but the inference records and machines it generated for are this install's, which an export does not carry",
    ),
    (
        "inference_generation_runs",
        "which of this runner's runs a profile generation holds to its scope: authority this install's own launches recorded about its own processes, which a destination neither runs nor may inherit",
    ),
    (
        "service_schedules",
        "this runner's cadence for the service processes it supervises: anchors and last outcomes of scheduled methods; a destination runner anchors its own cadence from the declarations, which export with their thread or live in the repository",
    ),
    (
        "history_tier",
        "this machine's archive catalog: it names pack objects in the local file store; history travels as event rows, an archived execution's read back from its pack",
    ),
    (
        "history_tier_runs",
        "this machine's archive catalog, by run: it names pack objects in the local file store; history travels as event rows, an archived execution's read back from its pack",
    ),
    (
        "history_tier_sessions",
        "this machine's archive catalog, by session: it names pack objects in the local file store; history travels as event rows, an archived execution's read back from its pack",
    ),
    (
        "search_outbox",
        "the search indexer's work queue: each row is (source_table, source_id, op, status), no content, naming a row exported in its own table; selecting it costs hours, because source_id is unindexed and checked against every event id the project has",
    ),
    (
        "pr_conflict_probes",
        "a cache of conflict-probe results keyed by source and base heads, recomputed on demand",
    ),
    (
        "branch_conflict_clock",
        "this runner's per-branch sequencing counter for conflict delivery: coordination state, not history",
    ),
    (
        "branch_regenerations",
        "names this runner's jj store path and install group and carries its own dispatch state; a destination regenerates against its own store",
    ),
    (
        "inference_runs",
        "a run of this install's inference machines and deployments, which an export does not carry",
    ),
    (
        "inference_verifications",
        "its run_id names an inference_runs row, not a Cairn run; the row records this install's inference hardware",
    ),
    (
        "machine_service_launches",
        "this runner's own record of which program ran on which of its machines, never synced",
    ),
    (
        "operator_notifications",
        "this install's notification-center projection of open causes, displayed by joins at read; a destination's operator gets their own",
    ),
    (
        "parent_wakes",
        "this install's outbox of wakes owed to a child thread's parent, delivered or fallen back here; a destination owes its own",
    ),
    (
        "pipe_floor_releases",
        "this host's fresh-pipe floor experiment; its parent engagement describes install hardware and is not exported",
    ),
    (
        "publications",
        "this install's own record of what it built and where, never synced",
    ),
    (
        "publication_legs",
        "the per-target legs of an install-local publication, never synced",
    ),
    (
        "token_forecast_spend",
        "this install's daily spend-cap ledger for backfill model calls",
    ),
];

#[derive(Debug, Clone)]
enum Selection {
    Owned(&'static TableCopySpec),
    Keyed(Vec<&'static str>),
}

#[derive(Debug, Clone)]
struct PlannedTable {
    table: &'static str,
    selection: Selection,
}

fn export_plan() -> Result<Vec<PlannedTable>, DbError> {
    let mut plan = Vec::new();
    let excluded = |table: &str| EXPORT_EXCLUDED.iter().any(|(name, _)| *name == table);
    for spec in COPY_ORDER.iter().chain(EXPORT_ONLY) {
        if excluded(spec.table) {
            continue;
        }
        let spec = if spec.table == EXPORT_LABELS.table {
            &EXPORT_LABELS
        } else {
            spec
        };
        plan.push(PlannedTable {
            table: spec.table,
            selection: Selection::Owned(spec),
        });
    }
    let mut keyed: Vec<(&'static str, Vec<&'static str>)> = Vec::new();
    let key_specs = CHANNEL_KEY_ADDRESSED
        .iter()
        .map(|spec| (spec.table, spec.sweep_where_sql))
        .chain(EXPORT_KEYED.iter().copied());
    for (table, predicate) in key_specs {
        match keyed.iter_mut().find(|(name, _)| *name == table) {
            Some((_, predicates)) => predicates.push(predicate),
            None => keyed.push((table, vec![predicate])),
        }
    }
    for (table, predicates) in keyed {
        if excluded(table) {
            continue;
        }
        plan.push(PlannedTable {
            table,
            selection: Selection::Keyed(predicates),
        });
    }
    Ok(plan)
}

#[derive(Debug, Clone)]
pub struct ExportReport {
    pub path: PathBuf,
    pub tables: usize,
    pub rows: u64,
    pub bytes: u64,
    pub events: EventTally,
    pub vanished: Vec<(String, u64)>,
    pub longest_transaction_ms: u128,
    pub elapsed_ms: u128,
}

impl ExportReport {
    pub fn summary(&self, project_key: &str) -> String {
        let mut text = format!(
            "Exported project {project_key} to {}: {} tables, {} rows, {} bytes in {:.1}s. \
             events: {} ({} plain, {} restored from archive, {} unresolved, {} withheld; \
             {} read from history packs)",
            self.path.display(),
            self.tables,
            self.rows,
            self.bytes,
            self.elapsed_ms as f64 / 1000.0,
            self.events.rows,
            self.events.stored,
            self.events.restored,
            self.events.unresolved(),
            self.events.withheld,
            self.events.packed,
        );
        text.push_str(&format!(
            ". Longest read transaction: {} ms",
            self.longest_transaction_ms
        ));
        if !self.vanished.is_empty() {
            let total: u64 = self.vanished.iter().map(|(_, rows)| rows).sum();
            text.push_str(&format!(
                ". {total} selected rows were gone by the time their page was read \
                 (deleted or no longer the project's while the export ran): {}",
                self.vanished
                    .iter()
                    .map(|(table, rows)| format!("{table} ({rows})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        text
    }
}

#[derive(Debug, Clone, Default)]
pub struct EventTally {
    pub rows: u64,
    pub stored: u64,
    pub restored: u64,
    pub restored_legacy: u64,
    pub unverified: u64,
    pub degraded: u64,
    pub undecodable: u64,
    pub withheld: u64,
    pub packed: u64,
}

impl EventTally {
    pub fn unresolved(&self) -> u64 {
        self.degraded + self.undecodable
    }

    fn record(&mut self, outcome: Reconstruction) {
        self.rows += 1;
        match outcome {
            Reconstruction::Stored => self.stored += 1,
            Reconstruction::Restored => self.restored += 1,
            Reconstruction::RestoredLegacy => self.restored_legacy += 1,
            Reconstruction::Unverified => self.unverified += 1,
            Reconstruction::Degraded => self.degraded += 1,
            Reconstruction::Undecodable => self.undecodable += 1,
            Reconstruction::Withheld => self.withheld += 1,
        }
    }

    fn to_json(&self) -> Json {
        json!({
            "rows": self.rows,
            "stored_plain": self.stored,
            "restored": self.restored,
            "restored_legacy": self.restored_legacy,
            "unverified": self.unverified,
            "degraded": self.degraded,
            "undecodable": self.undecodable,
            "unresolved": self.unresolved(),
            "withheld": self.withheld,
            "from_history_packs": self.packed,
        })
    }
}

pub async fn plan_summary(project_key: &str, destination: &Path) -> Result<String, String> {
    validate_destination(destination)?;
    let plan = export_plan().map_err(|error| error.to_string())?;
    Ok(format!(
        "Would export project {project_key} (private) to {}: {} tables, {} excluded",
        destination.display(),
        plan.len(),
        EXPORT_EXCLUDED.len()
    ))
}

fn validate_destination(destination: &Path) -> Result<(), String> {
    if !destination.is_absolute() {
        return Err(format!(
            "payload.path must be an absolute local directory, got {}",
            destination.display()
        ));
    }
    if destination.exists() {
        let mut entries = std::fs::read_dir(destination)
            .map_err(|error| format!("cannot read {}: {error}", destination.display()))?;
        if entries.next().is_some() {
            return Err(format!(
                "{} already exists and is not empty; export into a new or empty directory",
                destination.display()
            ));
        }
    }
    Ok(())
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

// WHY: #[track_caller] makes the read gate name the export step that read, not this helper.
#[track_caller]
fn short_read<'s, T: Send + 'static>(
    db: &'s LocalDb,
    f: impl for<'a> FnOnce(&'a TrackedConnection) -> BoxFuture<'a, Result<T, String>> + Send + 's,
) -> impl Future<Output = Result<(T, Duration), String>> + 's {
    let read = db.read(move |conn| {
        let started = Instant::now();
        let body = f(conn);
        Box::pin(async move { Ok(body.await.map(|value| (value, started.elapsed()))) })
    });
    async move { read.await.map_err(err)? }
}

async fn describe(db: &LocalDb) -> Result<Json, String> {
    let described_at_ms = now_ms();
    let ((schema, events_max_rowid), _) = short_read(db, |conn| {
        Box::pin(async move {
            let schema = {
                let mut rows = conn
                    .query(
                        "SELECT version, name, (SELECT count(*) FROM cairn_schema_migrations) \
                 FROM cairn_schema_migrations ORDER BY version DESC LIMIT 1",
                        (),
                    )
                    .await
                    .map_err(err)?;
                match rows.next().await.map_err(err)? {
                    Some(row) => json!({
                        "latest_migration": row.text(0).map_err(err)?,
                        "latest_migration_name": row.text(1).map_err(err)?,
                        "applied_migrations": row.i64(2).map_err(err)?,
                    }),
                    None => Json::Null,
                }
            };
            let events_max_rowid = {
                let mut rows = conn
                    .query("SELECT max(rowid) FROM events", ())
                    .await
                    .map_err(err)?;
                match rows.next().await.map_err(err)? {
                    Some(row) => row.opt_i64(0).map_err(err)?,
                    None => None,
                }
            };
            Ok((schema, events_max_rowid))
        })
    })
    .await?;
    Ok(json!({
        "database": DATABASE_LABEL,
        "described_at_ms": described_at_ms,
        "schema": schema,
        "events_max_rowid": events_max_rowid,
    }))
}

async fn read_columns(db: &LocalDb, table: &str) -> Result<Vec<Column>, String> {
    let table = table.to_owned();
    short_read(db, move |conn| {
        Box::pin(async move { table_columns(conn, &table).await.map_err(err) })
    })
    .await
    .map(|(columns, _)| columns)
}

struct JsonlSink {
    writer: Option<BufWriter<File>>,
    pending: Vec<u8>,
    bytes: u64,
}

impl JsonlSink {
    fn create(path: &Path) -> Result<Self, String> {
        let file = File::create(path)
            .map_err(|error| format!("cannot create {}: {error}", path.display()))?;
        Ok(Self {
            writer: Some(BufWriter::new(file)),
            pending: Vec::with_capacity(WRITE_CHUNK_BYTES),
            bytes: 0,
        })
    }

    async fn push(&mut self, row: &Json) -> Result<(), String> {
        serde_json::to_writer(&mut self.pending, row).map_err(|error| error.to_string())?;
        self.pending.push(b'\n');
        if self.pending.len() >= WRITE_CHUNK_BYTES {
            self.flush(false).await?;
        }
        Ok(())
    }

    async fn flush(&mut self, finish: bool) -> Result<(), String> {
        let mut writer = self.writer.take().ok_or("export sink already closed")?;
        let chunk = std::mem::take(&mut self.pending);
        self.bytes += chunk.len() as u64;
        let writer = tokio::task::spawn_blocking(move || -> std::io::Result<BufWriter<File>> {
            writer.write_all(&chunk)?;
            if finish {
                writer.flush()?;
            }
            Ok(writer)
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| format!("writing export: {error}"))?;
        self.writer = Some(writer);
        Ok(())
    }

    async fn finish(mut self) -> Result<u64, String> {
        self.flush(true).await?;
        Ok(self.bytes)
    }
}

#[derive(Debug, Default)]
struct TimestampTally(BTreeMap<&'static str, u64>);

impl TimestampTally {
    fn observe(&mut self, value: &Value) {
        let class = match value {
            Value::Null => return,
            Value::Integer(n) => epoch_class(n.unsigned_abs() as f64),
            Value::Real(n) => epoch_class(n.abs()),
            Value::Text(_) => "text",
            Value::Blob(_) => "blob",
        };
        *self.0.entry(class).or_default() += 1;
    }

    fn to_json(&self) -> Json {
        let epoch: Vec<&str> = self
            .0
            .keys()
            .copied()
            .filter(|class| matches!(*class, "s" | "ms" | "us" | "ns" | "text"))
            .collect();
        let unit = match epoch.as_slice() {
            [] => "none",
            [one] => one,
            _ => "mixed",
        };
        json!({ "unit": unit, "observed": self.0 })
    }
}

const MIN_EPOCH_MAGNITUDE: f64 = 1e9;
const MAX_SECONDS_MAGNITUDE: f64 = 1e11;
const MAX_MILLIS_MAGNITUDE: f64 = 1e14;
const MAX_MICROS_MAGNITUDE: f64 = 1e17;

fn epoch_class(magnitude: f64) -> &'static str {
    if magnitude < MIN_EPOCH_MAGNITUDE {
        "below_epoch_range"
    } else if magnitude < MAX_SECONDS_MAGNITUDE {
        "s"
    } else if magnitude < MAX_MILLIS_MAGNITUDE {
        "ms"
    } else if magnitude < MAX_MICROS_MAGNITUDE {
        "us"
    } else {
        "ns"
    }
}

fn is_timestamp_column(name: &str) -> bool {
    name == "timestamp"
        || name.ends_with("_at")
        || name.contains("_at_")
        || name.ends_with("_ts")
        || name.starts_with("ts_")
}

#[derive(Debug, Clone)]
struct Column {
    name: String,
    declared: String,
}

async fn table_columns(
    conn: &cairn_db::storage::TrackedConnection,
    table: &str,
) -> Result<Vec<Column>, DbError> {
    let mut rows = conn
        .query(&format!("PRAGMA table_info({table})"), ())
        .await?;
    let mut columns = Vec::new();
    while let Some(row) = rows.next().await? {
        columns.push(Column {
            name: row.text(1)?,
            declared: row.opt_text(2)?.unwrap_or_default(),
        });
    }
    Ok(columns)
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

struct ProjectRow {
    id: String,
    key: String,
    name: String,
}

async fn load_project(db: &LocalDb, project_key: &str) -> Result<ProjectRow, String> {
    let key = cairn_uri::canonical_project(project_key);
    let (project, _) = short_read(db, move |conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, key, name FROM projects WHERE lower(key) = ?1 LIMIT 1",
                    (key.as_str(),),
                )
                .await
                .map_err(err)?;
            Ok(match rows.next().await.map_err(err)? {
                Some(row) => Some(ProjectRow {
                    id: row.text(0).map_err(err)?,
                    key: row.text(1).map_err(err)?,
                    name: row.text(2).map_err(err)?,
                }),
                None => None,
            })
        })
    })
    .await?;
    project.ok_or_else(|| format!("Project '{project_key}' not found"))
}

type PageHook<'h> = &'h mut (dyn FnMut() -> PageHookFuture + Send);
type PageHookFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub async fn export_project(
    db: Arc<LocalDb>,
    project_key: String,
    destination: PathBuf,
) -> Result<ExportReport, String> {
    export_project_paged(
        db,
        project_key,
        destination,
        RECONSTRUCT_BATCH_ROWS,
        &mut || -> PageHookFuture { Box::pin(async {}) },
    )
    .await
}

async fn export_project_paged(
    db: Arc<LocalDb>,
    project_key: String,
    destination: PathBuf,
    page_rows: usize,
    after_page: PageHook<'_>,
) -> Result<ExportReport, String> {
    let started = Instant::now();
    let exported_at_ms = now_ms();
    validate_destination(&destination)?;
    let plan = export_plan().map_err(err)?;
    let tables_dir = destination.join("tables");
    std::fs::create_dir_all(&tables_dir)
        .map_err(|error| format!("cannot create {}: {error}", tables_dir.display()))?;

    let db: &LocalDb = db.as_ref();
    let project = load_project(db, &project_key).await?;
    let canonical_key = cairn_uri::canonical_project(&project.key);

    let databases = vec![describe(db).await?];

    let mut resolved = Vec::with_capacity(plan.len());
    for planned in &plan {
        let predicates = table_predicates(planned, &project.id, &canonical_key)?;
        let columns = read_columns(db, planned.table).await?;
        if columns.is_empty() {
            return Err(format!(
                "{} has no columns in the {DATABASE_LABEL} database",
                planned.table
            ));
        }
        let queries = query_terms(&predicates);
        let membership = select_membership(db, planned.table, &queries)
            .await
            .map_err(|error| format!("selecting {}: {error}", planned.table))?;
        let archived = archived_selection(db, planned, &project.id);
        log::info!(
            "project export {}: selected {} rows of {} in {} ms ({:.1}s elapsed)",
            project.key,
            membership.rows.len(),
            planned.table,
            membership.longest.as_millis(),
            started.elapsed().as_secs_f64()
        );
        resolved.push(ResolvedTable {
            planned,
            columns,
            queries,
            membership,
            archived,
        });
    }

    after_page().await;
    let (thread_objects, objects_open) = capture_thread_objects(db, &project.id).await?;

    let mut tables = Vec::new();
    let mut total_rows = 0u64;
    let mut total_bytes = 0u64;
    let mut events = EventTally::default();
    let mut vanished = Vec::new();
    let mut longest = objects_open;
    let mut paging = Paging {
        rows: page_rows.max(1),
        after_page,
    };
    for table in &resolved {
        let name = table.planned.table;
        let written = export_table(db, table, &tables_dir, &mut events, &mut paging)
            .await
            .map_err(|error| format!("exporting {name}: {error}"))?;
        if written.vanished > 0 {
            vanished.push((name.to_string(), written.vanished));
        }
        let table_longest = written.longest.max(table.membership.longest);
        longest = longest.max(table_longest);
        total_rows += written.rows;
        total_bytes += written.bytes;
        log::info!(
            "project export {}: {} rows of {} ({} bytes, {} pages, longest transaction {} ms, \
             {:.1}s elapsed)",
            project.key,
            written.rows,
            name,
            written.bytes,
            written.pages,
            table_longest.as_millis(),
            started.elapsed().as_secs_f64()
        );
        tables.push(json!({
            "table": name,
            "file": format!("tables/{name}.jsonl"),
            "database": DATABASE_LABEL,
            "selected": table.membership.rows.len(),
            "rows": written.rows,
            "from_history_packs": written.archived,
            "vanished": written.vanished,
            "pages": written.pages,
            "selected_at_ms": table.membership.selected_at_ms,
            "first_page_at_ms": written.first_page_at_ms,
            "last_page_at_ms": written.last_page_at_ms,
            "longest_transaction_ms": table_longest.as_millis() as u64,
            "bytes": written.bytes,
            "columns": written.columns,
            "timestamps": written.timestamps,
        }));
    }

    let mut objects = Vec::new();
    if thread_objects.iter().any(|object| object.rows.is_some()) {
        let dir = destination.join(THREAD_OBJECTS_DIR);
        std::fs::create_dir_all(&dir)
            .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
    }
    for captured in &thread_objects {
        let mut entry = json!({
            "n": captured.object.n,
            "thread_id": captured.object.thread_id,
            "kind": captured.object.kind,
            "name": captured.object.name,
            "of_table": captured.object.of_table,
            "sql": captured.object.sql,
        });
        if let Some(rows) = &captured.rows {
            let written =
                export_thread_table(db, &project.id, captured, rows, &destination, &mut paging)
                    .await?;
            if written.vanished > 0 {
                vanished.push((thread_object_name(captured.object.n), written.vanished));
            }
            longest = longest.max(written.longest);
            total_rows += written.rows;
            total_bytes += written.bytes;
            entry["file"] = json!(thread_object_file(captured.object.n));
            entry["columns"] = json!(rows.columns);
            entry["sequence"] = json!(rows.sequence);
            entry["selected"] = json!(rows.rowids.len());
            entry["rows"] = json!(written.rows);
            entry["vanished"] = json!(written.vanished);
            entry["bytes"] = json!(written.bytes);
        }
        objects.push(entry);
    }
    let project_id = project.id.clone();
    let (current, _) = short_read(db, move |conn| {
        Box::pin(async move { inventory(conn, &project_id).await.map_err(err) })
    })
    .await?;
    if !current
        .iter()
        .eq(thread_objects.iter().map(|captured| &captured.object))
    {
        return Err(THREAD_SCHEMA_CHANGED.to_string());
    }
    // WHY: the registry and thread rows are selected before the objects are captured, so an object
    // created in between shows only as a difference between the exported files.
    if !registry_matches(&destination, &thread_objects)? {
        return Err(THREAD_SCHEMA_CHANGED.to_string());
    }

    let finished_ms = now_ms();
    let manifest = json!({
        "format": "cairn-project-export",
        "format_version": FORMAT_VERSION,
        "project": {
            "key": project.key,
            "id": project.id,
            "name": project.name,
            "lineage": DATABASE_LABEL,
        },
        "instance": {
            "hostname": hostname::get().ok().map(|name| name.to_string_lossy().into_owned()),
            "cairn_version": env!("CARGO_PKG_VERSION"),
            "private_database": db.path().display().to_string(),
        },
        "exported_at_ms": exported_at_ms,
        "finished_at_ms": finished_ms,
        "databases": databases,
        "consistency": format!(
            "no transaction spans the export. Each table's membership is fixed when it is \
             selected (tables[].selected_at_ms), and every table is selected before any row is \
             fetched. Rows are then read in rowid order, at most {} per short read transaction, \
             with the selection re-checked, so a row is exported as of its page and tables are \
             not mutually atomic. A selected row absent from its page (deleted, or no longer \
             the project's) is counted in tables[].vanished. The threads' own tables (thread_objects) have their schema and membership read in one transaction and their rows paged the same way; a thread schema change during the export fails it.",
            paging.rows,
        ),
        "encoding": {
            "rows": "one JSON object per line, column names as keys, in rowid order; an archived execution's rows follow, in its history pack's order (tables[].from_history_packs counts them)",
            "thread_objects": "one JSON object per line: `rowid`, and `values` in the entry's `columns` order; null, integer and text as JSON, a real as {\"real\": text}, a blob as {\"blob\": base64}",
            "blob": "base64 (standard alphabet, padded)",
            "timestamps": "as stored; `tables[].timestamps` labels the unit each timestamp-named column's values imply by magnitude (s, ms, us, ns), `mixed` when more than one occurs",
            "events": "`data` is reconstructed plain content; `reconstruction` names the reader's outcome; an `unresolved` row also carries its stored form under `stored`; a withheld row carries none",
        },
        "events": events.to_json(),
        "totals": {
            "tables": tables.len(),
            "thread_objects": objects.len(),
            "rows": total_rows,
            "bytes": total_bytes,
            "vanished": vanished.iter().map(|(_, rows)| rows).sum::<u64>(),
            "longest_transaction_ms": longest.as_millis() as u64,
        },
        "tables": tables,
        "thread_objects": objects,
        "excluded": EXPORT_EXCLUDED
            .iter()
            .map(|(table, reason)| json!({ "table": table, "reason": reason }))
            .collect::<Vec<_>>(),
    });
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(err)?;
    let partial = destination.join("manifest.json.partial");
    std::fs::write(&partial, &manifest_bytes)
        .and_then(|_| std::fs::rename(&partial, destination.join("manifest.json")))
        .map_err(|error| format!("writing manifest: {error}"))?;

    Ok(ExportReport {
        path: destination.to_path_buf(),
        tables: plan.len()
            + thread_objects
                .iter()
                .filter(|object| object.rows.is_some())
                .count(),
        rows: total_rows,
        bytes: total_bytes + manifest_bytes.len() as u64,
        events,
        vanished,
        longest_transaction_ms: longest.as_millis(),
        elapsed_ms: started.elapsed().as_millis(),
    })
}

const THREAD_OBJECTS_DIR: &str = "thread_objects";

const THREAD_SCHEMA_CHANGED: &str =
    "a thread of the project changed its own schema while the export ran; run the export again \
     into a new directory";

fn thread_object_file(n: i64) -> String {
    format!("{THREAD_OBJECTS_DIR}/{n}.jsonl")
}

struct CapturedObject {
    object: ThreadObject,
    rows: Option<CapturedRows>,
}

fn exported_rows(destination: &Path, table: &str) -> Result<Vec<Json>, String> {
    std::fs::read_to_string(destination.join(format!("tables/{table}.jsonl")))
        .map_err(|error| format!("cannot read back the exported {table}: {error}"))?
        .lines()
        .map(|line| serde_json::from_str(line).map_err(err))
        .collect()
}

fn registry_matches(destination: &Path, captured: &[CapturedObject]) -> Result<bool, String> {
    let threads = exported_rows(destination, "threads")?;
    let mut registry = exported_rows(destination, "thread_objects")?;
    registry.sort_by_key(|row| row["n"].as_i64());
    Ok(registry.len() == captured.len()
        && registry.iter().zip(captured).all(|(row, captured)| {
            let object = &captured.object;
            row["n"] == json!(object.n)
                && row["thread_id"] == json!(object.thread_id)
                && row["kind"] == json!(object.kind)
                && row["name"] == json!(object.name)
                && row["of_table"] == json!(object.of_table)
                && threads
                    .iter()
                    .any(|thread| thread["id"] == row["thread_id"])
        }))
}

struct CapturedRows {
    address: String,
    columns: Vec<String>,
    rowids: Vec<i64>,
    sequence: Option<i64>,
}

async fn capture_thread_objects(
    db: &LocalDb,
    project_id: &str,
) -> Result<(Vec<CapturedObject>, Duration), String> {
    let project_id = project_id.to_string();
    short_read(db, move |conn| {
        Box::pin(async move {
            let mut captured = Vec::new();
            for object in inventory(conn, &project_id).await.map_err(err)? {
                let rows = if object.kind == "table" {
                    Some(capture_rows(conn, object.n).await?)
                } else {
                    None
                };
                captured.push(CapturedObject { object, rows });
            }
            Ok(captured)
        })
    })
    .await
}

async fn capture_rows(conn: &TrackedConnection, n: i64) -> Result<CapturedRows, String> {
    let table = thread_object_name(n);
    let mut rows = conn
        .query(&format!("PRAGMA table_info({table})"), ())
        .await
        .map_err(err)?;
    let mut shape = Vec::new();
    while let Some(row) = rows.next().await.map_err(err)? {
        shape.push((
            row.text(1).map_err(err)?,
            row.opt_text(2).map_err(err)?.unwrap_or_default(),
            row.i64(5).map_err(err)?,
        ));
    }
    drop(rows);
    let address = RowAddress::of(&shape)
        .ok_or_else(|| format!("thread table {n} has no addressable rowid"))?
        .column;
    let mut rows = conn
        .query(&format!("SELECT {address} FROM {table} ORDER BY 1"), ())
        .await
        .map_err(err)?;
    let mut rowids = Vec::new();
    while let Some(row) = rows.next().await.map_err(err)? {
        rowids.push(row.i64(0).map_err(err)?);
    }
    drop(rows);
    let mut rows = conn
        .query("SELECT seq FROM sqlite_sequence WHERE name = ?1", (table,))
        .await
        .map_err(err)?;
    let sequence = match rows.next().await.map_err(err)? {
        Some(row) => row.opt_i64(0).map_err(err)?,
        None => None,
    };
    Ok(CapturedRows {
        address,
        columns: shape.into_iter().map(|(name, _, _)| name).collect(),
        rowids,
        sequence,
    })
}

struct ThreadRowsWritten {
    rows: u64,
    vanished: u64,
    bytes: u64,
    longest: Duration,
}

async fn export_thread_table(
    db: &LocalDb,
    project_id: &str,
    captured: &CapturedObject,
    rows: &CapturedRows,
    destination: &Path,
    paging: &mut Paging<'_>,
) -> Result<ThreadRowsWritten, String> {
    let table = thread_object_name(captured.object.n);
    let mut sink = JsonlSink::create(&destination.join(thread_object_file(captured.object.n)))?;
    let select = std::iter::once(rows.address.clone())
        .chain(rows.columns.iter().map(|column| quoted(column)))
        .collect::<Vec<_>>()
        .join(", ");
    let mut written = ThreadRowsWritten {
        rows: 0,
        vanished: 0,
        bytes: 0,
        longest: Duration::ZERO,
    };
    for page in rows.rowids.chunks(paging.rows) {
        let list = page
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {select} FROM {table} WHERE {} IN ({list})",
            rows.address
        );
        let width = rows.columns.len();
        let (project_id, object) = (project_id.to_string(), captured.object.clone());
        let (fetched, open) = short_read(db, move |conn| {
            Box::pin(async move {
                if !inventory(conn, &project_id)
                    .await
                    .map_err(err)?
                    .contains(&object)
                {
                    return Err(THREAD_SCHEMA_CHANGED.to_string());
                }
                let mut found = conn.query(&sql, ()).await.map_err(err)?;
                let mut fetched = BTreeMap::new();
                while let Some(row) = found.next().await.map_err(err)? {
                    let mut values = Vec::with_capacity(width);
                    for index in 1..=width {
                        values.push(encode_cell(&row.get_value(index).map_err(err)?));
                    }
                    fetched.insert(row.i64(0).map_err(err)?, values);
                }
                Ok(fetched)
            })
        })
        .await?;
        written.longest = written.longest.max(open);
        written.vanished += (page.len() - fetched.len()) as u64;
        for (rowid, values) in fetched {
            sink.push(&json!({ "rowid": rowid, "values": values }))
                .await?;
            written.rows += 1;
        }
        (paging.after_page)().await;
    }
    written.bytes = sink.finish().await?;
    Ok(written)
}

fn table_predicates(
    planned: &PlannedTable,
    project_id: &str,
    canonical_key: &str,
) -> Result<Vec<(String, Vec<Value>)>, String> {
    Ok(match &planned.selection {
        Selection::Owned(spec) => {
            vec![(spec.where_sql(), vec![Value::Text(project_id.to_string())])]
        }
        Selection::Keyed(predicates) => vec![(
            predicates
                .iter()
                .map(|predicate| format!("({predicate})"))
                .collect::<Vec<_>>()
                .join(" OR "),
            vec![Value::Text(canonical_key.to_string())],
        )],
    })
}

fn page_select(table: &str, columns: &[Column]) -> (String, usize) {
    if table == "events" {
        let writer = EventWriter::new(columns);
        (writer.select_list(), writer.columns.len())
    } else {
        (
            columns
                .iter()
                .map(|column| quoted(&column.name))
                .collect::<Vec<_>>()
                .join(", "),
            columns.len(),
        )
    }
}

// WHY: when a term has its own unique index, Turso plans `rowid IN (...) AND term` from that
// index and checks the list per row, walking every project row each page. Rows are fetched
// by rowid in a derived table carrying the table's name, so the term resolves as it did in
// selection.
fn page_sql(table: &str, select_list: &str, term: &str, rowids: &[i64]) -> String {
    let list = rowids
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT {select_list}, rowid FROM \
         (SELECT *, rowid AS rowid FROM {table} WHERE rowid IN ({list})) AS {table} \
         WHERE ({term})"
    )
}

#[derive(Debug)]
struct Membership {
    rows: Vec<(i64, usize)>,
    selected_at_ms: i64,
    longest: Duration,
}

struct ResolvedTable<'p> {
    planned: &'p PlannedTable,
    columns: Vec<Column>,
    queries: Vec<(String, Vec<Value>)>,
    membership: Membership,
    archived: Option<ArchivedSelection>,
}

struct ArchivedSelection {
    section: Section,
    runs_term: String,
    params: Vec<Value>,
}

fn archived_selection(
    db: &LocalDb,
    planned: &PlannedTable,
    project_id: &str,
) -> Option<ArchivedSelection> {
    let section = [
        Section::Events,
        Section::EventVibes,
        Section::EventReadTokens,
    ]
    .into_iter()
    .find(|section| section.table() == planned.table)?;
    if archived_run_sql(db, "run_id") == "0" {
        return None;
    }
    let spec = COPY_ORDER.iter().find(|spec| spec.table == "events")?;
    Some(ArchivedSelection {
        section,
        runs_term: spec.where_sql(),
        params: vec![Value::Text(project_id.to_string())],
    })
}

const ARCHIVED_RUNS_SQL: &str = "SELECT m.scope_id, h.content_hash, m.run_id
     FROM history_tier_runs m JOIN history_tier h ON h.scope_id = m.scope_id
     WHERE h.evicted_at IS NOT NULL AND ({term})
     ORDER BY m.scope_id, m.run_id";

// WHY: archived runs are read after the hot pages: a run evicted after its page was read still
// has those rows hot, and only hot_rowids says which pack rows were already written.
#[allow(clippy::too_many_arguments)]
async fn export_archived_rows(
    db: &LocalDb,
    archived: &ArchivedSelection,
    columns: &[Column],
    selected: &[(i64, usize)],
    hot_rowids: &[i64],
    sink: &mut JsonlSink,
    tallies: &mut [Option<TimestampTally>],
    events: &mut EventTally,
) -> Result<(u64, u64), String> {
    let sql = ARCHIVED_RUNS_SQL.replace("{term}", &archived.runs_term);
    let params = archived.params.clone();
    let (runs, _) = short_read(db, move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(&sql, params).await.map_err(err)?;
            let mut runs = Vec::new();
            while let Some(row) = rows.next().await.map_err(err)? {
                runs.push((
                    row.text(0).map_err(err)?,
                    row.text(1).map_err(err)?,
                    row.text(2).map_err(err)?,
                ));
            }
            Ok(runs)
        })
    })
    .await?;
    let mut scopes: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for (scope_id, hash, run_id) in runs {
        scopes.entry((scope_id, hash)).or_default().push(run_id);
    }

    let (mut written, mut recovered) = (0u64, 0u64);
    for ((scope_id, hash), wanted) in scopes {
        let pack = fetch_pack(db, &scope_id, &hash).await?;
        let unreadable = |error: &dyn std::fmt::Display| {
            format!(
                "history pack {hash} of archived scope {scope_id} does not decode: {error}; \
                 the export would be missing that execution's history"
            )
        };
        for run_id in &wanted {
            if !pack.manifest().runs.iter().any(|run| &run.id == run_id) {
                return Err(unreadable(&format!("its manifest has no run {run_id}")));
            }
        }
        let runs = pack
            .manifest()
            .runs
            .iter()
            .filter(|run| wanted.contains(&run.id));
        for run in runs {
            for row in pack.rows(archived.section, &run.id) {
                let mut row = row.map_err(|error| unreadable(&error))?;
                let rowid = row
                    .get("rowid")
                    .and_then(Json::as_i64)
                    .ok_or_else(|| unreadable(&"a row without its rowid"))?;
                if hot_rowids.binary_search(&rowid).is_ok() {
                    continue;
                }
                let decoded = (archived.section == Section::Events)
                    .then(|| decode_event_row(&row))
                    .transpose()
                    .map_err(|error| unreadable(&error))?;
                // WHY: Map::remove swap-removes under preserve_order, so rowid goes while it is the row's last key.
                row.remove("rowid");
                if let Some(decoded) = decoded {
                    events.record(gate_packed_event(&mut row, decoded));
                    events.packed += 1;
                }
                for (column, tally) in columns.iter().zip(tallies.iter_mut()) {
                    if let Some(tally) = tally {
                        let value = row.get(&column.name).unwrap_or(&Json::Null);
                        tally.observe(&stored_value(value, &column.declared));
                    }
                }
                sink.push(&Json::Object(row)).await?;
                written += 1;
                if selected
                    .binary_search_by_key(&rowid, |(selected, _)| *selected)
                    .is_ok()
                {
                    recovered += 1;
                }
            }
        }
    }
    Ok((written, recovered))
}

async fn fetch_pack(db: &LocalDb, scope_id: &str, hash: &str) -> Result<HistoryPack, String> {
    let fail = |why: String| {
        format!(
            "history pack {hash} of archived scope {scope_id} cannot be read: {why}; \
             the export would be missing that execution's history"
        )
    };
    let store = db
        .content_store()
        .ok_or_else(|| fail("this database has no archive store".to_string()))?;
    let bytes = store
        .get(hash)
        .await
        .map_err(|error| fail(error.to_string()))?
        .ok_or_else(|| {
            fail(match store.local_root() {
                Some(root) => format!("archive offline: {}", root.display()),
                None => "missing from the archive".to_string(),
            })
        })?;
    let stored = content_hash(&bytes);
    if stored != hash {
        return Err(fail(format!("its bytes hash to {stored}")));
    }
    HistoryPack::open(bytes).map_err(|error| fail(error.to_string()))
}

fn gate_packed_event(
    row: &mut Map<String, Json>,
    decoded: crate::storage::events::history::HistoryRow,
) -> Reconstruction {
    let mut event = [decoded.event];
    if withhold_pack_rows_reporting(&mut event)[0].is_none() {
        return decoded.reconstruction;
    }
    let [event] = event;
    // WHY: Map::remove swap-removes under preserve_order, so the trailing keys finish_event_object
    // wrote are removed last to first.
    for key in ["stored", "unresolved", "verification"] {
        row.remove(key);
    }
    finish_event_object(row, &event, event.data.clone(), Reconstruction::Withheld);
    Reconstruction::Withheld
}

struct Paging<'h> {
    rows: usize,
    after_page: PageHook<'h>,
}

// WHY: Turso rebuilds an `IN (subquery)` list for every row when it sits under an OR, so each
// top-level OR term runs as its own statement.
fn query_terms(predicates: &[(String, Vec<Value>)]) -> Vec<(String, Vec<Value>)> {
    predicates
        .iter()
        .flat_map(|(predicate, params)| match or_terms(predicate) {
            Some(terms) => terms
                .into_iter()
                .map(|term| (term.to_string(), params.clone()))
                .collect(),
            None => vec![(predicate.clone(), params.clone())],
        })
        .collect()
}

async fn select_membership(
    db: &LocalDb,
    table: &str,
    queries: &[(String, Vec<Value>)],
) -> Result<Membership, String> {
    let selected_at_ms = now_ms();
    let mut first_term: HashMap<i64, usize> = HashMap::new();
    let mut longest = Duration::ZERO;
    for (index, (term, params)) in queries.iter().enumerate() {
        let (sql, params) = (
            format!("SELECT rowid FROM {table} WHERE {term}"),
            params.clone(),
        );
        let (rowids, open) = short_read(db, move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, params).await.map_err(err)?;
                let mut rowids = Vec::new();
                while let Some(row) = rows.next().await.map_err(err)? {
                    rowids.push(row.i64(0).map_err(err)?);
                }
                Ok(rowids)
            })
        })
        .await?;
        for rowid in rowids {
            first_term.entry(rowid).or_insert(index);
        }
        longest = longest.max(open);
    }
    let mut rows: Vec<(i64, usize)> = first_term.into_iter().collect();
    rows.sort_unstable();
    Ok(Membership {
        rows,
        selected_at_ms,
        longest,
    })
}

struct TableWritten {
    rows: u64,
    archived: u64,
    vanished: u64,
    pages: u64,
    first_page_at_ms: Option<i64>,
    last_page_at_ms: Option<i64>,
    longest: Duration,
    bytes: u64,
    columns: Json,
    timestamps: Json,
}

enum PageRow {
    Plain(Json),
    Event(Box<(Map<String, Json>, Event)>),
}

async fn export_table(
    db: &LocalDb,
    table: &ResolvedTable<'_>,
    tables_dir: &Path,
    events: &mut EventTally,
    paging: &mut Paging<'_>,
) -> Result<TableWritten, String> {
    let name = table.planned.table;
    let columns = &table.columns;
    let mut sink = JsonlSink::create(&tables_dir.join(format!("{name}.jsonl")))?;
    let mut tallies: Vec<Option<TimestampTally>> = columns
        .iter()
        .map(|column| is_timestamp_column(&column.name).then(TimestampTally::default))
        .collect();
    let mut writer = (name == "events").then(|| EventWriter::new(columns));
    let (select_list, rowid_index) = page_select(name, columns);
    let mut hot_rowids: Vec<i64> = Vec::new();

    let mut written = TableWritten {
        rows: 0,
        archived: 0,
        vanished: 0,
        pages: 0,
        first_page_at_ms: None,
        last_page_at_ms: None,
        longest: Duration::ZERO,
        bytes: 0,
        columns: Json::Null,
        timestamps: Json::Null,
    };
    for page in table.membership.rows.chunks(paging.rows) {
        let mut by_term: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
        for (rowid, term) in page {
            by_term.entry(*term).or_default().push(*rowid);
        }
        let page_at_ms = now_ms();
        written.first_page_at_ms.get_or_insert(page_at_ms);
        written.last_page_at_ms = Some(page_at_ms);

        let statements: Vec<(String, Vec<Value>)> = by_term
            .iter()
            .map(|(term_index, rowids)| {
                let (term, params) = &table.queries[*term_index];
                (page_sql(name, &select_list, term, rowids), params.clone())
            })
            .collect();
        let (page_writer, page_tallies, page_columns) =
            (writer.take(), std::mem::take(&mut tallies), columns.clone());
        let ((fetched, page_writer, page_tallies), open) = short_read(db, move |conn| {
            Box::pin(async move {
                let mut tallies = page_tallies;
                let mut fetched: BTreeMap<i64, PageRow> = BTreeMap::new();
                for (sql, params) in statements {
                    let mut rows = conn.query(&sql, params).await.map_err(err)?;
                    while let Some(row) = rows.next().await.map_err(err)? {
                        let rowid = row.i64(rowid_index).map_err(err)?;
                        let item = match &page_writer {
                            Some(writer) => {
                                PageRow::Event(Box::new(writer.read_row(&row, &mut tallies)?))
                            }
                            None => {
                                PageRow::Plain(plain_object(&row, &page_columns, &mut tallies)?)
                            }
                        };
                        fetched.insert(rowid, item);
                    }
                }
                Ok((fetched, page_writer, tallies))
            })
        })
        .await?;
        writer = page_writer;
        tallies = page_tallies;
        written.longest = written.longest.max(open);
        written.pages += 1;
        written.vanished += (page.len() - fetched.len()) as u64;

        for (rowid, item) in fetched {
            if table.archived.is_some() {
                hot_rowids.push(rowid);
            }
            match (item, writer.as_mut()) {
                (PageRow::Event(event), Some(writer)) => {
                    writer.push(*event);
                    if writer.is_full() {
                        written.rows += writer.drain(db, &mut sink, events).await?;
                    }
                }
                (PageRow::Plain(mut object), _) => {
                    if name == "executions" {
                        inline_snapshot(db, &mut object).await?;
                    }
                    if matches!(name, "queue_placements" | "queue_comparisons") {
                        let hash = object.get("archive_hash").and_then(Json::as_str);
                        let payload = object.get("payload").and_then(Json::as_str).unwrap_or("{}");
                        let replay =
                            cairn_db::storage::queue_evidence::replay_payload(db, payload, hash)
                                .await
                                .map_err(err)?;
                        object["payload"] = Json::String(replay);
                        object["archive_hash"] = Json::Null;
                    }
                    sink.push(&object).await?;
                    written.rows += 1;
                }
                (PageRow::Event(_), None) => unreachable!("event rows come only from events"),
            }
        }
        if let Some(writer) = writer.as_mut() {
            written.rows += writer.drain(db, &mut sink, events).await?;
        }
        (paging.after_page)().await;
    }

    if let Some(archived) = &table.archived {
        let (rows, recovered) = export_archived_rows(
            db,
            archived,
            columns,
            &table.membership.rows,
            &hot_rowids,
            &mut sink,
            &mut tallies,
            events,
        )
        .await?;
        written.rows += rows;
        written.archived = rows;
        written.vanished -= recovered;
    }

    written.bytes = sink.finish().await?;
    written.columns = Json::Array(
        columns
            .iter()
            .map(|column| {
                let blob = column.declared.eq_ignore_ascii_case("BLOB");
                json!({
                    "name": column.name,
                    "declared_type": column.declared,
                    "encoding": if blob { "base64" } else { "as stored" },
                })
            })
            .collect(),
    );
    written.timestamps = Json::Object(
        columns
            .iter()
            .zip(&tallies)
            .filter_map(|(column, tally)| {
                tally
                    .as_ref()
                    .map(|tally| (column.name.clone(), tally.to_json()))
            })
            .collect(),
    );
    Ok(written)
}

async fn inline_snapshot(db: &LocalDb, object: &mut Json) -> Result<(), String> {
    if let Some(Json::String(snapshot)) = object.get_mut("snapshot") {
        *snapshot = crate::storage::skill_prompts::inline_snapshot_text(db, snapshot)
            .await
            .map_err(err)?;
    }
    Ok(())
}

fn plain_object(
    row: &Row,
    columns: &[Column],
    tallies: &mut [Option<TimestampTally>],
) -> Result<Json, String> {
    let mut object = Map::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        let value = row.get_value(index).map_err(err)?;
        if let Some(tally) = tallies[index].as_mut() {
            tally.observe(&value);
        }
        object.insert(column.name.clone(), json_value(&value));
    }
    Ok(Json::Object(object))
}

fn or_terms(predicate: &str) -> Option<Vec<&str>> {
    let bytes = predicate.as_bytes();
    let mut terms = Vec::new();
    let (mut depth, mut quote, mut start, mut index) = (0i32, None, 0usize, 0usize);
    while index < bytes.len() {
        let byte = bytes[index];
        match quote {
            Some(open) if byte == open => quote = None,
            Some(_) => {}
            None => match byte {
                b'\'' | b'"' => quote = Some(byte),
                b'(' => depth += 1,
                b')' => depth -= 1,
                b' ' if depth == 0 && bytes[index..].starts_with(b" OR ") => {
                    terms.push(predicate[start..index].trim());
                    start = index + " OR ".len();
                    index = start;
                    continue;
                }
                _ => {}
            },
        }
        index += 1;
    }
    terms.push(predicate[start..].trim());
    (terms.len() > 1 && terms.iter().all(|term| term.contains("?1"))).then_some(terms)
}

struct EventWriter {
    // WHY: event_from_row reads columns by position, so this list leads with event_column_order's sequence.
    columns: Vec<String>,
    table_index: Vec<usize>,
    batch: Vec<(Map<String, Json>, Event)>,
    batch_bytes: usize,
}

impl EventWriter {
    fn new(table_columns: &[Column]) -> Self {
        let columns = event_column_order(table_columns.iter().map(|column| column.name.as_str()));
        let table_index = columns
            .iter()
            .map(|name| {
                table_columns
                    .iter()
                    .position(|column| &column.name == name)
                    .unwrap_or(usize::MAX)
            })
            .collect();
        Self {
            columns,
            table_index,
            batch: Vec::new(),
            batch_bytes: 0,
        }
    }

    fn select_list(&self) -> String {
        self.columns
            .iter()
            .map(|name| quoted(name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn read_row(
        &self,
        row: &Row,
        tallies: &mut [Option<TimestampTally>],
    ) -> Result<(Map<String, Json>, Event), String> {
        let event = event_from_row(row).map_err(|error| error.to_string())?;
        let mut values = Vec::with_capacity(self.columns.len());
        for index in 0..self.columns.len() {
            let value = row.get_value(index).map_err(|error| error.to_string())?;
            if let Some(Some(tally)) = tallies.get_mut(self.table_index[index]) {
                tally.observe(&value);
            }
            values.push(value);
        }
        Ok((event_columns_object(&self.columns, &values), event))
    }

    fn push(&mut self, (object, event): (Map<String, Json>, Event)) {
        self.batch_bytes += event.data.len() + event.data_blob.as_ref().map_or(0, Vec::len);
        self.batch.push((object, event));
    }

    fn is_full(&self) -> bool {
        self.batch.len() >= RECONSTRUCT_BATCH_ROWS || self.batch_bytes >= RECONSTRUCT_BATCH_BYTES
    }

    async fn drain(
        &mut self,
        db: &LocalDb,
        sink: &mut JsonlSink,
        tally: &mut EventTally,
    ) -> Result<u64, String> {
        if self.batch.is_empty() {
            return Ok(0);
        }
        let batch = std::mem::take(&mut self.batch);
        self.batch_bytes = 0;
        let (objects, stored): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
        let reconstructed = reconstruct_events_reporting(db, stored.clone()).await;
        let count = objects.len() as u64;
        for ((mut object, stored), (event, outcome)) in
            objects.into_iter().zip(stored).zip(reconstructed)
        {
            tally.record(outcome);
            finish_event_object(&mut object, &stored, event.data, outcome);
            sink.push(&Json::Object(object)).await?;
        }
        Ok(count)
    }
}

#[cfg(all(test, feature = "test-utils"))]
mod tests {
    use std::collections::{BTreeSet, HashSet};

    use super::*;
    use crate::projects::migrate::tests::{
        project_owned_tables, registered_thread_tables, schema_tables, seed_thread_objects,
    };

    fn no_op_hook() -> impl FnMut() -> PageHookFuture + Send {
        || -> PageHookFuture { Box::pin(async {}) }
    }

    type PlanNode = (i64, i64, String);

    async fn query_plan(db: &LocalDb, sql: &str, binds: Vec<Value>) -> Vec<PlanNode> {
        let sql = format!("EXPLAIN QUERY PLAN {sql}");
        db.read(move |conn| {
            Box::pin(async move {
                let mut rows = conn.query(&sql, binds).await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push((row.i64(0)?, row.i64(1)?, row.text(3)?));
                }
                Ok(plan)
            })
        })
        .await
        .unwrap()
    }

    fn render_plan(plan: &[PlanNode]) -> String {
        plan.iter()
            .map(|(id, parent, detail)| format!("{id} <- {parent}: {detail}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    // WHY: the page's derived table carries the table's name, so its walk over the fetched rows also
    // reads `SCAN <table>`; only a walk with no rowid seek beneath it is a table walk.
    fn seeks_the_rowid(plan: &[PlanNode], table: &str) -> bool {
        let seek = format!("SEARCH {table} USING INTEGER PRIMARY KEY");
        let scan = format!("SCAN {table}");
        let seeks: Vec<i64> = plan
            .iter()
            .filter(|(_, _, detail)| detail.starts_with(&seek))
            .map(|(_, parent, _)| *parent)
            .collect();
        !seeks.is_empty()
            && plan
                .iter()
                .filter(|(_, _, detail)| *detail == scan || detail.starts_with(&format!("{scan} ")))
                .all(|(id, _, _)| seeks.contains(id))
    }

    // WHY: a page planned from the term's index returns the same rows, so only the plan shows the
    // regression, and the plan needs no rows.
    #[tokio::test]
    async fn every_page_statement_seeks_the_rowid_primary_key() {
        let db = crate::storage::migrated_test_db("export-page-plans.db").await;
        let mut checked = 0;
        let mut failures = Vec::new();
        for planned in export_plan().unwrap() {
            let columns = read_columns(&db, planned.table).await.unwrap();
            let (select_list, _) = page_select(planned.table, &columns);
            let predicates = table_predicates(&planned, "project-p", "prj").unwrap();
            for (term, params) in query_terms(&predicates) {
                let sql = page_sql(planned.table, &select_list, &term, &[1, 2, 3]);
                let plan = query_plan(&db, &sql, params).await;
                checked += 1;
                if !seeks_the_rowid(&plan, planned.table) {
                    failures.push(format!("{}: {term}\n{}", planned.table, render_plan(&plan)));
                }
            }
        }
        assert!(checked > 50, "only {checked} page statements were checked");
        assert!(
            failures.is_empty(),
            "{} page statements do not seek the rowid:\n\n{}",
            failures.len(),
            failures.join("\n\n")
        );

        let project = || vec![Value::Text("project-p".into())];
        let naive =
            "SELECT rowid FROM main_incidents WHERE rowid IN (1, 2, 3) AND (project_id = ?1)";
        let plan = query_plan(&db, naive, project()).await;
        assert!(
            !seeks_the_rowid(&plan, "main_incidents"),
            "{}",
            render_plan(&plan)
        );
        let walk = "SELECT rowid FROM issues WHERE title = ?1";
        let plan = query_plan(&db, walk, project()).await;
        assert!(!seeks_the_rowid(&plan, "issues"), "{}", render_plan(&plan));
    }

    #[tokio::test]
    async fn an_event_row_is_the_same_bytes_in_the_export_and_in_a_pack() {
        use crate::storage::history_pack::testing::seed_fixture_execution;
        use crate::storage::history_pack::write::pack_execution;
        use crate::storage::history_pack::{HistoryPack, Section};

        let db = crate::storage::migrated_test_db("export-pack-parity.db").await;
        let fixture = seed_fixture_execution(&db, "export-parity").await;
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                event_type, data, storage_mode, data_blob, codec, created_at)
             SELECT 'export-parity-visible-restored', run_id, session_id, turn_id, 7, 14,
                    event_type, data, storage_mode, data_blob, codec, 14
             FROM events WHERE id = ?1",
            vec![Value::Text(fixture.restored.clone())],
        )
        .await
        .unwrap();
        use crate::storage::quarantine::{quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK};
        struct ClearQuarantine(std::path::PathBuf);
        impl Drop for ClearQuarantine {
            fn drop(&mut self) {
                quarantine().install_for(&self.0, QuarantineSet::default());
            }
        }
        let guard = ClearQuarantine("export-pack-parity-quarantine".into());
        quarantine().install_for(
            &guard.0,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                fixture.restored.clone(),
                "export-incident".to_string(),
            )]),
        );

        let mut rowids = Vec::new();
        for run in ["run-1", "run-2"] {
            rowids.extend(
                db.query_all(
                    "SELECT rowid FROM events WHERE run_id = ?1",
                    vec![Value::Text(run.to_string())],
                    |row| row.i64(0),
                )
                .await
                .unwrap(),
            );
        }
        rowids.sort_unstable();
        let plan = export_plan().unwrap();
        let planned = plan.iter().find(|entry| entry.table == "events").unwrap();
        let table = ResolvedTable {
            planned,
            columns: read_columns(&db, "events").await.unwrap(),
            queries: vec![(
                "run_id IN (SELECT id FROM runs WHERE project_id = ?1)".to_string(),
                vec![Value::Text("p".to_string())],
            )],
            membership: Membership {
                rows: rowids.iter().map(|rowid| (*rowid, 0)).collect(),
                selected_at_ms: 0,
                longest: Duration::ZERO,
            },
            archived: None,
        };
        let out = tempfile::tempdir().unwrap();
        let mut hook = no_op_hook();
        let mut paging = Paging {
            rows: RECONSTRUCT_BATCH_ROWS,
            after_page: &mut hook,
        };
        let mut tally = EventTally::default();
        export_table(&db, &table, out.path(), &mut tally, &mut paging)
            .await
            .unwrap();
        assert_eq!(tally.rows, 9);
        assert_eq!(tally.withheld, 1);
        assert_eq!(tally.restored, 1);
        assert_eq!(tally.degraded, 1);
        assert_eq!(tally.undecodable, 1);

        let exported = std::fs::read_to_string(out.path().join("events.jsonl")).unwrap();
        let exported: HashMap<String, &str> = exported
            .lines()
            .map(|line| {
                let row: Json = serde_json::from_str(line).unwrap();
                (row["id"].as_str().unwrap().to_string(), line)
            })
            .collect();

        let built = pack_execution(&db, "exec-1").await.unwrap();
        let pack = HistoryPack::open(built.bytes).unwrap();
        let mut compared = 0;
        for run in ["run-1", "run-2"] {
            for row in pack.rows(Section::Events, run) {
                let mut row = row.unwrap();
                assert!(row.remove("rowid").is_some());
                let id = row["id"].as_str().unwrap().to_string();
                assert_eq!(
                    serde_json::to_string(&row).unwrap(),
                    exported[&id],
                    "{id} differs between the pack and the export"
                );
                compared += 1;
            }
        }
        assert_eq!(compared, 9);
        assert!(exported.contains_key(&fixture.undecodable));
        let withheld: Json = serde_json::from_str(exported[&fixture.restored]).unwrap();
        assert_eq!(withheld["reconstruction"], "withheld");
        assert!(withheld["data_blob"].is_null());
        assert!(withheld.get("stored").is_none());
        assert!(!withheld["data"]
            .as_str()
            .unwrap()
            .contains("the restored body"));
        assert!(withheld["data"]
            .as_str()
            .unwrap()
            .contains("export-incident"));
    }

    fn packed_tables(dir: &Path) -> BTreeMap<&'static str, Vec<String>> {
        [
            "events",
            "event_vibes",
            "event_read_tokens",
            "tool_invocations",
        ]
        .into_iter()
        .map(|table| {
            let text =
                std::fs::read_to_string(dir.join("tables").join(format!("{table}.jsonl"))).unwrap();
            let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
            lines.sort();
            (table, lines)
        })
        .collect()
    }

    async fn archived_fixture(name: &str) -> (Arc<LocalDb>, tempfile::TempDir) {
        use crate::storage::history_pack::testing::{
            publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };
        let db = Arc::new(crate::storage::migrated_test_db(name).await);
        seed_fixture_execution(&db, name).await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        (db, tempfile::tempdir().unwrap())
    }

    #[tokio::test]
    async fn an_archived_execution_exports_the_rows_its_pack_holds() {
        use crate::storage::history_pack::testing::archive_for_test;
        use crate::storage::quarantine::{quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK};

        let (db, out) = archived_fixture("export-archived").await;
        let replay = r#"{"input":"sanitized pair","result":"b first"}"#;
        db.execute("INSERT INTO queue_comparisons(id,project_id,execution_id,membership_id,payload,terminal_at) VALUES ('replay','p','exec-1','membership',?1,1)", (replay,)).await.unwrap();
        db.execute("INSERT INTO queue_overrides(id,project_id,execution_id,membership_id,actor_json,operation,comparison_ids_json,created_at) VALUES ('override','p','exec-1','membership','{}','move','[\"replay\"]',1)", ()).await.unwrap();
        let export = |dir: &'static str| {
            let (db, destination) = (db.clone(), out.path().join(dir));
            async move {
                let report = export_project(db, "proj".into(), destination.clone())
                    .await
                    .unwrap();
                let manifest: Json = serde_json::from_str(
                    &std::fs::read_to_string(destination.join("manifest.json")).unwrap(),
                )
                .unwrap();
                (report, manifest, packed_tables(&destination))
            }
        };

        let (hot, _, hot_tables) = export("hot").await;
        assert_eq!(hot.events.rows, 8);
        assert_eq!(hot.events.packed, 0);
        for (table, lines) in &hot_tables {
            assert!(!lines.is_empty(), "the fixture has {table} rows");
        }

        archive_for_test(&db).await;
        let hash = content_hash(replay.as_bytes());
        db.content_store()
            .unwrap()
            .put(&hash, replay.as_bytes())
            .await
            .unwrap();
        db.execute(
            "UPDATE queue_comparisons SET payload='{}',archive_hash=?1 WHERE id='replay'",
            (hash,),
        )
        .await
        .unwrap();
        for table in hot_tables.keys() {
            let left = db
                .query_opt_i64(format!("SELECT COUNT(*) FROM {table}"), ())
                .await
                .unwrap();
            if *table == "tool_invocations" {
                assert_eq!(left, Some(1), "archiving keeps {table} hot");
            } else {
                assert_eq!(left, Some(0), "the real evictor drained {table}");
            }
        }
        let (archived, manifest, archived_tables) = export("archived").await;
        assert_eq!(archived_tables, hot_tables);
        for table in ["queue_comparisons", "queue_overrides"] {
            let hot = read_jsonl(&out.path().join("hot/tables").join(format!("{table}.jsonl")));
            let cold = read_jsonl(
                &out.path()
                    .join("archived/tables")
                    .join(format!("{table}.jsonl")),
            );
            assert_eq!(
                hot, cold,
                "queue replay export must be independent of hot/cold storage"
            );
            assert_eq!(cold.len(), 1);
        }
        let exported = read_jsonl(&out.path().join("archived/tables/queue_comparisons.jsonl"));
        assert_eq!(exported[0]["payload"], replay);
        assert_eq!(exported[0]["archive_hash"], Json::Null);
        assert_eq!(archived.events.rows, hot.events.rows);
        assert_eq!(archived.events.packed, 8);
        assert_eq!(
            (
                archived.events.stored,
                archived.events.restored,
                archived.events.unresolved()
            ),
            (
                hot.events.stored,
                hot.events.restored,
                hot.events.unresolved()
            ),
        );
        assert!(archived.vanished.is_empty(), "{:?}", archived.vanished);
        assert_eq!(manifest["events"]["from_history_packs"], 8);
        let events = manifest["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|table| table["table"] == "events")
            .unwrap();
        assert_eq!(events["rows"], 8);
        assert_eq!(events["from_history_packs"], 8);

        struct ClearQuarantine(std::path::PathBuf);
        impl Drop for ClearQuarantine {
            fn drop(&mut self) {
                quarantine().install_for(&self.0, QuarantineSet::default());
            }
        }
        let guard = ClearQuarantine("export-archived-quarantine".into());
        quarantine().install_for(
            &guard.0,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "export-archived-restored".to_string(),
                "export-archived-incident".to_string(),
            )]),
        );
        let (gated, _, gated_tables) = export("gated").await;
        assert_eq!(gated.events.withheld, 1);
        let withheld: Json = gated_tables["events"]
            .iter()
            .map(|line| serde_json::from_str::<Json>(line).unwrap())
            .find(|row| row["id"] == "export-archived-restored")
            .unwrap();
        assert_eq!(withheld["reconstruction"], "withheld");
        assert!(withheld.get("stored").is_none());
        let data = withheld["data"].as_str().unwrap();
        assert!(data.contains("export-archived-incident"), "{data}");
        assert!(!data.contains("the restored body"), "{data}");
    }

    #[tokio::test]
    async fn an_unreadable_history_pack_fails_the_export() {
        use crate::storage::history_pack::testing::archive_for_test;

        let (db, out) = archived_fixture("export-unreadable-pack").await;
        archive_for_test(&db).await;
        db.execute(
            "UPDATE history_tier SET content_hash = 'not-a-stored-pack'",
            (),
        )
        .await
        .unwrap();
        let destination = out.path().join("export");
        let error = export_project(db, "proj".into(), destination.clone())
            .await
            .expect_err("an unreadable pack fails the export");
        assert!(error.contains("history pack not-a-stored-pack"), "{error}");
        assert!(error.contains("exec-1"), "{error}");
        assert!(!destination.join("manifest.json").exists());
    }

    #[tokio::test]
    async fn export_refuses_a_relative_or_non_empty_destination() {
        assert!(validate_destination(Path::new("relative/dir")).is_err());
        let out = tempfile::tempdir().unwrap();
        std::fs::write(out.path().join("x"), b"x").unwrap();
        assert!(validate_destination(out.path()).is_err());
        assert!(validate_destination(&out.path().join("fresh")).is_ok());
    }

    #[test]
    fn or_terms_split_only_at_the_top_level() {
        assert_eq!(
            or_terms("project_id = ?1 OR run_id IN (SELECT id FROM runs WHERE project_id = ?1 OR issue_id = ?1)"),
            Some(vec![
                "project_id = ?1",
                "run_id IN (SELECT id FROM runs WHERE project_id = ?1 OR issue_id = ?1)",
            ])
        );
        assert_eq!(or_terms("project_id = ?1"), None);
        assert_eq!(or_terms("project_id = ?1 OR 1 = 0"), None);
        assert_eq!(or_terms("kind = 'a OR b' AND project_id = ?1"), None);
    }

    #[tokio::test]
    async fn a_row_gone_by_its_page_is_vanished_and_a_reused_rowid_is_not_written() {
        let db = migrated_test_db("export-vanished.db").await;
        seed_complete_project_graph(&db).await;
        insert_other_project(&db).await;
        let rowid_of = |id: &'static str| {
            let db = &db;
            async move {
                db.query_opt_i64("SELECT rowid FROM issues WHERE id = ?1", (id,))
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        let ours = rowid_of("issue-delete").await;
        let theirs = rowid_of("issue-other").await;
        let missing = ours.max(theirs) + 1_000;

        let plan = export_plan().unwrap();
        let planned = plan.iter().find(|entry| entry.table == "issues").unwrap();
        let mut rows = vec![(ours, 0), (theirs, 0), (missing, 0)];
        rows.sort_unstable();
        let table = ResolvedTable {
            planned,
            columns: read_columns(&db, "issues").await.unwrap(),
            queries: vec![(
                "project_id = ?1".to_string(),
                vec![Value::Text("project-delete".to_string())],
            )],
            membership: Membership {
                rows,
                selected_at_ms: 0,
                longest: Duration::ZERO,
            },
            archived: None,
        };
        let out = tempfile::tempdir().unwrap();
        let mut hook = no_op_hook();
        let mut paging = Paging {
            rows: RECONSTRUCT_BATCH_ROWS,
            after_page: &mut hook,
        };
        let written = export_table(
            &db,
            &table,
            out.path(),
            &mut EventTally::default(),
            &mut paging,
        )
        .await
        .unwrap();

        assert_eq!(written.rows, 1);
        assert_eq!(written.vanished, 2);
        assert_eq!(written.pages, 1);
        assert_eq!(db.live_connections(), 0);
        let issues = read_jsonl(&out.path().join("issues.jsonl"));
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0]["id"], "issue-delete");
    }

    fn unclassified(owned: &BTreeSet<String>, registered: &HashSet<String>) -> Vec<String> {
        let plan: HashSet<&str> = export_plan()
            .unwrap()
            .iter()
            .map(|entry| entry.table)
            .collect();
        let excluded: HashSet<&str> = EXPORT_EXCLUDED.iter().map(|(table, _)| *table).collect();
        owned
            .iter()
            .filter(|table| {
                !plan.contains(table.as_str())
                    && !excluded.contains(table.as_str())
                    && !registered.contains(*table)
            })
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn export_plan_covers_every_project_owned_table() {
        let db = migrated_test_db("export-coverage.db").await;
        let tables: HashSet<String> = schema_tables(&db).await.into_iter().collect();
        let owned = project_owned_tables(&db).await;
        for anchor in ["issues", "events", "workflow_run", "turns"] {
            assert!(
                owned.contains(anchor),
                "{anchor} is not found project-owned"
            );
        }

        let missing = unclassified(&owned, &registered_thread_tables(&db).await);
        assert!(
            missing.is_empty(),
            "project-owned tables neither exported nor excluded: {missing:?}. Add each to the \
             ownership manifest (projects/migrate.rs COPY_ORDER), to EXPORT_ONLY, or to \
             EXPORT_EXCLUDED in projects/export.rs with a one-line reason"
        );

        let mut planned = HashSet::new();
        for entry in export_plan().unwrap() {
            assert!(
                planned.insert(entry.table),
                "{} is planned twice",
                entry.table
            );
            assert!(
                tables.contains(entry.table),
                "planned {} is not a table",
                entry.table
            );
        }
        let mut excluded = HashSet::new();
        for (table, reason) in EXPORT_EXCLUDED {
            assert!(excluded.insert(*table), "{table} is excluded twice");
            assert!(tables.contains(*table), "excluded {table} is not a table");
            assert!(
                !planned.contains(table),
                "{table} is both exported and excluded"
            );
            assert!(
                !reason.trim().is_empty(),
                "{table} is excluded without a reason"
            );
        }

        db.execute_batch(
            "CREATE TABLE coverage_canary_column(id TEXT PRIMARY KEY, project_id TEXT NOT NULL);
             CREATE TABLE coverage_canary_chain(id TEXT PRIMARY KEY, parent TEXT REFERENCES issues(id));
             CREATE TABLE thread_obj_99(id INTEGER);",
        )
        .await
        .unwrap();
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        assert_eq!(
            unclassified(
                &project_owned_tables(&db).await,
                &registered_thread_tables(&db).await
            ),
            [
                "coverage_canary_chain",
                "coverage_canary_column",
                "thread_obj_99"
            ]
        );
    }

    #[tokio::test]
    async fn audit_classified_tables_export_only_the_projects_rows() {
        let db = Arc::new(migrated_test_db("export-audit-tables.db").await);
        seed_complete_project_graph(&db).await;
        insert_other_project(&db).await;
        db.execute_batch(
            "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job-other', 'project-other', 'complete', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-other', 'project-other', 'job-other', 'completed', 1, 1);
             INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
               VALUES ('ours', 'job-delete', 'run-delete', 'project-delete', 1),
                      ('theirs', 'job-other', 'run-other', 'project-other', 1);
             INSERT INTO write_check_waves(id, project_id, job_id, run_id, tool_use_id, driven_by, snapshot_json, created_at_ms)
               VALUES ('ours', 'project-delete', 'job-delete', 'run-delete', 't', 'r', '{}', 1),
                      ('theirs', 'project-other', 'job-other', 'run-other', 't', 'r', '{}', 1);
             INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms)
               VALUES ('other-check', 'project-other', 'check', 'requested', 'operator', 'review_check', 'queued', 1, 1, 1);
             INSERT INTO check_request_payloads(request_id, slot, payload_json)
               VALUES ('other-check', 'outcome', 'null');
             INSERT INTO branch_conflict_episodes(id, project_id, branch, source_head, base_head, paths_json, created_at)
               VALUES ('ours', 'project-delete', 'b', 's', 'm', '[]', 1),
                      ('theirs', 'project-other', 'b', 's', 'm', '[]', 1);
             INSERT INTO token_forecast_labels(issue_id, answerer_version, question_version, status, source, labeled_at)
               VALUES ('issue-delete', 'a', 'q', 'labelled', 'filing', 1),
                      ('issue-other', 'a', 'q', 'labelled', 'filing', 1);
             INSERT INTO metrics (id, project_id, name, owner_name, source_kind, created_by,
                 created_at_ms, updated_at_ms, alert_coverage_started_at_ms)
               VALUES (101, 'project-delete', 'pulse', 'owner', 'push', 'agent', 1000, 1000, 2000),
                      (102, 'project-other', 'pulse', 'owner', 'push', 'agent', 1000, 1000, 3000);
             INSERT INTO metric_alert_events (id, metric_id, transition, reading_id,
                 reading_at_ms, recorded_at_ms, generation, alert_op, alert_threshold, alert_consecutive)
               VALUES (1, 101, 'onset', 11, 3000, 4000, 1, '>', 5.0, 1),
                      (2, 102, 'onset', 12, 3000, 4000, 1, '>', 5.0, 1);",
        )
        .await
        .unwrap();

        let out = tempfile::tempdir().unwrap();
        let destination = out.path().join("export");
        export_project(db.clone(), "delete".to_string(), destination.clone())
            .await
            .unwrap();

        let ids = |table: &str, key: &str| -> Vec<Json> {
            read_jsonl(&destination.join(format!("tables/{table}.jsonl")))
                .into_iter()
                .map(|row| row[key].clone())
                .collect()
        };
        assert_eq!(ids("run_batch_requests", "request_id"), [json!("ours")]);
        assert_eq!(ids("write_check_waves", "id"), [json!("ours")]);
        assert_eq!(
            read_jsonl(&destination.join("tables/check_request_payloads.jsonl")),
            [
                json!({"request_id": "recorded-handle-delete", "slot": "outcome", "payload_json": "{}"})
            ]
        );
        assert_eq!(ids("branch_conflict_episodes", "id"), [json!("ours")]);
        assert_eq!(
            ids("metrics", "alert_coverage_started_at_ms"),
            [json!(2000)]
        );
        assert_eq!(ids("metric_alert_events", "reading_id"), [json!(11)]);
        assert_eq!(
            ids("token_forecast_labels", "issue_id"),
            [json!("issue-delete")]
        );
    }

    #[tokio::test]
    async fn only_the_projects_thread_objects_are_exported_with_exact_values() {
        let db = Arc::new(migrated_test_db("export-thread-objects.db").await);
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        db.execute("INSERT INTO thread_obj_1(id, body) VALUES (40, 'gone')", ())
            .await
            .unwrap();
        db.execute("DELETE FROM thread_obj_1 WHERE id = 40", ())
            .await
            .unwrap();
        let out = tempfile::tempdir().unwrap();
        let destination = out.path().join("export");
        export_project(db.clone(), "delete".to_string(), destination.clone())
            .await
            .unwrap();

        let manifest: Json =
            serde_json::from_slice(&std::fs::read(destination.join("manifest.json")).unwrap())
                .unwrap();
        assert_eq!(manifest["format_version"], 3);
        let objects = manifest["thread_objects"].as_array().unwrap();
        let numbers: Vec<&Json> = objects.iter().map(|object| &object["n"]).collect();
        assert_eq!(numbers, [1, 3, 4, 5, 6, 7, 10]);
        assert_eq!(
            objects[0]["columns"],
            json!(["id", "body", "job_id", "tag"])
        );
        assert_eq!(objects[0]["sequence"], 40);
        assert_eq!(objects[2]["of_table"], 1);
        assert!(!destination.join("thread_objects/2.jsonl").exists());
        for dir in ["", "tables", "thread_objects"] {
            for entry in std::fs::read_dir(destination.join(dir)).unwrap() {
                let path = entry.unwrap().path();
                if path.is_file() {
                    let body = std::fs::read_to_string(&path).unwrap();
                    for foreign in ["thread-kept", "project-kept"] {
                        assert!(!body.contains(foreign), "{foreign} in {}", path.display());
                    }
                }
            }
        }
        assert_eq!(
            read_jsonl(&destination.join("tables/thread_objects.jsonl")).len(),
            7
        );
        assert_eq!(
            read_jsonl(&destination.join("thread_objects/7.jsonl"))[..2],
            [
                json!({"rowid": 11, "values": ["same", {"blob": "AP8="}]}),
                json!({"rowid": 29, "values": ["same", {"real": "0.1"}]}),
            ]
        );
    }

    async fn export_with_change_at(
        name: &str,
        step: usize,
        change: &'static str,
    ) -> Result<(Json, Vec<Json>), String> {
        let db = Arc::new(migrated_test_db(name).await);
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        let out = tempfile::tempdir().unwrap();
        let destination = out.path().join("export");
        let steps = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (writer, taken) = (db.clone(), steps.clone());
        let mut hook = move || -> PageHookFuture {
            let (db, taken) = (writer.clone(), taken.clone());
            Box::pin(async move {
                if taken.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == step {
                    db.execute_batch(change).await.unwrap();
                }
            })
        };
        let exported =
            export_project_paged(db, "delete".into(), destination.clone(), 1, &mut hook).await;
        assert!(steps.load(std::sync::atomic::Ordering::SeqCst) > step);
        let manifest = destination.join("manifest.json");
        assert_eq!(manifest.exists(), exported.is_ok());
        exported?;
        Ok((
            serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap(),
            read_jsonl(&destination.join("tables/thread_objects.jsonl")),
        ))
    }

    #[tokio::test]
    async fn a_thread_schema_change_during_the_export_fails_it() {
        let altered = "ALTER TABLE thread_obj_3 ADD COLUMN extra TEXT";
        let exported = export_with_change_at("export-thread-altered.db", 1, altered).await;
        assert_eq!(exported.unwrap_err(), THREAD_SCHEMA_CHANGED);
    }

    #[tokio::test]
    async fn a_thread_object_created_after_its_registry_was_selected_fails_the_export() {
        let created = "INSERT INTO thread_objects(n, thread_id, kind, name)
                         VALUES (20, 'thread-delete', 'table', 'late');
                       CREATE TABLE thread_obj_20(id INTEGER);";
        let exported = export_with_change_at("export-thread-created.db", 0, created).await;
        assert_eq!(exported.unwrap_err(), THREAD_SCHEMA_CHANGED);
    }

    #[tokio::test]
    async fn a_thread_object_dropped_before_the_capture_is_absent_from_the_whole_export() {
        let dropped = "DROP VIEW thread_obj_5; DELETE FROM thread_objects WHERE n = 5;";
        let (manifest, registry) = export_with_change_at("export-thread-dropped.db", 0, dropped)
            .await
            .unwrap();
        let numbers = |rows: &[Json]| -> Vec<i64> {
            rows.iter().filter_map(|row| row["n"].as_i64()).collect()
        };
        let listed = numbers(manifest["thread_objects"].as_array().unwrap());
        assert_eq!(listed, [1, 3, 4, 6, 7, 10]);
        assert_eq!(numbers(&registry), listed);
    }

    #[test]
    fn every_cell_type_survives_its_encoding() {
        use crate::projects::thread_objects::decode_cell;
        for value in [
            Value::Null,
            Value::Integer(i64::MIN),
            Value::Real(0.1),
            Value::Real(3.0),
            Value::Real(f64::MIN_POSITIVE),
            Value::Real(f64::INFINITY),
            Value::Real(f64::NEG_INFINITY),
            Value::Text("AP8=".into()),
            Value::Blob(vec![0, 255]),
        ] {
            let line = encode_cell(&value).to_string();
            let cell: Json = serde_json::from_str(&line).unwrap();
            assert_eq!(decode_cell(&cell), Some(value), "{line}");
        }
        assert_eq!(decode_cell(&json!({"other": "1"})), None);
    }

    #[tokio::test]
    async fn a_registered_object_missing_from_the_schema_fails_the_export() {
        let db = Arc::new(migrated_test_db("export-thread-missing.db").await);
        seed_complete_project_graph(&db).await;
        seed_thread_objects(&db).await;
        db.execute_batch("DROP VIEW thread_obj_5").await.unwrap();
        let out = tempfile::tempdir().unwrap();
        let error = export_project(db, "delete".into(), out.path().join("export"))
            .await
            .unwrap_err();
        assert!(error.contains("thread object 5"), "{error}");
    }

    async fn insert_other_project(db: &LocalDb) {
        db.execute_batch(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project-other', 'ws-delete', 'Other', 'OTHER', '/tmp/other', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('issue-other', 'project-other', 1, 'Other', 1, 1);",
        )
        .await
        .unwrap();
    }

    fn read_jsonl(path: &Path) -> Vec<Json> {
        std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    use crate::projects::migrate::tests::seed_complete_project_graph;
    use crate::storage::migrated_test_db;
}
