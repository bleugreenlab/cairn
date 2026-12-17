//! Retention: one stated rule for every table, and the paged evictor that
//! enforces the rules that delete.
//!
//! The live database is bounded by rules, not by the project's age (tenet
//! 1303). [`TABLE_RETENTION`] names a rule for every table the migrations
//! create. `check:migrations` refuses a commit whose new migration leaves a
//! table without one, and `every_table_has_a_retention_rule` proves the same
//! against a migrated database. A rule says what bounds the table:
//!
//! - [`Retention::Keep`]: kept for good, because it is small, authored, or the
//!   long-term record.
//! - [`Retention::Owned`]: deleted with its parent, by foreign-key cascade or
//!   by the parent's owner delete.
//! - [`Retention::Tiered`]: moves out of the hot database with resolved
//!   history (the cold tier, cairn/5586 and its eviction child).
//! - [`Retention::Evict`]: deleted by this module's evictor.
//! - [`Retention::OwnedBy`]: pruned by an existing bespoke owner elsewhere.
//! - [`Retention::Undecided`]: no rule yet. A named owner holds the decision,
//!   and the proposal records what the census suggests.
//!
//! Every entry also carries a byte budget, which the daily census
//! (cairn/5588) checks.
//!
//! # The evictor
//!
//! [`run_pass`] applies each [`Eviction`] in turn. One page is a short read
//! that selects up to [`PAGE_ROWS`] rowids (fewer for tables whose rows are
//! large), then one short write that deletes exactly those rowids. Pages are
//! separate transactions, so the checkpoint can fold the logical log between
//! them. When the log has grown past [`EvictorBudget::fold_at_log_bytes`], the
//! pass folds it before the next page, and ends the pass if that fold fails
//! (tenet 1260). A fold the pass asks for under that size, to bound what its
//! own pages will cost, does not end the pass when it fails: the pass keeps
//! paging and retries it later. No delete is an `IN (SELECT ...)` (cairn/5332): the rowids
//! are selected first and bound as a literal list.
//!
//! The journals (`effect_outbox`, `search_outbox`, `message_streams`) are
//! walked in rowid order from the start of the table. Their rows are inserted
//! in time order and `created_at` is stamped once at insert, so the walk stops
//! at the first page whose oldest row was created after the cutoff. Rows the
//! rule keeps that are older than the cutoff, such as a stuck open stream, are
//! stepped over. Once a table has caught up, a pass therefore reads about one
//! window of inflow whatever the table's age, and needs no index on the age
//! column. That matters because the obvious index costs too much to build: the
//! columns sit after a large payload, and building `effect_outbox(state,
//! updated_at)` took 39 s on the 10-30 production clone.
//!
//! A parent whose delete would make the engine walk a child table is deleted
//! with foreign-key enforcement off, after the rule has cleared its children
//! itself in bounded pages ([`UncheckedParent`]). No delete the evictor issues
//! cascades into more rows than its page selected.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;

use super::check_passes;
use super::check_transports;
use super::history_pack;
use crate::storage::{
    CheckpointReport, DbResult, DrainBudget, DrainHolder, LocalDb, MaintenanceRead, RowExt,
    TrackedConnection,
};
use crate::turso::Value;

/// What bounds a table's size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    /// Kept for good. The reason says why that is bounded enough.
    Keep(&'static str),
    /// Deleted with its parent row, by foreign-key cascade or by the parent's
    /// owner delete (job cleanup, issue or project deletion).
    Owned { parent: &'static str },
    /// Moves to the cold tier with resolved history; `owner` builds the move.
    Tiered { owner: &'static str },
    /// Deleted by this module's evictor.
    Evict(Eviction),
    /// Pruned by an existing owner outside this module.
    OwnedBy {
        owner: &'static str,
        rule: &'static str,
    },
    /// No deleting rule yet. `owner` (an issue or thread) holds the decision.
    Undecided {
        owner: &'static str,
        proposal: &'static str,
    },
}

impl Retention {
    /// The rule's class, for grouping tables by what bounds them.
    pub fn kind(&self) -> &'static str {
        match self {
            Retention::Keep(_) => "keep",
            Retention::Owned { .. } => "owned",
            Retention::Tiered { .. } => "tiered",
            Retention::Evict(_) => "evict",
            Retention::OwnedBy { .. } => "owned_by",
            Retention::Undecided { .. } => "undecided",
        }
    }

    /// One line naming what deletes the table's rows, for census reports.
    pub fn summary(&self) -> String {
        match self {
            Retention::Keep(_) => "kept".to_string(),
            Retention::Owned { parent } => format!("deleted with {parent}"),
            Retention::Tiered { owner } => format!("tiered with history ({owner})"),
            Retention::Evict(eviction) => format!("evicted: {}", eviction.name()),
            Retention::OwnedBy { owner, rule } => format!("{rule} ({owner})"),
            Retention::Undecided { owner, .. } => format!("undecided ({owner})"),
        }
    }
}

/// One table's rule and the payload budget the daily census holds it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableRetention {
    pub table: &'static str,
    pub rule: Retention,
    /// Payload megabytes above which the census flags the table.
    pub budget_mb: u32,
}

/// The budget of a table that states none: well above every small table in
/// the 10-30 census, so crossing it is news.
pub const DEFAULT_BUDGET_MB: u32 = 128;

impl TableRetention {
    const fn budget(self, budget_mb: u32) -> Self {
        Self { budget_mb, ..self }
    }
}

const fn rule(table: &'static str, rule: Retention) -> TableRetention {
    TableRetention {
        table,
        rule,
        budget_mb: DEFAULT_BUDGET_MB,
    }
}

const fn keep(table: &'static str, reason: &'static str) -> TableRetention {
    rule(table, Retention::Keep(reason))
}

const fn owned(table: &'static str, parent: &'static str) -> TableRetention {
    rule(table, Retention::Owned { parent })
}

const fn tiered(table: &'static str) -> TableRetention {
    rule(
        table,
        Retention::Tiered {
            owner: "cairn/5586",
        },
    )
}

const fn evict(table: &'static str, eviction: Eviction) -> TableRetention {
    rule(table, Retention::Evict(eviction))
}

const fn owned_by(
    table: &'static str,
    owner: &'static str,
    rule_text: &'static str,
) -> TableRetention {
    rule(
        table,
        Retention::OwnedBy {
            owner,
            rule: rule_text,
        },
    )
}

const fn undecided(
    table: &'static str,
    owner: &'static str,
    proposal: &'static str,
) -> TableRetention {
    rule(table, Retention::Undecided { owner, proposal })
}

const SKELETON: &str = "skeleton: keeps every cairn:// URI resolvable while its history tiers";
const CONFIG: &str = "configuration, bounded by what the operator configures";
const IDENTITY: &str = "identity and credentials; a handful of rows";
const MARKER: &str = "single-row state marker";
const SMALL: &str = "small and slow-growing; the census budget flags it if that changes";
const AUTHORED: &str = "authored content, deleted only by its author or with its project";
const ROLLUP: &str = "rollup: the long-term record history rolls up into";
const SECURITY: &str = "security record, kept for audit";

/// Every table the migrations create, with its rule. Proven exhaustive and
/// free of stale entries by `every_table_has_a_retention_rule`.
pub const TABLE_RETENTION: &[TableRetention] = &[
    owned("job_history_revisions", "jobs"),
    owned("message_replacements", "jobs"),
    owned("branch_conflict_clock", "projects"),
    owned("branch_conflict_episodes", "projects"),
    owned("upstream_sync_episodes", "projects"),
    owned("pr_conflict_probes", "projects"),
    rule("resource_notices", Retention::Keep("authored standing notices, one row per project/resource/author; authors clear or replace")), 
    owned("main_incident_sources", "projects"),
    owned("main_incident_budget", "projects"),
    owned("main_incidents", "projects"),
    owned("main_incident_fixes", "projects"),
    owned("main_incident_evidence", "projects"),
    // The merge queue: a few rows per landed PR, and one state row per project.
    owned("merge_queue_entries", "projects"),
    owned("merge_queue_batches", "projects"),
    owned("merge_queue_batch_members", "projects"),
    owned("merge_queue_batch_lanes", "projects"),
    owned("merge_queue_events", "projects"),
    owned("merge_queue_outbox", "projects"),
    owned("merge_queue_project_state", "projects"),
    owned("merge_queue_incidents", "projects"),
    // One row per ejected entry whose repair opened.
    owned("merge_queue_fixes", "projects"),
    // Whole-machine leases: a few rows per lease acquired, released or not.
    owned("executor_leases", "projects"),
    // One row per previewed branch, and the preview instrument's events.
    owned("previews", "projects"),
    owned("preview_events", "projects"),
    // One capture pass per branch: recording a pass deletes the branch's older ones.
    owned("preview_captures", "projects"),
    // Phase 1 Check-In risk shadow evaluations and append-only outcome witnesses.
    owned("check_in_risk_evaluations", "projects"),
    owned("check_in_risk_outcomes", "projects"),
    // Skeleton: small rows that make URIs resolve.
    keep("projects", SKELETON),
    keep("issues", SKELETON),
    keep("issue_endorsements", "authored thread endorsement stamps"),
    keep("issue_endorsement_events", "immutable endorsement reciprocity evidence"),
    keep("jobs", SKELETON),
    keep("runs", SKELETON),
    // Inline and refused batches have no other durable lifecycle record.
    keep("run_batch_requests", SKELETON),
    // The last number each scope handed out; dropping one would reuse numbers
    // that old addresses still name.
    keep("address_counters", SKELETON),
    keep("sessions", SKELETON),
    keep("turns", SKELETON),
    owned("cut_resume_ledger", "turns"),
    owned("cut_resume_pack_backfill", "turns"),
    keep("threads", SKELETON),
    owned("thread_intent", "threads"),
    owned("thread_journal", "threads"),
    owned("thread_headlines", "threads"),
    owned("thread_grant_writes", "threads"),
    owned("thread_objects", "threads"),
    keep("camps", SKELETON),
    keep("merge_requests", SKELETON),
    // About 0.15 GB once snapshots name their skills' prompts by sha256
    // (cairn/7805); 1.66 GB on the 11-29 store before the sharing walk.
    keep(
        "executions",
        "skeleton; delegated packets live in their own table (cairn/5597) and skill prompts in snapshot_skill_prompts (cairn/7805)",
    )
    .budget(1_200),
    keep(
        "snapshot_skill_prompts",
        "one row per distinct skill prompt text execution snapshots name: bounded by skill revisions, about 1 MB for the 11-29 store's newest 1,500 executions",
    )
    .budget(32),
    keep("workspaces", "structural root"),
    keep("cairn_schema_migrations", "the migration ledger"),
    // History that moves to the content store: archived by the evictor once
    // its pack is proven (`history_pack::evict`), and read from the pack after.
    evict("events", Eviction::PackedHistory).budget(8_000),
    // Packed with their execution but kept hot: time composition reads their
    // spans over windows of any length (`history_pack::evict`).
    tiered("tool_invocations").budget(256),
    tiered("tool_invocation_runs"),
    tiered("turn_embeddings").budget(1_024),
    // Evicted with its execution but not packed: a rebuildable cache, as every
    // history pack's manifest states.
    // The header is a few KB per session; the bars live in its chunks, which go
    // with it by cascade.
    tiered("session_skyline_cache").budget(64),
    owned("session_skyline_cache_chunks", "session_skyline_cache").budget(704),
    keep("session_skyline_watermarks", "persistent session mutation identity, including deletion tombstones"),
    keep("skyline_vibe_mutations", "last vibe mutation per session/event, including deletion tombstones"),
    keep(
        "execution_history",
        "pointers: an execution's base/tip and its range pack's hash; the pack lives in the archive",
    )
    .budget(16),
    owned_by(
        "archival_blobs",
        "cairn-core archival::offload",
        "drains into the file archive; dropped once production reports it empty",
    ),
    evict("event_read_tokens", Eviction::PackedHistory),
    evict("event_vibes", Eviction::PackedHistory),
    // Evicted here.
    evict("effect_outbox", Eviction::DoneOutbox).budget(64),
    evict("search_outbox", Eviction::AppliedSearchOutbox).budget(32),
    evict("message_streams", Eviction::TerminalStreams).budget(64),
    evict("message_stream_chunks", Eviction::TerminalStreams).budget(256),
    evict("codemap_cache", Eviction::InvalidatedCodemaps),
    evict("artifacts", Eviction::SupersededArcVersions).budget(768),
    evict("agent_waits", Eviction::SettledWaits).budget(64),
    evict("codex_watchdog_lifecycle", Eviction::WatchdogLifecycle).budget(256),
    // The notification center's entries: open ones and owed debts are kept;
    // resolved ones go once the center's seven-day view has passed them.
    evict("operator_notifications", Eviction::ResolvedNotifications).budget(32),
    // A few rows per install that takes a declared regenerable path, each a
    // few kilobytes at most (a failure keeps a 4,000-character output tail).
    evict("branch_regenerations", Eviction::SettledRegenerations).budget(16),
    // Project metrics (cairn/8648): definitions are small and authored, kept
    // with their project, retired ones included; their readings are kept at
    // full resolution for a year of observed time, about 105,000 rows a year
    // for one metric read every five minutes.
    owned("metrics", "projects").budget(16),
    evict("metric_readings", Eviction::OldMetricReadings).budget(256),
    evict("metric_alert_events", Eviction::OldMetricAlertEvents).budget(128),
    // The object-plane grant journal (cairn/8794): a row per grant issued,
    // served, refused or fallen back from, so its size follows fetch traffic.
    // Authorization evidence, but evicted at 14 days rather than kept like
    // `authorization_events`: a grant lives ten minutes.
    evict("object_grant_events", Eviction::ObjectGrantEvents).budget(256),
    // Stored searches (cairn/9031, cairn/9051): one row per ranked or web
    // search, with its phases, its query and, when blended, its query vector
    // (dims x 4 bytes), and up to 100 result addresses in `search_results`
    // (about 90 bytes each, so about 9 KB a search). Both follow search
    // traffic and are kept 30 days, enough for a week's percentiles, the
    // success windows read from them, and a stored search's useful life.
    evict("search_reads", Eviction::SearchReads).budget(64),
    // The filing receipt (cairn/9058): a row per filed issue, and at most
    // three candidates under it, kept 180 days so live precision can be read
    // over a few months of filings as the gate is tuned.
    evict("issue_filing_lookups", Eviction::FilingLookups).budget(64),
    owned("issue_filing_candidates", "issue_filing_lookups").budget(64),
    // One row per duplicate closure, kept for the life of both issues: the
    // measure of the receipt reads every one.
    owned("issue_duplicate_resolutions", "issues").budget(64),
    evict("outbound_calls", Eviction::OutboundCalls).budget(64),
    // What each run batch ran, for re-running it by handle: one row per batch
    // (about 75,000 a week on 12-15), most well under a kilobyte, each capped
    // at 256 KiB of payload.
    evict("run_batch_payloads", Eviction::StaleBatchPayloads).budget(256),
    evict("search_results", Eviction::SearchReads).budget(64),
    // JavaScript cell state (cairn/9635): at most 128 keys and 1 MiB per job
    // or thread, kept 30 days past its last update and deleted with its owner
    // by cascade; the guard is one small row per owner.
    evict("js_cell_state", Eviction::IdleJsCellState).budget(256),
    evict("js_cell_state_owners", Eviction::IdleJsCellState).budget(4),
    keep(
        "search_id_watermark",
        "one row: the highest search id ever reserved, so a kept search's address is never minted twice",
    ),
    // An issue's success criteria (cairn/8651): a handful per issue, each
    // carrying its baseline and verdict as numbers, kept for the life of the
    // issue with no eviction, so calibration can be read over all of them.
    owned("issue_criteria", "issues").budget(16),
    // Durable measurement history keeps the since-recording health count true.
    owned("replay_comparisons", "projects"),
    // Pruned by their own owners.
    owned_by(
        "executor_reach_history",
        "cairn-core fleet::runner_events",
        "one latest report and endpoint union per machine; deleted on enrollment removal",
    ).budget(16),
    owned_by(
        "runner_events",
        "cairn-core fleet::runner_events",
        "14 days or 200,000 rows; request subscription adoption events: 30 days",
    ),
    keep("backup_instance", MARKER),
    owned_by(
        "backup_runs",
        "cairn-db storage::backups::prune_runs",
        "rows older than 90 days, at each backup scheduler start",
    ),
    owned_by(
        "fact_log",
        "cairn-db storage::fact_log::prune",
        "per-source retention",
    ),
    owned_by(
        "fact_log_wakes",
        "cairn-db storage::fact_log::prune_wakes",
        "closed wakes",
    ),
    owned_by(
        "delivery_receipts",
        "cairn-db storage::fact_log::prune_receipts",
        "settled receipts past the fact log's default retention; request settlement receipts last for the recipient job",
    ),
    owned_by(
        "page_calls",
        "cairn-core pages::log",
        "newest N calls per page",
    ),
    owned_by(
        "command_outcome_history",
        "cairn-core fleet::reliability",
        "finished-at window",
    ),
    owned_by(
        "service_log",
        "cairn-core project_services::log",
        "newest 5,000 rows per service",
    ),
    owned_by(
        "model_requests",
        "cairn-db storage::served_api",
        "rows older than MODEL_REQUEST_RETENTION_MS (90 days), on each insert",
    ),
    owned_by(
        "usage_window_readings",
        "cairn-db storage::usage_readings",
        "rows older than 60 days and outside the last 8 resets per (account, window), pruned on each insert",
    )
    .budget(32),
    owned_by(
        "response_invocations",
        "cairn-db storage::response_invocations",
        "newest RESPONSE_INVOCATION_RETENTION per response",
    ),
    owned_by(
        "route_firings",
        "cairn-db storage::route_firings",
        "newest ROUTE_FIRING_RETENTION per route",
    ),
    owned_by(
        "ref_store_samples",
        "cairn-core vcs_maintenance",
        "measurements older than its RETENTION",
    ),
    owned_by(
        "ingress_events",
        "cairn-core ingress::prune_events",
        "the fact log's ingress window",
    ),
    owned_by(
        "vibe_axis_samples",
        "cairn-core embeddings::vibe_recompute",
        "replaced on recompute",
    ),
    owned_by(
        "queued_messages",
        "cairn-core messages::queued",
        "deleted on delivery",
    ),
    owned_by(
        "executor_preparation_refusals",
        "cairn-core fleet::preparation",
        "cleared when the executor prepares",
    ),
    owned_by(
        "workspace_config_cadence_passes",
        "cairn-core execution::checks_main::config_publication",
        "retained config transition evidence for incident replay; removed with project",
    ),
    owned_by(
        "workspace_config_cadence",
        "cairn-core execution::checks_main::config_publication",
        "one cursor per project, removed with its project",
    ),
    owned_by(
        "turn_end_tails_owed",
        "cairn-core orchestrator::lifecycle::turn_end_tail",
        "deleted when its tail ends; boot replays or drops the rest, and drops any older than a week",
    ),
    owned_by(
        "main_cadence_interruptions",
        "cairn-core execution::checks_main",
        "cleared when the cadence resumes",
    ),
    owned_by(
        "main_cadence_restart_streaks",
        "cairn-core execution::checks_main::restart_streaks",
        "cleared by the lane's next complete row",
    ),
    owned_by(
        "check_lane_adoptions",
        "cairn-core storage::check_lane_adoptions::prune",
        "settled claims (recorded, lost, cancelled) 7 days after their last update once every waiter has settled; open claims are kept until adopted, never by age",
    ),
    owned("check_lane_adoption_waiters", "check_lane_adoptions"),
    owned_by(
        "node_scratches",
        "cairn-core node_scratch::lifecycle",
        "deleted when the scratch's owner resolves",
    ),
    owned_by(
        "execution_outputs",
        "cairn-core execution_outputs::prune",
        "files roll FIFO under each root's byte budget or expire after settlement and issue resolution; live and pinned captures are protected, and current owners keep eviction metadata",
    )
    .budget(16),
    owned_by(
        "node_scratch_replicas",
        "cairn-core node_scratch::owner",
        "deleted with its scratch",
    ),
    owned_by(
        "workflow_call",
        "cairn-workflow journal",
        "deleted with its workflow run",
    ),
    owned_by(
        "replay_cost_samples",
        "cairn-core orchestrator::base_advance::replay_cost::record_sample",
        "the newest 500 samples per project, trimmed on every insert",
    )
    .budget(32),
    owned_by(
        "replay_timeout_blockers",
        "cairn-core orchestrator::base_advance::replay_cost",
        "at most one coordinate's rows per branch: rows at another head or base are deleted on \
         the next lookup, and an install of the branch deletes all of them",
    ),
    owned_by(
        "storage_census",
        "cairn-db storage::census::record",
        "the newest KEPT_CENSUSES censuses",
    )
    .budget(32),
    // Undecided, each with an owner (the tables cairn/5585's census named).
    undecided(
        "branch_advance_acceptances",
        "cairn/5387",
        "keep until the branch is deleted AND no remote history can still need a dropped-commit \
         claim; pruning when origin first passes head_after is unsound, since origin can be \
         rewritten later",
    ),
    undecided(
        "cas_cache",
        "cairn/4648",
        "not a cache on a private database: 99% of rows (944 of 949 MB on 10-30) are the \
         authoritative bytes of local attachments; only rows 4648's reference inventory \
         proves unreferenced may go",
    )
    .budget(1_024),
    evict("check_result_cache", Eviction::OldCheckCache).budget(1_400),
    evict("check_result_observations", Eviction::OldCheckObservations).budget(256),
    // About 3 KB a settled write request once its waves deliver, and a few
    // thousand a day; before cairn/7747 each carried 1.7-2.8 MB of launch
    // transport and the table reached 10.7 GB in 42 hours.
    evict("check_requests", Eviction::SettledCheckRequests).budget(64),
    evict("write_check_waves", Eviction::SettledCheckRequests).budget(32),
    // A write-check lane's launch transport, once per distinct content, held
    // only while an open request or undelivered wave may launch from it
    // (cairn/8783). Owners release their edges as they settle or deliver,
    // collecting what they held last; the rule is the backstop.
    evict("check_transport_owners", Eviction::UnownedCheckTransports).budget(4),
    evict("check_transport_pins", Eviction::UnownedCheckTransports).budget(1),
    evict("check_transport_payloads", Eviction::UnownedCheckTransports).budget(64),
    // A row that is not a plain pass goes with its observation by cascade; the
    // plain-pass rows recorded before cairn/7717 are folded into
    // `check_observation_passes` and deleted by the backlog walk (cairn/8866),
    // which this rule and a startup task share.
    evict("check_test_results", Eviction::PlainPassTestResults).budget(1_100),
    // One row per observation: a bitmap over the roster and a byte per pass.
    owned("check_observation_passes", "check_result_observations"),
    // One short row per distinct test id a check has ever reported.
    owned("check_test_roster", "projects"),
    owned("check_deferred_tests", "check_result_observations"),
    owned("check_audit_findings", "check_result_observations"),
    owned("check_result_commit_aliases", "check_result_observations"),
    owned("check_result_workspace_aliases", "check_result_observations"),
    owned("check_main_promotions", "check_result_observations"),
    owned("check_main_filtered_receipts", "check_result_observations"),
    owned("check_observation_relabels", "check_result_observations"),
    undecided(
        "runtime_admission_requests",
        "cairn://p/cairn/execution",
        "delete settled requests 30 days after they settle; prepared launches and calls cascade",
    ),
    owned("prepared_ordinary_launches", "runtime_admission_requests").budget(384),
    keep(
        "host_network_episodes",
        "one short row per confirmed outage of this machine's network route",
    ),
    owned("host_offline_relaunches", "runs"),
    owned("prepared_runtime_calls", "runtime_admission_requests"),
    // A week of settled entries plus the live ones. Unmeasured since the
    // journal stopped repeating snapshots (cairn/7252): at 65-185k state rows
    // a day of about 400 B, a week is 0.2-0.5 GB, so this leaves headroom.
    evict("execution_queue", Eviction::SettledQueueEntries).budget(1_024),
    evict(
        "execution_queue_closed_incarnations",
        Eviction::SettledQueueEntries,
    ),
    // One row of about 100 B per live issue execution on this runner, plus
    // the finished ones a queue pass has not reached yet.
    evict("run_queue", Eviction::FinishedRunQueueEntries).budget(16),
    keep("queue_overrides", "authored queue audit; replay IDs survive payload archival").budget(16),
    // One row per subscription account paced work has run on, rewritten in
    // place: bounded by the accounts the operator configures.
    keep("paced_account_drains", "one row per paced subscription account, rewritten in place").budget(1),
    evict("queue_placements", Eviction::QueueEvidence).budget(64),
    owned_by("queue_coverage", "run queue", "paged after 30 days without observations"),
    owned_by("queue_decisions", "run queue", "paged retention after 30 days, preserving current loss evidence and referenced observations"),
    owned("queue_seat_losses", "queue_decisions"),
    owned_by("queue_thread_pressure", "run queue", "30 days of history plus the latest observation per runner and thread"),
    owned_by("queue_unseated_wakes", "run queue", "kept while open and for 30 days after seating or cancellation"),
    owned_by("queue_turn_stop_outbox", "run queue", "published stops are cleaned after 30 days; undelivered evidence is retained"),
    owned_by("queue_turn_stops", "run queue", "paged retention after 30 days"),
    evict("queue_comparisons", Eviction::QueueEvidence).budget(128),
    keep("queue_summary_cursors", "two fixed fair passive-summary scan cursors").budget(1),
    evict("queue_placement_jobs", Eviction::QueueEvidence).budget(16),
    owned_by("queue_position_locks", "queue authority", "retired with confirmed membership removal, including team executions").budget(4),
    // One row per resolved issue or resolution-cancelled turn whose clean-up
    // is still owed; the settlement retry deletes the ones it finishes.
    evict("resolution_cleanups", Eviction::GoneResolutionCleanups).budget(16),
    // A few rows of about 1 KB per re-verify the operator starts.
    evict("inference_pin_moves", Eviction::EndedPinMoves).budget(4),
    undecided(
        "job_file_activity",
        "cairn://p/cairn/performance",
        "delete with its job; no foreign key carries it today",
    ),
    // Deleted with their parent.
    owned("operator_deliveries", "jobs"),
    owned("artifact_reads", "jobs"),
    owned("task_stops", "jobs"),
    owned("task_parks", "jobs"),
    owned("parent_wakes", "jobs"),
    owned("attention_pushes", "jobs"),
    owned("attention_read_cursors", "jobs"),
    owned("checkpoint_command_cache", "jobs"),
    owned("checkpoint_runs", "jobs"),
    owned("file_changes", "jobs"),
    owned("job_artifact_inputs", "jobs"),
    owned("job_browsers", "jobs"),
    owned("job_repls", "jobs"),
    owned("job_terminals", "jobs"),
    owned("provider_limit_holds", "jobs"),
    owned("suppressed_wakes", "jobs"),
    owned("run_batch_detached", "jobs"),
    owned("run_batch_adopted_outcomes", "jobs"),
    owned("todos", "jobs"),
    owned("turn_end_check_attempts", "jobs"),
    owned("check_compile_holds", "jobs"),
    owned("wake_subscriptions", "jobs"),
    owned("thread_compaction_entries", "jobs"),
    owned("thread_compaction_marks", "jobs"),
    owned("thread_compactions", "jobs"),
    owned("thread_era_children", "jobs"),
    owned("thread_eras", "jobs"),
    owned("ask_conditions", "jobs"),
    owned("repl_exchanges", "job_repls"),
    owned("codex_watchdog_leases", "sessions"),
    owned("watchdog_give_up_notices", "runs"),
    owned("permission_requests", "runs"),
    owned("prompts", "runs"),
    owned("write_replay_ledger", "runs"),
    owned("action_runs", "executions"),
    owned("artifact_content", "executions"),
    owned("condition_evaluations", "executions"),
    // Kept with their execution, finished or not: an archived execution's
    // packets are what its delegated children's lineage reads.
    owned("delegated_packets", "executions"),
    owned("execution_gates", "executions"),
    // The judgment thread's labels: kept as long as the execution they
    // describe, and deleted with it.
    owned("recipe_resolutions", "executions"),
    owned("execution_agent_edits", "executions"),
    // One row per distinct recipe set a project's resolutions chose among.
    owned("recipe_option_sets", "projects"),
    owned("execution_trigger_sources", "executions"),
    owned("pr_node_port_fires", "executions"),
    owned("pr_publish_attempts", "action_runs"),
    // An operator request's rows name no merge request (merge_request_id is
    // NULL, and a NULL never cascades), so they live as long as their project.
    owned("merge_attempt_events", "merge_requests"),
    // One row per resolution, a few kilobytes since lane_snapshot stopped
    // copying the execution snapshot (cairn/6257); the merge-time lane record
    // is provenance and lives as long as its merge request.
    owned("pr_resolution_attributions", "merge_requests").budget(32),
    // One row per head submitted for review, a few per PR.
    owned("pr_submissions", "merge_requests"),
    owned("human_base_merge_policy_events", "projects"),
    owned("doc_references", "issues"),
    owned("issue_labels", "issues"),
    owned("issue_workspaces", "issues"),
    owned("message_recipients", "messages"),
    owned("thread_read_positions", "threads"),
    owned("headline_read_cursors", "threads"),
    // One row per former address, deleted when another thread takes the name
    // or with its thread.
    owned("thread_address_aliases", "threads"),
    // One row per move, which is rare; kept as long as its thread.
    owned("thread_moves", "threads"),
    owned("parent_headline_cursors", "threads"),
    owned("thread_services", "threads"),
    owned("thread_db_grants", "threads").budget(16),
    owned("service_schedules", "projects"),
    // Thread-owned durable buckets (tenet 1551): a few rows per bucket, kept
    // until its thread deletes it and gone with the thread.
    owned("buckets", "threads").budget(16),
    // One attributed row per act on a bucket path, binding or tombstone. The
    // history is kept by design; what bounds it is its bucket's lifetime, and
    // so its owner thread's.
    owned("bucket_objects", "buckets").budget(64),
    // The install's content-addressed blob inventory (no project: blobs are
    // shared by every bucket) and the upload leases that shield a blob from
    // collection. Bucket GC owns both, beside the bytes in the blob backend.
    owned_by(
        "bucket_blobs",
        "cairn-core buckets::gc",
        "a blob no binding head or unexpired lease names is claimed, its bytes deleted, then its row",
    )
    .budget(16),
    owned_by(
        "bucket_uploads",
        "cairn-core buckets::gc",
        "leases past expires_at plus the collection grace",
    )
    .budget(16),
    owned("wake_conditions", "threads"),
    owned("wake_measures", "threads"),
    owned("wake_schedules", "threads"),
    owned("jj_reconcile_incoming_files", "jj_reconcile_intents"),
    owned("jj_reconcile_items", "jj_reconcile_intents"),
    owned("tenet_evidence", "tenet_evidence_events"),
    owned("tenet_supersessions", "tenets"),
    owned("tenet_revisions", "tenets"),
    // Kept: authored, configuration, identity, rollups and small state.
    keep("comments", AUTHORED),
    keep("messages", AUTHORED).budget(256),
    keep("posts", AUTHORED),
    keep("operator_messages", AUTHORED),
    keep("post_comments", AUTHORED),
    keep("tenets", AUTHORED),
    keep("tenet_ruling_imports", AUTHORED),
    keep("tenet_evidence_events", AUTHORED),
    keep(
        "token_forecast_labels",
        "calibration labels: the token forecast refit's reproducible input, one row per issue and answerer version",
    )
    .budget(64),
    keep(
        "token_forecast_calibrations",
        "calibration history: one row per weekly refit",
    )
    .budget(16),
    keep(
        "token_forecast_spend",
        "the backfill's spend ledger: one small row per model call, bounded by the issues there are to label",
    )
    .budget(16),
    keep(
        "check_in_risk_calibrators",
        "Check-In risk joint calibrator specs: one small row per fitted calibrator version",
    )
    .budget(16),
    keep(
        "attachments",
        "authored attachments; their bytes live in cas_cache",
    ),
    keep(
        "image_refs",
        "authored images; their bytes live in cas_cache",
    ),
    keep("labels", CONFIG),
    keep("action_configs", CONFIG),
    keep("skill_configs", CONFIG),
    keep("config_disables", CONFIG),
    keep("inference_profiles", CONFIG),
    keep("inference_deployments", CONFIG),
    keep("inference_machines", CONFIG),
    keep("model_pool_preferences", CONFIG),
    keep(
        "publications",
        "one row per publication: a manual start or a twelve-hourly heartbeat, a few a day",
    ),
    keep(
        "publication_legs",
        "a dozen rows per publication at most (plan, then build and verify per target)",
    ),
    keep("model_pins", "one row per pinned model resident"),
    keep(
        "rebuilds",
        "one row per install rebuild, including its bounded phase journal and receipts; a handful a month on the Mac that rebuilds itself",
    ),
    keep("inference_models", CONFIG),
    keep(
        "pipe_floor_engagements",
        "one row per fresh-pipe floor engagement on this install's hosts, each with a census of a few kilobytes; engagements are rare host events",
    ),
    owned("pipe_floor_releases", "pipe_floor_engagements"),
    owned_by(
        "inference_verifications",
        "cairn-core orchestrator::inference_verify",
        "the newest verifications per profile and pool, pruned on insert",
    ),
    keep(
        "inference_deployment_state",
        "one row per inference deployment the runner has acted on",
    ),
    owned_by(
        "inference_deployment_loads",
        "cairn-core orchestrator::inference_control",
        "the newest loads per deployment, pruned on insert",
    ),
    keep(
        "inference_requests",
        "placement deletes answered model requests a week after they were answered",
    ),
    keep(
        "inference_generations",
        "one row per profile generation the operator started by hand from Settings > Inference",
    ),
    keep(
        "inference_generated_profiles",
        "one row per inventory profile a generation ever wrote, so origin cannot be erased by rewriting the profile",
    ),
    keep(
        "inference_generation_replacements",
        "one row per generation that regenerates a profile in place, kept so its first accepted draft is checked against exactly what was captured",
    ),
    keep(
        "inference_runs",
        "one row per run of a model on a pool the operator asked for; each ends ready, failed or cancelled and is kept as the record of what was asked",
    ),
    keep(
        "inference_draft_summaries",
        "one row per draft revision a generation wrote (at most three per generation), the summary its operator approval showed",
    ),
    keep(
        "inference_generation_runs",
        "one row per run a generation scopes, kept so erasing the run, job or issue never releases a live process from its scope",
    ),
    keep("ingress_endpoints", CONFIG),
    keep("account", IDENTITY),
    keep("anon_device", IDENTITY),
    keep("account_credential_events", IDENTITY),
    keep("authority_grants", IDENTITY),
    keep("authorization_events", IDENTITY),
    // One row per run citing a standing grant: the operator's record of what
    // ran under each label, the review the tenet moves after the run.
    keep("grant_uses", SECURITY),
    keep("requests", IDENTITY),
    owned("request_requesters", "requests"),
    owned("request_waiting", "request_requesters"),
    keep("request_cohorts", IDENTITY),
    owned("request_cohort_members", "requests"),
    owned("request_attempts", "requests"),
    owned("request_attempt_members", "request_attempts"),
    owned_by("request_facts", "storage::requests::prune", "retain accepted facts and latest 8 versions per cohort"),
    owned_by("request_outbox", "storage::requests::prune", "delivered items expire after 7 days; pending intents retained"),
    owned("request_report_receipts", "request_attempts"),
    // At most one row per parent attempt whose act chains into another kind.
    owned("request_chains", "request_attempts"),
    // At most one row per parent attempt a runner restart carried.
    owned("request_attempt_carries", "request_attempts"),
    // One row per (workspace, scope, name) the operator has supplied: the
    // slot's identity and the grant that binds it, never its value. Bounded by
    // the slots an operator fills by hand, and kept so a slot reference stays
    // stable.
    keep("secret_slots", IDENTITY),
    // One row per upstream pull request a fork project contributes: the
    // operator imports or opens each by hand, so a project holds a handful.
    // Deleted with its project.
    owned("upstream_contributions", "projects"),
    // One row per operator-accepted act on a contribution (adopt, update),
    // each one Touch ID. The record of what was pushed to a PR upstream's
    // reviewers see, deleted with its contribution.
    owned("upstream_contribution_acts", "upstream_contributions"),
    // At most one row per round of a contribution whose PR upstream settled:
    // Cairn's resolution of that round's steward and whether its filer was
    // told. Rounds are filed by hand, so a contribution holds a handful.
    // Deleted with its contribution.
    owned("upstream_contribution_settlements", "upstream_contributions"),
    owned("upstream_contribution_activity", "upstream_contributions"),
    owned("upstream_contribution_sources", "upstream_contributions"),
    owned("fork_landing_upstreams", "projects"),
    owned("upstream_ledger_cursors", "projects"),
    owned("upstream_ledger_coverage", "projects"),
    // A handful of rows per year: one per escrow or restore act the operator
    // performs by hand on the desktop. The record of who could reach every
    // stored secret, so kept.
    keep("secret_store_escrow_events", IDENTITY),
    // One row per desktop save of storage settings: who changed where the
    // installation's data lives, or reduced its backups, and how verified.
    keep("storage_settings_events", IDENTITY),
    // One row per security key the operator enrolls by hand. Revoked keys are
    // tombstones kept so old acceptances that name them stay explicable.
    keep("security_keys", IDENTITY),
    // At most one enrollment and one revocation per key.
    keep("security_key_events", IDENTITY),
    // One row per physical key tap the runner issued a challenge for: human
    // paced, at most one open per installation and operator credential.
    keep("security_key_ceremonies", IDENTITY),
    // One row per key-verified acceptance; explains old acceptances.
    keep("security_key_proofs", IDENTITY),
    // One row per key-authorized secret-store act; explains its journal entry.
    keep("security_key_effect_claims", IDENTITY),
    // At most one pending forced removal per Mac key, requested by hand on a
    // lost key; kept to explain the revocation it caused or why it was
    // cancelled.
    keep("mac_key_forced_removals", IDENTITY),
    keep("served_api_clients", IDENTITY),
    keep("subscription_periods", IDENTITY),
    keep("github_app", IDENTITY),
    keep("github_installations", IDENTITY),
    keep("relay_channel", IDENTITY),
    keep("executor_enrollment_grants", IDENTITY),
    keep("executor_enrollments", IDENTITY),
    keep("operator_notification_dismissals", IDENTITY),
    keep("camp_read_cursors", IDENTITY),
    keep("disclosure_incidents", SECURITY),
    keep("disclosure_actions", SECURITY),
    keep("disclosure_affected_records", SECURITY),
    keep("quarantined_records", SECURITY),
    keep("token_rollup", ROLLUP),
    keep("token_rollup_runs", ROLLUP),
    keep("tool_analytics_hourly", ROLLUP),
    keep("run_activity_minutes", ROLLUP),
    keep(
        "resource_embeddings",
        "expensive per-resource vectors, one per resource",
    )
    .budget(192),
    // Configured-check and submitter identities are bounded by command-key
    // cardinality; ad-hoc compile identities, minted from free-form agent
    // command lines, are aged out by the rule.
    evict("command_resource_profiles", Eviction::AdHocCommandProfiles),
    keep(
        "suite_memory_evidence",
        "bounded by suite and machine-context cardinality; one high-water row each",
    ),
    keep(
        "memory_kill_events",
        "causal memory-kill audit history, retained independently of resettable aggregates; unpruned, one row per recorded kill observation, so growth is bounded by how often the kernel kills Cairn's work",
    ),
    keep(
        "resident_kills_learned",
        "pruned to two days of out-of-memory kills as rows are added",
    ),
    evict("command_duration_profiles", Eviction::AdHocCommandProfiles),
    keep(
        "command_contention_profiles",
        "bounded by command-key cardinality; samples capped in the row",
    ),
    keep("analytics_rollup_backfill_state", MARKER),
    keep("app_boot_state", MARKER),
    keep("archival_backfill_state", MARKER),
    keep(
        "search_backfills",
        "one cursor row per search backfill a migration seeds; a handful of rows",
    ),
    keep("archival_progress", "one row per maintenance pass"),
    keep(
        "archive_remote_migration",
        "one row: the archive's S3 migration totals",
    ),
    keep(
        "history_tier",
        "the catalog of history packs: the only list of them, and what sends reads to one",
    ),
    keep(
        "history_tier_runs",
        "the catalog of history packs, by run: the read seam's source lookup",
    ),
    keep(
        "history_tier_sessions",
        "the catalog of history packs, by session: the read seam's source lookup for sessions and run-less turns",
    ),
    keep("delegated_packet_backfill_state", MARKER),
    keep("cached_result_slimming_state", MARKER),
    keep("merge_request_changed_files_backfill_state", MARKER),
    keep("skill_prompt_sharing_state", MARKER),
    keep("check_pass_backlog_state", MARKER),
    keep(
        "search_source_cursors",
        "one row per external search source and scope",
    ),
    keep("attention_push_retirement_backfill", MARKER),
    keep("embedding_state", MARKER),
    keep("integrity_sweep_state", MARKER),
    keep("main_cadence_backstop", MARKER),
    keep("trigger_accumulator_state", MARKER),
    keep("runtime_admission_cursors", MARKER),
    keep("runtime_admission_host_guard", MARKER),
    keep(
        "codex_pool_servers",
        "bounded by the servers of one boot: startup orphan reconciliation deletes every earlier boot's rows",
    ),
    keep("channel_cursor", MARKER),
    keep("route_decision_feedback_cursor", MARKER),
    keep(
        "route_decision_feedback",
        "the decision-route label set: one row per event, route, node and recipient, swept on project delete",
    ),
    keep("ci_logs_cache", "refetchable CI logs; empty on 10-30"),
    keep("vibe_axes", SMALL),
    keep("session_positions", SMALL),
    keep("feed_cursors", SMALL),
    keep("discord_surface", SMALL),
    keep("channel_outbound", SMALL),
    keep("channel_state_card", SMALL),
    keep("channel_inbound", SMALL),
    keep("channel_conversation_binding", SMALL),
    keep("channel_ask_resolution", SMALL),
    keep("channel_ask_action", SMALL),
    keep("compile_facts", SMALL),
    keep("execution_supersessions", SMALL),
    keep("executor_repairs", SMALL),
    keep("held_publications", SMALL),
    keep("jj_reconcile_intents", SMALL),
    keep("jj_reconcile_quarantines", SMALL),
    keep("jj_branch_recoveries", SMALL),
    keep("branch_catch_up_modes", SMALL),
    keep("branch_catch_up_events", SECURITY),
    // What an approved path actually ran, and under what confinement.
    keep("machine_service_launches", SECURITY),
    keep("job_presence", SMALL),
    keep("landing_allocations", SMALL),
    keep("pending_injections", SMALL),
    // At most one row per job or thread, deleted with either by cascade.
    keep("placement_defaults", SMALL),
    keep("project_learned_requirements", SMALL),
    // One row per trusted project.
    keep("project_library_trust", SMALL),
    keep("purpose_debts", SMALL),
    keep("ref_store_maintenance", SMALL),
    keep("resource_surfacings", SMALL),
    keep("workflow_journal", SMALL),
    keep("workflow_progress", SMALL),
    keep("workflow_run", SMALL),
    keep(
        "executor_absence_incidents",
        "one latest state per machine, preserving absence facts after enrollment removal",
    ).budget(16),
    keep(
        "executor_absence_notices",
        "durable transition keys prevent notice replay; at most four notices per absence episode",
    ).budget(16),
];

/// The rule for `table`, if it has one.
pub fn retention_for(table: &str) -> Option<&'static TableRetention> {
    TABLE_RETENTION
        .iter()
        .find(|entry| entry.table == table)
        .or_else(|| is_thread_namespace(table).then_some(&THREAD_NAMESPACE_RETENTION))
}

/// Whether a schema name belongs to the runtime thread family. This matches
/// the family even for unregistered names; only the registry proves ownership.
pub fn is_thread_namespace(name: &str) -> bool {
    name.strip_prefix("thread_obj_")
        .and_then(|suffix| suffix.as_bytes().first())
        .is_some_and(u8::is_ascii_digit)
}

static THREAD_NAMESPACE_RETENTION: TableRetention = owned("thread_obj_<n>", "threads");

/// Every table `db` holds, as `sqlite_master` lists it, less the engine's own.
/// Runtime tables stay in the inventory; callers classify them by family.
pub async fn table_names(db: &LocalDb) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT name FROM sqlite_master WHERE type = 'table' \
         AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso%'",
        (),
        |row| row.text(0),
    )
    .await
}

/// How [`TABLE_RETENTION`] covers a set of tables.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct RetentionAudit {
    /// Tables in the set that have no rule.
    pub unruled: Vec<String>,
    /// Rules for tables not in the set.
    pub stale: Vec<&'static str>,
    /// Tables with more than one rule.
    pub duplicated: Vec<&'static str>,
}

/// Audit the registry against `tables`. Over the tables the migrations create,
/// a clean audit is the registry's invariant (`every_table_has_a_retention_rule`).
pub fn audit(tables: &BTreeSet<String>) -> RetentionAudit {
    let mut seen = BTreeSet::new();
    let mut audit = RetentionAudit::default();
    for entry in TABLE_RETENTION {
        if !seen.insert(entry.table) {
            audit.duplicated.push(entry.table);
        }
        if !tables.contains(entry.table) {
            audit.stale.push(entry.table);
        }
    }
    audit.unruled = tables
        .iter()
        .filter(|table| !seen.contains(table.as_str()) && !is_thread_namespace(table))
        .cloned()
        .collect();
    audit
}

/// [`audit`] of the tables one database holds. Only `unruled` speaks for a
/// single database: a rule for a table only the other lineage creates shows
/// here as `stale`.
pub async fn audit_tables(db: &LocalDb) -> DbResult<RetentionAudit> {
    Ok(audit(&table_names(db).await?.into_iter().collect()))
}

/// The most rows one evictor write deletes.
pub const PAGE_ROWS: usize = 500;

/// How often the orchestrator runs a pass.
pub const PASS_INTERVAL: Duration = Duration::from_secs(10 * 60);

const DAY_S: i64 = 86_400;

/// The history window when the caller states none: `archive.hotWindowDays`'s
/// default.
pub const DEFAULT_HISTORY_WINDOW_S: i64 = 30 * DAY_S;
/// Done outbox entries older than this are gone.
const DONE_OUTBOX_AGE_S: i64 = DAY_S;
/// Applied search-outbox entries older than this are gone.
const APPLIED_SEARCH_OUTBOX_AGE_S: i64 = DAY_S;
/// A finalized or aborted stream's content lives in its event; the stream row
/// and its chunks go this long after it ends.
const TERMINAL_STREAM_AGE_S: i64 = DAY_S;
/// Invalidated code maps older than this are gone, except each project's
/// newest map.
const INVALIDATED_CODEMAP_AGE_S: i64 = DAY_S;
/// Versions of an arc document kept per thread job. Every patch stores the
/// whole document again, and only the newest version is read, except a
/// version a consumer pinned in `job_artifact_inputs`, which is always kept.
pub const ARC_VERSIONS_KEPT: i64 = 5;

/// Code-map rows are about 1 MB each, and Turso reads a whole record to read
/// any column of it, so this rule walks and deletes a few rows at a time: on
/// the 10-30 clone a 500-row walk took 1 s at p50 and 6.5 s at worst, and
/// folding 1,403 deleted maps took 144 s.
const CODEMAP_PAGE_ROWS: usize = 4;
const CODEMAP_WALK_ROWS: usize = 2 * CODEMAP_PAGE_ROWS;
/// Arc versions reach 0.5 MB each; this keeps one write near 4 MB.
const ARC_PAGE_ROWS: usize = 8;
/// Arc chains examined per chain read.
const ARC_CHAIN_BATCH: i64 = 64;
/// A settled wait is read only while a resume or replay of its turn can reach
/// it: a parked turn resumes within the batch ceiling (6 h) or at the next
/// boot. A week is far past both.
const SETTLED_WAIT_AGE_S: i64 = 7 * DAY_S;
/// Routine watchdog evidence lasts a week; every other kind lasts a month.
/// Both windows must exceed RECOVERY_SUCCESSOR_WINDOW_SECS (30 minutes):
/// reserve_watchdog_successor counts recent successor_reserved rows to enforce
/// the live recovery budget. Older evidence is forensic, not recovery state.
const WATCHDOG_ROUTINE_AGE_S: i64 = 7 * DAY_S;
/// The notification center shows a resolved entry for seven days after its
/// cause resolved; past that no read returns it.
const RESOLVED_NOTIFICATION_AGE_S: i64 = 7 * DAY_S;
/// A metric reading is kept at full resolution for a year of observed time
/// (`metric_readings.at_ms`); a criterion window older than that has no
/// evidence left to judge.
pub const METRIC_READING_AGE_S: i64 = 365 * DAY_S;

pub(crate) fn metric_history_cutoff_ms(now_s: i64) -> i64 {
    now_s
        .saturating_sub(METRIC_READING_AGE_S)
        .saturating_mul(1_000)
}
/// An object grant journal row is kept for two weeks of `occurred_at`.
pub const OBJECT_GRANT_EVENT_AGE_S: i64 = 14 * DAY_S;
/// A search read row is kept for 30 days of `created_at`.
pub const SEARCH_READ_AGE_S: i64 = 30 * DAY_S;
/// A JavaScript cell's state entry, and its owner's guard, are kept for 30
/// days of `updated_at_ms`.
pub const JS_CELL_STATE_AGE_S: i64 = 30 * DAY_S;
/// A filing lookup row is kept for 180 days of `replied_at`.
pub const FILING_LOOKUP_AGE_S: i64 = 180 * DAY_S;
/// Egress audit rows are kept for 90 days.
const OUTBOUND_CALL_AGE_S: i64 = 90 * DAY_S;
/// A run batch's stored payload can be re-run for 14 days after receipt.
pub const BATCH_PAYLOAD_AGE_S: i64 = 14 * DAY_S;
/// An ad-hoc compile identity not run for this long is forgotten: its next
/// run stands on its class prior again and measures itself once.
const AD_HOC_PROFILE_AGE_S: i64 = 30 * DAY_S;
/// What starts the key of a command identity minted from an agent's own
/// command line, rather than given by a configured check or submitter. Only
/// such keys are aged out ([`Eviction::AdHocCommandProfiles`]).
pub const AD_HOC_COMMAND_KEY_PREFIX: &str = "ad-hoc:";
/// The least key past every ad-hoc key: the prefix with its last byte, `:`,
/// advanced to `;`, so the walks are a primary-key range.
const AD_HOC_COMMAND_KEY_END: &str = "ad-hoc;";
const WATCHDOG_RECOVERY_AGE_S: i64 = 30 * DAY_S;
/// A settled regeneration a newer row of the same branch and rule shadows is
/// read by nothing but a merge still waiting on it by id, and that wait is
/// bounded by the rule's two command timeouts plus slack, well under a day.
const SHADOWED_REGENERATION_AGE_S: i64 = DAY_S;
/// The newest regeneration of a rule on a branch no live job holds. A branch
/// whose issue is reopened becomes live again, and its stale marker must still
/// be there when it does, so this window is a week rather than a day.
const RETIRED_REGENERATION_AGE_S: i64 = 7 * DAY_S;
/// Wait rows carry the settled batch's output: about 3 KB on average and up to
/// 3.3 MB on the 11-02 database, so a typical write stays near 400 KB.
const WAIT_PAGE_ROWS: usize = 128;
/// How long a settled placement-journal entry stays readable. The journal is
/// read by the placement view and `holder_of` while someone investigates a
/// request; the runner's in-memory window empties on restart, so the journal
/// has to outlive an incident investigation, not a release cycle. Evidence
/// that matters longer is cited in the issue that found it (tenet 300). The
/// execution thread set this window as its forensic need (cairn/7252).
const QUEUE_ENTRY_AGE_S: i64 = 7 * DAY_S;
/// Journal rows written before cairn/7252 reach 780 KB, so a page is also cut
/// at [`QUEUE_PAGE_BYTES`].
const QUEUE_PAGE_ROWS: usize = 32;
/// The most stored bytes one page deletes, as the census measures them; a row
/// larger than this is a page by itself. It is what the code-map rule (four
/// rows of about 1 MB) and the arc rule (eight of up to 0.5 MB) already
/// delete per page. The backlog's first passes run unmeasured (no clone was
/// taken for cairn/7261), so the bound is by construction, not by a timing.
const QUEUE_PAGE_BYTES: i64 = 4 * 1024 * 1024;
/// A settled write-cadence check request is read afterwards by two things: a
/// replay of its wave, which only an undelivered wave runs and this rule
/// waits out, and its consumer delivery, retried at the next boot. A day is
/// past both.
const SETTLED_WRITE_REQUEST_AGE_S: i64 = DAY_S;
/// Every other settled check request is the address an agent filed and waits
/// on (`check-requests/<n>`); the wait is bounded by the batch ceiling (6 h)
/// or the next boot, as a settled wait is ([`SETTLED_WAIT_AGE_S`]).
const SETTLED_CHECK_REQUEST_AGE_S: i64 = 7 * DAY_S;
/// A delivered write wave is read only as ordering evidence for an older wave
/// of its job that is still pending; with none, nothing reads it.
const DELIVERED_WAVE_AGE_S: i64 = DAY_S;
/// Rows read per check-request or wave walk. Rows written before cairn/7747
/// are 1.8-3 MB, and Turso reads a whole record to read any column of it.
const CHECK_REQUEST_WALK_ROWS: usize = 16;
/// The states a check request settles in.
const CHECK_REQUEST_SETTLED_STATES: [&str; 4] = ["recorded", "failed", "cancelled", "lost"];
/// The states an entry ends in. An entry whose newest row is in one of them
/// is settled; any other newest row (`queued`, `offered`, `claimed`) is live.
const QUEUE_TERMINAL_STATES: [&str; 3] = ["completed", "cancelled", "expired"];
/// A run-queue row whose execution stopped being live goes this long after it
/// settled. The queue's own pass drops such a row as soon as it reads it; the
/// window only keeps the evictor from racing that pass.
const FINISHED_RUN_QUEUE_AGE_S: i64 = 60 * 60;
/// A resolution clean-up whose subject is gone goes this long after it was
/// recorded, giving the settlement retry the first claim on it.
const GONE_RESOLUTION_CLEANUP_AGE_S: i64 = 60 * 60;
/// An ended re-verify's row stays this long, for the Inference page's history.
const ENDED_PIN_MOVE_AGE_S: i64 = 7 * DAY_S;
/// The resolution `durable_suspend::relinquish_to_inner_wait` writes when a
/// permission takes over a call's continuation. Withdrawing that permission
/// moves the row back to `pending` (`reclaim_from_inner_wait`), so such a row is
/// live state, not history, while the permission is pending, however old it is.
pub(crate) const TRANSFERRED_TO_INNER_WAIT: &str = r#"{"outcome":"transferred_to_inner_wait"}"#;

pub(crate) const OUTBOX_WALK: &str = "SELECT rowid, state, updated_at, created_at \
     FROM effect_outbox WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const SEARCH_OUTBOX_WALK: &str = "SELECT rowid, status, created_at \
     FROM search_outbox WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const STREAM_WALK: &str = "SELECT rowid, id, status, finalized_at, created_at \
     FROM message_streams WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const STREAM_CHUNKS: &str =
    "SELECT rowid FROM message_stream_chunks WHERE stream_id = ?1 LIMIT ?2";
pub(crate) const CODEMAP_WALK: &str = "SELECT rowid, project_id, computed_at, invalidated_at \
     FROM codemap_cache WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
/// Named, because the planner otherwise takes the primary key's index and
/// opens every one of the project's rows for `computed_at`.
pub(crate) const CODEMAP_NEWEST: &str = "SELECT max(computed_at) FROM codemap_cache \
     INDEXED BY idx_codemap_cache_project_computed_at WHERE project_id = ?1";
pub(crate) const ARC_CHAINS: &str = "SELECT job_id, max(version) FROM artifacts \
     WHERE output_name = 'arc' AND job_id > ?1 GROUP BY job_id ORDER BY job_id LIMIT ?2";
pub(crate) const ARC_SUPERSEDED: &str = "SELECT rowid, id, artifact_type, version FROM artifacts \
     WHERE output_name = 'arc' AND job_id = ?1 AND version <= ?2 AND version > ?3 \
     ORDER BY version LIMIT ?4";
pub(crate) const ARC_PINNED: &str = "SELECT version FROM job_artifact_inputs \
     WHERE producer_job_id = ?1 AND output_name = 'arc'";
/// Settled waits in settle order, read from `idx_agent_waits_settled` alone.
/// The state list is spelled as the index's predicate is, or the planner does
/// not substitute it.
pub(crate) const SETTLED_WAIT_WALK: &str = "SELECT rowid, resolved_at FROM agent_waits \
     WHERE state IN ('resolved', 'cancelled') AND resolved_at > ?1 AND resolved_at < ?2 \
     ORDER BY resolved_at LIMIT ?3";
/// Settled waits that carry no settle time, aged by creation instead.
pub(crate) const UNSTAMPED_WAIT_WALK: &str = "SELECT rowid, created_at FROM agent_waits \
     WHERE state IN ('resolved', 'cancelled') AND resolved_at IS NULL \
     AND created_at > ?1 AND created_at < ?2 ORDER BY created_at LIMIT ?3";
/// Transferred waits whose permission is still pending, driven from the few
/// pending permissions, read from the pending-only unique index. A call holds
/// at most one pending permission, keyed by the `(run_id, tool_use_id)` it
/// shares with the wait it took over.
pub(crate) const HELD_TRANSFERRED_WAITS: &str = "SELECT w.rowid FROM permission_requests p \
     JOIN agent_waits w ON w.run_id = p.run_id AND w.tool_use_id = p.tool_use_id \
     WHERE p.status = 'pending' AND w.state = 'resolved' AND w.resolution_json = ?1";

/// The covering age index bounds the read before the shortest window and
/// evaluates kind without fetching payloads. No insertion-order assumption:
/// watchdog timestamps can move backwards between adjacent rowids.
pub(crate) const WATCHDOG_WALK: &str = "SELECT rowid FROM codex_watchdog_lifecycle \
     WHERE created_at < ?1 AND (created_at < ?2 \
     OR kind IN ('phase_transition', 'armed', 'disarmed')) \
     ORDER BY created_at LIMIT ?3";

/// Resolved notification entries past the center's window, oldest first, from
/// the partial index that holds only entries a cause resolved: an open entry
/// or an owed debt is never read.
pub(crate) const RESOLVED_NOTIFICATION_WALK: &str = "SELECT rowid FROM operator_notifications \
     WHERE resolved_at IS NOT NULL AND cause_open = 0 AND owed_until IS NULL \
     AND resolved_at < ?1 ORDER BY resolved_at LIMIT ?2";

/// Metric readings observed before the cutoff, oldest first, on the observed
/// time index. A `running` attempt is never deleted: recovery finalizes it.
pub(crate) const METRIC_READING_WALK: &str = "SELECT id FROM metric_readings \
     WHERE at_ms < ?1 AND status <> 'running' ORDER BY at_ms, id LIMIT ?2";

pub(crate) const METRIC_ALERT_EVENT_WALK: &str = "SELECT id FROM metric_alert_events \
     WHERE recorded_at_ms < ?1 ORDER BY recorded_at_ms, id LIMIT ?2";

/// Grant journal rows that occurred before the cutoff, oldest first, read from
/// the `occurred_at` index alone (it carries the rowid).
pub(crate) const OBJECT_GRANT_EVENT_WALK: &str = "SELECT id FROM object_grant_events \
     WHERE occurred_at < ?1 ORDER BY occurred_at LIMIT ?2";

/// Search read rows written before the cutoff, oldest first, read from the
/// `created_at` index alone (it carries the rowid).
pub(crate) const SEARCH_READ_WALK: &str = "SELECT id FROM search_reads \
     WHERE created_at < ?1 ORDER BY created_at LIMIT ?2";
/// Up to `?2` of one search's kept results, a seek on the primary key's
/// `search_id` prefix.
pub(crate) const SEARCH_RESULT_ROWS: &str =
    "SELECT rowid FROM search_results WHERE search_id = ?1 LIMIT ?2";

/// Filing lookup rows replied before the cutoff, oldest first, read from the
/// `replied_at` index alone (it carries the rowid).
pub(crate) const FILING_LOOKUP_WALK: &str = "SELECT rowid FROM issue_filing_lookups \
     WHERE replied_at < ?1 ORDER BY replied_at LIMIT ?2";

/// Ad-hoc identities' profiles last updated before the cutoff, as a seek on
/// the primary key's `(identity_version, command_identity)` prefix.
pub(crate) const AD_HOC_RESOURCE_WALK: &str = "SELECT rowid FROM command_resource_profiles \
     WHERE identity_version = ?1 AND command_identity >= ?2 AND command_identity < ?3 \
     AND updated_at_unix_ms < ?4 LIMIT ?5";
pub(crate) const AD_HOC_DURATION_WALK: &str = "SELECT rowid FROM command_duration_profiles \
     WHERE identity_version = ?1 AND command_identity >= ?2 AND command_identity < ?3 \
     AND updated_at_unix_ms < ?4 LIMIT ?5";

/// Run-queue rows in rowid order, each flagged when its execution, in this
/// database, is no longer live and settled before `?2`: at its issue's
/// resolution, else at its own completion, else (a supersession stamps
/// neither) when it joined, which is earlier still. A row whose execution this
/// database does not hold is never flagged: the execution may live in a team
/// replica, and only the queue's own pass reads every open database.
pub(crate) const RUN_QUEUE_WALK: &str = concat!(
    "SELECT q.rowid, CASE WHEN EXISTS (SELECT 1 FROM executions e \
     WHERE e.id = q.execution_id AND NOT (",
    crate::live_execution_sql!(),
    ") AND COALESCE((SELECT COALESCE(i.merged_at, i.closed_at, i.done_at) FROM issues i \
     WHERE i.id = e.issue_id), e.completed_at, q.added_at) < ?2) THEN 1 ELSE 0 END \
     FROM run_queue q WHERE q.rowid > ?1 ORDER BY q.rowid LIMIT ?3"
);

/// Resolution clean-ups in rowid order, each flagged when it was recorded
/// before `?2` and its subject (the issue, or the turn) no longer exists: the
/// clean-up it records is then done for good, and no later write can reuse the
/// subject's id. One whose issue merely reads unresolved, or resolved at
/// another generation, is the settlement retry's: it deletes that entry under
/// the enrolment token, which a fresh enrolment of the same row replaces.
pub(crate) const RESOLUTION_CLEANUP_WALK: &str = "SELECT c.rowid, CASE WHEN c.recorded_at < ?2 \
     AND CASE c.kind \
     WHEN 'issue' THEN NOT EXISTS (SELECT 1 FROM issues i WHERE i.id = c.subject_id) \
     ELSE NOT EXISTS (SELECT 1 FROM turns t WHERE t.id = c.subject_id) END \
     THEN 1 ELSE 0 END \
     FROM resolution_cleanups c WHERE c.rowid > ?1 ORDER BY c.rowid LIMIT ?3";

/// Re-verifies in rowid order, each flagged when it ended before `?2`
/// (milliseconds) and its candidate profile is gone. The promotion gate keeps a
/// candidate out of placement only by its row here, and a failed re-verify can
/// leave its candidate in the inventory until the next start removes it, so the
/// row outlives the candidate.
pub(crate) const PIN_MOVE_WALK: &str = "SELECT m.rowid, CASE WHEN m.state <> 'verifying' \
     AND m.finished_at < ?2 \
     AND NOT EXISTS (SELECT 1 FROM inference_profiles p WHERE p.id = m.candidate_id) \
     THEN 1 ELSE 0 END \
     FROM inference_pin_moves m WHERE m.rowid > ?1 ORDER BY m.rowid LIMIT ?3";

/// Regenerations in rowid order. The table is small (this rule keeps it to
/// about one row per rule per live branch), so a pass walks it whole.
pub(crate) const REGENERATION_WALK: &str = "SELECT id, project_id, bookmark, state, updated_ms \
     FROM branch_regenerations WHERE id > ?1 ORDER BY id LIMIT ?2";
/// Every regeneration of one branch, to find which rows a newer one shadows.
pub(crate) const REGENERATION_BRANCH: &str = "SELECT id, rule_json FROM branch_regenerations \
     WHERE project_id = ?1 AND bookmark = ?2";

/// The journal's next runner incarnation after `?1`: one seek into
/// `idx_execution_queue_live`, as the restart sweep lists them.
pub(crate) const QUEUE_NEXT_INCARNATION: &str = "SELECT runner_incarnation FROM execution_queue \
     WHERE runner_incarnation > ?1 ORDER BY runner_incarnation LIMIT 1";
/// Entries of one incarnation that ended in one terminal state before the
/// cutoff, as the entry and its terminal row's sequence: a range of
/// `idx_execution_queue_live`, and one probe of `idx_execution_queue_entry`
/// per row proving the terminal row is the entry's newest. An expiry row is
/// written under the incarnation that expired it, so an entry is found under
/// the incarnation that ended it, whichever wrote its other rows.
pub(crate) const QUEUE_SETTLED_ENTRIES: &str = "SELECT settled.entry_id, settled.sequence \
     FROM execution_queue settled \
     WHERE settled.runner_incarnation = ?1 AND settled.state = ?2 AND settled.created_at < ?3 \
     AND NOT EXISTS (SELECT 1 FROM execution_queue newer \
         WHERE newer.entry_id = settled.entry_id AND newer.sequence > settled.sequence) \
     LIMIT ?4";
/// One entry's rows, oldest first, through its `(entry_id, sequence)` key,
/// with each row's stored bytes (its text columns, as the census's payload
/// counts them) so a page stops at [`QUEUE_PAGE_BYTES`]. Measuring reads the
/// row, so a page reads at most its budget plus the one row that would have
/// crossed it; the walk stops consuming there.
pub(crate) const QUEUE_ENTRY_ROWS: &str = "SELECT rowid, sequence, \
     length(CAST(scoring_json AS BLOB)) + length(CAST(constraints_json AS BLOB)) \
     + coalesce(length(CAST(detail AS BLOB)), 0) \
     FROM execution_queue WHERE entry_id = ?1 ORDER BY sequence LIMIT ?2";
/// Check requests in rowid order, which is acceptance order: `accepted_at_ms`
/// is stamped at insert, so the walk stops at the first row accepted after
/// the shortest window.
pub(crate) const CHECK_REQUEST_WALK: &str = "SELECT rowid, consumer, state, state_since_ms, \
     accepted_at_ms, subject_job_id, coalesce(length(CAST(context_json AS BLOB)), 0) \
     + coalesce(length(CAST(outcome_json AS BLOB)), 0) \
     FROM check_requests WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
/// Whether a job has a write wave not yet delivered, which may still replay
/// its settled requests. A seek on the `(job_id, tool_use_id)` key.
pub(crate) const WRITE_JOB_PENDING_WAVE: &str =
    "SELECT 1 FROM write_check_waves WHERE job_id = ?1 AND delivered = 0 LIMIT 1";
/// Write waves in rowid order, which is creation order.
pub(crate) const WRITE_WAVE_WALK: &str = "SELECT rowid, job_id, delivered, created_at_ms, \
     length(CAST(snapshot_json AS BLOB)) + length(CAST(rekeys_json AS BLOB)) \
     FROM write_check_waves WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
/// Whether a pending wave of the job is older than (or as old as) a delivered
/// one, which boot recovery then reads as ordering evidence.
pub(crate) const WRITE_WAVE_PENDING_BEFORE: &str = "SELECT 1 FROM write_check_waves \
     WHERE job_id = ?1 AND delivered = 0 AND created_at_ms <= ?2 LIMIT 1";
pub(crate) const QUEUE_MARKER_WALK: &str = "SELECT rowid, runner_incarnation \
     FROM execution_queue_closed_incarnations WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
/// Whether any journal row of an incarnation remains.
pub(crate) const QUEUE_INCARNATION_ROW: &str =
    "SELECT 1 FROM execution_queue WHERE runner_incarnation = ?1 LIMIT 1";

/// Whether a live job ([`crate::db_records::LIVE_JOB_PREDICATE`]) still holds
/// a branch of a project.
pub(crate) fn live_branch_sql() -> String {
    format!(
        "SELECT 1 FROM jobs j WHERE j.project_id = ?1 AND j.branch = ?2 AND {} LIMIT 1",
        crate::db_records::LIVE_JOB_PREDICATE
    )
}

/// One deleting rule of the evictor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Eviction {
    /// `effect_outbox` entries `done` more than a day ago.
    DoneOutbox,
    /// `search_outbox` entries `applied` more than a day ago.
    AppliedSearchOutbox,
    /// Finalized or aborted `message_streams` that ended more than a day ago,
    /// with their `message_stream_chunks`.
    TerminalStreams,
    /// `codemap_cache` rows invalidated more than a day ago, except each
    /// project's newest map.
    InvalidatedCodemaps,
    /// `artifacts` arc versions older than the newest [`ARC_VERSIONS_KEPT`].
    SupersededArcVersions,
    /// `agent_waits` resolved or cancelled more than a week ago, except a wait
    /// a still-pending permission took over. Filtered on state and age, never
    /// on `kind`, which rows from before it existed lack. MCP prompts bound to
    /// a deleted wait go with it by `prompts.mcp_wait_id`'s cascade: they
    /// belong to their wait, and a wait this old has none still open.
    SettledWaits,
    /// Routine watchdog events older than seven days; all other kinds older
    /// than thirty days, including any kinds added in the future.
    WatchdogLifecycle,
    /// Settled `branch_regenerations` that nothing reads any more: a day after
    /// a newer row of the same branch and rule shadows them, or a week after
    /// they settled on a branch no live job holds. A pending or running row,
    /// and the newest row of each rule on a live branch (its stale marker, the
    /// rebase page's account and what a re-dispatch runs), are never deleted.
    SettledRegenerations,
    /// `execution_queue` entries whose newest row is terminal (`completed`,
    /// `cancelled` or `expired`) and older than a week, every row of the entry
    /// with it, and an earlier incarnation's marker in
    /// `execution_queue_closed_incarnations` once none of its rows remain. A
    /// live entry is never deleted, whatever its age.
    SettledQueueEntries,
    /// `command_resource_profiles` and `command_duration_profiles` rows of
    /// ad-hoc compile identities ([`AD_HOC_COMMAND_KEY_PREFIX`]) last updated
    /// more than thirty days ago. Every distinct agent command line that
    /// compiles Rust mints one, so their count follows what agents type, not
    /// what the project configures; configured-check and submitter identities
    /// are never deleted.
    AdHocCommandProfiles,
    /// `operator_notifications` entries whose cause resolved more than the
    /// center's seven days ago. An open entry, and a failure a recovery still
    /// owes a successor, are never deleted, whatever their age.
    ResolvedNotifications,
    /// `metric_readings` observed more than [`METRIC_READING_AGE_S`] ago,
    /// successful and failed alike; a running attempt is never deleted.
    OldMetricReadings,
    /// Alert transitions more than a year past their record time.
    OldMetricAlertEvents,
    /// `object_grant_events` rows that occurred more than
    /// [`OBJECT_GRANT_EVENT_AGE_S`] ago, every kind alike.
    ObjectGrantEvents,
    /// `run_batch_payloads` rows received more than [`BATCH_PAYLOAD_AGE_S`]
    /// ago. The batch's `run_batch_requests` row stays; only what it ran, and
    /// with it the ability to re-run it by handle, goes.
    StaleBatchPayloads,
    /// `search_reads` rows written more than [`SEARCH_READ_AGE_S`] ago, with
    /// their `search_results`.
    SearchReads,
    /// `js_cell_state` entries and `js_cell_state_owners` guards not updated
    /// for [`JS_CELL_STATE_AGE_S`]. The delete re-applies the age, so a store
    /// that refreshed a selected row before the page's write keeps it.
    IdleJsCellState,
    /// `issue_filing_lookups` rows replied more than [`FILING_LOOKUP_AGE_S`]
    /// ago; their candidates go with them by cascade.
    FilingLookups,
    OutboundCalls,
    /// `run_queue` rows whose execution, in this database, stopped being live
    /// (superseded, withdrawn, or its issue merged or closed) more than an hour
    /// ago. The queue drops these itself; this rule is the bound when no pass
    /// reaches them.
    FinishedRunQueueEntries,
    /// `resolution_cleanups` entries recorded more than an hour ago whose issue
    /// or turn no longer exists.
    GoneResolutionCleanups,
    /// `inference_pin_moves` re-verifies that ended more than a week ago and
    /// whose candidate profile is gone. One still verifying is never deleted.
    EndedPinMoves,
    /// `check_test_results` rows that are plain passes
    /// ([`check_passes::PLAIN_PASS_ROW`]), which runs before cairn/7717 stored
    /// one per passing test. Each page ([`check_passes::fold_backlog_page`])
    /// folds its rows into their observation's `check_observation_passes` and
    /// deletes them in the same write, so a test never leaves both or neither.
    /// Every other row is kept. The walk keeps its cursor in
    /// `check_pass_backlog_state`, shared with the startup task that drains it
    /// (cairn/8866), and once it has passed the last row every page is one
    /// read: new runs write no such rows.
    PlainPassTestResults,
    /// Settled `check_requests` (`recorded`, `failed`, `cancelled`, `lost`):
    /// a write-cadence request a day after it settles once no wave of its job
    /// is undelivered, any other a week after it settles. Delivered
    /// `write_check_waves` a day after they were created, unless an older wave
    /// of the job is still pending. An open request and a pending wave are
    /// never deleted.
    SettledCheckRequests,
    /// `check_transport_owners` edges whose owner can no longer launch (the
    /// request is gone or settled, the wave gone or delivered), then
    /// `check_transport_payloads` and their `check_transport_pins` that no
    /// edge holds. Owners release their own edges transactionally; this is the
    /// backstop for an owner a cascade deleted and for a payload two
    /// concurrent releases each left to the other. Age plays no part: an edge
    /// of a live owner, and a payload it holds, are never deleted.
    UnownedCheckTransports,
    /// Cache results older than 30 days, except rows at the newest input per
    /// job/check while the canonical live-job predicate still holds. A lane
    /// can combine a verdict and a newer no-verdict attempt across environments.
    OldCheckCache,
    /// Cadence-windowed observations and seven-day passed output tails.
    OldCheckObservations,
    /// `events` of a resolved execution packed into the content store, with
    /// their `event_vibes` and `event_read_tokens`, once every row is proven
    /// present in the verified pack. Reads go to the pack
    /// from then on. Past the history window ([`EvictorState::history_window`]),
    /// oldest first; a scope with no proven copy stays. See
    /// [`crate::storage::history_pack::evict`].
    PackedHistory,
    /// Archive terminal replay and prune seven-day terminal job payloads.
    QueueEvidence,
}

impl Eviction {
    /// The initial order before budget-driven rotation. Watchdog evidence gets
    /// the first runtime turn rather than waiting behind payload-heavy journals.
    pub const ALL: [Eviction; 29] = [
        Eviction::WatchdogLifecycle,
        Eviction::DoneOutbox,
        Eviction::TerminalStreams,
        Eviction::InvalidatedCodemaps,
        Eviction::SupersededArcVersions,
        Eviction::SettledWaits,
        Eviction::AppliedSearchOutbox,
        Eviction::SettledRegenerations,
        Eviction::SettledQueueEntries,
        Eviction::AdHocCommandProfiles,
        Eviction::ResolvedNotifications,
        Eviction::OldMetricReadings,
        Eviction::OldMetricAlertEvents,
        Eviction::ObjectGrantEvents,
        Eviction::SearchReads,
        Eviction::IdleJsCellState,
        Eviction::FilingLookups,
        Eviction::OutboundCalls,
        Eviction::StaleBatchPayloads,
        Eviction::FinishedRunQueueEntries,
        Eviction::GoneResolutionCleanups,
        Eviction::EndedPinMoves,
        Eviction::PlainPassTestResults,
        Eviction::SettledCheckRequests,
        Eviction::UnownedCheckTransports,
        Eviction::QueueEvidence,
        Eviction::OldCheckCache,
        Eviction::OldCheckObservations,
        Eviction::PackedHistory,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Eviction::DoneOutbox => "done_outbox",
            Eviction::AppliedSearchOutbox => "applied_search_outbox",
            Eviction::TerminalStreams => "terminal_streams",
            Eviction::InvalidatedCodemaps => "invalidated_codemaps",
            Eviction::SupersededArcVersions => "superseded_arc_versions",
            Eviction::SettledWaits => "settled_waits",
            Eviction::WatchdogLifecycle => "watchdog_lifecycle",
            Eviction::SettledRegenerations => "settled_regenerations",
            Eviction::SettledQueueEntries => "settled_queue_entries",
            Eviction::AdHocCommandProfiles => "ad_hoc_command_profiles",
            Eviction::ResolvedNotifications => "resolved_notifications",
            Eviction::OldMetricReadings => "old_metric_readings",
            Eviction::OldMetricAlertEvents => "old_metric_alert_events",
            Eviction::ObjectGrantEvents => "object_grant_events",
            Eviction::SearchReads => "search_reads",
            Eviction::IdleJsCellState => "idle_js_cell_state",
            Eviction::FilingLookups => "filing_lookups",
            Eviction::OutboundCalls => "outbound_calls",
            Eviction::StaleBatchPayloads => "stale_batch_payloads",
            Eviction::FinishedRunQueueEntries => "finished_run_queue_entries",
            Eviction::GoneResolutionCleanups => "gone_resolution_cleanups",
            Eviction::EndedPinMoves => "ended_pin_moves",
            Eviction::PlainPassTestResults => "plain_pass_test_results",
            Eviction::SettledCheckRequests => "settled_check_requests",
            Eviction::UnownedCheckTransports => "unowned_check_transports",
            Eviction::OldCheckCache => "old_check_cache",
            Eviction::OldCheckObservations => "old_check_observations",
            Eviction::PackedHistory => "packed_history",
            Eviction::QueueEvidence => "queue_evidence",
        }
    }

    /// The tables this rule deletes from.
    pub fn tables(self) -> &'static [&'static str] {
        match self {
            Eviction::DoneOutbox => &["effect_outbox"],
            Eviction::AppliedSearchOutbox => &["search_outbox"],
            Eviction::TerminalStreams => &["message_streams", "message_stream_chunks"],
            Eviction::InvalidatedCodemaps => &["codemap_cache"],
            Eviction::SupersededArcVersions => &["artifacts"],
            Eviction::SettledWaits => &["agent_waits"],
            Eviction::WatchdogLifecycle => &["codex_watchdog_lifecycle"],
            Eviction::SettledRegenerations => &["branch_regenerations"],
            Eviction::SettledQueueEntries => {
                &["execution_queue", "execution_queue_closed_incarnations"]
            }
            Eviction::AdHocCommandProfiles => {
                &["command_resource_profiles", "command_duration_profiles"]
            }
            Eviction::ResolvedNotifications => &["operator_notifications"],
            Eviction::OldMetricReadings => &["metric_readings"],
            Eviction::OldMetricAlertEvents => &["metric_alert_events"],
            Eviction::ObjectGrantEvents => &["object_grant_events"],
            Eviction::SearchReads => &["search_reads", "search_results"],
            Eviction::IdleJsCellState => JS_CELL_STATE_TABLES,
            Eviction::FilingLookups => &["issue_filing_lookups"],
            Eviction::OutboundCalls => &["outbound_calls"],
            Eviction::StaleBatchPayloads => &["run_batch_payloads"],
            Eviction::FinishedRunQueueEntries => &["run_queue"],
            Eviction::GoneResolutionCleanups => &["resolution_cleanups"],
            Eviction::EndedPinMoves => &["inference_pin_moves"],
            Eviction::PlainPassTestResults => &["check_test_results"],
            Eviction::SettledCheckRequests => &["check_requests", "write_check_waves"],
            Eviction::UnownedCheckTransports => &[
                "check_transport_owners",
                "check_transport_pins",
                "check_transport_payloads",
            ],
            Eviction::OldCheckCache => &["check_result_cache"],
            Eviction::OldCheckObservations => &[
                "check_result_observations",
                "check_test_results",
                "check_deferred_tests",
                "check_audit_findings",
                "check_observation_passes",
                "check_observation_relabels",
                "check_result_commit_aliases",
                "check_result_workspace_aliases",
                "check_main_promotions",
                "check_main_filtered_receipts",
            ],
            Eviction::PackedHistory => &["events", "event_vibes", "event_read_tokens"],
            Eviction::QueueEvidence => &[
                "queue_placements",
                "queue_comparisons",
                "queue_placement_jobs",
            ],
        }
    }

    /// Whether [`RuleReport::bytes`] is measured for this rule.
    pub fn measures_bytes(self) -> bool {
        matches!(
            self,
            Eviction::SettledQueueEntries
                | Eviction::SettledCheckRequests
                | Eviction::UnownedCheckTransports
        )
    }

    async fn page(self, db: &LocalDb, now: i64, cursor: &mut Cursor) -> DbResult<Page> {
        if self == Eviction::QueueEvidence {
            let started = Instant::now();
            if !cursor.gated_evidence.finished() {
                let rows =
                    super::queue_evidence::retire_gated_page(db, now, &mut cursor.gated_evidence)
                        .await?;
                return Ok(Page {
                    rows,
                    bytes: 0,
                    select: Duration::ZERO,
                    write: started.elapsed(),
                    // A page that retained every row still advanced its keyset.
                    done: false,
                });
            }
            let rows = super::queue_evidence::maintain_page(
                db,
                now,
                now.saturating_sub(cursor.history_window_secs),
            )
            .await?;
            return Ok(Page {
                rows,
                bytes: 0,
                select: Duration::ZERO,
                write: started.elapsed(),
                done: rows == 0,
            });
        }
        if matches!(
            self,
            Eviction::OldCheckCache | Eviction::OldCheckObservations
        ) {
            return check_retention_page(db, self, now, &mut cursor.check_retention).await;
        }
        if self == Eviction::UnownedCheckTransports {
            let started = Instant::now();
            let page = if cursor.transport_payloads {
                check_transports::sweep_unowned_payloads(db, cursor.rowid).await?
            } else {
                check_transports::sweep_stale_edges(db, cursor.rowid).await?
            };
            cursor.rowid = page.last;
            let done = page.finished && cursor.transport_payloads;
            if page.finished && !cursor.transport_payloads {
                // Edges first, so a payload the edge walk just freed is
                // already gone and one it left is seen by the payload walk.
                cursor.transport_payloads = true;
                cursor.rowid = 0;
            }
            return Ok(Page {
                rows: page.rows,
                bytes: page.bytes,
                select: Duration::ZERO,
                write: started.elapsed(),
                done,
            });
        }
        if self == Eviction::PlainPassTestResults {
            let page = check_passes::fold_backlog_page(db).await?;
            return Ok(Page {
                rows: page.folded,
                bytes: 0,
                select: Duration::ZERO,
                write: page.write,
                // A stalled walk is done for this pass; the stall's pause is
                // in the state row, so the next pass sees it too.
                done: page.completed || page.paused,
            });
        }
        if self == Eviction::PackedHistory {
            let cutoff = now.saturating_sub(cursor.history_window_secs);
            let page = history_pack::evict::page(db, now, cutoff, &mut cursor.packed).await?;
            return Ok(Page {
                rows: page.rows,
                bytes: page.bytes,
                select: page.select,
                write: page.write,
                done: page.done,
            });
        }
        let started = Instant::now();
        let selection = match self {
            Eviction::DoneOutbox => select_done_outbox(db, now, cursor).await?,
            Eviction::AppliedSearchOutbox => select_applied_search_outbox(db, now, cursor).await?,
            Eviction::TerminalStreams => select_terminal_streams(db, now, cursor).await?,
            Eviction::InvalidatedCodemaps => select_invalidated_codemaps(db, now, cursor).await?,
            Eviction::SupersededArcVersions => select_superseded_arcs(db, cursor).await?,
            Eviction::SettledWaits => select_settled_waits(db, now, cursor).await?,
            Eviction::WatchdogLifecycle => select_watchdog_lifecycle(db, now).await?,
            Eviction::SettledRegenerations => select_settled_regenerations(db, now, cursor).await?,
            Eviction::SettledQueueEntries => select_settled_queue_entries(db, now, cursor).await?,
            Eviction::AdHocCommandProfiles => select_ad_hoc_profiles(db, now).await?,
            Eviction::ResolvedNotifications => select_resolved_notifications(db, now).await?,
            Eviction::OldMetricReadings => {
                select_old_metric_history(db, now, "metric_readings", METRIC_READING_WALK).await?
            }
            Eviction::OldMetricAlertEvents => {
                select_old_metric_history(db, now, "metric_alert_events", METRIC_ALERT_EVENT_WALK)
                    .await?
            }
            Eviction::ObjectGrantEvents => select_old_object_grant_events(db, now).await?,
            Eviction::SearchReads => select_old_search_reads(db, now).await?,
            Eviction::IdleJsCellState => select_idle_js_cell_state(db, now).await?,
            Eviction::FilingLookups => select_old_filing_lookups(db, now).await?,
            Eviction::OutboundCalls => select_old_millisecond_rows(
                db,
                "outbound_calls",
                "SELECT id FROM outbound_calls WHERE created_at < ?1 ORDER BY created_at LIMIT ?2",
                now - OUTBOUND_CALL_AGE_S,
            )
            .await?,
            Eviction::StaleBatchPayloads => select_old_millisecond_rows(
                db,
                "run_batch_payloads",
                "SELECT rowid FROM run_batch_payloads WHERE received_ms < ?1 ORDER BY received_ms LIMIT ?2",
                now - BATCH_PAYLOAD_AGE_S,
            )
            .await?,
            Eviction::FinishedRunQueueEntries => {
                let cutoff = now - FINISHED_RUN_QUEUE_AGE_S;
                select_flagged(db, "run_queue", RUN_QUEUE_WALK, cutoff, cursor).await?
            }
            Eviction::GoneResolutionCleanups => {
                let cutoff = now - GONE_RESOLUTION_CLEANUP_AGE_S;
                select_flagged(
                    db,
                    "resolution_cleanups",
                    RESOLUTION_CLEANUP_WALK,
                    cutoff,
                    cursor,
                )
                .await?
            }
            Eviction::EndedPinMoves => {
                let cutoff = (now - ENDED_PIN_MOVE_AGE_S) * 1_000;
                select_flagged(db, "inference_pin_moves", PIN_MOVE_WALK, cutoff, cursor).await?
            }
            Eviction::SettledCheckRequests => {
                select_settled_check_requests(db, now, cursor).await?
            }
            Eviction::OldCheckCache | Eviction::OldCheckObservations => {
                unreachable!("paged by check_retention_page")
            }
            Eviction::PlainPassTestResults => unreachable!("paged by check_passes"),
            Eviction::PackedHistory => unreachable!("paged by history_pack::evict"),
            Eviction::QueueEvidence => unreachable!("paged by queue_evidence"),
            Eviction::UnownedCheckTransports => unreachable!("paged by check_transports"),
        };
        let select = started.elapsed();
        let rows = selection.rows();
        let started = Instant::now();
        if rows > 0 && !selection.unlink_parents.is_empty() {
            delete_versions(db, &selection.unlink_parents, &selection.deletes).await?;
        } else if rows > 0 {
            let deletes = selection.deletes.clone();
            if deletes
                .iter()
                .any(|(table, _)| unchecked_parent(table).is_some())
            {
                write_unchecked(db, move |conn| {
                    Box::pin(async move {
                        for (table, rowids) in &deletes {
                            delete_page_rows(conn, table, rowids, now).await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            } else {
                db.write(move |conn| {
                    let deletes = deletes.clone();
                    Box::pin(async move {
                        for (table, rowids) in &deletes {
                            delete_page_rows(conn, table, rowids, now).await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            }
        }
        Ok(Page {
            rows,
            bytes: selection.bytes,
            select,
            write: started.elapsed(),
            done: selection.done,
        })
    }
}

// Payload-heavy verdicts and their cascading children get much smaller writes
// than the journals. Both age walks seek existing indexes, never assume that
// ran_at is monotone in insertion order (late/cached evidence is not).
const CHECK_RETENTION_ROWS: usize = 16;

#[derive(Debug)]
struct CheckRetentionWalk {
    scope: Option<String>,
    after_scope: Option<String>,
    ran_at: i64,
    rowid: i64,
    tails: bool,
}

impl Default for CheckRetentionWalk {
    fn default() -> Self {
        Self {
            scope: None,
            after_scope: None,
            ran_at: i64::MAX,
            rowid: 0,
            tails: false,
        }
    }
}

pub fn observation_window_days(cadence: &str) -> i64 {
    match cadence {
        "main" => 365,
        "review" | "manual" => 90,
        _ => 30,
    }
}

fn cache_pin_sql() -> String {
    format!(
        "SELECT 1 FROM check_result_cache c JOIN jobs j ON j.id = c.job_id
          WHERE c.rowid = ?1 AND c.ran_at < ?2 AND {}
            AND c.input_hash = (SELECT n.input_hash FROM check_result_cache n
                WHERE n.job_id = c.job_id AND n.check_name = c.check_name
                ORDER BY n.ran_at DESC, n.tree_hash DESC, n.input_hash DESC, n.rowid LIMIT 1) LIMIT 1",
        crate::db_records::LIVE_JOB_PREDICATE
    )
}

fn check_retention_walk_sql(cache: bool, tails: bool, same_time: bool) -> String {
    let (table, index, scope) = if cache {
        (
            "check_result_cache",
            "idx_check_result_cache_project_ran_at",
            "project_id = ?1",
        )
    } else if tails {
        (
            "check_result_observations",
            "idx_check_observations_passed_tails",
            "verdict = 'passed' AND output_tail <> '' AND ?1 = ''",
        )
    } else {
        (
            "check_result_observations",
            "idx_check_observations_retention",
            "cadence = ?1",
        )
    };
    let range = if same_time {
        "ran_at = ?2 AND rowid > ?3"
    } else {
        "ran_at < ?2"
    };
    let limit = if same_time { "?4" } else { "?3" };
    format!(
        "SELECT rowid, ran_at FROM {table} INDEXED BY {index}
             WHERE {scope} AND {range} ORDER BY ran_at DESC, rowid LIMIT {limit}"
    )
}

/// One bounded index page, followed by one short write. Unlink independent
/// records before observation cascades: in particular an old observation must
/// not take an unresolved PR's pinned cache verdict with it.
async fn check_retention_page(
    db: &LocalDb,
    rule: Eviction,
    now: i64,
    walk: &mut CheckRetentionWalk,
) -> DbResult<Page> {
    let started = Instant::now();
    let cache = rule == Eviction::OldCheckCache;
    if walk.scope.is_none() && !walk.tails {
        let after = walk.after_scope.clone().unwrap_or_default();
        let sql = if cache {
            "SELECT id FROM projects WHERE id > ?1 ORDER BY id LIMIT 1"
        } else {
            "SELECT cadence FROM check_result_observations INDEXED BY idx_check_observations_retention
             WHERE cadence > ?1 ORDER BY cadence LIMIT 1"
        };
        let sql = if walk.after_scope.is_none() {
            sql.replace(" > ?1", " >= ?1")
        } else {
            sql.to_string()
        };
        walk.scope = db
            .query_all(sql, (after,), |row| row.text(0))
            .await?
            .into_iter()
            .next();
        if walk.scope.is_none() && !cache {
            walk.tails = true;
        }
        walk.ran_at = i64::MAX;
        walk.rowid = 0;
    }
    let done = cache && walk.scope.is_none();
    let days = if walk.tails {
        7
    } else if cache {
        30
    } else {
        observation_window_days(walk.scope.as_deref().unwrap_or_default())
    };
    // Both tables use Unix milliseconds (cache normalized by migration 0165).
    let cutoff = now.saturating_sub(days * DAY_S).saturating_mul(1_000);
    let scope = walk.scope.clone().unwrap_or_default();
    let write_scope = scope.clone();
    let through = walk.ran_at.min(cutoff.saturating_sub(1));
    let mut rows = Vec::new();
    if !done {
        // First finish the timestamp's rowid range. A single OR keyset query
        // re-scans retained ties on some engines; two seeks bound both reads.
        rows = db
            .query_all(
                check_retention_walk_sql(cache, walk.tails, true),
                (
                    scope.clone(),
                    through,
                    walk.rowid,
                    CHECK_RETENTION_ROWS as i64,
                ),
                |row| Ok((row.i64(0)?, row.i64(1)?)),
            )
            .await?;
        if rows.is_empty() {
            rows = db
                .query_all(
                    check_retention_walk_sql(cache, walk.tails, false),
                    (scope, through, CHECK_RETENTION_ROWS as i64),
                    |row| Ok((row.i64(0)?, row.i64(1)?)),
                )
                .await?;
        }
    }
    if let Some(&(rowid, ran_at)) = rows.last() {
        walk.rowid = rowid;
        walk.ran_at = ran_at;
    }
    let finished = done || (walk.tails && rows.is_empty());
    if rows.is_empty() && !walk.tails {
        walk.after_scope = walk.scope.take();
    }
    let select = started.elapsed();
    let started = Instant::now();
    let tails = walk.tails;
    let changed = if rows.is_empty() {
        0
    } else if !cache && !tails {
        let (changed, resume) = evict_observations(db, rows, cutoff, write_scope).await?;
        if let Some((rowid, ran_at)) = resume {
            // The page's budget ran out inside this observation: the next
            // page's tie seek (`ran_at = ?2 AND rowid > ?3`) starts at it.
            walk.ran_at = ran_at;
            walk.rowid = rowid - 1;
        }
        changed
    } else {
        db.write(move |conn| {
            let rows = rows.clone();
            Box::pin(async move {
                let mut changed = 0;
                for (rowid, _) in rows {
                    if cache {
                        let mut pin = conn.query(&cache_pin_sql(), (rowid, cutoff)).await?;
                        let pinned = match pin.next().await? { Some(row) => row.i64(0)? != 0, None => false };
                        drop(pin);
                        if !pinned {
                            changed += conn.execute("DELETE FROM check_result_cache WHERE rowid = ?1 AND ran_at < ?2", (rowid, cutoff)).await?;
                        }
                    } else {
                        changed += conn.execute(
                            "UPDATE check_result_observations SET output_tail = '' WHERE rowid = ?1
                             AND ran_at < ?2 AND verdict = 'passed' AND output_tail <> ''", (rowid, cutoff)).await?;
                    }
                }
                Ok(changed as usize)
            })
        }).await?
    };
    Ok(Page {
        rows: changed,
        bytes: 0,
        select,
        write: started.elapsed(),
        done: finished,
    })
}

/// A parent the evictor deletes with foreign-key enforcement off, having
/// cleared every child itself.
///
/// The pinned engine (bleugreen/turso 1c3ccc2) counts a parent's children
/// before it deletes the parent. For a child whose foreign-key column leads
/// only a composite index, such as the primary key `(observation_id,
/// test_id)`, that count walks the whole child table once for every parent
/// row deleted, however few children the row has; the cascades themselves
/// still seek. On 12-09 one observation that owned seven test rows held the
/// write path for three minutes walking the 26 million rows of
/// `check_test_results` (cairn/8859). With enforcement off the engine neither
/// counts nor cascades, so the page clears the children in bounded seeks and,
/// before it commits, proves through each child's index that no row still
/// references a parent it deleted.
#[derive(Debug)]
pub(crate) struct UncheckedParent {
    pub table: &'static str,
    /// The parent column every child's foreign key references.
    pub key: &'static str,
    /// Every foreign key that references the parent. Nothing else would clear
    /// a child left out, so `an_unchecked_parent_names_every_child_in_the_schema`
    /// holds this list to the schema.
    pub children: &'static [Child],
}

/// One foreign key into an [`UncheckedParent`].
#[derive(Debug)]
pub(crate) struct Child {
    pub table: &'static str,
    pub column: &'static str,
    /// `None`: the child's rows go with the parent. `Some`: the child outlives
    /// it, and this `SET` clause detaches it.
    pub detach: Option<&'static str>,
}

const fn deleted_with(table: &'static str, column: &'static str) -> Child {
    Child {
        table,
        column,
        detach: None,
    }
}

/// An evicted observation's own detail rows go with it. A cache verdict keeps
/// its result and is marked evicted, and a check request keeps its row with no
/// observation. Because no request is deleted, no job's `open_check_requests`
/// (`stored_status::jobs`) moves, so the eviction owes that fact no write.
pub(crate) const OBSERVATIONS: UncheckedParent = UncheckedParent {
    table: "check_result_observations",
    key: "id",
    children: &[
        Child {
            table: "check_result_cache",
            column: "source_observation_id",
            detach: Some("source_observation_id = NULL, source_observation_evicted = 1"),
        },
        Child {
            table: "check_requests",
            column: "observation_id",
            detach: Some("observation_id = NULL"),
        },
        deleted_with("check_test_results", "observation_id"),
        deleted_with("check_deferred_tests", "observation_id"),
        deleted_with("check_audit_findings", "observation_id"),
        deleted_with("check_observation_passes", "observation_id"),
        deleted_with("check_observation_relabels", "observation_id"),
        deleted_with("check_result_commit_aliases", "source_observation_id"),
        deleted_with("check_result_workspace_aliases", "source_observation_id"),
        deleted_with("check_main_promotions", "source_observation_id"),
        deleted_with("check_main_filtered_receipts", "source_observation_id"),
    ],
};

/// A terminal stream's chunks are selected into its page ahead of it
/// (`select_terminal_streams`), so the page only proves them gone.
pub(crate) const STREAMS: UncheckedParent = UncheckedParent {
    table: "message_streams",
    key: "id",
    children: &[deleted_with("message_stream_chunks", "stream_id")],
};

pub(crate) const UNCHECKED_PARENTS: &[&UncheckedParent] = &[&OBSERVATIONS, &STREAMS];

fn unchecked_parent(table: &str) -> Option<&'static UncheckedParent> {
    UNCHECKED_PARENTS
        .iter()
        .copied()
        .find(|parent| parent.table == table)
}

/// The most rows one observation page writes: child rows deleted or detached
/// plus observations deleted. Each statement in the page touches at most what
/// is left of it, so none writes more than this however many children an
/// observation owns; an observation with more is finished by later pages and
/// passes.
pub const OBSERVATION_PAGE_ROWS: usize = PAGE_ROWS;

/// Up to `?2` rowids of a child's rows that reference the parent key `?1`, a
/// seek on the index that leads with the child's column.
pub(crate) fn child_rows_sql(child: &Child) -> String {
    format!(
        "SELECT rowid FROM {} WHERE {} = ?1 LIMIT ?2",
        child.table, child.column
    )
}

/// The `ran_at` before which an observation promoted to main's ledger
/// (`check_main_promotions`) may go: main's own window, measured from the same
/// instant as `cutoff`, the cutoff for `cadence`. A promoted row is main's
/// verdict, so it is kept as long as main's own rows are.
fn promoted_cutoff(cutoff: i64, cadence: &str) -> i64 {
    let longer = observation_window_days("main") - observation_window_days(cadence);
    cutoff.saturating_sub(longer.max(0) * DAY_S * 1_000)
}

/// The observation `rowid` if it is still past its cadence window (main's,
/// when it is promoted to main's ledger) and no unprocessed main-incident
/// source or open incident cites it: the same condition as the
/// `main_incident_source_retention_guard` trigger, checked before any of its
/// children go.
async fn evictable_observation(
    conn: &TrackedConnection,
    rowid: i64,
    cutoff: i64,
    cadence: &str,
) -> DbResult<Option<String>> {
    let mut found = conn
        .query(
            concat!(
                "SELECT id FROM check_result_observations o WHERE rowid = ?1 AND ran_at < ?2 AND cadence = ?3
                 AND NOT (o.ran_at >= ?4 AND EXISTS (SELECT 1 FROM check_main_promotions pm
                     WHERE pm.source_observation_id = o.id))
                 AND NOT EXISTS (SELECT 1 FROM main_incident_sources s
                     WHERE s.observation_id = o.id AND s.observation_id IS NOT NULL AND s.processed_at IS NULL)
                 AND NOT EXISTS (SELECT 1 FROM main_incident_evidence e JOIN issues i ON i.id = e.issue_id
                     WHERE e.observation_id = o.id AND e.observation_id IS NOT NULL
                       AND e.project_id = o.project_id AND i.status NOT IN (",
                crate::resolved_issue_statuses_sql!(),
                "))"
            ),
            (
                rowid,
                cutoff,
                cadence.to_string(),
                promoted_cutoff(cutoff, cadence),
            ),
        )
        .await?;
    let id = match found.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    };
    drop(found);
    Ok(id)
}

/// One observation page's write. Each candidate still evictable has its
/// children cleared ([`clear_children`]) and is then deleted, all within
/// [`OBSERVATION_PAGE_ROWS`]. Returns the rows written and, when the budget ran
/// out before a candidate was gone, its `(rowid, ran_at)`, where the next page
/// resumes. Every page checks its candidate again in its own transaction, so an
/// observation that became incident evidence meanwhile keeps what it has left.
async fn evict_observations(
    db: &LocalDb,
    candidates: Vec<(i64, i64)>,
    cutoff: i64,
    cadence: String,
) -> DbResult<(usize, Option<(i64, i64)>)> {
    write_unchecked(db, move |conn| {
        Box::pin(async move {
            let mut budget = OBSERVATION_PAGE_ROWS;
            let mut written = 0;
            for (rowid, ran_at) in candidates {
                let Some(id) = evictable_observation(conn, rowid, cutoff, &cadence).await? else {
                    continue;
                };
                let (rows, cleared) = clear_children(conn, &OBSERVATIONS, &id, budget).await?;
                written += rows;
                budget -= rows;
                if !cleared || budget == 0 {
                    return Ok((written, Some((rowid, ran_at))));
                }
                // The retention guard trigger still fires with enforcement
                // off. It cannot skip this row, whose condition was checked
                // in this transaction, but if it did the children would be
                // gone and the observation kept, so the page rolls back.
                if delete_rowids(conn, OBSERVATIONS.table, &[rowid]).await? != 1 {
                    return Err(crate::storage::DbError::internal(format!(
                        "observation {id} was not deleted after its children were cleared"
                    )));
                }
                prove_unreferenced(conn, &OBSERVATIONS, &[id]).await?;
                written += 1;
                budget -= 1;
            }
            Ok((written, None))
        })
    })
    .await
}

/// Delete or detach up to `budget` of the rows across `parent`'s children that
/// reference `key`, child by child, each statement a seek on the child's index
/// and then a literal rowid list. Returns the rows written and whether none
/// remain; a child that filled the budget may have more.
async fn clear_children(
    conn: &TrackedConnection,
    parent: &UncheckedParent,
    key: &str,
    budget: usize,
) -> DbResult<(usize, bool)> {
    let mut written = 0;
    for child in parent.children {
        let room = budget - written;
        if room == 0 {
            return Ok((written, false));
        }
        let mut found = conn
            .query(&child_rows_sql(child), (key.to_string(), room as i64))
            .await?;
        let mut rowids = Vec::new();
        while let Some(row) = found.next().await? {
            rowids.push(row.i64(0)?);
        }
        drop(found);
        if rowids.is_empty() {
            continue;
        }
        match child.detach {
            None => {
                delete_rowids(conn, child.table, &rowids).await?;
            }
            Some(set) => {
                let values: Vec<Value> = rowids.iter().copied().map(Value::Integer).collect();
                conn.execute(
                    &format!(
                        "UPDATE {} SET {set} WHERE rowid IN ({})",
                        child.table,
                        placeholders(rowids.len())
                    ),
                    values,
                )
                .await?;
            }
        }
        written += rowids.len();
        if rowids.len() == room {
            return Ok((written, false));
        }
    }
    Ok((written, true))
}

/// Fail the page if a child of `parent` still references one of `keys`: with
/// enforcement off, this is the check the engine did not make.
async fn prove_unreferenced(
    conn: &TrackedConnection,
    parent: &UncheckedParent,
    keys: &[String],
) -> DbResult<()> {
    for child in parent.children {
        for key in keys {
            let mut rows = conn
                .query(&child_rows_sql(child), (key.clone(), 1i64))
                .await?;
            let referenced = rows.next().await?.is_some();
            drop(rows);
            if referenced {
                return Err(crate::storage::DbError::internal(format!(
                    "{}.{} still references {} {key}, which this page deletes",
                    child.table, child.column, parent.table
                )));
            }
        }
    }
    Ok(())
}

/// Run `body` in one transaction on a dedicated connection with foreign-key
/// enforcement off, for a page that keeps the invariant itself
/// ([`UncheckedParent`], [`delete_versions`]). The connection never enters
/// the pool, enforcement is restored on it, and it is dropped here, so the
/// setting cannot reach any other write (cairn/8830).
async fn write_unchecked<T>(
    db: &LocalDb,
    body: impl for<'c> FnOnce(&'c TrackedConnection) -> BoxFuture<'c, DbResult<T>>,
) -> DbResult<T> {
    let conn = db.connect().await?;
    // Before BEGIN: the pragma is a no-op inside an open transaction.
    conn.execute("PRAGMA foreign_keys = OFF", ()).await?;
    let outcome: DbResult<T> = async {
        conn.execute(db.concurrent_begin(), ()).await?;
        let value = body(&conn).await?;
        conn.execute("COMMIT", ()).await?;
        Ok(value)
    }
    .await;
    if outcome.is_err() {
        let _ = conn.execute("ROLLBACK", ()).await;
    }
    let restored = conn.execute("PRAGMA foreign_keys = ON", ()).await;
    let value = outcome?;
    restored?;
    Ok(value)
}

/// Delete one table's share of a page. A table that is an [`UncheckedParent`]
/// is written on [`write_unchecked`] and proved unreferenced once its rows
/// are gone.
async fn delete_page_rows(
    conn: &TrackedConnection,
    table: &str,
    rowids: &[i64],
    now: i64,
) -> DbResult<()> {
    if table == "run_queue" {
        retire_queue_rows(conn, rowids, now).await?;
    }
    // A request or wave this rule deletes has already released its launch
    // transport as it settled or was delivered; releasing again here keeps
    // that true of a row that reached this page some other way.
    check_transports::release_owner_rows(conn, table, rowids).await?;
    if JS_CELL_STATE_TABLES.contains(&table) {
        delete_idle_js_cell_state(conn, table, rowids, now).await?;
        return Ok(());
    }
    let Some(parent) = unchecked_parent(table) else {
        delete_rowids(conn, table, rowids).await?;
        return Ok(());
    };
    let values: Vec<Value> = rowids.iter().copied().map(Value::Integer).collect();
    let mut rows = conn
        .query(
            &format!(
                "SELECT {} FROM {table} WHERE rowid IN ({})",
                parent.key,
                placeholders(rowids.len())
            ),
            values,
        )
        .await?;
    let mut keys = Vec::new();
    while let Some(row) = rows.next().await? {
        keys.push(row.text(0)?);
    }
    drop(rows);
    delete_rowids(conn, table, rowids).await?;
    prove_unreferenced(conn, parent, &keys).await
}

/// Where a rule's walk stands within one pass.
#[derive(Debug, Default)]
struct Cursor {
    gated_evidence: super::queue_evidence::GatedEvidenceWalk,
    check_retention: CheckRetentionWalk,
    rowid: i64,
    /// Arc chains: the job being trimmed, its newest version, and the last
    /// version examined in it.
    job: Option<(String, i64)>,
    after_job: String,
    after_version: i64,
    /// Settled waits: whether the walk over rows with no settle time is
    /// finished, and the time the walk has stepped past in its current phase.
    waits_stamped: bool,
    after_at: Option<i64>,
    queue: QueueWalk,
    /// Settled check requests: the request walk is finished and the wave walk
    /// is under way.
    check_waves: bool,
    /// Unowned check transports: the edge walk is finished and the payload
    /// walk is under way.
    transport_payloads: bool,
    /// Packed history: the window the pass was given, and the walk.
    history_window_secs: i64,
    packed: history_pack::evict::PackedWalk,
}

/// Where the settled-queue walk stands: the incarnation and terminal state
/// whose rows it is reading, then the closed-incarnation markers.
#[derive(Debug, Default)]
struct QueueWalk {
    /// `None` before the first incarnation is found.
    incarnation: Option<String>,
    /// Index into [`QUEUE_TERMINAL_STATES`].
    state: usize,
    /// Every incarnation's entries are walked; the markers are next.
    markers: bool,
    after_marker: i64,
}

/// What one page read chose to delete.
#[derive(Debug, Default)]
struct Selection {
    /// Rowids per table, deleted in this order.
    deletes: Vec<(&'static str, Vec<i64>)>,
    /// Artifact ids whose children's `parent_version_id` is cleared first.
    unlink_parents: Vec<String>,
    /// The rule has nothing more to delete in this pass.
    done: bool,
    /// Stored bytes of the selected rows, where the rule measures them
    /// ([`Eviction::measures_bytes`]).
    bytes: u64,
}

impl Selection {
    fn rows(&self) -> usize {
        self.deletes.iter().map(|(_, rowids)| rowids.len()).sum()
    }
}

#[derive(Debug)]
struct Page {
    rows: usize,
    bytes: u64,
    select: Duration,
    write: Duration,
    done: bool,
}

async fn retire_queue_rows(conn: &TrackedConnection, rowids: &[i64], now: i64) -> DbResult<()> {
    for rowid in rowids {
        let mut rows = conn
            .query(
                "SELECT execution_id, membership_id FROM run_queue WHERE rowid = ?1",
                (*rowid,),
            )
            .await?;
        if let Some(row) = rows.next().await? {
            let (execution, membership) = (row.text(0)?, row.text(1)?);
            drop(rows);
            super::queue_evidence::retire_membership_conn(conn, &execution, &membership, now)
                .await?;
        }
    }
    Ok(())
}

fn placeholders(count: usize) -> String {
    (1..=count)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Delete exactly `rowids` from `table`, a literal list so the statement is a
/// rowid seek per entry and never a subquery.
async fn delete_rowids(conn: &TrackedConnection, table: &str, rowids: &[i64]) -> DbResult<u64> {
    let sql = format!(
        "DELETE FROM {table} WHERE rowid IN ({})",
        placeholders(rowids.len())
    );
    let values: Vec<Value> = rowids.iter().copied().map(Value::Integer).collect();
    Ok(conn.execute(&sql, values).await?)
}

pub(crate) const ARC_UNLINK: &str = "UPDATE artifacts SET parent_version_id = NULL \
     WHERE parent_version_id IN";
pub(crate) const ARC_DANGLING: &str = "SELECT count(*) FROM artifacts WHERE parent_version_id IN";

/// Delete artifact versions without the engine's self-reference check.
///
/// `artifacts.parent_version_id` references `artifacts(id)`, and the pinned
/// Turso checks a self-referencing key by scanning the table for every deleted
/// row, ignoring `idx_artifacts_parent_version` (an ordinary child key's index
/// is used). On the 10-30 clone that made 8-row writes take 1.7 s at p50 and
/// 8.7 s at worst. So the write runs on [`write_unchecked`], as
/// `MigrationRunner::run_fk_off` does, and states the invariant itself: it
/// clears the pointers that reference the deleted versions, deletes them, and
/// before committing proves through the index that no row still points at one.
/// Nothing else references `artifacts`, and a new version only ever points at
/// the newest, which this rule never deletes.
async fn delete_versions(
    db: &LocalDb,
    ids: &[String],
    deletes: &[(&'static str, Vec<i64>)],
) -> DbResult<()> {
    let ids = ids.to_vec();
    let deletes = deletes.to_vec();
    write_unchecked(db, move |conn| {
        Box::pin(async move {
            let id_list = || -> (String, Vec<Value>) {
                (
                    format!("({})", placeholders(ids.len())),
                    ids.iter().cloned().map(Value::Text).collect(),
                )
            };
            let (list, values) = id_list();
            conn.execute(&format!("{ARC_UNLINK} {list}"), values)
                .await?;
            for (table, rowids) in &deletes {
                delete_rowids(conn, table, rowids).await?;
            }
            let (list, values) = id_list();
            let mut rows = conn
                .query(&format!("{ARC_DANGLING} {list}"), values)
                .await?;
            let dangling = match rows.next().await? {
                Some(row) => row.i64(0)?,
                None => 0,
            };
            drop(rows);
            if dangling != 0 {
                return Err(crate::storage::DbError::internal(format!(
                    "{dangling} artifacts still reference a version this page deletes"
                )));
            }
            Ok(())
        })
    })
    .await
}

/// One walked journal row: its rowid, whether the rule deletes it, and when it
/// was created.
struct JournalRow {
    rowid: i64,
    delete: bool,
    created_at: i64,
}

/// Shared walk of an append-ordered journal: delete what `classify` marks,
/// step over what it keeps, and stop at the first row created after the
/// cutoff.
fn journal_page(
    table: &'static str,
    rows: Vec<JournalRow>,
    cutoff: i64,
    cursor: &mut Cursor,
) -> Selection {
    let walked_all = rows.len() < PAGE_ROWS;
    let mut rowids = Vec::new();
    let mut reached_new = false;
    for row in rows {
        if row.created_at >= cutoff {
            reached_new = true;
            break;
        }
        cursor.rowid = row.rowid;
        if row.delete {
            rowids.push(row.rowid);
        }
    }
    let done = rowids.is_empty() && (reached_new || walked_all);
    Selection {
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![(table, rowids)]
        },
        unlink_parents: Vec::new(),
        done,
        bytes: 0,
    }
}

async fn select_done_outbox(db: &LocalDb, now: i64, cursor: &mut Cursor) -> DbResult<Selection> {
    let cutoff = now - DONE_OUTBOX_AGE_S;
    let after = cursor.rowid;
    let rows = db
        .query_all(OUTBOX_WALK, (after, PAGE_ROWS as i64), move |row| {
            Ok(JournalRow {
                rowid: row.i64(0)?,
                delete: row.text(1)? == "done" && row.i64(2)? < cutoff,
                created_at: row.i64(3)?,
            })
        })
        .await?;
    Ok(journal_page("effect_outbox", rows, cutoff, cursor))
}

async fn select_applied_search_outbox(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let cutoff = now - APPLIED_SEARCH_OUTBOX_AGE_S;
    let after = cursor.rowid;
    let rows = db
        .query_all(SEARCH_OUTBOX_WALK, (after, PAGE_ROWS as i64), move |row| {
            Ok(JournalRow {
                rowid: row.i64(0)?,
                delete: row.text(1)? == "applied",
                created_at: row.i64(2)?,
            })
        })
        .await?;
    Ok(journal_page("search_outbox", rows, cutoff, cursor))
}

/// One page of a small table's walk: `walk` reads up to [`PAGE_ROWS`] rows
/// after the cursor's rowid as `(rowid, flagged)`, binding the cursor,
/// `cutoff` and the page size, and the flagged rows are deleted. The page
/// stops short only at the end of the table, so a pass walks it whole.
async fn select_flagged(
    db: &LocalDb,
    table: &'static str,
    walk: &'static str,
    cutoff: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let walked = db
        .query_all(walk, (cursor.rowid, cutoff, PAGE_ROWS as i64), |row| {
            Ok((row.i64(0)?, row.i64(1)? != 0))
        })
        .await?;
    if let Some(&(last, _)) = walked.last() {
        cursor.rowid = last;
    }
    Ok(Selection {
        done: walked.len() < PAGE_ROWS,
        deletes: vec![(
            table,
            walked
                .into_iter()
                .filter_map(|(rowid, flagged)| flagged.then_some(rowid))
                .collect(),
        )],
        ..Selection::default()
    })
}

async fn select_watchdog_lifecycle(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let rowids = db
        .query_all(
            WATCHDOG_WALK,
            (
                now - WATCHDOG_ROUTINE_AGE_S,
                now - WATCHDOG_RECOVERY_AGE_S,
                PAGE_ROWS as i64,
            ),
            |row| row.i64(0),
        )
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![("codex_watchdog_lifecycle", rowids)],
        ..Selection::default()
    })
}

async fn select_resolved_notifications(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let rowids = db
        .query_all(
            RESOLVED_NOTIFICATION_WALK,
            (now - RESOLVED_NOTIFICATION_AGE_S, PAGE_ROWS as i64),
            |row| row.i64(0),
        )
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![("operator_notifications", rowids)],
        ..Selection::default()
    })
}

/// `now` is seconds; both metric history clocks are in milliseconds.
async fn select_old_metric_history(
    db: &LocalDb,
    now: i64,
    table: &'static str,
    walk: &'static str,
) -> DbResult<Selection> {
    let cutoff_ms = metric_history_cutoff_ms(now);
    let rowids = db
        .query_all(walk, (cutoff_ms, PAGE_ROWS as i64), |row| row.i64(0))
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![(table, rowids)],
        ..Selection::default()
    })
}

/// `now` is seconds; `object_grant_events.occurred_at` is milliseconds.
async fn select_old_object_grant_events(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let cutoff_ms = (now - OBJECT_GRANT_EVENT_AGE_S).saturating_mul(1_000);
    let rowids = db
        .query_all(
            OBJECT_GRANT_EVENT_WALK,
            (cutoff_ms, PAGE_ROWS as i64),
            |row| row.i64(0),
        )
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![("object_grant_events", rowids)],
        ..Selection::default()
    })
}

/// Old searches and their kept results, at most [`PAGE_ROWS`] rows in all. A
/// search row is deleted only in the page that deletes its last results; one
/// with more results than fit is trimmed and revisited first on the next page,
/// since it is still the oldest. `now` is seconds; `search_reads.created_at`
/// is milliseconds.
async fn select_old_search_reads(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let cutoff_ms = (now - SEARCH_READ_AGE_S).saturating_mul(1_000);
    db.read(move |conn| {
        Box::pin(async move {
            let mut searches = Vec::new();
            let mut rows = conn
                .query(SEARCH_READ_WALK, (cutoff_ms, PAGE_ROWS as i64))
                .await?;
            while let Some(row) = rows.next().await? {
                searches.push(row.i64(0)?);
            }
            drop(rows);
            let walked_all = searches.len() < PAGE_ROWS;
            let mut results: Vec<i64> = Vec::new();
            let mut emptied: Vec<i64> = Vec::new();
            let mut full = false;
            for id in searches {
                let room = PAGE_ROWS - results.len() - emptied.len();
                if room == 0 {
                    full = true;
                    break;
                }
                let mut found = Vec::new();
                let mut result_rows = conn.query(SEARCH_RESULT_ROWS, (id, room as i64)).await?;
                while let Some(row) = result_rows.next().await? {
                    found.push(row.i64(0)?);
                }
                drop(result_rows);
                let all = found.len() < room;
                results.extend(found);
                if all {
                    emptied.push(id);
                } else {
                    full = true;
                    break;
                }
            }
            let mut deletes = Vec::new();
            if !results.is_empty() {
                deletes.push(("search_results", results));
            }
            if !emptied.is_empty() {
                deletes.push(("search_reads", emptied));
            }
            Ok(Selection {
                deletes,
                done: !full && walked_all,
                ..Selection::default()
            })
        })
    })
    .await
}

/// `now` and `issue_filing_lookups.replied_at` are both seconds.
async fn select_old_filing_lookups(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let rowids = db
        .query_all(
            FILING_LOOKUP_WALK,
            (now - FILING_LOOKUP_AGE_S, PAGE_ROWS as i64),
            |row| row.i64(0),
        )
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![("issue_filing_lookups", rowids)],
        ..Selection::default()
    })
}

/// The retention clock is seconds; the audit stores milliseconds.
async fn select_old_millisecond_rows(
    db: &LocalDb,
    table: &'static str,
    walk: &'static str,
    cutoff_s: i64,
) -> DbResult<Selection> {
    let cutoff_ms = cutoff_s.saturating_mul(1_000);
    let rowids = db
        .query_all(walk, (cutoff_ms, PAGE_ROWS as i64), |row| row.i64(0))
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![(table, rowids)],
        ..Selection::default()
    })
}

/// The tables [`Eviction::IdleJsCellState`] deletes from, entries first.
const JS_CELL_STATE_TABLES: &[&str] = &["js_cell_state", "js_cell_state_owners"];

fn js_cell_state_cutoff_ms(now: i64) -> i64 {
    (now - JS_CELL_STATE_AGE_S).saturating_mul(1_000)
}

/// Idle JavaScript cell state entries, oldest first, then idle owner guards in
/// whatever room the page has left: at most [`PAGE_ROWS`] rows across both.
async fn select_idle_js_cell_state(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let cutoff_ms = js_cell_state_cutoff_ms(now);
    let entries = db
        .query_all(
            "SELECT rowid FROM js_cell_state WHERE updated_at_ms < ?1 \
             ORDER BY updated_at_ms LIMIT ?2",
            (cutoff_ms, PAGE_ROWS as i64),
            |row| row.i64(0),
        )
        .await?;
    let room = PAGE_ROWS - entries.len();
    let owners = if room == 0 {
        Vec::new()
    } else {
        db.query_all(
            "SELECT rowid FROM js_cell_state_owners WHERE updated_at_ms < ?1 \
             ORDER BY updated_at_ms LIMIT ?2",
            (cutoff_ms, room as i64),
            |row| row.i64(0),
        )
        .await?
    };
    let done = entries.len() < PAGE_ROWS && owners.len() < room;
    let deletes = [("js_cell_state", entries), ("js_cell_state_owners", owners)]
        .into_iter()
        .filter(|(_, rowids)| !rowids.is_empty())
        .collect();
    Ok(Selection {
        done,
        deletes,
        ..Selection::default()
    })
}

/// Delete the selected rows still idle at the delete: a store that refreshed
/// one after the page's read keeps it, and its write conflicts with this one
/// rather than being lost to it.
async fn delete_idle_js_cell_state(
    conn: &TrackedConnection,
    table: &str,
    rowids: &[i64],
    now: i64,
) -> DbResult<u64> {
    let sql = format!(
        "DELETE FROM {table} WHERE rowid IN ({}) AND updated_at_ms < ?{}",
        placeholders(rowids.len()),
        rowids.len() + 1
    );
    let mut values: Vec<Value> = rowids.iter().copied().map(Value::Integer).collect();
    values.push(Value::Integer(js_cell_state_cutoff_ms(now)));
    Ok(conn.execute(&sql, values).await?)
}

/// Aged ad-hoc profiles, at most [`PAGE_ROWS`] rows across both tables.
/// `updated_at_unix_ms` is milliseconds; the pass clock is seconds.
async fn select_ad_hoc_profiles(db: &LocalDb, now: i64) -> DbResult<Selection> {
    let cutoff_ms = (now - AD_HOC_PROFILE_AGE_S).saturating_mul(1_000);
    let version = i64::from(cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION);
    let walk = |sql: &'static str, limit: usize| {
        db.query_all(
            sql,
            (
                version,
                AD_HOC_COMMAND_KEY_PREFIX,
                AD_HOC_COMMAND_KEY_END,
                cutoff_ms,
                limit as i64,
            ),
            |row| row.i64(0),
        )
    };
    let resource = walk(AD_HOC_RESOURCE_WALK, PAGE_ROWS).await?;
    let duration = match PAGE_ROWS - resource.len() {
        0 => Vec::new(),
        room => walk(AD_HOC_DURATION_WALK, room).await?,
    };
    let done = resource.len() + duration.len() < PAGE_ROWS;
    let mut deletes = Vec::new();
    for (table, rowids) in [
        ("command_resource_profiles", resource),
        ("command_duration_profiles", duration),
    ] {
        if !rowids.is_empty() {
            deletes.push((table, rowids));
        }
    }
    Ok(Selection {
        deletes,
        done,
        ..Selection::default()
    })
}

/// Terminal streams and their chunks, at most [`PAGE_ROWS`] rows in all. A
/// stream is deleted only in the page that also deletes its last chunks, so a
/// write never relies on the cascade to remove an unbounded number of rows. A
/// stream with more chunks than fit is trimmed over several pages and revisited
/// until it is empty.
async fn select_terminal_streams(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let cutoff = now - TERMINAL_STREAM_AGE_S;
    let after = cursor.rowid;
    let (selection, next) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn.query(STREAM_WALK, (after, PAGE_ROWS as i64)).await?;
                while let Some(row) = rows.next().await? {
                    walked.push((
                        row.i64(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.opt_i64(3)?,
                        row.i64(4)?,
                    ));
                }
                drop(rows);
                let walked_all = walked.len() < PAGE_ROWS;
                let mut next = after;
                let mut chunks: Vec<i64> = Vec::new();
                let mut streams: Vec<i64> = Vec::new();
                let mut reached_new = false;
                let mut full = false;
                for (rowid, id, status, finalized_at, created_at) in walked {
                    if created_at >= cutoff {
                        reached_new = true;
                        break;
                    }
                    let terminal = matches!(status.as_str(), "finalized" | "aborted");
                    if !terminal || finalized_at.is_none_or(|at| at >= cutoff) {
                        next = rowid;
                        continue;
                    }
                    let room = PAGE_ROWS - chunks.len() - streams.len();
                    if room == 0 {
                        full = true;
                        break;
                    }
                    let mut found = Vec::new();
                    let mut chunk_rows = conn.query(STREAM_CHUNKS, (id, room as i64)).await?;
                    while let Some(chunk) = chunk_rows.next().await? {
                        found.push(chunk.i64(0)?);
                    }
                    drop(chunk_rows);
                    let emptied = found.len() < room;
                    chunks.extend(found);
                    if emptied {
                        streams.push(rowid);
                        next = rowid;
                    } else {
                        // Revisit this stream on the next page.
                        full = true;
                        break;
                    }
                }
                let mut deletes = Vec::new();
                if !chunks.is_empty() {
                    deletes.push(("message_stream_chunks", chunks));
                }
                if !streams.is_empty() {
                    deletes.push(("message_streams", streams));
                }
                let done = deletes.is_empty() && !full && (reached_new || walked_all);
                Ok((
                    Selection {
                        deletes,
                        unlink_parents: Vec::new(),
                        done,
                        bytes: 0,
                    },
                    next,
                ))
            })
        })
        .await?;
    cursor.rowid = next;
    Ok(selection)
}

/// Invalidated code maps, never a project's newest. The table is walked whole
/// once per pass; this rule is what keeps it at a few rows per project.
async fn select_invalidated_codemaps(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let cutoff = now - INVALIDATED_CODEMAP_AGE_S;
    let after = cursor.rowid;
    let (selection, next) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn
                    .query(CODEMAP_WALK, (after, CODEMAP_WALK_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    walked.push((row.i64(0)?, row.text(1)?, row.i64(2)?, row.opt_i64(3)?));
                }
                drop(rows);
                let walked_all = walked.len() < CODEMAP_WALK_ROWS;
                let mut newest: HashMap<String, i64> = HashMap::new();
                let mut rowids = Vec::new();
                let mut next = after;
                let mut full = false;
                for (rowid, project_id, computed_at, invalidated_at) in walked {
                    if rowids.len() == CODEMAP_PAGE_ROWS {
                        full = true;
                        break;
                    }
                    next = rowid;
                    if invalidated_at.is_none_or(|at| at >= cutoff) {
                        continue;
                    }
                    let project_newest = match newest.get(&project_id) {
                        Some(value) => *value,
                        None => {
                            let mut max = conn.query(CODEMAP_NEWEST, (project_id.clone(),)).await?;
                            let value = match max.next().await? {
                                Some(row) => row.opt_i64(0)?.unwrap_or(i64::MIN),
                                None => i64::MIN,
                            };
                            drop(max);
                            newest.insert(project_id.clone(), value);
                            value
                        }
                    };
                    if computed_at < project_newest {
                        rowids.push(rowid);
                    }
                }
                let done = rowids.is_empty() && !full && walked_all;
                let deletes = if rowids.is_empty() {
                    Vec::new()
                } else {
                    vec![("codemap_cache", rowids)]
                };
                Ok((
                    Selection {
                        deletes,
                        unlink_parents: Vec::new(),
                        done,
                        bytes: 0,
                    },
                    next,
                ))
            })
        })
        .await?;
    cursor.rowid = next;
    Ok(selection)
}

/// Arc versions older than the newest [`ARC_VERSIONS_KEPT`], oldest first. The
/// version a deleted row's child points at is cleared in the same write, so the
/// self-reference never dangles.
async fn select_superseded_arcs(db: &LocalDb, cursor: &mut Cursor) -> DbResult<Selection> {
    if cursor.job.is_none() {
        let after = cursor.after_job.clone();
        let chains = db
            .query_all(ARC_CHAINS, (after, ARC_CHAIN_BATCH), |row| {
                Ok((row.text(0)?, row.i64(1)?))
            })
            .await?;
        let exhausted = (chains.len() as i64) < ARC_CHAIN_BATCH;
        let mut chosen = None;
        for (job_id, newest) in chains {
            cursor.after_job = job_id.clone();
            if newest > ARC_VERSIONS_KEPT {
                chosen = Some((job_id, newest));
                break;
            }
        }
        match chosen {
            Some(chain) => {
                cursor.job = Some(chain);
                cursor.after_version = 0;
            }
            None => {
                return Ok(Selection {
                    done: exhausted,
                    ..Selection::default()
                })
            }
        }
    }
    let Some((job_id, newest)) = cursor.job.clone() else {
        return Ok(Selection::default());
    };
    let keep_from = newest - ARC_VERSIONS_KEPT;
    let after_version = cursor.after_version;
    let (victims, last_version, examined) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut pinned = Vec::new();
                let mut rows = conn.query(ARC_PINNED, (job_id.clone(),)).await?;
                while let Some(row) = rows.next().await? {
                    pinned.push(row.i64(0)?);
                }
                drop(rows);
                let mut victims = Vec::new();
                let mut last_version = after_version;
                let mut examined = 0usize;
                let mut rows = conn
                    .query(
                        ARC_SUPERSEDED,
                        (job_id, keep_from, after_version, ARC_PAGE_ROWS as i64),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    examined += 1;
                    let version = row.i64(3)?;
                    last_version = version;
                    if row.text(2)? == "arc" && !pinned.contains(&version) {
                        victims.push((row.i64(0)?, row.text(1)?));
                    }
                }
                Ok((victims, last_version, examined))
            })
        })
        .await?;
    cursor.after_version = last_version;
    if examined < ARC_PAGE_ROWS {
        cursor.job = None;
    }
    let (rowids, ids): (Vec<i64>, Vec<String>) = victims.into_iter().unzip();
    Ok(Selection {
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![("artifacts", rowids)]
        },
        unlink_parents: ids,
        done: false,
        bytes: 0,
    })
}

/// Settled waits older than [`SETTLED_WAIT_AGE_S`], oldest first: first those
/// with no settle time (aged by creation), then the rest by settle time. Both
/// walks read only `idx_agent_waits_settled`, never a row's payload.
///
/// The walk steps past what it read only when a page held a row back. A page
/// that deletes everything it read leaves nothing behind it, so the next page
/// starts where this one did and rows that share a settle time are never
/// split. After a held row, rows tied with the page's last settle time wait for
/// the next pass.
///
/// Reading the held set and deleting in a later write cannot race a reclaim: a
/// row is reclaimable only while its permission is pending, which holds it here,
/// and a permission never returns to pending. A row the transfer retires now is
/// a week too young for either walk.
async fn select_settled_waits(db: &LocalDb, now: i64, cursor: &mut Cursor) -> DbResult<Selection> {
    let cutoff = (now - SETTLED_WAIT_AGE_S) * 1_000;
    let stamped = cursor.waits_stamped;
    let walk = if stamped {
        SETTLED_WAIT_WALK
    } else {
        UNSTAMPED_WAIT_WALK
    };
    let after = cursor.after_at.unwrap_or(i64::MIN);
    let (walked, held) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn
                    .query(walk, (after, cutoff, WAIT_PAGE_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    walked.push((row.i64(0)?, row.i64(1)?));
                }
                drop(rows);
                let mut held = HashSet::new();
                if !walked.is_empty() {
                    let mut rows = conn
                        .query(
                            HELD_TRANSFERRED_WAITS,
                            (TRANSFERRED_TO_INNER_WAIT.to_string(),),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        held.insert(row.i64(0)?);
                    }
                }
                Ok((walked, held))
            })
        })
        .await?;
    let walked_all = walked.len() < WAIT_PAGE_ROWS;
    let last_at = walked.last().map(|(_, at)| *at);
    let mut rowids = Vec::new();
    let mut held_any = false;
    for (rowid, _) in walked {
        if held.contains(&rowid) {
            held_any = true;
        } else {
            rowids.push(rowid);
        }
    }
    let mut done = false;
    if walked_all && stamped {
        done = true;
    } else if walked_all {
        cursor.waits_stamped = true;
        cursor.after_at = None;
    } else if held_any {
        cursor.after_at = last_at;
    }
    Ok(Selection {
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![("agent_waits", rowids)]
        },
        unlink_parents: Vec::new(),
        done,
        bytes: 0,
    })
}

/// The identity a regeneration's readers group its rows by: the rule's
/// `paths`, as cairn-core's `stale_failures` keeps the newest row per paths.
/// A row whose rule does not parse is its own group, so it is never shadowed.
fn regeneration_rule_key(rule_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(rule_json)
        .ok()
        .and_then(|rule| rule.get("paths").map(ToString::to_string))
        .unwrap_or_else(|| rule_json.to_string())
}

/// Settled regenerations nothing reads any more ([`Eviction::SettledRegenerations`]).
///
/// Each branch's readers want its newest row (the rebase page, a re-dispatch)
/// and the newest row of each rule (the stale marker a merge, the PR and a red
/// lane are told), so an older row of the same rule is invisible to them once
/// no merge is still waiting on it by id. Deleting a shadowed row therefore
/// exposes nothing. A branch no live job holds has no readers left; its rows
/// go in rowid order, oldest first, so a page never leaves an older failed row
/// newest of its rule.
async fn select_settled_regenerations(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let shadowed_cutoff = (now - SHADOWED_REGENERATION_AGE_S) * 1_000;
    let retired_cutoff = (now - RETIRED_REGENERATION_AGE_S) * 1_000;
    let after = cursor.rowid;
    let (rowids, walked, next) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn
                    .query(REGENERATION_WALK, (after, PAGE_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    walked.push((
                        row.i64(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.i64(4)?,
                    ));
                }
                drop(rows);
                let count = walked.len();
                let next = walked.last().map_or(after, |row| row.0);
                // Per branch: the rows a newer row of the same rule shadows,
                // and whether a live job holds it (asked only when needed).
                let mut shadowed: HashMap<(String, String), HashSet<i64>> = HashMap::new();
                let mut live: HashMap<(String, String), bool> = HashMap::new();
                let live_sql = live_branch_sql();
                let mut rowids = Vec::new();
                for (id, project_id, bookmark, state, updated_ms) in walked {
                    if matches!(state.as_str(), "pending" | "running") {
                        continue;
                    }
                    let branch = (project_id, bookmark);
                    if !shadowed.contains_key(&branch) {
                        let mut newest: HashMap<String, i64> = HashMap::new();
                        let mut ids = Vec::new();
                        let mut rows = conn
                            .query(REGENERATION_BRANCH, (branch.0.clone(), branch.1.clone()))
                            .await?;
                        while let Some(row) = rows.next().await? {
                            let (row_id, key) = (row.i64(0)?, regeneration_rule_key(&row.text(1)?));
                            let top = newest.entry(key.clone()).or_insert(row_id);
                            *top = (*top).max(row_id);
                            ids.push((row_id, key));
                        }
                        drop(rows);
                        let set = ids
                            .into_iter()
                            .filter(|(row_id, key)| newest[key] > *row_id)
                            .map(|(row_id, _)| row_id)
                            .collect();
                        shadowed.insert(branch.clone(), set);
                    }
                    if shadowed[&branch].contains(&id) && updated_ms < shadowed_cutoff {
                        rowids.push(id);
                        continue;
                    }
                    if updated_ms >= retired_cutoff {
                        continue;
                    }
                    let held = match live.get(&branch) {
                        Some(held) => *held,
                        None => {
                            let mut rows = conn
                                .query(&live_sql, (branch.0.clone(), branch.1.clone()))
                                .await?;
                            let held = rows.next().await?.is_some();
                            drop(rows);
                            live.insert(branch.clone(), held);
                            held
                        }
                    };
                    if !held {
                        rowids.push(id);
                    }
                }
                Ok((rowids, count, next))
            })
        })
        .await?;
    cursor.rowid = next;
    Ok(Selection {
        done: rowids.is_empty() && walked < PAGE_ROWS,
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![("branch_regenerations", rowids)]
        },
        unlink_parents: Vec::new(),
        bytes: 0,
    })
}

/// One walked row of [`Eviction::SettledCheckRequests`]: its rowid, the time
/// its walk stops at, whether the rule deletes it, and its stored bytes.
struct CheckRow {
    rowid: i64,
    born_ms: i64,
    delete: bool,
    bytes: i64,
}

/// Choose a page of `rows` to delete: up to [`QUEUE_PAGE_BYTES`] (at least one
/// row), stopping at the first row born at or after `cutoff_ms`. Returns the
/// rowids, their bytes, the last rowid consumed and whether the walk is over.
fn check_page(rows: Vec<CheckRow>, cutoff_ms: i64, after: i64) -> (Vec<i64>, i64, i64, bool) {
    let walked_all = rows.len() < CHECK_REQUEST_WALK_ROWS;
    let (mut rowids, mut bytes, mut last) = (Vec::new(), 0i64, after);
    let mut reached_new = false;
    for row in rows {
        if row.born_ms >= cutoff_ms {
            reached_new = true;
            break;
        }
        if row.delete {
            if !rowids.is_empty() && bytes + row.bytes > QUEUE_PAGE_BYTES {
                break;
            }
            rowids.push(row.rowid);
            bytes += row.bytes;
        }
        last = row.rowid;
    }
    let over = rowids.is_empty() && (reached_new || walked_all);
    (rowids, bytes, last, over)
}

/// Settled check requests, then delivered write waves
/// ([`Eviction::SettledCheckRequests`]), at most [`QUEUE_PAGE_BYTES`] a page.
async fn select_settled_check_requests(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    if cursor.check_waves {
        return select_delivered_waves(db, now, cursor).await;
    }
    let write_cutoff = (now - SETTLED_WRITE_REQUEST_AGE_S) * 1_000;
    let other_cutoff = (now - SETTLED_CHECK_REQUEST_AGE_S) * 1_000;
    let after = cursor.rowid;
    let rows = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn
                    .query(CHECK_REQUEST_WALK, (after, CHECK_REQUEST_WALK_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    walked.push((
                        row.i64(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                        row.opt_text(5)?,
                        row.i64(6)?,
                    ));
                }
                drop(rows);
                let mut pending: HashMap<String, bool> = HashMap::new();
                let mut checked = Vec::with_capacity(walked.len());
                for (rowid, consumer, state, settled_ms, accepted_ms, job, bytes) in walked {
                    let settled = CHECK_REQUEST_SETTLED_STATES.contains(&state.as_str());
                    let delete = settled
                        && if consumer == "write" {
                            settled_ms < write_cutoff
                                && match job {
                                    None => true,
                                    Some(job) => {
                                        let held = match pending.get(&job) {
                                            Some(held) => *held,
                                            None => {
                                                let mut rows = conn
                                                    .query(WRITE_JOB_PENDING_WAVE, (job.clone(),))
                                                    .await?;
                                                let held = rows.next().await?.is_some();
                                                drop(rows);
                                                pending.insert(job, held);
                                                held
                                            }
                                        };
                                        !held
                                    }
                                }
                        } else {
                            settled_ms < other_cutoff
                        };
                    checked.push(CheckRow {
                        rowid,
                        born_ms: accepted_ms,
                        delete,
                        bytes,
                    });
                }
                Ok(checked)
            })
        })
        .await?;
    let (rowids, bytes, last, over) = check_page(rows, write_cutoff, after);
    if over {
        cursor.check_waves = true;
        cursor.rowid = 0;
    } else {
        cursor.rowid = last;
    }
    Ok(Selection {
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![("check_requests", rowids)]
        },
        unlink_parents: Vec::new(),
        done: false,
        bytes: bytes as u64,
    })
}

async fn select_delivered_waves(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let cutoff = (now - DELIVERED_WAVE_AGE_S) * 1_000;
    let after = cursor.rowid;
    let rows = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walked = Vec::new();
                let mut rows = conn
                    .query(WRITE_WAVE_WALK, (after, CHECK_REQUEST_WALK_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    walked.push((
                        row.i64(0)?,
                        row.text(1)?,
                        row.i64(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                    ));
                }
                drop(rows);
                let mut checked = Vec::with_capacity(walked.len());
                for (rowid, job, delivered, created_ms, bytes) in walked {
                    let delete = delivered != 0 && created_ms < cutoff && {
                        let mut rows = conn
                            .query(WRITE_WAVE_PENDING_BEFORE, (job, created_ms))
                            .await?;
                        let held = rows.next().await?.is_some();
                        drop(rows);
                        !held
                    };
                    checked.push(CheckRow {
                        rowid,
                        born_ms: created_ms,
                        delete,
                        bytes,
                    });
                }
                Ok(checked)
            })
        })
        .await?;
    let (rowids, bytes, last, over) = check_page(rows, cutoff, after);
    cursor.rowid = last;
    Ok(Selection {
        deletes: if rowids.is_empty() {
            Vec::new()
        } else {
            vec![("write_check_waves", rowids)]
        },
        unlink_parents: Vec::new(),
        done: over,
        bytes: bytes as u64,
    })
}

/// Settled placement-journal entries ([`Eviction::SettledQueueEntries`]), at
/// most [`QUEUE_PAGE_ROWS`] rows and [`QUEUE_PAGE_BYTES`] a page.
///
/// An entry goes whole, in ascending sequence. One larger than a page (a
/// backlog entry parked for hours carries thousands of rows) is deleted over
/// several pages with its terminal row last, so it stays selectable until it
/// is gone; meanwhile a reader of a week-old entry may see its history
/// truncated from the front, never a live entry touched. Deleted rows leave
/// the index, so each incarnation and state is re-read from its start rather
/// than from a cursor.
///
/// A marker goes only once no row of its incarnation remains. The running
/// incarnation has no marker until a later start closes it, and no rows are
/// ever written under a closed one, so a marker read as empty stays empty
/// until the write that deletes it.
async fn select_settled_queue_entries(
    db: &LocalDb,
    now: i64,
    cursor: &mut Cursor,
) -> DbResult<Selection> {
    let cutoff = (now - QUEUE_ENTRY_AGE_S) * 1_000;
    let walk = std::mem::take(&mut cursor.queue);
    let (rows, bytes, markers, done, walk) = db
        .read(move |conn| {
            Box::pin(async move {
                let mut walk = walk;
                let mut rows: Vec<i64> = Vec::new();
                let mut bytes: i64 = 0;
                let mut full = false;
                while !walk.markers && !full {
                    if walk.incarnation.is_none() || walk.state == QUEUE_TERMINAL_STATES.len() {
                        let after = walk.incarnation.clone().unwrap_or_default();
                        let mut next = conn.query(QUEUE_NEXT_INCARNATION, (after,)).await?;
                        let found = match next.next().await? {
                            Some(row) => Some(row.text(0)?),
                            None => None,
                        };
                        drop(next);
                        match found {
                            Some(incarnation) => {
                                walk.incarnation = Some(incarnation);
                                walk.state = 0;
                            }
                            None => walk.markers = true,
                        }
                        continue;
                    }
                    let room = QUEUE_PAGE_ROWS - rows.len();
                    let incarnation = walk.incarnation.clone().unwrap_or_default();
                    let state = QUEUE_TERMINAL_STATES[walk.state];
                    let mut settled = Vec::new();
                    let mut found = conn
                        .query(
                            QUEUE_SETTLED_ENTRIES,
                            (incarnation, state, cutoff, room as i64),
                        )
                        .await?;
                    while let Some(row) = found.next().await? {
                        settled.push((row.text(0)?, row.i64(1)?));
                    }
                    drop(found);
                    let exhausted = settled.len() < room;
                    for (entry, terminal) in settled {
                        let room = QUEUE_PAGE_ROWS - rows.len();
                        if room == 0 {
                            full = true;
                            break;
                        }
                        let mut last = None;
                        let mut cut = false;
                        let mut found = conn.query(QUEUE_ENTRY_ROWS, (entry, room as i64)).await?;
                        while let Some(row) = found.next().await? {
                            let size = row.opt_i64(2)?.unwrap_or(0);
                            // At least one row a page, however large.
                            if !rows.is_empty() && bytes + size > QUEUE_PAGE_BYTES {
                                cut = true;
                                break;
                            }
                            rows.push(row.i64(0)?);
                            bytes += size;
                            last = Some(row.i64(1)?);
                        }
                        drop(found);
                        let emptied = !cut && last.is_some_and(|seq| seq >= terminal);
                        if !emptied {
                            // The rest of this entry, terminal row last, on
                            // the next page.
                            full = true;
                            break;
                        }
                    }
                    if rows.len() == QUEUE_PAGE_ROWS {
                        full = true;
                    } else if exhausted && !full {
                        walk.state += 1;
                    }
                }
                let mut markers = Vec::new();
                let mut done = false;
                if walk.markers && !full {
                    let room = QUEUE_PAGE_ROWS - rows.len();
                    let mut walked = Vec::new();
                    let mut found = conn
                        .query(QUEUE_MARKER_WALK, (walk.after_marker, room as i64))
                        .await?;
                    while let Some(row) = found.next().await? {
                        walked.push((row.i64(0)?, row.text(1)?));
                    }
                    drop(found);
                    done = walked.len() < room;
                    for (rowid, incarnation) in walked {
                        walk.after_marker = rowid;
                        let mut left = conn
                            .query(QUEUE_INCARNATION_ROW, (incarnation.as_str(),))
                            .await?;
                        let emptied = left.next().await?.is_none();
                        drop(left);
                        if emptied {
                            // A capture registered before the first queue entry
                            // still needs this evidence to settle after restart.
                            let mut pending = conn
                                .query(
                                    "SELECT 1 FROM execution_outputs o
                                      JOIN run_batch_requests r ON r.request_id = o.request_id
                                     WHERE o.request_id IS NOT NULL AND o.capture = 'capturing'
                                       AND o.pinned = 0 AND o.writer_attempt IS NULL
                                       AND r.incarnation = ?1 AND r.attempt_id IS NULL
                                       AND r.first_process_dispatch_ms IS NULL LIMIT 1",
                                    (incarnation.as_str(),),
                                )
                                .await?;
                            if pending.next().await?.is_none() {
                                markers.push(rowid);
                            }
                        }
                    }
                }
                Ok((rows, bytes, markers, done, walk))
            })
        })
        .await?;
    cursor.queue = walk;
    let mut deletes = Vec::new();
    if !rows.is_empty() {
        deletes.push(("execution_queue", rows));
    }
    if !markers.is_empty() {
        deletes.push(("execution_queue_closed_incarnations", markers));
    }
    Ok(Selection {
        deletes,
        unlink_parents: Vec::new(),
        done,
        bytes: bytes.max(0) as u64,
    })
}

/// How much one pass may do before it yields to the next.
#[derive(Debug, Clone, Copy)]
pub struct EvictorBudget {
    /// Wall time after which the pass stops starting pages.
    pub pass_time: Duration,
    /// Rows after which the pass stops starting pages.
    pub pass_rows: usize,
    /// Logical-log size at which the pass folds before its next page.
    pub fold_at_log_bytes: u64,
    /// The fold work (excluding the drain and the fold's fixed cost) the pass
    /// lets its unfolded pages accumulate before it folds them, or `None` to
    /// fold on log size alone. See [`EvictorState`].
    pub fold_work_target: Option<Duration>,
    /// Folds one pass may ask for; past it the pass ends and leaves the rest
    /// to the next pass.
    pub folds_per_pass: usize,
    /// How long one page's write may take before the pass stops starting pages.
    pub slow_write: Duration,
}

impl EvictorBudget {
    /// The orchestrator's pass, every [`PASS_INTERVAL`]. Each fold closes the
    /// connection gate for its drain plus about half a second of work.
    ///
    /// Eight folds keep one pass's fold work under about 10 s: the first fold
    /// settles whatever log the pass inherited (up to the periodic fold's
    /// 64 MiB, usually 1 to 4 s in production), and each of the other seven
    /// costs about the half-second target plus the fold's fixed cost. Nothing
    /// bounds a fold that runs long, and production has seen one at 19 s over
    /// 34 MiB. Under a CPU and fsync storm on a clone of production, twelve
    /// passes at this cap did at most 5.6 s of fold work a pass, with no fold
    /// over 1.6 s, none abandoned, and no caller refused (cairn/6041).
    ///
    /// A page's write taking a second means the host is saturated. Eviction is
    /// background work, so the pass stops adding to it rather than finishing
    /// its budget.
    pub const PRODUCTION: Self = Self {
        pass_time: Duration::from_secs(90),
        pass_rows: 200_000,
        fold_at_log_bytes: super::FOLD_AT_LOG_BYTES,
        fold_work_target: Some(Duration::from_millis(500)),
        folds_per_pass: 8,
        slow_write: Duration::from_secs(1),
    };
}

/// The environment variable an operator sets to stop the evictor without a
/// rebuild. Read once, when the evictor's loop is spawned.
pub const EVICTOR_ENV: &str = "CAIRN_RETENTION_EVICTOR";

/// Whether the evictor runs, given [`EVICTOR_ENV`]'s value. It runs unless
/// the operator turned it off explicitly; an unset or unrecognised value
/// leaves it on, because eviction is what keeps the database bounded.
pub fn evictor_enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

/// The most pages one fold covers, however cheap a rule's pages fold.
const MAX_PAGES_PER_FOLD: usize = 64;

/// How many times larger than the window it was last measured over a rule's
/// next window may be. Once the floor is taken out, one low sample can read as
/// a page costing nothing, and the fold that disproves it should not be
/// [`MAX_PAGES_PER_FOLD`] pages of code maps.
const MAX_WINDOW_GROWTH: usize = 4;

/// How many measured folds the floor is the least of: about five passes, so it
/// follows the host's condition rather than its best moment.
const FLOOR_SAMPLES: usize = 32;

/// One rule's measured fold cost.
#[derive(Debug, Clone, Copy)]
struct FoldCost {
    ms_per_page: f64,
    /// The pages of the window last measured.
    window: usize,
}

/// What the evictor has learned about folding, kept across passes.
///
/// A fold's cost follows the payload the deletes freed, not the log they
/// wrote: on the 10-30 clone 677k outbox deletes (2.5 GB of payload) wrote
/// about 90 MiB of log and the fold took 50 s, and 1,403 code-map deletes
/// (1.3 GB) wrote under 32 MiB and took 144 s. A log-size threshold therefore
/// cannot bound a fold. Instead the evictor measures each rule's fold work per
/// deleted page, and folds before the pages it has not folded are expected to
/// cost more than [`EvictorBudget::fold_work_target`]. A rule it has not
/// measured yet folds after its first page.
///
/// It learns only from folds whose window began at the pass's own previous
/// fold. A pass's first fold covers whatever log other writers left since the
/// last fold, up to the periodic fold's 64 MiB, and any pages carried over from
/// an earlier pass. In production that log, not the pass's page, is where the
/// fold's work went: about 1 s at 30 MiB, against 70-300 ms over a log near
/// empty. Charging it to the page made a rule look many times its cost
/// (cairn/5655, cairn/6041). That fold settles the log and teaches nothing.
///
/// A fold also has a fixed cost that no page caused. Counting that against the
/// pages made the estimate depend on the window, and stopped a window growing
/// at all once the fixed cost reached the target, so the estimate is the work
/// above a floor, and the target bounds what the pages add. The floor is the
/// least of the recent measured folds. Each of those is the true fixed cost
/// plus that fold's own pages, so the floor errs high and understates a page,
/// which errs toward a larger window. When one-page folds set the floor, the
/// understatement is one page's worth of the window: about a quarter at four
/// pages, less beyond, and all of it at one page, where the sample can read as
/// zero. `MAX_WINDOW_GROWTH` and `MAX_PAGES_PER_FOLD` are what bound that.
#[derive(Debug, Default)]
pub struct EvictorState {
    /// Retirement keyset survives budget stops; reset after archival catches up.
    gated_evidence: super::queue_evidence::GatedEvidenceWalk,
    /// Fold work per deleted page above the floor, per rule.
    costs: HashMap<Eviction, FoldCost>,
    /// The work of the last [`FLOOR_SAMPLES`] measured folds, in milliseconds.
    recent_work_ms: VecDeque<u64>,
    /// Deleted pages no fold has covered yet, and the rule that wrote them.
    unfolded: Option<(Eviction, usize)>,
    /// How long a resolved execution's history stays in the database before
    /// [`Eviction::PackedHistory`] archives it, in seconds. The caller sets it
    /// before each pass from the storage budget
    /// ([`history_pack::budget::current_window`]); `None` is the default hot
    /// window.
    pub history_window: Option<i64>,
    /// The index in [`Eviction::ALL`] the next [`run_pass`] starts at.
    start: usize,
}

impl EvictorState {
    /// [`Self::history_window`], or the default hot window when unset.
    pub fn history_window_secs(&self) -> i64 {
        self.history_window.unwrap_or(DEFAULT_HISTORY_WINDOW_S)
    }

    /// The fold work per page learned for `eviction`, above the floor, in
    /// milliseconds, or `None` before its first measured fold.
    pub fn fold_ms_per_page(&self, eviction: Eviction) -> Option<f64> {
        self.costs.get(&eviction).map(|cost| cost.ms_per_page)
    }

    /// How many unfolded pages of `eviction` one fold may cover.
    pub fn pages_per_fold(&self, eviction: Eviction, target: Duration) -> usize {
        let Some(cost) = self.costs.get(&eviction) else {
            return 1;
        };
        let affordable = if cost.ms_per_page > 0.0 {
            (target.as_millis() as f64 / cost.ms_per_page) as usize
        } else {
            MAX_PAGES_PER_FOLD
        };
        affordable
            .min(cost.window * MAX_WINDOW_GROWTH)
            .clamp(1, MAX_PAGES_PER_FOLD)
    }

    /// Whether the unfolded pages must be folded before `next` deletes more.
    fn fold_due(&self, next: Eviction, target: Duration) -> bool {
        match self.unfolded {
            None => false,
            // Fold windows hold one rule, so each fold measures one rule.
            Some((rule, _)) if rule != next => true,
            Some((rule, pages)) => pages >= self.pages_per_fold(rule, target),
        }
    }

    fn deleted_page(&mut self, eviction: Eviction) {
        self.unfolded = match self.unfolded {
            Some((rule, pages)) if rule == eviction => Some((rule, pages + 1)),
            _ => Some((eviction, 1)),
        };
    }

    fn folded(&mut self, work: Duration) {
        let Some((rule, pages)) = self.unfolded.take() else {
            return;
        };
        let work_ms = work.as_millis() as u64;
        let floor_ms = self.recent_work_ms.iter().min().copied().unwrap_or(0);
        let sample = work_ms.saturating_sub(floor_ms) as f64 / pages as f64;
        let ms_per_page = match self.costs.get(&rule) {
            Some(previous) => (previous.ms_per_page + sample) / 2.0,
            None => sample,
        };
        self.costs.insert(
            rule,
            FoldCost {
                ms_per_page,
                window: pages,
            },
        );
        self.recent_work_ms.push_back(work_ms);
        if self.recent_work_ms.len() > FLOOR_SAMPLES {
            self.recent_work_ms.pop_front();
        }
    }

    /// A fold covered the unfolded pages without measuring them.
    fn settled(&mut self) {
        self.unfolded = None;
    }

    /// Where the pass after `report` starts, given the order `rules` this one
    /// ran in. A pass that finished starts the next from the first rule. One
    /// that ended early starts the next at the rule it was serving, so a rule
    /// cut off mid-backlog resumes first, unless that rule is the one this pass
    /// began with: then it alone spent the budget, and the next pass starts at
    /// the rule after it. However small the budget, every rule is served within
    /// [`Eviction::ALL`]`.len()` passes.
    fn advance(&mut self, rules: &[Eviction], report: &PassReport) {
        self.start = match (report.end, report.rules.last()) {
            (PassEnd::Complete, _) | (_, None) => 0,
            (_, Some(last)) => {
                let index = Eviction::ALL
                    .iter()
                    .position(|rule| *rule == last.eviction)
                    .unwrap_or(0);
                if rules.first() == Some(&last.eviction) {
                    (index + 1) % Eviction::ALL.len()
                } else {
                    index
                }
            }
        };
    }
}

/// What one rule did in one pass.
#[derive(Debug, Clone)]
pub struct RuleReport {
    pub eviction: Eviction,
    pub pages: usize,
    pub rows: usize,
    /// Stored bytes of the deleted rows, for a rule that measures them
    /// ([`Eviction::measures_bytes`]); 0 otherwise.
    pub bytes: u64,
    /// Rows deleted by the largest single write.
    pub max_page_rows: usize,
    pub select_ms: Vec<u64>,
    pub write_ms: Vec<u64>,
    /// The rule ran out of work before the pass ended.
    pub finished: bool,
    pub error: Option<String>,
    /// What the rule has to say beyond its counts: for packed history, the
    /// rows archived per table and every scope that stays hot, with why.
    pub notes: Vec<String>,
}

/// Why a pass ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassEnd {
    /// Every rule ran out of work.
    Complete,
    TimeBudget,
    RowBudget,
    FoldBudget,
    /// A page's write took at least [`EvictorBudget::slow_write`].
    SlowWrite,
    /// A fold the pass needed failed: the log was at or past
    /// [`EvictorBudget::fold_at_log_bytes`], so deleting more would only grow
    /// it, or an earlier checkpoint attempt is still running in the engine.
    FoldFailed,
    /// A fold the pass needed was skipped because a declared maintenance read
    /// is open (see [`MaintenanceRead`]): the log was at or past
    /// [`EvictorBudget::fold_at_log_bytes`], and nothing can fold it until the
    /// read ends, so deleting more would only grow it.
    MaintenanceRead,
}

/// Why a fold did not fold.
#[derive(Debug, Clone)]
pub enum FoldFailure {
    /// The drain expired with connections still open. The attempts ran and
    /// lost to them.
    Drain {
        still_open: usize,
        /// Connections live when the gate closed: the set the drain waited on.
        open_at_close: usize,
        /// The longest-held of those still open: what it is, where it was
        /// asked for and how long it had been out.
        oldest: Option<DrainHolder>,
        /// Ad hoc reads the close interrupted, each paying one retry.
        ad_hoc_interrupted: usize,
    },
    /// The drain finished and the engine still refused, or no connection
    /// could be had for the fold.
    Engine(String),
    /// An earlier attempt is still running in the engine, so the fold neither
    /// closed the gate nor tried.
    InEngine,
}

impl FoldFailure {
    /// Why `checkpoint` failed, or `None` when it folded.
    pub fn of(checkpoint: &CheckpointReport) -> Option<Self> {
        let error = checkpoint.error.as_ref()?;
        Some(if checkpoint.in_engine {
            Self::InEngine
        } else if !checkpoint.drain.drained {
            Self::Drain {
                still_open: checkpoint.drain.still_open,
                open_at_close: checkpoint.drain.open_at_close,
                oldest: checkpoint.drain.oldest.clone(),
                ad_hoc_interrupted: checkpoint.drain.ad_hoc_interrupted,
            }
        } else {
            Self::Engine(error.clone())
        })
    }

    /// The failure as one JSON object: the shape both the retention and the
    /// checkpoint cadence's journal rows carry, so a query over failed folds
    /// never has to know which cadence a fold came from. `required` is
    /// whether the log needed the fold (see [`CheckpointReport::required`]).
    pub fn to_json(
        &self,
        log_bytes_before: u64,
        drain: Duration,
        required: bool,
    ) -> serde_json::Value {
        let mut failure = match self {
            Self::Drain {
                still_open,
                open_at_close,
                oldest,
                ad_hoc_interrupted,
            } => serde_json::json!({
                "kind": "drain",
                "still_open": still_open,
                "open_at_close": open_at_close,
                "oldest": oldest.as_ref().map(DrainHolder::to_json),
                "ad_hoc_interrupted": ad_hoc_interrupted,
            }),
            Self::Engine(error) => serde_json::json!({ "kind": "engine", "error": error }),
            Self::InEngine => serde_json::json!({ "kind": "in_engine" }),
        };
        failure["log_bytes_before"] = log_bytes_before.into();
        failure["drain_ms"] = (drain.as_millis() as u64).into();
        failure["required"] = required.into();
        failure
    }
}

impl std::fmt::Display for FoldFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Drain {
                still_open,
                oldest,
                ad_hoc_interrupted,
                ..
            } => {
                write!(f, "drain(still_open={still_open}")?;
                if *ad_hoc_interrupted > 0 {
                    write!(f, " ad_hoc_interrupted={ad_hoc_interrupted}")?;
                }
                if let Some(holder) = oldest {
                    write!(f, " {holder}")?;
                }
                write!(f, ")")
            }
            Self::Engine(error) => write!(f, "engine({error})"),
            Self::InEngine => write!(f, "in_engine"),
        }
    }
}

/// One fold the pass asked for.
#[derive(Debug, Clone)]
pub struct FoldRecord {
    pub log_bytes_before: u64,
    pub log_bytes_after: u64,
    /// The whole checkpoint, drain included.
    pub duration: Duration,
    /// The drain: the stall every other database call paid before the fold.
    pub drain: Duration,
    /// Why the fold did not fold, or `None` when it did.
    pub failure: Option<FoldFailure>,
    /// Whether the log needed this fold (see [`CheckpointReport::required`]).
    pub required: bool,
    /// Folds the log needed that had failed in a row after this one, across
    /// every caller (see [`LocalDb::fold_health`]).
    pub streak_after: u32,
}

impl FoldRecord {
    /// The failure as its journal row carries it, or `None` when it folded.
    pub fn failure_json(&self) -> Option<serde_json::Value> {
        self.failure
            .as_ref()
            .map(|failure| failure.to_json(self.log_bytes_before, self.drain, self.required))
    }

    /// The fold's own work, the part that scales with what was deleted.
    pub fn work(&self) -> Duration {
        self.duration.saturating_sub(self.drain)
    }

    pub fn succeeded(&self) -> bool {
        self.failure.is_none()
    }
}

/// What one pass did.
#[derive(Debug, Clone)]
pub struct PassReport {
    pub rules: Vec<RuleReport>,
    pub folds: Vec<FoldRecord>,
    pub log_peak_bytes: u64,
    pub duration: Duration,
    pub end: PassEnd,
    /// The maintenance read the pass skipped folds for. A skip records no
    /// [`FoldRecord`] and spends none of [`EvictorBudget::folds_per_pass`].
    pub folds_skipped_for: Option<MaintenanceRead>,
}

impl PassReport {
    pub fn rows(&self) -> usize {
        self.rules.iter().map(|rule| rule.rows).sum()
    }

    /// The pass as one JSON record, the per-rule figures beside the pass's
    /// own, for a journal row the pass line alone cannot be queried as. A
    /// failed fold carries why (see [`FoldFailure::to_json`]), and
    /// `fold_streak` is the streak after the pass's last fold, `null` when
    /// it attempted none.
    pub fn to_json(&self) -> serde_json::Value {
        let failed: Vec<&FoldRecord> = self
            .folds
            .iter()
            .filter(|fold| fold.failure.is_some())
            .collect();
        serde_json::json!({
            "end": format!("{:?}", self.end),
            "rows": self.rows(),
            "duration_ms": self.duration.as_millis() as u64,
            "folds": self.folds.len(),
            "folds_failed": failed.len(),
            "folds_failed_required": failed.iter().filter(|fold| fold.required).count(),
            "fold_failures": failed.iter().filter_map(|fold| fold.failure_json()).collect::<Vec<_>>(),
            "fold_failed": failed
                .last()
                .and_then(|fold| fold.failure.as_ref())
                .map(ToString::to_string),
            "fold_streak": self.folds.last().map(|fold| fold.streak_after),
            "log_peak_bytes": self.log_peak_bytes,
            "rules": self.rules.iter().map(|rule| serde_json::json!({
                "rule": rule.eviction.name(),
                "rows": rule.rows,
                "bytes": rule.eviction.measures_bytes().then_some(rule.bytes),
                "pages": rule.pages,
                "max_page_rows": rule.max_page_rows,
                "select_ms_total": rule.select_ms.iter().sum::<u64>(),
                "write_ms_total": rule.write_ms.iter().sum::<u64>(),
                "write_ms_max": rule.write_ms.iter().max().copied().unwrap_or(0),
                "finished": rule.finished,
                "error": rule.error,
                "notes": (!rule.notes.is_empty()).then_some(&rule.notes),
            })).collect::<Vec<_>>(),
        })
    }
}

/// The `q`-quantile of `values` (nearest rank), or 0 when there are none.
pub fn quantile(values: &[u64], q: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let rank = ((q * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

impl std::fmt::Display for PassReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "end={:?} rows={} duration_ms={} folds={} fold_work_ms_max={} fold_drain_ms_max={} \
             log_peak_mib={:.1}",
            self.end,
            self.rows(),
            self.duration.as_millis(),
            self.folds.len(),
            self.folds
                .iter()
                .map(|fold| fold.work().as_millis())
                .max()
                .unwrap_or(0),
            self.folds
                .iter()
                .map(|fold| fold.drain.as_millis())
                .max()
                .unwrap_or(0),
            self.log_peak_bytes as f64 / (1024.0 * 1024.0),
        )?;
        let failures: Vec<&FoldFailure> = self
            .folds
            .iter()
            .filter_map(|fold| fold.failure.as_ref())
            .collect();
        if let Some(last) = failures.last() {
            write!(f, " folds_failed={} fold_failed={last}", failures.len())?;
        }
        if let Some(read) = self.folds_skipped_for {
            write!(f, " folds skipped: {read} open")?;
        }
        for rule in &self.rules {
            write!(
                f,
                "; {} rows={}{} pages={} write_ms_p50={} p99={} max={}{}",
                rule.eviction.name(),
                rule.rows,
                if rule.eviction.measures_bytes() {
                    format!(" bytes={}", rule.bytes)
                } else {
                    String::new()
                },
                rule.pages,
                quantile(&rule.write_ms, 0.5),
                quantile(&rule.write_ms, 0.99),
                rule.write_ms.iter().max().copied().unwrap_or(0),
                match &rule.error {
                    Some(error) => format!(" error={error}"),
                    None if rule.finished => " finished".to_string(),
                    None => String::new(),
                }
            )?;
            for note in &rule.notes {
                write!(f, " [{note}]")?;
            }
        }
        Ok(())
    }
}

/// Run every [`Eviction`] once over `db` at `now` (unix seconds), within
/// `budget`. Each rule's error is recorded in its report and the pass moves to
/// the next rule. `state` carries what earlier passes learned, any pages they
/// left unfolded, and the rule this pass starts at.
///
/// The order rotates rather than always starting at the first rule, because a
/// pass that ends early otherwise ends in the same rule every time. With one
/// fold a pass that was all of them: every pass from 10-31 to 11-03 served
/// `done_outbox` alone, while `message_stream_chunks` grew to 1.4 GB against a
/// 256 MB budget (cairn/5655). Rotating keeps a fold window to one rule, which
/// is what lets each fold measure one rule's cost.
pub async fn run_pass(
    db: &LocalDb,
    now: i64,
    budget: EvictorBudget,
    state: &mut EvictorState,
) -> PassReport {
    let mut rules = Eviction::ALL;
    rules.rotate_left(state.start % Eviction::ALL.len());
    let report = run_rules(db, now, budget, state, &rules).await;
    state.advance(&rules, &report);
    report
}

/// [`run_pass`] restricted to `rules`, in the order given.
pub async fn run_rules(
    db: &LocalDb,
    now: i64,
    budget: EvictorBudget,
    state: &mut EvictorState,
    rules: &[Eviction],
) -> PassReport {
    let started = Instant::now();
    let mut report = PassReport {
        rules: Vec::new(),
        folds: Vec::new(),
        log_peak_bytes: db.logical_log_bytes(),
        duration: Duration::ZERO,
        end: PassEnd::Complete,
        folds_skipped_for: None,
    };
    let mut rows_total = 0usize;
    let mut slow_write = false;
    let mut folding = Folding {
        settling: true,
        since_failure: None,
    };
    'rules: for &eviction in rules {
        let mut rule = RuleReport {
            eviction,
            pages: 0,
            rows: 0,
            bytes: 0,
            max_page_rows: 0,
            select_ms: Vec::new(),
            write_ms: Vec::new(),
            finished: false,
            error: None,
            notes: Vec::new(),
        };
        let mut cursor = Cursor {
            gated_evidence: if eviction == Eviction::QueueEvidence {
                state.gated_evidence.clone()
            } else {
                super::queue_evidence::GatedEvidenceWalk::default()
            },
            history_window_secs: state.history_window_secs(),
            ..Cursor::default()
        };
        loop {
            if slow_write {
                // The pass is over whichever way this goes, unless the fold it
                // owes fails, which is the worse news to report.
                let fold =
                    fold_if_due(db, budget, state, &mut folding, eviction, &mut report).await;
                report.end = match fold {
                    Some(end @ (PassEnd::FoldFailed | PassEnd::MaintenanceRead)) => end,
                    _ => PassEnd::SlowWrite,
                };
            } else if started.elapsed() >= budget.pass_time {
                report.end = PassEnd::TimeBudget;
            } else if rows_total >= budget.pass_rows {
                report.end = PassEnd::RowBudget;
            } else if let Some(end) =
                fold_if_due(db, budget, state, &mut folding, eviction, &mut report).await
            {
                report.end = end;
            }
            if report.end != PassEnd::Complete {
                if eviction == Eviction::PackedHistory {
                    rule.notes = cursor.packed.tally.notes();
                }
                report.rules.push(rule);
                break 'rules;
            }
            match eviction.page(db, now, &mut cursor).await {
                Ok(page) => {
                    if eviction == Eviction::QueueEvidence {
                        state.gated_evidence = if page.done {
                            super::queue_evidence::GatedEvidenceWalk::default()
                        } else {
                            cursor.gated_evidence.clone()
                        };
                    }
                    rule.select_ms.push(page.select.as_millis() as u64);
                    if page.rows > 0 {
                        state.deleted_page(eviction);
                        if let Some(pages) = folding.since_failure.as_mut() {
                            *pages += 1;
                        }
                        rule.pages += 1;
                        rule.rows += page.rows;
                        rule.bytes += page.bytes;
                        rule.max_page_rows = rule.max_page_rows.max(page.rows);
                        rule.write_ms.push(page.write.as_millis() as u64);
                        rows_total += page.rows;
                        slow_write = page.write >= budget.slow_write;
                    }
                    report.log_peak_bytes = report.log_peak_bytes.max(db.logical_log_bytes());
                    if page.done {
                        rule.finished = true;
                        break;
                    }
                }
                Err(error) => {
                    rule.error = Some(error.to_string());
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
        if eviction == Eviction::PackedHistory {
            rule.notes = cursor.packed.tally.notes();
        }
        report.rules.push(rule);
    }
    // A fold that failed under the ceiling left its pages, and any deleted
    // since, for a later fold. Try once more before the pass leaves them to the
    // next one, unless nothing was deleted since the failure.
    if !matches!(report.end, PassEnd::FoldFailed | PassEnd::MaintenanceRead)
        && folding.since_failure.is_some_and(|pages| pages > 0)
    {
        if let Some(end @ (PassEnd::FoldFailed | PassEnd::MaintenanceRead)) =
            fold(db, budget, state, &mut folding, &mut report).await
        {
            report.end = end;
        }
    }
    report.duration = started.elapsed();
    report
}

/// What the pass knows about its own folds so far.
struct Folding {
    /// No fold has succeeded since the pass began or since a fold failed. The
    /// next fold to succeed then covers log and pages whose window did not
    /// begin at a fold of this pass, so it settles them without training the
    /// estimate (see [`EvictorState`]).
    settling: bool,
    /// Pages deleted since a fold failed, while no fold has succeeded since.
    since_failure: Option<usize>,
}

/// Fold before `next` deletes another page when the log has passed the
/// budget's threshold or the unfolded pages would cost more than the fold
/// target. Returns why the pass must end, if it must.
///
/// After a fold fails, the pass does not ask again until it has deleted
/// another window's worth of `next`'s pages, so a holder that outlives one
/// drain does not close the gate before every page. A fold of a log past the
/// threshold is due regardless.
async fn fold_if_due(
    db: &LocalDb,
    budget: EvictorBudget,
    state: &mut EvictorState,
    folding: &mut Folding,
    next: Eviction,
    report: &mut PassReport,
) -> Option<PassEnd> {
    let log_bytes = db.logical_log_bytes();
    report.log_peak_bytes = report.log_peak_bytes.max(log_bytes);
    let cost_due = budget
        .fold_work_target
        .is_some_and(|target| match folding.since_failure {
            Some(pages) => pages >= state.pages_per_fold(next, target),
            None => state.fold_due(next, target),
        });
    if log_bytes < budget.fold_at_log_bytes && !cost_due {
        return None;
    }
    fold(db, budget, state, folding, report).await
}

/// Fold now, within the pass's fold budget, and return why the pass must end,
/// if it must.
///
/// A failed fold ends the pass only when the fold was required, because the
/// log was at or past the threshold, or when an earlier attempt is still in
/// the engine and any fold this pass asks for would be refused the same way.
/// Under the threshold the fold was only bounding what the pass's own pages
/// will cost to fold, and one connection held past the drain budget is enough
/// to fail it: on 11-06 that ended 22 of 64 passes having deleted nothing, with
/// the log at 3 to 37 MiB (cairn/6324).
///
/// While a declared maintenance read is open the fold is skipped, not failed:
/// nothing can fold behind a statement that cannot yield, so asking would only
/// stall every call for a drain that loses. A skip ends the pass only when the
/// fold was required; under the threshold the pass keeps deleting, which can
/// grow the log only as far as the threshold before the skip ends it.
async fn fold(
    db: &LocalDb,
    budget: EvictorBudget,
    state: &mut EvictorState,
    folding: &mut Folding,
    report: &mut PassReport,
) -> Option<PassEnd> {
    if report.folds.len() >= budget.folds_per_pass {
        return Some(PassEnd::FoldBudget);
    }
    let log_bytes = db.logical_log_bytes();
    let required = log_bytes >= budget.fold_at_log_bytes;
    let skip = |read, report: &mut PassReport| {
        report.folds_skipped_for = Some(read);
        required.then_some(PassEnd::MaintenanceRead)
    };
    if let Some(read) = db.maintenance_read_open() {
        return skip(read, report);
    }
    let outcome = db
        .checkpoint_observed(3, Duration::from_millis(50), DrainBudget::PRODUCTION)
        .await;
    if let Some(read) = outcome
        .as_ref()
        .ok()
        .and_then(|checkpoint| checkpoint.maintenance_read)
    {
        return skip(read, report);
    }
    let record = match outcome {
        Ok(checkpoint) => FoldRecord {
            log_bytes_before: checkpoint.log_bytes_before,
            log_bytes_after: checkpoint.log_bytes_after,
            duration: checkpoint.duration,
            drain: checkpoint.drain.waited,
            failure: FoldFailure::of(&checkpoint),
            required: checkpoint.required,
            streak_after: checkpoint.fold_streak,
        },
        // What the fold streak counted for the pass, not a second look.
        Err(unconnected) => FoldRecord {
            log_bytes_before: unconnected.log_bytes_before,
            log_bytes_after: unconnected.log_bytes_before,
            duration: Duration::ZERO,
            drain: Duration::ZERO,
            failure: Some(FoldFailure::Engine(unconnected.error.to_string())),
            required: unconnected.required,
            streak_after: unconnected.fold_streak,
        },
    };
    let end = match &record.failure {
        None => {
            if folding.settling {
                state.settled();
            } else {
                state.folded(record.work());
            }
            folding.settling = false;
            folding.since_failure = None;
            None
        }
        Some(failure) => {
            folding.settling = true;
            folding.since_failure = Some(0);
            (required || matches!(failure, FoldFailure::InEngine)).then_some(PassEnd::FoldFailed)
        }
    };
    report.folds.push(record);
    end
}

#[cfg(test)]
mod tests;
