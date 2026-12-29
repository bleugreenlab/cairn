use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use futures_util::future::BoxFuture;

use super::check_passes;
use super::check_transports;
use super::content_store::has_live_content_reference;
use super::history_pack;
use crate::storage::{
    CheckpointReport, DbResult, DrainBudget, DrainHolder, LocalDb, MaintenanceRead, RowExt,
    TrackedConnection,
};
use crate::turso::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retention {
    Keep(&'static str),
    Owned {
        parent: &'static str,
    },
    Tiered {
        owner: &'static str,
    },
    Evict(Eviction),
    OwnedBy {
        owner: &'static str,
        rule: &'static str,
    },
    Undecided {
        owner: &'static str,
        proposal: &'static str,
    },
}

impl Retention {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableRetention {
    pub table: &'static str,
    pub rule: Retention,
    pub budget_mb: u32,
}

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

pub const TABLE_RETENTION: &[TableRetention] = &[
    owned("job_history_revisions", "jobs"),
    owned("message_replacements", "jobs"),
    owned("project_config_boot_observations", "projects"),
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
    owned("executor_leases", "projects"),
    owned("preview_captures", "projects"),
    owned("check_in_risk_evaluations", "projects"),
    owned("check_in_risk_outcomes", "projects"),
    keep("projects", SKELETON),
    keep("issues", SKELETON),
    owned("issue_edit_provenance", "issues"),
    keep("issue_endorsements", "authored thread endorsement stamps"),
    keep("issue_endorsement_events", "immutable endorsement reciprocity evidence"),
    keep("jobs", SKELETON),
    keep("runs", SKELETON),
    keep("run_batch_requests", SKELETON),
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
    owned("thread_store_imports", "threads"),
    owned_by(
        "thread_object_drops",
        "projects::thread_objects::drop_retired",
        "a row leaves when its object is dropped, right after the thread or project is deleted or at the next boot",
    ),
    keep("merge_requests", SKELETON),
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
    evict("events", Eviction::PackedHistory).budget(8_000),
    tiered("tool_invocations").budget(256),
    tiered("tool_invocation_runs"),
    tiered("turn_embeddings").budget(1_024),
    tiered("session_skyline_cache").budget(64),
    owned("session_skyline_cache_chunks", "session_skyline_cache").budget(704),
    tiered("job_skyline_cache").budget(64),
    owned("job_skyline_cache_chunks", "job_skyline_cache").budget(704),
    owned("job_skyline_vibe_mutations", "jobs"),
    keep("job_skyline_watermarks", "persistent job mutation identity, including deletion tombstones"),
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
    evict("effect_outbox", Eviction::DoneOutbox).budget(64),
    evict("search_outbox", Eviction::AppliedSearchOutbox).budget(32),
    evict("message_streams", Eviction::TerminalStreams).budget(64),
    evict("message_stream_chunks", Eviction::TerminalStreams).budget(256),
    evict("codemap_cache", Eviction::InvalidatedCodemaps),
    evict("artifacts", Eviction::SupersededArcVersions).budget(768),
    evict("agent_waits", Eviction::SettledWaits).budget(64),
    evict("codex_watchdog_lifecycle", Eviction::WatchdogLifecycle).budget(256),
    evict("operator_notifications", Eviction::ResolvedNotifications).budget(32),
    evict("branch_regenerations", Eviction::SettledRegenerations).budget(16),
    owned("metrics", "projects").budget(16),
    evict("metric_readings", Eviction::OldMetricReadings).budget(256),
    evict("metric_alert_events", Eviction::OldMetricAlertEvents).budget(128),
    evict("object_grant_events", Eviction::ObjectGrantEvents).budget(256),
    evict("search_reads", Eviction::SearchReads).budget(64),
    evict("issue_filing_lookups", Eviction::FilingLookups).budget(64),
    owned("issue_filing_candidates", "issue_filing_lookups").budget(64),
    evict("tenet_launch_lookups", Eviction::TenetLaunchLookups).budget(64),
    owned("tenet_launch_candidates", "tenet_launch_lookups").budget(64),
    owned("issue_duplicate_resolutions", "issues").budget(64),
    evict("outbound_calls", Eviction::OutboundCalls).budget(64),
    evict("run_batch_payloads", Eviction::StaleBatchPayloads).budget(256),
    evict("tool_calls", Eviction::ExpiredToolCalls).budget(512),
    evict("search_results", Eviction::SearchReads).budget(64),
    evict("js_cell_state", Eviction::IdleJsCellState).budget(256),
    evict("js_cell_state_owners", Eviction::IdleJsCellState).budget(4),
    keep(
        "search_id_watermark",
        "one row: the highest search id ever reserved, so a kept search's address is never minted twice",
    ),
    owned("issue_criteria", "issues").budget(16),
    owned("replay_comparisons", "projects"),
    owned_by(
        "executor_reach_history",
        "cairn-fleet runner_events",
        "one latest report and endpoint union per machine; deleted on enrollment removal",
    ).budget(16),
    owned_by(
        "runner_events",
        "cairn-fleet runner_events",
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
        "cairn-fleet reliability",
        "finished-at window",
    ),
    owned_by(
        "service_log",
        "cairn-fleet project_services::log",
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
        "cairn-fleet preparation",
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
    owned("node_scratch_manifests", "node_scratches"),
    owned("node_scratch_blob_refs", "node_scratches"),
    owned_by(
        "request_scratch_snapshot_blobs",
        "cairn-core buckets::gc",
        "unsettled approvals hold accepted scratch blobs; bucket GC sweeps settled holds",
    ),
    owned_by(
        "bucket_projection_pins",
        "cairn-core buckets::gc",
        "batch settlement drops projection pins; bucket GC sweeps expired pins",
    ),
    owned_by(
        "node_scratch_blob_pins",
        "cairn-core buckets::gc",
        "expired pins are swept by bucket GC; node closure drops its pins",
    ),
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
    undecided(
        "branch_advance_acceptances",
        "cairn/5387",
        "keep until the branch is deleted AND no remote history can still need a dropped-commit \
         claim; pruning when origin first passes head_after is unsound, since origin can be \
         rewritten later",
    ),
    evict("cas_cache", Eviction::OrphanedInlineContent).budget(1_024),
    evict("check_result_cache", Eviction::OldCheckCache).budget(1_400),
    evict("instinct_shadow_predictions", Eviction::OldInstinctPredictions).budget(64),
    owned_by(
        "living_impact_edges",
        "living_impact::observe",
        "at most 1024 rows per project; observations prune rows inactive for 30 days",
    ),
    evict("check_result_observations", Eviction::OldCheckObservations).budget(256),
    evict("check_requests", Eviction::SettledCheckRequests).budget(64),
    owned("check_request_payloads", "check_requests"),
    evict("write_check_waves", Eviction::SettledCheckRequests).budget(32),
    evict("check_transport_owners", Eviction::UnownedCheckTransports).budget(4),
    evict("check_transport_pins", Eviction::UnownedCheckTransports).budget(1),
    evict("check_transport_payloads", Eviction::UnownedCheckTransports).budget(64),
    evict("check_test_results", Eviction::PlainPassTestResults).budget(1_100),
    owned("check_observation_passes", "check_result_observations"),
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
    evict("execution_queue", Eviction::SettledQueueEntries).budget(1_024),
    evict(
        "execution_queue_closed_incarnations",
        Eviction::SettledQueueEntries,
    ),
    evict("run_queue", Eviction::FinishedRunQueueEntries).budget(16),
    keep("queue_overrides", "authored queue audit; replay IDs survive payload archival").budget(16),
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
    evict("resolution_cleanups", Eviction::GoneResolutionCleanups).budget(16),
    evict("inference_pin_moves", Eviction::EndedPinMoves).budget(4),
    undecided(
        "job_file_activity",
        "cairn://p/cairn/performance",
        "delete with its job; no foreign key carries it today",
    ),
    owned("operator_deliveries", "jobs"),
    owned("remote_lifecycle_actions", "jobs"),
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
    owned("session_rollovers", "jobs"),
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
    owned("delegated_packets", "executions"),
    owned("execution_gates", "executions"),
    owned("recipe_resolutions", "executions"),
    owned("execution_agent_edits", "executions"),
    owned("recipe_option_sets", "projects"),
    owned("execution_trigger_sources", "executions"),
    owned("pr_node_port_fires", "executions"),
    owned("pr_publish_attempts", "action_runs"),
    owned("merge_attempt_events", "merge_requests"),
    owned("merge_intents", "merge_requests"),
    owned("pr_resolution_attributions", "merge_requests").budget(32),
    owned("pr_submissions", "merge_requests"),
    owned("human_base_merge_policy_events", "projects"),
    owned("doc_references", "issues"),
    owned("issue_labels", "issues"),
    owned("issue_workspaces", "issues"),
    owned("message_recipients", "messages"),
    owned("thread_read_positions", "threads"),
    owned("headline_read_cursors", "threads"),
    owned("thread_address_aliases", "threads"),
    owned("thread_moves", "threads"),
    owned("parent_headline_cursors", "threads"),
    owned("thread_services", "threads"),
    owned("thread_tools", "threads"),
    owned("node_tools", "jobs"),
    owned("service_schedules", "projects"),
    owned("buckets", "threads").budget(16),
    owned("bucket_objects", "buckets").budget(64),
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
    owned("tenet_governs", "tenets"),
    owned("tenet_boundaries", "tenets"),
    keep("comments", AUTHORED),
    keep("messages", AUTHORED).budget(256),
    keep("posts", AUTHORED),
    keep("operator_messages", AUTHORED),
    keep("post_comments", AUTHORED),
    keep("tenets", AUTHORED),
    keep("roadmaps", AUTHORED),
    owned("roadmap_slices", "roadmaps"),
    owned("roadmap_slice_dependencies", "roadmap_slices"),
    owned("roadmap_slice_issues", "roadmap_slices"),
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
        "authored attachments; their bytes live in cas_cache or where attachment_objects says",
    ),
    keep(
        "image_refs",
        "authored images; their bytes live in cas_cache or where attachment_objects says",
    ),
    owned_by(
        "attachment_objects",
        "attachment_objects::run_maintenance",
        "a row goes once its object is confirmed deleted, 30 days after its last reference or \
         at once on removal; a location that is no longer configured keeps its rows",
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
    keep("agy_profile_operations", IDENTITY),
    keep("authority_grants", IDENTITY),
    keep("authorization_events", IDENTITY),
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
    owned("request_chains", "request_attempts"),
    owned("request_attempt_carries", "request_attempts"),
    keep("secret_slots", IDENTITY),
    owned("upstream_contributions", "projects"),
    owned("upstream_contribution_acts", "upstream_contributions"),
    owned("upstream_contribution_settlements", "upstream_contributions"),
    owned("upstream_contribution_activity", "upstream_contributions"),
    owned("upstream_contribution_sources", "upstream_contributions"),
    keep("upstream_contribution_drafts", IDENTITY),
    keep("upstream_contribution_field_supplies", IDENTITY),
    keep("upstream_contribution_fork_pushes", IDENTITY),
    keep("upstream_contribution_stack_choices", IDENTITY),
    owned("fork_landing_upstreams", "projects"),
    owned("upstream_ledger_cursors", "projects"),
    owned("upstream_ledger_coverage", "projects"),
    keep("installation_move_events", IDENTITY),
    keep("secret_store_escrow_events", IDENTITY),
    keep("storage_settings_events", IDENTITY),
    keep("security_keys", IDENTITY),
    keep("security_key_events", IDENTITY),
    keep("security_key_ceremonies", IDENTITY),
    keep("security_key_proofs", IDENTITY),
    keep("security_key_effect_claims", IDENTITY),
    keep("workspace_export_audit", SECURITY),
    keep("mac_key_forced_removals", IDENTITY),
    keep("served_api_clients", IDENTITY),
    keep("subscription_periods", IDENTITY),
    keep("github_app", IDENTITY),
    keep("github_installations", IDENTITY),
    keep("relay_channel", IDENTITY),
    keep("box_setups", IDENTITY),
    keep("executor_enrollment_grants", IDENTITY),
    keep("executor_enrollments", IDENTITY),
    keep("operator_notification_dismissals", IDENTITY),
    keep("operator_upgrade_notices", IDENTITY),
    owned_by(
        "bug_report_receipts",
        "cairn-core notifications::bug_fixes",
        "the newest 500 bug reports this install filed, pruned on insert",
    ),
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
    evict("command_resource_profiles", Eviction::AdHocCommandProfiles),
    evict("suite_memory_evidence", Eviction::AdHocCommandProfiles),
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
    keep("discord_surface", "historical Discord mirror records; no runtime writes"),
    keep("channel_outbound", SMALL),
    keep("channel_state_card", "historical channel state cards; no runtime writes"),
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
    keep("machine_service_launches", SECURITY),
    keep("job_presence", SMALL),
    keep("landing_allocations", SMALL),
    keep("pending_injections", SMALL),
    keep("placement_defaults", SMALL),
    keep("project_learned_requirements", SMALL),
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

pub fn retention_for(table: &str) -> Option<&'static TableRetention> {
    TABLE_RETENTION
        .iter()
        .find(|entry| entry.table == table)
        .or_else(|| is_thread_namespace(table).then_some(&THREAD_NAMESPACE_RETENTION))
}

pub fn thread_object_name(n: i64) -> String {
    format!("thread_obj_{n}")
}

pub fn is_thread_namespace(name: &str) -> bool {
    name.strip_prefix("thread_obj_")
        .and_then(|suffix| suffix.as_bytes().first())
        .is_some_and(u8::is_ascii_digit)
}

static THREAD_NAMESPACE_RETENTION: TableRetention = owned("thread_obj_<n>", "threads");

pub async fn table_names(db: &LocalDb) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT name FROM sqlite_master WHERE type = 'table' \
         AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso%'",
        (),
        |row| row.text(0),
    )
    .await
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct RetentionAudit {
    pub unruled: Vec<String>,
    pub stale: Vec<&'static str>,
    pub duplicated: Vec<&'static str>,
}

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

pub async fn audit_tables(db: &LocalDb) -> DbResult<RetentionAudit> {
    Ok(audit(&table_names(db).await?.into_iter().collect()))
}

pub const PAGE_ROWS: usize = 500;

pub const PASS_INTERVAL: Duration = Duration::from_secs(10 * 60);

const DAY_S: i64 = 86_400;

pub const DEFAULT_HISTORY_WINDOW_S: i64 = 30 * DAY_S;
const DONE_OUTBOX_AGE_S: i64 = DAY_S;
const INLINE_CONTENT_RECOVERY_AGE_S: i64 = DAY_S;
const APPLIED_SEARCH_OUTBOX_AGE_S: i64 = DAY_S;
const TERMINAL_STREAM_AGE_S: i64 = DAY_S;
const INVALIDATED_CODEMAP_AGE_S: i64 = DAY_S;
pub const ARC_VERSIONS_KEPT: i64 = 5;

const CODEMAP_PAGE_ROWS: usize = 4;
const CODEMAP_WALK_ROWS: usize = 2 * CODEMAP_PAGE_ROWS;
const ARC_PAGE_ROWS: usize = 8;
const ARC_CHAIN_BATCH: i64 = 64;
const SETTLED_WAIT_AGE_S: i64 = 7 * DAY_S;
// WHY: both watchdog windows must exceed RECOVERY_SUCCESSOR_WINDOW_SECS, whose
// live recovery budget counts recent successor_reserved rows.
const WATCHDOG_ROUTINE_AGE_S: i64 = 7 * DAY_S;
const RESOLVED_NOTIFICATION_AGE_S: i64 = 7 * DAY_S;
pub const METRIC_READING_AGE_S: i64 = 365 * DAY_S;

pub(crate) fn metric_history_cutoff_ms(now_s: i64) -> i64 {
    now_s
        .saturating_sub(METRIC_READING_AGE_S)
        .saturating_mul(1_000)
}
pub const OBJECT_GRANT_EVENT_AGE_S: i64 = 14 * DAY_S;
pub const SEARCH_READ_AGE_S: i64 = 30 * DAY_S;
pub const JS_CELL_STATE_AGE_S: i64 = 30 * DAY_S;
pub const FILING_LOOKUP_AGE_S: i64 = 180 * DAY_S;
pub const TENET_LAUNCH_LOOKUP_AGE_S: i64 = 180 * DAY_S;
const OUTBOUND_CALL_AGE_S: i64 = 90 * DAY_S;
pub const BATCH_PAYLOAD_AGE_S: i64 = 14 * DAY_S;
const AD_HOC_PROFILE_AGE_S: i64 = 30 * DAY_S;
pub const AD_HOC_COMMAND_KEY_PREFIX: &str = "ad-hoc:";
const AD_HOC_COMMAND_KEY_END: &str = "ad-hoc;";
const WATCHDOG_RECOVERY_AGE_S: i64 = 30 * DAY_S;
const SHADOWED_REGENERATION_AGE_S: i64 = DAY_S;
const RETIRED_REGENERATION_AGE_S: i64 = 7 * DAY_S;
const WAIT_PAGE_ROWS: usize = 128;
const QUEUE_ENTRY_AGE_S: i64 = 7 * DAY_S;
const QUEUE_PAGE_ROWS: usize = 32;
const QUEUE_PAGE_BYTES: i64 = 4 * 1024 * 1024;
const SETTLED_WRITE_REQUEST_AGE_S: i64 = DAY_S;
const SETTLED_CHECK_REQUEST_AGE_S: i64 = 7 * DAY_S;
const DELIVERED_WAVE_AGE_S: i64 = DAY_S;
const CHECK_REQUEST_WALK_ROWS: usize = 16;
const CHECK_REQUEST_SETTLED_STATES: [&str; 4] = ["recorded", "failed", "cancelled", "lost"];
const QUEUE_TERMINAL_STATES: [&str; 3] = ["completed", "cancelled", "expired"];
const FINISHED_RUN_QUEUE_AGE_S: i64 = 60 * 60;
const GONE_RESOLUTION_CLEANUP_AGE_S: i64 = 60 * 60;
const ENDED_PIN_MOVE_AGE_S: i64 = 7 * DAY_S;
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
// WHY: without the hint the planner takes the primary key's index and opens
// every one of the project's rows for computed_at.
pub(crate) const CODEMAP_NEWEST: &str = "SELECT max(computed_at) FROM codemap_cache \
     INDEXED BY idx_codemap_cache_project_computed_at WHERE project_id = ?1";
pub(crate) const ARC_CHAINS: &str = "SELECT job_id, max(version) FROM artifacts \
     WHERE output_name = 'arc' AND job_id > ?1 GROUP BY job_id ORDER BY job_id LIMIT ?2";
pub(crate) const ARC_SUPERSEDED: &str = "SELECT rowid, id, artifact_type, version FROM artifacts \
     WHERE output_name = 'arc' AND job_id = ?1 AND version <= ?2 AND version > ?3 \
     ORDER BY version LIMIT ?4";
pub(crate) const ARC_PINNED: &str = "SELECT version FROM job_artifact_inputs \
     WHERE producer_job_id = ?1 AND output_name = 'arc'";
// WHY: the state list is spelled as idx_agent_waits_settled's predicate is, or
// the planner does not substitute the index.
pub(crate) const SETTLED_WAIT_WALK: &str = "SELECT rowid, resolved_at FROM agent_waits \
     WHERE state IN ('resolved', 'cancelled') AND resolved_at > ?1 AND resolved_at < ?2 \
     ORDER BY resolved_at LIMIT ?3";
pub(crate) const UNSTAMPED_WAIT_WALK: &str = "SELECT rowid, created_at FROM agent_waits \
     WHERE state IN ('resolved', 'cancelled') AND resolved_at IS NULL \
     AND created_at > ?1 AND created_at < ?2 ORDER BY created_at LIMIT ?3";
pub(crate) const HELD_TRANSFERRED_WAITS: &str = "SELECT w.rowid FROM permission_requests p \
     JOIN agent_waits w ON w.run_id = p.run_id AND w.tool_use_id = p.tool_use_id \
     WHERE p.status = 'pending' AND w.state = 'resolved' AND w.resolution_json = ?1";

// WHY: watchdog timestamps can move backwards between adjacent rowids, so this
// walk cannot stop at the first recent rowid as the journal walks do.
pub(crate) const WATCHDOG_WALK: &str = "SELECT rowid FROM codex_watchdog_lifecycle \
     WHERE created_at < ?1 AND (created_at < ?2 \
     OR kind IN ('phase_transition', 'armed', 'disarmed')) \
     ORDER BY created_at LIMIT ?3";

pub(crate) const RESOLVED_NOTIFICATION_WALK: &str = "SELECT rowid FROM operator_notifications \
     WHERE resolved_at IS NOT NULL AND cause_open = 0 AND owed_until IS NULL \
     AND resolved_at < ?1 ORDER BY resolved_at LIMIT ?2";

pub(crate) const METRIC_READING_WALK: &str = "SELECT id FROM metric_readings \
     WHERE at_ms < ?1 AND status <> 'running' ORDER BY at_ms, id LIMIT ?2";

pub(crate) const METRIC_ALERT_EVENT_WALK: &str = "SELECT id FROM metric_alert_events \
     WHERE recorded_at_ms < ?1 ORDER BY recorded_at_ms, id LIMIT ?2";

pub(crate) const OBJECT_GRANT_EVENT_WALK: &str = "SELECT id FROM object_grant_events \
     WHERE occurred_at < ?1 ORDER BY occurred_at LIMIT ?2";

pub(crate) const SEARCH_READ_WALK: &str = "SELECT id FROM search_reads \
     WHERE created_at < ?1 ORDER BY created_at LIMIT ?2";
pub(crate) const SEARCH_RESULT_ROWS: &str =
    "SELECT rowid FROM search_results WHERE search_id = ?1 LIMIT ?2";

pub(crate) const FILING_LOOKUP_WALK: &str = "SELECT rowid FROM issue_filing_lookups \
     WHERE replied_at < ?1 ORDER BY replied_at LIMIT ?2";

pub(crate) const TENET_LAUNCH_LOOKUP_WALK: &str = "SELECT rowid FROM tenet_launch_lookups \
     WHERE looked_up_at < ?1 ORDER BY looked_up_at LIMIT ?2";

pub(crate) const AD_HOC_RESOURCE_WALK: &str = "SELECT rowid FROM command_resource_profiles \
     WHERE identity_version = ?1 AND command_identity >= ?2 AND command_identity < ?3 \
     AND updated_at_unix_ms < ?4 LIMIT ?5";
pub(crate) const AD_HOC_DURATION_WALK: &str = "SELECT rowid FROM command_duration_profiles \
     WHERE identity_version = ?1 AND command_identity >= ?2 AND command_identity < ?3 \
     AND updated_at_unix_ms < ?4 LIMIT ?5";

pub(crate) const RUN_QUEUE_WALK: &str = concat!(
    "SELECT q.rowid, CASE WHEN EXISTS (SELECT 1 FROM executions e \
     WHERE e.id = q.execution_id AND NOT (",
    crate::live_execution_sql!(),
    ") AND COALESCE((SELECT COALESCE(i.merged_at, i.closed_at, i.done_at) FROM issues i \
     WHERE i.id = e.issue_id), e.completed_at, q.added_at) < ?2) THEN 1 ELSE 0 END \
     FROM run_queue q WHERE q.rowid > ?1 ORDER BY q.rowid LIMIT ?3"
);

pub(crate) const RESOLUTION_CLEANUP_WALK: &str = "SELECT c.rowid, CASE WHEN c.recorded_at < ?2 \
     AND CASE c.kind \
     WHEN 'issue' THEN NOT EXISTS (SELECT 1 FROM issues i WHERE i.id = c.subject_id) \
     ELSE NOT EXISTS (SELECT 1 FROM turns t WHERE t.id = c.subject_id) END \
     THEN 1 ELSE 0 END \
     FROM resolution_cleanups c WHERE c.rowid > ?1 ORDER BY c.rowid LIMIT ?3";

pub(crate) const PIN_MOVE_WALK: &str = "SELECT m.rowid, CASE WHEN m.state <> 'verifying' \
     AND m.finished_at < ?2 \
     AND NOT EXISTS (SELECT 1 FROM inference_profiles p WHERE p.id = m.candidate_id) \
     THEN 1 ELSE 0 END \
     FROM inference_pin_moves m WHERE m.rowid > ?1 ORDER BY m.rowid LIMIT ?3";

pub(crate) const REGENERATION_WALK: &str = "SELECT id, project_id, bookmark, state, updated_ms \
     FROM branch_regenerations WHERE id > ?1 ORDER BY id LIMIT ?2";
pub(crate) const REGENERATION_BRANCH: &str = "SELECT id, rule_json FROM branch_regenerations \
     WHERE project_id = ?1 AND bookmark = ?2";

pub(crate) const QUEUE_NEXT_INCARNATION: &str = "SELECT runner_incarnation FROM execution_queue \
     WHERE runner_incarnation > ?1 ORDER BY runner_incarnation LIMIT 1";
pub(crate) const QUEUE_SETTLED_ENTRIES: &str = "SELECT settled.entry_id, settled.sequence \
     FROM execution_queue settled \
     WHERE settled.runner_incarnation = ?1 AND settled.state = ?2 AND settled.created_at < ?3 \
     AND NOT EXISTS (SELECT 1 FROM execution_queue newer \
         WHERE newer.entry_id = settled.entry_id AND newer.sequence > settled.sequence) \
     LIMIT ?4";
pub(crate) const QUEUE_ENTRY_ROWS: &str = "SELECT rowid, sequence, \
     length(CAST(scoring_json AS BLOB)) + length(CAST(constraints_json AS BLOB)) \
     + coalesce(length(CAST(detail AS BLOB)), 0) \
     FROM execution_queue WHERE entry_id = ?1 ORDER BY sequence LIMIT ?2";
pub(crate) const CHECK_REQUEST_WALK: &str = "SELECT rowid, consumer, state, state_since_ms, \
     accepted_at_ms, subject_job_id, \
     coalesce((SELECT sum(length(CAST(p.payload_json AS BLOB))) FROM check_request_payloads p \
                  WHERE p.request_id=check_requests.id), 0) \
     FROM check_requests WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const WRITE_JOB_PENDING_WAVE: &str =
    "SELECT 1 FROM write_check_waves WHERE job_id = ?1 AND delivered = 0 LIMIT 1";
pub(crate) const WRITE_WAVE_WALK: &str = "SELECT rowid, job_id, delivered, created_at_ms, \
     length(CAST(snapshot_json AS BLOB)) + length(CAST(rekeys_json AS BLOB)) \
     FROM write_check_waves WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const WRITE_WAVE_PENDING_BEFORE: &str = "SELECT 1 FROM write_check_waves \
     WHERE job_id = ?1 AND delivered = 0 AND created_at_ms <= ?2 LIMIT 1";
pub(crate) const QUEUE_MARKER_WALK: &str = "SELECT rowid, runner_incarnation \
     FROM execution_queue_closed_incarnations WHERE rowid > ?1 ORDER BY rowid LIMIT ?2";
pub(crate) const QUEUE_INCARNATION_ROW: &str =
    "SELECT 1 FROM execution_queue WHERE runner_incarnation = ?1 LIMIT 1";

pub(crate) fn live_branch_sql() -> String {
    format!(
        "SELECT 1 FROM jobs j WHERE j.project_id = ?1 AND j.branch = ?2 AND {} LIMIT 1",
        crate::db_records::LIVE_JOB_PREDICATE
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Eviction {
    DoneOutbox,
    AppliedSearchOutbox,
    TerminalStreams,
    InvalidatedCodemaps,
    SupersededArcVersions,
    SettledWaits,
    WatchdogLifecycle,
    SettledRegenerations,
    SettledQueueEntries,
    AdHocCommandProfiles,
    ResolvedNotifications,
    OldMetricReadings,
    OldMetricAlertEvents,
    ObjectGrantEvents,
    StaleBatchPayloads,
    ExpiredToolCalls,
    OldInstinctPredictions,
    SearchReads,
    IdleJsCellState,
    FilingLookups,
    TenetLaunchLookups,
    OutboundCalls,
    FinishedRunQueueEntries,
    GoneResolutionCleanups,
    EndedPinMoves,
    PlainPassTestResults,
    SettledCheckRequests,
    UnownedCheckTransports,
    OldCheckCache,
    OldCheckObservations,
    PackedHistory,
    QueueEvidence,
    OrphanedInlineContent,
}

impl Eviction {
    pub const ALL: [Eviction; 33] = [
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
        Eviction::TenetLaunchLookups,
        Eviction::OutboundCalls,
        Eviction::StaleBatchPayloads,
        Eviction::ExpiredToolCalls,
        Eviction::OldInstinctPredictions,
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
        Eviction::OrphanedInlineContent,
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
            Eviction::TenetLaunchLookups => "tenet_launch_lookups",
            Eviction::OutboundCalls => "outbound_calls",
            Eviction::StaleBatchPayloads => "stale_batch_payloads",
            Eviction::ExpiredToolCalls => "expired_tool_calls",
            Eviction::OldInstinctPredictions => "old_instinct_predictions",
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
            Eviction::OrphanedInlineContent => "orphaned_inline_content",
        }
    }

    pub fn tables(self) -> &'static [&'static str] {
        match self {
            Eviction::DoneOutbox => &["effect_outbox"],
            Eviction::OrphanedInlineContent => &["cas_cache"],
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
            Eviction::AdHocCommandProfiles => &[
                "command_resource_profiles",
                "command_duration_profiles",
                "suite_memory_evidence",
            ],
            Eviction::ResolvedNotifications => &["operator_notifications"],
            Eviction::OldMetricReadings => &["metric_readings"],
            Eviction::OldMetricAlertEvents => &["metric_alert_events"],
            Eviction::ObjectGrantEvents => &["object_grant_events"],
            Eviction::SearchReads => &["search_reads", "search_results"],
            Eviction::IdleJsCellState => JS_CELL_STATE_TABLES,
            Eviction::FilingLookups => &["issue_filing_lookups"],
            Eviction::TenetLaunchLookups => &["tenet_launch_lookups"],
            Eviction::OutboundCalls => &["outbound_calls"],
            Eviction::StaleBatchPayloads => &["run_batch_payloads"],
            Eviction::ExpiredToolCalls => &["tool_calls"],
            Eviction::OldInstinctPredictions => &["instinct_shadow_predictions"],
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

    pub fn measures_bytes(self) -> bool {
        matches!(
            self,
            Eviction::SettledQueueEntries
                | Eviction::SettledCheckRequests
                | Eviction::UnownedCheckTransports
        )
    }

    async fn page(self, db: &LocalDb, now: i64, cursor: &mut Cursor) -> DbResult<Page> {
        if self == Eviction::OrphanedInlineContent {
            return inline_content_page(db, now, &mut cursor.inline_content).await;
        }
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
            Eviction::FilingLookups => {
                select_old_lookups(
                    db,
                    "issue_filing_lookups",
                    FILING_LOOKUP_WALK,
                    now - FILING_LOOKUP_AGE_S,
                )
                .await?
            }
            Eviction::TenetLaunchLookups => {
                select_old_lookups(
                    db,
                    "tenet_launch_lookups",
                    TENET_LAUNCH_LOOKUP_WALK,
                    now - TENET_LAUNCH_LOOKUP_AGE_S,
                )
                .await?
            }
            Eviction::OutboundCalls => select_old_millisecond_rows(
                db,
                "outbound_calls",
                "SELECT id FROM outbound_calls WHERE created_at < ?1 ORDER BY created_at LIMIT ?2",
                now - OUTBOUND_CALL_AGE_S,
            )
            .await?,
            Eviction::OldInstinctPredictions => select_old_millisecond_rows(
                db,
                "instinct_shadow_predictions",
                "SELECT rowid FROM instinct_shadow_predictions WHERE created_at < ?1 ORDER BY created_at LIMIT ?2",
                now - 30 * DAY_S,
            )
            .await?,
            Eviction::ExpiredToolCalls => select_old_millisecond_rows(
                db,
                "tool_calls",
                "SELECT rowid FROM tool_calls WHERE expires_ms < ?1 ORDER BY expires_ms LIMIT ?2",
                now,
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
            Eviction::OrphanedInlineContent => unreachable!("paged by inline_content_page"),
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
    let cutoff = now.saturating_sub(days * DAY_S).saturating_mul(1_000);
    let scope = walk.scope.clone().unwrap_or_default();
    let write_scope = scope.clone();
    let through = walk.ran_at.min(cutoff.saturating_sub(1));
    let mut rows = Vec::new();
    if !done {
        // WHY: a single OR keyset query re-scans retained ties; two seeks bound both
        // reads.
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

// WHY: the pinned engine counts a parent's children before deleting it, and for
// a child keyed only by a composite index that count walks the whole child
// table per parent row, so these parents are deleted with enforcement off.
#[derive(Debug)]
pub(crate) struct UncheckedParent {
    pub table: &'static str,
    pub key: &'static str,
    pub children: &'static [Child],
}

#[derive(Debug)]
pub(crate) struct Child {
    pub table: &'static str,
    pub column: &'static str,
    pub detach: Option<&'static str>,
}

const fn deleted_with(table: &'static str, column: &'static str) -> Child {
    Child {
        table,
        column,
        detach: None,
    }
}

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

pub const OBSERVATION_PAGE_ROWS: usize = PAGE_ROWS;

pub(crate) fn child_rows_sql(child: &Child) -> String {
    format!(
        "SELECT rowid FROM {} WHERE {} = ?1 LIMIT ?2",
        child.table, child.column
    )
}

fn promoted_cutoff(cutoff: i64, cadence: &str) -> i64 {
    let longer = observation_window_days("main") - observation_window_days(cadence);
    cutoff.saturating_sub(longer.max(0) * DAY_S * 1_000)
}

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
                // WHY: the retention guard trigger still fires with enforcement off; had it
                // skipped this row, its children would be gone and the observation kept.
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

async fn write_unchecked<T>(
    db: &LocalDb,
    body: impl for<'c> FnOnce(&'c TrackedConnection) -> BoxFuture<'c, DbResult<T>>,
) -> DbResult<T> {
    let conn = db.connect().await?;
    // WHY: before BEGIN, because the pragma is a no-op inside an open transaction.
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

async fn delete_page_rows(
    conn: &TrackedConnection,
    table: &str,
    rowids: &[i64],
    now: i64,
) -> DbResult<()> {
    if table == "run_queue" {
        retire_queue_rows(conn, rowids, now).await?;
    }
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

#[derive(Debug, Default)]
struct Cursor {
    gated_evidence: super::queue_evidence::GatedEvidenceWalk,
    check_retention: CheckRetentionWalk,
    rowid: i64,
    job: Option<(String, i64)>,
    after_job: String,
    after_version: i64,
    waits_stamped: bool,
    after_at: Option<i64>,
    queue: QueueWalk,
    check_waves: bool,
    transport_payloads: bool,
    history_window_secs: i64,
    packed: history_pack::evict::PackedWalk,
    inline_content: Option<InlineContentKey>,
}

#[derive(Debug, Default)]
struct QueueWalk {
    incarnation: Option<String>,
    state: usize,
    markers: bool,
    after_marker: i64,
}

#[derive(Debug, Default)]
struct Selection {
    deletes: Vec<(&'static str, Vec<i64>)>,
    unlink_parents: Vec<String>,
    done: bool,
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

type InlineContentKey = (i64, String);

const INLINE_CONTENT_FIRST: &str =
    "SELECT fetched_at, hash FROM cas_cache WHERE managed = 1 AND fetched_at < ?1
     ORDER BY fetched_at, hash LIMIT ?2";
const INLINE_CONTENT_SAME_AGE: &str =
    "SELECT fetched_at, hash FROM cas_cache WHERE managed = 1 AND fetched_at = ?1 AND hash > ?2
     ORDER BY fetched_at, hash LIMIT ?3";
const INLINE_CONTENT_LATER: &str =
    "SELECT fetched_at, hash FROM cas_cache WHERE managed = 1 AND fetched_at > ?1 AND fetched_at < ?2
     ORDER BY fetched_at, hash LIMIT ?3";
const INLINE_CONTENT_DELETE: &str =
    "DELETE FROM cas_cache WHERE hash = ?1 AND managed = 1 AND fetched_at < ?2";

async fn select_inline_content(
    db: &LocalDb,
    cutoff: i64,
    after: Option<InlineContentKey>,
) -> DbResult<(Vec<String>, Option<InlineContentKey>, bool)> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut keys = Vec::new();
            if let Some((age, hash)) = after {
                if age < cutoff {
                    let mut rows = conn
                        .query(INLINE_CONTENT_SAME_AGE, (age, hash, PAGE_ROWS as i64))
                        .await?;
                    while let Some(row) = rows.next().await? {
                        keys.push((row.i64(0)?, row.text(1)?));
                    }
                    drop(rows);
                    if keys.len() < PAGE_ROWS {
                        let remaining = (PAGE_ROWS - keys.len()) as i64;
                        let mut rows = conn
                            .query(INLINE_CONTENT_LATER, (age, cutoff, remaining))
                            .await?;
                        while let Some(row) = rows.next().await? {
                            keys.push((row.i64(0)?, row.text(1)?));
                        }
                    }
                }
            } else {
                let mut rows = conn
                    .query(INLINE_CONTENT_FIRST, (cutoff, PAGE_ROWS as i64))
                    .await?;
                while let Some(row) = rows.next().await? {
                    keys.push((row.i64(0)?, row.text(1)?));
                }
            }
            let done = keys.len() < PAGE_ROWS;
            let next = if done { None } else { keys.last().cloned() };
            let mut candidates = Vec::new();
            for (_, hash) in keys {
                if !has_live_content_reference(conn, &hash).await? {
                    candidates.push(hash);
                }
            }
            Ok((candidates, next, done))
        })
    })
    .await
}

async fn sweep_inline_content(db: &LocalDb, cutoff: i64, hashes: Vec<String>) -> DbResult<usize> {
    if hashes.is_empty() {
        return Ok(0);
    }
    db.exclusive(move |conn| {
        let hashes = hashes.clone();
        Box::pin(async move {
            let mut removed = 0;
            for hash in hashes {
                if !has_live_content_reference(conn, &hash).await? {
                    removed += conn.execute(INLINE_CONTENT_DELETE, (hash, cutoff)).await? as usize;
                }
            }
            Ok(removed)
        })
    })
    .await
}

async fn inline_content_page(
    db: &LocalDb,
    now: i64,
    cursor: &mut Option<InlineContentKey>,
) -> DbResult<Page> {
    let cutoff = now.saturating_sub(INLINE_CONTENT_RECOVERY_AGE_S);
    let started = Instant::now();
    let (hashes, next, done) = select_inline_content(db, cutoff, cursor.clone()).await?;
    let select = started.elapsed();
    let started = Instant::now();
    let rows = sweep_inline_content(db, cutoff, hashes).await?;
    *cursor = next;
    Ok(Page {
        rows,
        bytes: 0,
        select,
        write: started.elapsed(),
        done,
    })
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

// WHY: the pinned engine checks a self-referencing key by scanning the table for
// every deleted row, ignoring idx_artifacts_parent_version, so this write runs
// unchecked and proves no row still points at a deleted version.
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

struct JournalRow {
    rowid: i64,
    delete: bool,
    created_at: i64,
}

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

async fn select_old_lookups(
    db: &LocalDb,
    table: &'static str,
    walk: &'static str,
    cutoff_s: i64,
) -> DbResult<Selection> {
    let rowids = db
        .query_all(walk, (cutoff_s, PAGE_ROWS as i64), |row| row.i64(0))
        .await?;
    Ok(Selection {
        done: rowids.len() < PAGE_ROWS,
        deletes: vec![(table, rowids)],
        ..Selection::default()
    })
}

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

const JS_CELL_STATE_TABLES: &[&str] = &["js_cell_state", "js_cell_state_owners"];

fn js_cell_state_cutoff_ms(now: i64) -> i64 {
    (now - JS_CELL_STATE_AGE_S).saturating_mul(1_000)
}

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
    let tails = match PAGE_ROWS - resource.len() - duration.len() {
        0 => Vec::new(),
        room => {
            db.query_all(
                "SELECT rowid FROM suite_memory_evidence
                 WHERE suite_key >= 'test-phase:' AND suite_key < 'test-phase;'
                   AND updated_at_unix_ms < ?1
                 ORDER BY suite_key LIMIT ?2",
                (cutoff_ms, room as i64),
                |row| row.i64(0),
            )
            .await?
        }
    };
    let done = resource.len() + duration.len() + tails.len() < PAGE_ROWS;
    let mut deletes = Vec::new();
    for (table, rowids) in [
        ("command_resource_profiles", resource),
        ("command_duration_profiles", duration),
        ("suite_memory_evidence", tails),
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

fn regeneration_rule_key(rule_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(rule_json)
        .ok()
        .and_then(|rule| rule.get("paths").map(ToString::to_string))
        .unwrap_or_else(|| rule_json.to_string())
}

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

struct CheckRow {
    rowid: i64,
    born_ms: i64,
    delete: bool,
    bytes: i64,
}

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
                            // WHY: a capture registered before the first queue entry still needs this
                            // evidence to settle after restart.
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

#[derive(Debug, Clone, Copy)]
pub struct EvictorBudget {
    pub pass_time: Duration,
    pub pass_rows: usize,
    pub fold_at_log_bytes: u64,
    pub fold_work_target: Option<Duration>,
    pub folds_per_pass: usize,
    pub slow_write: Duration,
}

impl EvictorBudget {
    pub const PRODUCTION: Self = Self {
        pass_time: Duration::from_secs(90),
        pass_rows: 200_000,
        fold_at_log_bytes: super::FOLD_AT_LOG_BYTES,
        fold_work_target: Some(Duration::from_millis(500)),
        folds_per_pass: 8,
        slow_write: Duration::from_secs(1),
    };
}

pub const EVICTOR_ENV: &str = "CAIRN_RETENTION_EVICTOR";

pub fn evictor_enabled(setting: Option<&str>) -> bool {
    !matches!(
        setting
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref(),
        Some("off" | "0" | "false" | "no")
    )
}

const MAX_PAGES_PER_FOLD: usize = 64;

const MAX_WINDOW_GROWTH: usize = 4;

const FLOOR_SAMPLES: usize = 32;

#[derive(Debug, Clone, Copy)]
struct FoldCost {
    ms_per_page: f64,
    window: usize,
}

#[derive(Debug, Default)]
pub struct EvictorState {
    gated_evidence: super::queue_evidence::GatedEvidenceWalk,
    inline_content: Option<InlineContentKey>,
    costs: HashMap<Eviction, FoldCost>,
    recent_work_ms: VecDeque<u64>,
    unfolded: Option<(Eviction, usize)>,
    pub history_window: Option<i64>,
    start: usize,
}

impl EvictorState {
    pub fn history_window_secs(&self) -> i64 {
        self.history_window.unwrap_or(DEFAULT_HISTORY_WINDOW_S)
    }

    pub fn fold_ms_per_page(&self, eviction: Eviction) -> Option<f64> {
        self.costs.get(&eviction).map(|cost| cost.ms_per_page)
    }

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

    fn fold_due(&self, next: Eviction, target: Duration) -> bool {
        match self.unfolded {
            None => false,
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

    fn settled(&mut self) {
        self.unfolded = None;
    }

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

#[derive(Debug, Clone)]
pub struct RuleReport {
    pub eviction: Eviction,
    pub pages: usize,
    pub rows: usize,
    pub bytes: u64,
    pub max_page_rows: usize,
    pub select_ms: Vec<u64>,
    pub write_ms: Vec<u64>,
    pub finished: bool,
    pub error: Option<String>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassEnd {
    Complete,
    TimeBudget,
    RowBudget,
    FoldBudget,
    SlowWrite,
    FoldFailed,
    MaintenanceRead,
}

#[derive(Debug, Clone)]
pub enum FoldFailure {
    Drain {
        still_open: usize,
        open_at_close: usize,
        oldest: Option<DrainHolder>,
        ad_hoc_interrupted: usize,
    },
    Engine(String),
    InEngine,
}

impl FoldFailure {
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

#[derive(Debug, Clone)]
pub struct FoldRecord {
    pub log_bytes_before: u64,
    pub log_bytes_after: u64,
    pub duration: Duration,
    pub drain: Duration,
    pub failure: Option<FoldFailure>,
    pub required: bool,
    pub streak_after: u32,
}

impl FoldRecord {
    pub fn failure_json(&self) -> Option<serde_json::Value> {
        self.failure
            .as_ref()
            .map(|failure| failure.to_json(self.log_bytes_before, self.drain, self.required))
    }

    pub fn work(&self) -> Duration {
        self.duration.saturating_sub(self.drain)
    }

    pub fn succeeded(&self) -> bool {
        self.failure.is_none()
    }
}

#[derive(Debug, Clone)]
pub struct PassReport {
    pub rules: Vec<RuleReport>,
    pub folds: Vec<FoldRecord>,
    pub log_peak_bytes: u64,
    pub duration: Duration,
    pub end: PassEnd,
    pub folds_skipped_for: Option<MaintenanceRead>,
}

impl PassReport {
    pub fn rows(&self) -> usize {
        self.rules.iter().map(|rule| rule.rows).sum()
    }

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
            inline_content: state.inline_content.clone(),
            ..Cursor::default()
        };
        loop {
            if slow_write {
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
                    if eviction == Eviction::OrphanedInlineContent {
                        state.inline_content = cursor.inline_content.clone();
                    }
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

struct Folding {
    settling: bool,
    since_failure: Option<usize>,
}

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
