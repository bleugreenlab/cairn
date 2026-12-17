//! The sanitized seed a branch preview runs over.
//!
//! A seed is a copy of the operator's database made by main's code, never the
//! branch's: `cairn-orch preview-seed`, run by the census window
//! (`scripts/db-census-window.ts --kind preview-seed`) against its clone of the
//! live database. It holds nothing that acts as the operator outside the
//! preview (`docs/previews.md`, "The data rule").
//!
//! Every table is classified ([`SeedClass`]). Only [`SeedClass::Copy`] tables
//! carry rows; every other table exists empty, with its schema, counters,
//! views and triggers, so a runner boots over the seed as over any database.
//! A table with no class refuses the whole seed rather than being copied or
//! dropped by default, and `every_table_has_a_seed_class` fails the build
//! first, the way `every_table_has_a_retention_rule` does.
//!
//! The device identity lives in `anon_device`, a credential table, so a runner
//! over a seed mints a fresh one on first boot; anything it records is
//! distinguishable from the live installation's history.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use cairn_core_base::storage::reclaim::{copy_selected, CopyProgress, ReclaimLimits};
use cairn_core_base::storage::retention::{is_thread_namespace, table_names};
use cairn_core_base::storage::{LocalDb, RowExt};

/// The seed's database file, inside its directory.
pub const SEED_DB: &str = "cairn.db";
/// What [`build_seed`] did, beside [`SEED_DB`]. A seed directory without it is
/// not a seed.
pub const SEED_MANIFEST: &str = "seed.json";

/// Resident memory past which the copy stops. The copy folds its destination
/// every 16 MiB, so the measured peak is near 1 GB (`docs/database.md`).
const MEMORY_CAP_BYTES: u64 = 8 * 1024 * 1024 * 1024;

/// What a seed does with a table's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedClass {
    /// Content and display: what the app renders. Rows are copied.
    Copy,
    /// Credentials, grants, operator requests and security evidence. Never
    /// copied, and never blanked column by column instead.
    Credential,
    /// Queues, outboxes, wakes, caches, fleet and inference state. Not copied,
    /// so nothing replays in a preview and nothing stale steers it.
    Operational,
}

const COPY: &[&str] = &[
    "action_configs",
    "address_counters",
    "analytics_rollup_backfill_state",
    "archival_backfill_state",
    "archival_blobs",
    "artifact_content",
    "artifact_reads",
    "artifacts",
    "attachments",
    "attention_push_retirement_backfill",
    "bucket_objects",
    "buckets",
    "cached_result_slimming_state",
    "cairn_schema_migrations",
    "camps",
    "cas_cache",
    "comments",
    "config_disables",
    "cut_resume_ledger",
    "cut_resume_pack_backfill",
    "delegated_packet_backfill_state",
    "delegated_packets",
    "doc_references",
    "embedding_state",
    "event_read_tokens",
    "event_vibes",
    "events",
    "execution_agent_edits",
    "execution_gates",
    "execution_history",
    "execution_supersessions",
    "execution_trigger_sources",
    "executions",
    "feed_cursors",
    "file_changes",
    "headline_read_cursors",
    "history_tier",
    "history_tier_runs",
    "history_tier_sessions",
    "image_refs",
    "integrity_sweep_state",
    "issue_endorsement_events",
    "issue_duplicate_resolutions",
    "issue_endorsements",
    "issue_labels",
    "issue_workspaces",
    "issues",
    "job_artifact_inputs",
    "job_file_activity",
    "job_history_revisions",
    "jobs",
    "labels",
    "merge_attempt_events",
    "merge_request_changed_files_backfill_state",
    "merge_requests",
    "message_recipients",
    "message_replacements",
    "messages",
    "operator_deliveries",
    "operator_messages",
    "operator_notifications",
    "parent_headline_cursors",
    "post_comments",
    "posts",
    "pr_resolution_attributions",
    "pr_submissions",
    "projects",
    "prompts",
    "recipe_option_sets",
    "recipe_resolutions",
    "resource_notices",
    "resource_surfacings",
    "run_activity_minutes",
    "run_batch_requests",
    "runs",
    "search_backfills",
    "session_positions",
    "session_skyline_cache",
    "session_skyline_cache_chunks",
    "session_skyline_watermarks",
    "sessions",
    "skill_configs",
    "skill_prompt_sharing_state",
    "skyline_vibe_mutations",
    "snapshot_skill_prompts",
    "task_parks",
    "task_stops",
    "tenet_evidence",
    "tenet_evidence_events",
    "tenet_revisions",
    "tenet_ruling_imports",
    "tenet_supersessions",
    "tenets",
    "thread_address_aliases",
    "thread_compaction_entries",
    "thread_compaction_marks",
    "thread_compactions",
    "thread_era_children",
    "thread_eras",
    "thread_moves",
    "thread_read_positions",
    "thread_grant_writes",
    "thread_headlines",
    "thread_intent",
    "thread_journal",
    "thread_objects",
    "threads",
    "todos",
    "token_rollup",
    "token_rollup_runs",
    "tool_analytics_hourly",
    "tool_invocation_runs",
    "tool_invocations",
    "trigger_accumulator_state",
    "turns",
    "fork_landing_upstreams",
    "upstream_contribution_settlements",
    "upstream_contribution_sources",
    "upstream_contributions",
    "vibe_axes",
    "workspaces",
];

const CREDENTIAL: &[&str] = &[
    "account",
    "account_credential_events",
    "anon_device",
    "authority_grants",
    "authorization_events",
    "disclosure_actions",
    "disclosure_affected_records",
    "disclosure_incidents",
    "executor_enrollment_grants",
    "executor_enrollments",
    "github_app",
    "github_installations",
    "grant_uses",
    "human_base_merge_policy_events",
    "ingress_endpoints",
    "ingress_events",
    "mac_key_forced_removals",
    "model_requests",
    "object_grant_events",
    "permission_requests",
    "project_library_trust",
    "quarantined_records",
    "relay_channel",
    "request_attempt_carries",
    "request_attempt_members",
    "request_attempts",
    "request_chains",
    "request_cohort_members",
    "request_cohorts",
    "request_facts",
    "request_outbox",
    "request_report_receipts",
    "request_requesters",
    "request_waiting",
    "requests",
    "secret_slots",
    "secret_store_escrow_events",
    "security_key_ceremonies",
    "security_key_effect_claims",
    "security_key_events",
    "security_key_proofs",
    "security_keys",
    "served_api_clients",
    "storage_settings_events",
    "subscription_periods",
    "thread_db_grants",
    "upstream_contribution_acts",
];

const OPERATIONAL: &[&str] = &[
    "upstream_contribution_activity",
    "upstream_ledger_cursors",
    "upstream_ledger_coverage",
    "action_runs",
    "agent_waits",
    "app_boot_state",
    "archival_progress",
    "archive_remote_migration",
    "ask_conditions",
    "attention_pushes",
    "attention_read_cursors",
    // A preview must never inherit the install's backup instance id, or its
    // passes would write and prune the real install's snapshots.
    "backup_instance",
    "backup_runs",
    "branch_advance_acceptances",
    "branch_catch_up_events",
    "branch_catch_up_modes",
    "branch_conflict_clock",
    "branch_conflict_episodes",
    "branch_regenerations",
    "bucket_blobs",
    "bucket_uploads",
    "camp_read_cursors",
    "channel_ask_action",
    "channel_ask_resolution",
    "channel_conversation_binding",
    "channel_cursor",
    "channel_inbound",
    "channel_outbound",
    "channel_state_card",
    "check_audit_findings",
    "check_compile_holds",
    "check_deferred_tests",
    "check_in_risk_calibrators",
    "check_in_risk_evaluations",
    "check_in_risk_outcomes",
    "check_lane_adoption_waiters",
    "check_lane_adoptions",
    "check_main_filtered_receipts",
    "check_main_promotions",
    "check_observation_passes",
    "check_observation_relabels",
    "check_pass_backlog_state",
    "check_requests",
    "check_result_cache",
    "check_result_commit_aliases",
    "check_result_observations",
    "check_result_workspace_aliases",
    "check_test_results",
    "check_test_roster",
    "check_transport_owners",
    "check_transport_payloads",
    "check_transport_pins",
    "checkpoint_command_cache",
    "checkpoint_runs",
    "ci_logs_cache",
    "codemap_cache",
    "codex_pool_servers",
    "codex_watchdog_leases",
    "codex_watchdog_lifecycle",
    "command_contention_profiles",
    "command_duration_profiles",
    "command_outcome_history",
    "command_resource_profiles",
    "compile_facts",
    "condition_evaluations",
    "delivery_receipts",
    "discord_surface",
    "effect_outbox",
    "execution_queue",
    "execution_queue_closed_incarnations",
    "executor_absence_incidents",
    "executor_absence_notices",
    "executor_leases",
    "executor_preparation_refusals",
    "executor_reach_history",
    "executor_repairs",
    "fact_log",
    "fact_log_wakes",
    "held_publications",
    "host_network_episodes",
    "host_offline_relaunches",
    "inference_deployment_loads",
    "inference_deployment_state",
    "inference_deployments",
    "inference_draft_summaries",
    "inference_generated_profiles",
    "inference_generation_replacements",
    "inference_generation_runs",
    "inference_generations",
    "inference_machines",
    "inference_models",
    "inference_pin_moves",
    "inference_profiles",
    "inference_requests",
    "inference_runs",
    "inference_verifications",
    "jj_branch_recoveries",
    "jj_reconcile_incoming_files",
    "jj_reconcile_intents",
    "jj_reconcile_items",
    "jj_reconcile_quarantines",
    "job_browsers",
    "job_presence",
    "job_repls",
    "job_terminals",
    // Agent-written JavaScript cell state, which can hold anything a cell
    // computed; a preview's cells start with none.
    "js_cell_state",
    "js_cell_state_owners",
    "landing_allocations",
    "machine_service_launches",
    "main_cadence_backstop",
    "main_cadence_interruptions",
    "main_cadence_restart_streaks",
    "main_incident_budget",
    "main_incident_evidence",
    "main_incident_fixes",
    "main_incident_sources",
    "main_incidents",
    "memory_kill_events",
    "merge_queue_batch_lanes",
    "merge_queue_batch_members",
    "merge_queue_batches",
    "merge_queue_entries",
    "merge_queue_events",
    "merge_queue_fixes",
    "merge_queue_incidents",
    "merge_queue_outbox",
    "merge_queue_project_state",
    "message_stream_chunks",
    "message_streams",
    "model_pins",
    "model_pool_preferences",
    "node_scratch_replicas",
    "node_scratches",
    "operator_notification_dismissals",
    "paced_account_drains",
    "page_calls",
    "parent_wakes",
    "pending_injections",
    "pipe_floor_engagements",
    "pipe_floor_releases",
    "placement_defaults",
    "pr_conflict_probes",
    "pr_node_port_fires",
    "pr_publish_attempts",
    "prepared_ordinary_launches",
    "prepared_runtime_calls",
    // A copied definition would be read on schedule by the preview's runner
    // and alert its copied threads.
    "metric_alert_events",
    "metric_readings",
    "metrics",
    // A copied criterion would be judged by the preview's scheduler and
    // deliver its verdict to copied threads.
    "issue_criteria",
    // Filing receipt telemetry: the preview's own filings record their own.
    "issue_filing_candidates",
    "issue_filing_lookups",
    "preview_captures",
    "preview_events",
    "previews",
    "project_learned_requirements",
    "provider_limit_holds",
    "publication_legs",
    "publications",
    "purpose_debts",
    "queue_comparisons",
    "queue_overrides",
    "queue_placement_jobs",
    "queue_placements",
    "queue_position_locks",
    "queue_coverage",
    "queue_decisions",
    "queue_seat_losses",
    "queue_summary_cursors",
    "queue_thread_pressure",
    "queue_turn_stop_outbox",
    "queue_turn_stops",
    "queue_unseated_wakes",
    "queued_messages",
    "rebuilds",
    "ref_store_maintenance",
    "ref_store_samples",
    "repl_exchanges",
    "replay_comparisons",
    "replay_cost_samples",
    "replay_timeout_blockers",
    "resident_kills_learned",
    "resolution_cleanups",
    "resource_embeddings",
    "response_invocations",
    "route_decision_feedback",
    "route_decision_feedback_cursor",
    "route_firings",
    "run_batch_adopted_outcomes",
    "run_batch_detached",
    // What agents' batches ran, agent-authored command text that can hold a
    // credential; a preview re-runs nothing of the operator's.
    "run_batch_payloads",
    "run_queue",
    "runner_events",
    "runtime_admission_cursors",
    "runtime_admission_host_guard",
    "runtime_admission_requests",
    "search_outbox",
    "search_reads",
    "outbound_calls",
    "search_results",
    // What this install's index last ingested per source; a preview indexes
    // from scratch, so a copied cursor would claim documents it lacks.
    "search_source_cursors",
    "search_id_watermark",
    "service_log",
    "service_schedules",
    "storage_census",
    "suite_memory_evidence",
    "suppressed_wakes",
    "execution_outputs",
    "thread_services",
    "token_forecast_calibrations",
    "token_forecast_labels",
    "token_forecast_spend",
    "turn_embeddings",
    "turn_end_check_attempts",
    "turn_end_tails_owed",
    "upstream_sync_episodes",
    "usage_window_readings",
    "vibe_axis_samples",
    "wake_conditions",
    "wake_measures",
    "wake_schedules",
    "wake_subscriptions",
    "watchdog_give_up_notices",
    "workflow_call",
    "workflow_journal",
    "workflow_progress",
    "workflow_run",
    "workspace_config_cadence",
    "workspace_config_cadence_passes",
    "write_check_waves",
    "write_replay_ledger",
];

/// The class of `table`, or `None` for a table this build does not know.
pub fn seed_class(table: &str) -> Option<SeedClass> {
    [
        (COPY, SeedClass::Copy),
        (CREDENTIAL, SeedClass::Credential),
        (OPERATIONAL, SeedClass::Operational),
    ]
    .into_iter()
    .find_map(|(tables, class)| tables.contains(&table).then_some(class))
}

/// What [`build_seed`] wrote beside the seed's database.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedManifest {
    pub built_at_unix_ms: u64,
    /// The database the seed was copied from: the census window's clone.
    pub source: String,
    /// The copied tables and their row counts.
    pub tables: Vec<(String, u64)>,
    pub rows: u64,
    pub bytes: u64,
    pub dest_bytes: u64,
    pub copy_ms: u64,
    pub peak_resident_bytes: u64,
    /// The content identity of the `cairn-orch` that made the seed. A runner
    /// owes a refresh while the newest seed names another build, so a seed
    /// made before this field existed is owed one too.
    #[serde(default)]
    pub build_id: Option<String>,
    /// The commit that build was made from, when the build was stamped.
    #[serde(default)]
    pub source_commit: Option<String>,
    /// The host's 1-, 5- and 15-minute load averages as the copy started and
    /// ended: the census window checks load only to admit a seed, so these
    /// say what the copy actually ran under.
    #[serde(default)]
    pub load_start: Option<[f64; 3]>,
    #[serde(default)]
    pub load_end: Option<[f64; 3]>,
}

/// Which build is making a seed; [`build_seed`] records it in the manifest.
#[derive(Debug, Clone, Default)]
pub struct SeedProvenance {
    pub build_id: Option<String>,
    pub source_commit: Option<String>,
}

/// How far a copy has got, written beside its output while it runs
/// ([`progress_path`]). It sits outside the staging directory, so it outlives
/// a copy the census window kills at its deadline, and says how much of the
/// seed that copy had made.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SeedProgress {
    pub tables_done: u64,
    pub rows: u64,
    pub bytes: u64,
    pub elapsed_ms: u64,
}

/// `<out>.progress.json`, beside the seed directory `out`.
pub fn progress_path(out: &Path) -> PathBuf {
    let name = out
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    out.with_file_name(format!("{name}.progress.json"))
}

/// The least time between two progress writes.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);

impl SeedManifest {
    /// The manifest of the seed in `dir`, if `dir` holds a finished seed.
    pub fn read(dir: &Path) -> Option<Self> {
        let text = std::fs::read_to_string(dir.join(SEED_MANIFEST)).ok()?;
        let manifest = serde_json::from_str(&text).ok()?;
        dir.join(SEED_DB).is_file().then_some(manifest)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SeedError {
    #[error(
        "the source holds tables this build has not classified, so no seed was built: {}. \
         Give each a class in cairn-core previews::seed.",
        .0.join(", ")
    )]
    Unclassified(Vec<String>),
    #[error("seed refused: {0}")]
    Refused(String),
    #[error("copying the seed failed: {0}")]
    Copy(String),
}

/// Copy the classified content of `source` into a new seed directory at
/// `out`, which must not exist. The seed is staged beside `out` and renamed
/// into place only once its manifest is written, so a seed directory is
/// either whole or absent. `source` must be a clone nothing else has open:
/// the copy folds its log, a write to its files though not to its rows.
pub async fn build_seed(
    source: &Path,
    out: &Path,
    provenance: &SeedProvenance,
) -> Result<SeedManifest, SeedError> {
    if out.exists() {
        return Err(SeedError::Refused(format!(
            "{} already exists; a seed is written once",
            out.display()
        )));
    }
    let registered = classify_source(source).await?;
    let staging = staging_dir(out)?;
    std::fs::create_dir_all(&staging)
        .map_err(|error| SeedError::Refused(format!("creating {}: {error}", staging.display())))?;
    let built = copy_into_staging(
        source,
        &staging,
        &progress_path(out),
        provenance,
        &registered,
    )
    .await;
    let published = built.and_then(|manifest| {
        std::fs::rename(&staging, out).map_err(|error| {
            SeedError::Refused(format!("publishing {}: {error}", out.display()))
        })?;
        Ok(manifest)
    });
    if published.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    published
}

async fn classify_source(source: &Path) -> Result<BTreeSet<String>, SeedError> {
    let db = LocalDb::open(source)
        .await
        .map_err(|error| SeedError::Refused(format!("opening {}: {error}", source.display())))?;
    let mut tables = table_names(&db)
        .await
        .map_err(|error| SeedError::Refused(format!("listing tables: {error}")))?;
    let mut registered = BTreeSet::new();
    if tables.iter().any(|table| table == "thread_objects") {
        registered = db
            .query_all(
                "SELECT 'thread_obj_' || n FROM thread_objects WHERE kind = 'table'",
                (),
                |row| row.text(0),
            )
            .await
            .map_err(|error| {
                SeedError::Refused(format!("listing registered thread tables: {error}"))
            })?
            .into_iter()
            .collect();
    }
    tables.retain(|table| preview_seed_class(table, &registered).is_none());
    if !tables.is_empty() {
        tables.sort();
        return Err(SeedError::Unclassified(tables));
    }
    Ok(registered)
}

fn preview_seed_class(table: &str, registered: &BTreeSet<String>) -> Option<SeedClass> {
    if is_thread_namespace(table) && registered.contains(table) {
        Some(SeedClass::Copy)
    } else {
        seed_class(table)
    }
}

fn staging_dir(out: &Path) -> Result<PathBuf, SeedError> {
    let name = out
        .file_name()
        .ok_or_else(|| SeedError::Refused(format!("{} names no directory", out.display())))?;
    let parent = out.parent().unwrap_or(Path::new("."));
    Ok(parent.join(format!(
        ".staging-{}-{}",
        name.to_string_lossy(),
        std::process::id()
    )))
}

/// Writes [`SeedProgress`] atomically, at most once per [`PROGRESS_EVERY`].
struct ProgressWriter {
    path: PathBuf,
    started: Instant,
    last: Option<Instant>,
    progress: SeedProgress,
}

impl ProgressWriter {
    fn observe(&mut self, event: CopyProgress<'_>) {
        match event {
            CopyProgress::Table(table) => {
                self.progress.tables_done += 1;
                self.progress.rows += table.rows;
                self.progress.bytes += table.bytes;
            }
            // A fold inside a large table counts the bytes copied so far.
            CopyProgress::Fold(fold) => {
                self.progress.bytes = self.progress.bytes.max(fold.after_bytes);
            }
        }
        let now = Instant::now();
        if self
            .last
            .is_some_and(|at| now.duration_since(at) < PROGRESS_EVERY)
        {
            return;
        }
        self.last = Some(now);
        self.progress.elapsed_ms = now.duration_since(self.started).as_millis() as u64;
        let Ok(json) = serde_json::to_vec(&self.progress) else {
            return;
        };
        let tmp = self.path.with_extension("json.tmp");
        // Progress is evidence, never a condition on the copy.
        if std::fs::write(&tmp, json).is_ok() {
            let _ = std::fs::rename(&tmp, &self.path);
        }
    }
}

async fn copy_into_staging(
    source: &Path,
    staging: &Path,
    progress: &Path,
    provenance: &SeedProvenance,
    registered: &BTreeSet<String>,
) -> Result<SeedManifest, SeedError> {
    let carries = |table: &str| preview_seed_class(table, registered) == Some(SeedClass::Copy);
    let load_start = crate::pressure::platform::host_load_average();
    let mut writer = ProgressWriter {
        path: progress.to_path_buf(),
        started: Instant::now(),
        last: None,
        progress: SeedProgress::default(),
    };
    let report = copy_selected(
        source,
        &staging.join(SEED_DB),
        ReclaimLimits::with_cap(MEMORY_CAP_BYTES),
        &carries,
        |event| writer.observe(event),
    )
    .await
    .map_err(|error| SeedError::Copy(error.to_string()))?;
    let load_end = crate::pressure::platform::host_load_average();
    let manifest = SeedManifest {
        built_at_unix_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64),
        source: source.display().to_string(),
        tables: report
            .tables
            .iter()
            .map(|table| (table.table.clone(), table.rows))
            .collect(),
        rows: report.rows,
        bytes: report.bytes,
        dest_bytes: report.dest_set_bytes,
        copy_ms: report.phases.total_ms,
        peak_resident_bytes: report.peak_resident_bytes,
        build_id: provenance.build_id.clone(),
        source_commit: provenance.source_commit.clone(),
        load_start,
        load_end,
    };
    let json = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| SeedError::Refused(format!("encoding the manifest: {error}")))?;
    std::fs::write(staging.join(SEED_MANIFEST), json)
        .map_err(|error| SeedError::Refused(format!("writing the manifest: {error}")))?;
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use cairn_core_base::storage::retention::TABLE_RETENTION;
    use cairn_core_base::storage::RowExt;

    /// Every table either lineage creates has exactly one class, and no class
    /// names a table that no longer exists.
    #[test]
    fn every_table_has_a_seed_class() {
        let known: BTreeSet<&str> = TABLE_RETENTION.iter().map(|entry| entry.table).collect();
        let mut classified = BTreeSet::new();
        let mut twice = Vec::new();
        for table in COPY.iter().chain(CREDENTIAL).chain(OPERATIONAL) {
            if !classified.insert(*table) {
                twice.push(*table);
            }
        }
        assert!(twice.is_empty(), "classified twice: {twice:?}");
        let missing: Vec<_> = known.difference(&classified).collect();
        assert!(
            missing.is_empty(),
            "give these tables a seed class in previews::seed: {missing:?}"
        );
        let stale: Vec<_> = classified.difference(&known).collect();
        assert!(stale.is_empty(), "classified but gone: {stale:?}");
    }

    /// The tables the data rule names outright are never copied.
    #[test]
    fn the_named_credential_and_evidence_tables_are_never_copied() {
        for table in [
            "account",
            "anon_device",
            "secret_slots",
            "served_api_clients",
            "authority_grants",
            "github_app",
            "github_installations",
            "executor_enrollments",
            "executor_enrollment_grants",
            "relay_channel",
            "ingress_endpoints",
            "ingress_events",
            "requests",
        ] {
            assert_eq!(seed_class(table), Some(SeedClass::Credential), "{table}");
        }
        for table in [
            "effect_outbox",
            "pr_publish_attempts",
            "action_runs",
            "execution_queue",
            "wake_subscriptions",
            "service_schedules",
            "channel_outbound",
            "attention_pushes",
            "queued_messages",
            "pending_injections",
        ] {
            assert_eq!(seed_class(table), Some(SeedClass::Operational), "{table}");
        }
    }

    async fn migrated_source(dir: &Path) -> PathBuf {
        let path = dir.join("source.db");
        let db = LocalDb::open_migrated_for_test(&path).await.unwrap();
        db.execute(
            "INSERT INTO vibe_axes (model, dims, axes, counts, created_at) VALUES ('m', 2, '[]', '[]', 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO anon_device (device_id, jwt_encrypted, created_at, updated_at) \
             VALUES ('live-device', 'sealed-jwt', 1, 1)",
            (),
        )
        .await
        .unwrap();
        drop(db);
        path
    }

    async fn count(db: &LocalDb, table: &str) -> i64 {
        db.query_opt(format!("SELECT COUNT(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test]
    async fn a_seed_carries_content_and_no_credential_rows() {
        let dir = tempfile::tempdir().unwrap();
        let source = migrated_source(dir.path()).await;
        let db = LocalDb::open(&source).await.unwrap();
        db.execute_batch(include_str!(
            "../../../cairn-db/src/storage/reclaim/thread_namespace_fixture.sql"
        ))
        .await
        .unwrap();
        drop(db);
        let out = dir.path().join("seed");
        let provenance = SeedProvenance {
            build_id: Some("build-a".into()),
            source_commit: Some("c0ffee".into()),
        };
        let manifest = build_seed(&source, &out, &provenance).await.unwrap();
        let read = SeedManifest::read(&out).unwrap();
        assert_eq!(read.rows, manifest.rows);
        assert_eq!(read.build_id.as_deref(), Some("build-a"));
        assert_eq!(read.source_commit.as_deref(), Some("c0ffee"));
        if cfg!(unix) {
            assert!(read.load_start.is_some() && read.load_end.is_some());
        }
        // The progress file sits beside the seed, outside its staging.
        let progress: SeedProgress =
            serde_json::from_slice(&std::fs::read(progress_path(&out)).unwrap()).unwrap();
        assert!(progress.tables_done > 0);
        assert_eq!(progress_path(&out), dir.path().join("seed.progress.json"));

        let seed = LocalDb::open(out.join(SEED_DB)).await.unwrap();
        assert_eq!(count(&seed, "vibe_axes").await, 1);
        let journal = seed
            .query_one(
                "SELECT r.db_root, j.note FROM thread_journal j
                 JOIN thread_db_roots r ON r.thread_id = j.thread_id WHERE j.id = 1",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            journal,
            (
                "cairn://p/live_ns/live-namespace/db".into(),
                "shared journal record".into(),
            )
        );
        assert_eq!(count(&seed, "thread_objects").await, 4);
        assert!(manifest.tables.contains(&("thread_obj_1".into(), 1)));
        let original = seed
            .query_one("SELECT body FROM thread_obj_3 WHERE id = 7", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(
            original, "original",
            "copying rows must not fire the trigger"
        );
        let duplicate = seed
            .execute("INSERT INTO thread_obj_1 VALUES (8, 'original')", ())
            .await;
        assert!(duplicate.is_err(), "the unique index must survive seeding");
        seed.execute("INSERT INTO thread_obj_1 VALUES (8, 'new')", ())
            .await
            .unwrap();
        let inserted = seed
            .query_one("SELECT body FROM thread_obj_3 WHERE id = 8", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert_eq!(inserted, "new!");
        // The table exists, so the runner's device identity is minted fresh
        // in it at first boot rather than carried from the live install.
        assert_eq!(count(&seed, "anon_device").await, 0);
        assert!(count(&seed, "cairn_schema_migrations").await > 0);
        assert!(!manifest
            .tables
            .iter()
            .any(|(table, _)| table == "anon_device"));
    }

    #[tokio::test]
    async fn an_unclassified_table_refuses_the_seed_and_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let source = migrated_source(dir.path()).await;
        let db = LocalDb::open(&source).await.unwrap();
        db.execute_batch(
            "CREATE TABLE operator_tokens (token TEXT);
             CREATE TABLE thread_obj_99 (secret TEXT);",
        )
        .await
        .unwrap();
        drop(db);
        let out = dir.path().join("seed");
        let error = build_seed(&source, &out, &SeedProvenance::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, SeedError::Unclassified(tables) if tables == &["operator_tokens", "thread_obj_99"]),
            "{error}"
        );
        assert!(!out.exists());
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().starts_with(".staging-"))
            .collect();
        assert!(leftovers.is_empty());
    }
}
