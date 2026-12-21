use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use cairn_core_base::storage::reclaim::{copy_selected, CopyProgress, ReclaimLimits};
use cairn_core_base::storage::retention::{is_thread_namespace, table_names};
use cairn_core_base::storage::{FileContentStore, LocalDb, RowExt, Supplied};

pub const SEED_DB: &str = "cairn.db";
pub const SEED_MANIFEST: &str = "seed.json";
pub const SEED_ARCHIVE: &str = "archive";

const MEMORY_CAP_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SeedClass {
    Copy,
    Credential,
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
    "tenet_boundaries",
    "tenet_evidence",
    "tenet_evidence_events",
    "tenet_governs",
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
    "upstream_contribution_drafts",
    "upstream_contribution_field_supplies",
    "upstream_contribution_fork_pushes",
    "upstream_contribution_stack_choices",
    "vibe_axes",
    "workspaces",
];

const CREDENTIAL: &[&str] = &[
    "account",
    "account_credential_events",
    "agy_profile_operations",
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
    "issue_edit_provenance",
    "mac_key_forced_removals",
    "model_requests",
    "object_grant_events",
    "permission_requests",
    "project_library_trust",
    "quarantined_records",
    "relay_channel",
    "remote_lifecycle_actions",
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
    "workspace_export_audit",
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
    "metric_alert_events",
    "metric_readings",
    "metrics",
    "issue_criteria",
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
    // WHY: Agent-authored command text can include credentials.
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
    "search_source_cursors",
    "search_id_watermark",
    "service_log",
    "service_schedules",
    "storage_census",
    "suite_memory_evidence",
    "suppressed_wakes",
    "execution_outputs",
    "thread_services",
    "thread_tools",
    "node_tools",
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

pub fn seed_class(table: &str) -> Option<SeedClass> {
    [
        (COPY, SeedClass::Copy),
        (CREDENTIAL, SeedClass::Credential),
        (OPERATIONAL, SeedClass::Operational),
    ]
    .into_iter()
    .find_map(|(tables, class)| tables.contains(&table).then_some(class))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeedManifest {
    pub built_at_unix_ms: u64,
    pub source: String,
    pub tables: Vec<(String, u64)>,
    pub rows: u64,
    pub bytes: u64,
    pub dest_bytes: u64,
    pub copy_ms: u64,
    pub peak_resident_bytes: u64,
    #[serde(default)]
    pub build_id: Option<String>,
    #[serde(default)]
    pub source_commit: Option<String>,
    #[serde(default)]
    pub load_start: Option<[f64; 3]>,
    #[serde(default)]
    pub load_end: Option<[f64; 3]>,
    #[serde(default)]
    pub history_packs: u64,
    #[serde(default)]
    pub history_pack_bytes: u64,
    #[serde(default)]
    pub history_packs_copied: u64,
}

#[derive(Debug, Clone, Default)]
pub struct SeedProvenance {
    pub build_id: Option<String>,
    pub source_commit: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SeedProgress {
    pub tables_done: u64,
    pub rows: u64,
    pub bytes: u64,
    pub elapsed_ms: u64,
}

pub fn progress_path(out: &Path) -> PathBuf {
    let name = out
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    out.with_file_name(format!("{name}.progress.json"))
}

const PROGRESS_EVERY: Duration = Duration::from_secs(1);

impl SeedManifest {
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

// WHY: The copier folds the source log, so the source must be an exclusive clone.
// `archive` is the live archive the source's evicted history was packed into; the
// boot check refuses a preview whose clone lacks any of those packs.
pub async fn build_seed(
    source: &Path,
    out: &Path,
    archive: &Path,
    provenance: &SeedProvenance,
) -> Result<SeedManifest, SeedError> {
    if out.exists() {
        return Err(SeedError::Refused(format!(
            "{} already exists; a seed is written once",
            out.display()
        )));
    }
    let (registered, packs) = classify_source(source).await?;
    let staging = staging_dir(out)?;
    std::fs::create_dir_all(&staging)
        .map_err(|error| SeedError::Refused(format!("creating {}: {error}", staging.display())))?;
    let built = async {
        let supply = supply_history_packs(&staging, archive, packs).await?;
        copy_into_staging(
            source,
            &staging,
            &progress_path(out),
            provenance,
            &registered,
            supply,
        )
        .await
    }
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

async fn classify_source(source: &Path) -> Result<(BTreeSet<String>, Vec<String>), SeedError> {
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
    let has_history = tables.iter().any(|table| table == "history_tier");
    tables.retain(|table| preview_seed_class(table, &registered).is_none());
    if !tables.is_empty() {
        tables.sort();
        return Err(SeedError::Unclassified(tables));
    }
    let packs = if has_history {
        db.evicted_history_packs().await.map_err(|error| {
            SeedError::Refused(format!("listing evicted history packs: {error}"))
        })?
    } else {
        Vec::new()
    };
    Ok((registered, packs))
}

#[derive(Debug, Clone, Copy, Default)]
struct PackSupply {
    packs: u64,
    bytes: u64,
    copied: u64,
}

async fn supply_history_packs(
    staging: &Path,
    archive: &Path,
    packs: Vec<String>,
) -> Result<PackSupply, SeedError> {
    if packs.is_empty() {
        return Ok(PackSupply::default());
    }
    let (target_root, source_root) = (staging.join(SEED_ARCHIVE), archive.to_path_buf());
    tokio::task::spawn_blocking(move || {
        let source = FileContentStore::open_read_only(&source_root);
        source.status().map_err(|error| {
            SeedError::Refused(format!(
                "the seed's history packs come from {}: {error}",
                source_root.display()
            ))
        })?;
        let target = FileContentStore::open(&target_root);
        target.status().map_err(|error| {
            SeedError::Refused(format!("creating {}: {error}", target_root.display()))
        })?;
        let mut supply = PackSupply::default();
        for hash in packs {
            let (how, bytes) = target.supply_from(&source, &hash).map_err(|error| {
                SeedError::Refused(format!("supplying history pack {hash}: {error}"))
            })?;
            supply.packs += 1;
            supply.bytes += bytes;
            if how == Supplied::Copied {
                supply.copied += 1;
            }
        }
        Ok(supply)
    })
    .await
    .map_err(|error| SeedError::Copy(format!("supplying history packs: {error}")))?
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
    supply: PackSupply,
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
        history_packs: supply.packs,
        history_pack_bytes: supply.bytes,
        history_packs_copied: supply.copied,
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

    #[test]
    fn the_named_credential_and_evidence_tables_are_never_copied() {
        for table in [
            "account",
            "agy_profile_operations",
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
        let manifest = build_seed(&source, &out, &dir.path().join("archive"), &provenance)
            .await
            .unwrap();
        let read = SeedManifest::read(&out).unwrap();
        assert_eq!(read.rows, manifest.rows);
        assert_eq!(read.build_id.as_deref(), Some("build-a"));
        assert_eq!(read.source_commit.as_deref(), Some("c0ffee"));
        if cfg!(unix) {
            assert!(read.load_start.is_some() && read.load_end.is_some());
        }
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
        let error = build_seed(
            &source,
            &out,
            &dir.path().join("archive"),
            &SeedProvenance::default(),
        )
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

    #[tokio::test]
    async fn a_seed_with_evicted_history_supplies_its_packs_to_a_preview_clone() {
        use cairn_common::cow::{copy_tree_until, CloneOptions};
        use cairn_core_base::storage::content_store::content_hash;
        use cairn_core_base::storage::ContentStore;

        let dir = tempfile::tempdir().unwrap();
        let source = migrated_source(dir.path()).await;
        let live_archive = dir.path().join("live-archive");
        let pack = b"an evicted execution's history pack".to_vec();
        let evicted = content_hash(&pack);
        FileContentStore::open(&live_archive)
            .put(&evicted, &pack)
            .await
            .unwrap();
        let db = LocalDb::open(&source).await.unwrap();
        db.execute(
            "INSERT INTO history_tier (scope_id, kind, owner_id, content_hash, format, bytes,
                                       hot_bytes_estimate, row_counts, resolved_at, packed_at, evicted_at)
             VALUES ('exec-old', 'execution', 'exec-old', ?1, 1, ?2, 0, '{}', 1, 2, 3),
                    ('exec-hot', 'execution', 'exec-hot', ?3, 1, 1, 0, '{}', 1, 2, NULL)",
            (
                evicted.clone(),
                pack.len() as i64,
                content_hash(b"packed but still hot"),
            ),
        )
        .await
        .unwrap();
        drop(db);

        let out = dir.path().join("seed");
        let manifest = build_seed(&source, &out, &live_archive, &SeedProvenance::default())
            .await
            .unwrap();
        assert_eq!(
            (manifest.history_packs, manifest.history_pack_bytes),
            (1, pack.len() as u64)
        );

        let home = dir.path().join("home");
        let options = CloneOptions {
            exclude: vec![PathBuf::from(SEED_MANIFEST)],
            deadline: None,
        };
        copy_tree_until(&out, &home, &options, &|| false).unwrap();
        let clone = std::sync::Arc::new(LocalDb::open(home.join(SEED_DB)).await.unwrap());
        assert!(
            clone.check_local_packed_history().await.is_err(),
            "the clone references evicted history, so the check must need an archive"
        );
        let storage = crate::config::storage::load_storage_settings(&home);
        crate::startup::install_private_archive(&clone, &home, &storage).await;
        clone.check_local_packed_history().await.unwrap();
        let store = clone.content_store().unwrap();
        assert_eq!(store.get(&evicted).await.unwrap(), Some(pack.clone()));

        std::fs::remove_dir_all(live_archive.join("objects")).unwrap();
        let refused = dir.path().join("refused");
        let error = build_seed(&source, &refused, &live_archive, &SeedProvenance::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains(&evicted), "{error}");
        assert!(!refused.exists());
        let leftovers = std::fs::read_dir(dir.path())
            .unwrap()
            .flatten()
            .filter(|entry| entry.file_name().to_string_lossy().starts_with(".staging-"))
            .count();
        assert_eq!(leftovers, 0);
    }
}
