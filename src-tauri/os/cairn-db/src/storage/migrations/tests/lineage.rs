use super::*;

fn applied_names(applied: &[String]) -> Vec<&str> {
    applied
        .iter()
        .map(|entry| {
            entry
                .split_once('_')
                .expect("the runner reports applied migrations as version_name")
                .1
        })
        .collect()
}

#[test]
fn each_migration_is_registered_once_per_lineage() {
    let lineage = "private";
    let registry = TURSO_MIGRATIONS;
    for (field, values) in [
        (
            "version",
            registry.iter().map(|m| m.version).collect::<Vec<_>>(),
        ),
        (
            "name",
            registry.iter().map(|m| m.name()).collect::<Vec<_>>(),
        ),
    ] {
        let mut sorted = values;
        sorted.sort_unstable();
        let mut duplicates = sorted
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect::<Vec<_>>();
        duplicates.dedup();

        assert!(
            duplicates.is_empty(),
            "the {lineage} lineage registers {field} more than once: {duplicates:?}"
        );
    }
}

fn directory_tail() -> Vec<String> {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../turso_migrations");
    let mut files: Vec<(String, String)> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                std::fs::read_to_string(entry.path()).unwrap_or_default(),
            )
        })
        .collect();
    files.sort();
    crate::storage::migration_files::derive_tail(&files)
        .unwrap()
        .into_iter()
        .map(|migration| migration.stem)
        .collect()
}

#[track_caller]
fn assert_lineage_pin(lineage: &str, applied: &[String], pinned: &[&str]) {
    let names = applied_names(applied);
    assert!(
        names.len() >= pinned.len(),
        "the {lineage} lineage applies {} migrations but its frozen history pins {}",
        names.len(),
        pinned.len()
    );
    assert_eq!(
        &names[..pinned.len()],
        pinned,
        "the {lineage} lineage's frozen history changed. Migrations up to {:04} are composed \
         by hand and pinned here, and neither is edited again; a new migration is a \
         `NEXT_name.sql` file with a `-- lineage:` header",
        crate::storage::migration_files::CUTOVER
    );
    let registry = TURSO_MIGRATIONS;
    let registered: Vec<String> = registry
        .iter()
        .map(|migration| format!("{}_{}", migration.version(), migration.name()))
        .collect();
    assert_eq!(applied, registered);
    let tail: Vec<String> = registry[pinned.len()..]
        .iter()
        .map(|migration| {
            if crate::storage::migration::is_provisional_version(migration.version()) {
                migration.version().to_string()
            } else {
                format!("{}_{}", migration.version(), migration.name())
            }
        })
        .collect();
    assert_eq!(
        tail,
        directory_tail(),
        "the {lineage} lineage's derived tail is not the post-cutover files of \
         turso_migrations/ in number order"
    );
}

#[test]
fn the_compiled_tail_is_the_directory() {
    assert_eq!(DERIVED_PRIVATE_TAIL, directory_tail().as_slice());
    let registered: Vec<&str> = TURSO_MIGRATIONS
        .iter()
        .rev()
        .take(DERIVED_PRIVATE_TAIL.len())
        .map(|migration| migration.name())
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let expected: Vec<&str> = DERIVED_PRIVATE_TAIL
        .iter()
        .map(|stem| stem.split_once('_').map_or(*stem, |(_, name)| name))
        .collect();
    assert_eq!(registered, expected);
}

#[tokio::test]
async fn private_migrations_apply_in_order() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("private.turso.db"))
        .await
        .unwrap();
    let provenance = TURSO_MIGRATIONS
        .iter()
        .position(|m| m.name() == "check_config_revision")
        .unwrap();
    let mut applied = MigrationRunner::new(TURSO_MIGRATIONS[..provenance].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script("INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
            VALUES ('provenance','default','Provenance','PROV','/repo',1,1);
            INSERT INTO check_result_observations
              (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,
               complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,defined_by_commit_sha)
            VALUES ('known','provenance','code','tree','known','known','env',0,'passed',1,1,1,1,1,1,'write','ok','config'),
                   ('unknown','provenance','code','tree','unknown','unknown','env',0,'passed',1,1,1,1,1,1,'write','ok',NULL),
                   ('empty','provenance','code','tree','empty','empty','env',0,'passed',1,1,1,1,1,1,'write','ok','');
            INSERT INTO check_result_cache (project_id,tree_hash,input_hash,check_name,exit_code,passed,output_tail,duration_ms,ran_at,defined_by_commit_sha)
                SELECT project_id,tree_hash,input_hash,check_name,exit_code,1,output_tail,duration_ms,ran_at,defined_by_commit_sha
                FROM check_result_observations WHERE project_id='provenance';
            INSERT INTO check_result_commit_aliases (project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,
                source_observation_id,tree_hash,input_hash,disposition,evaluated_at,defined_by_commit_sha)
                SELECT project_id,commit_sha,check_name,environment_fingerprint,result_schema_version,id,tree_hash,input_hash,'fresh',1,defined_by_commit_sha
                FROM check_result_observations WHERE project_id='provenance';").await.unwrap();
    applied.extend(
        MigrationRunner::new(TURSO_MIGRATIONS[provenance..].to_vec())
            .run(&db)
            .await
            .unwrap(),
    );
    for table in ["check_result_observations", "check_result_cache"] {
        assert_eq!(db.query_text(format!("SELECT config_source || ':' || defined_by_commit_sha FROM {table} WHERE project_id='provenance' AND check_name='known'"), ()).await.unwrap().as_deref(), Some("in_tree:config"));
        assert_eq!(db.query_text(format!("SELECT CAST(COUNT(*) AS TEXT) FROM {table} WHERE project_id='provenance' AND check_name IN ('unknown','empty') AND config_source IS NULL AND defined_by_commit_sha IS NULL"), ()).await.unwrap().as_deref(), Some("2"));
        assert!(db.execute(format!("UPDATE {table} SET config_source='workspace', config_project_id='another-project', config_store_sha='store' WHERE project_id='provenance' AND check_name='known'"), ()).await.is_err());
    }
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_result_commit_aliases WHERE project_id='provenance' AND check_name IN ('unknown','empty') AND defined_by_commit_sha IS NULL").await.unwrap(), 2);
    assert!(db.execute("INSERT INTO check_result_workspace_aliases (project_id,commit_sha,config_store_sha,check_name,environment_fingerprint,result_schema_version,source_observation_id,tree_hash,input_hash,disposition,evaluated_at)
            VALUES ('provenance','code','store','known','env',1,'known','tree','known','cached',2)", ()).await.is_err());
    for (source, commit, project, store) in [
        ("workspace", "'config'", "'provenance'", "'store'"),
        ("workspace", "NULL", "'other-project'", "'store'"),
        ("in_tree", "'config'", "NULL", "'store'"),
        ("unknown-source", "NULL", "NULL", "NULL"),
    ] {
        assert!(db.execute(format!("INSERT INTO check_result_observations
                (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,
                 complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,
                 config_source,defined_by_commit_sha,config_project_id,config_store_sha)
                VALUES ('bad','provenance','code','tree','bad','bad','env',0,'passed',1,1,1,1,1,1,'write','ok',
                  '{source}',{commit},{project},{store})"), ()).await.is_err());
    }
    assert_lineage_pin(
        "private",
        &applied,
        &[
            "initial_schema",
            "search_outbox",
            "seed_default_workspace",
            "add_issue_dependencies",
            "change_preview_events",
            "uri_segments",
            "add_uri_segment_to_prompts",
            "add_job_id_to_prompts",
            "cohere_embeddings",
            "anon_device",
            "session_current_pos",
            "resource_surfacings",
            "memory_redux",
            "add_tool_use_id_to_prompts",
            "add_artifact_confirmed",
            "remove_ready_status",
            "messages_delivered_at",
            "pr_node_port_fires",
            "merge_request_owner",
            "add_uri_segment_to_action_runs",
            "vibe_axes",
            "add_segments_to_permission_requests",
            "add_labels",
            "add_parent_issue",
            "remove_managers",
            "child_side_channel_notices",
            "session_channel_cursor",
            "issue_parent_job",
            "queued_messages",
            "checkpoint_runs",
            "drop_dead_chats_table",
            "drop_workspaces_timezone_column",
            "annotations",
            "annotation_message_links",
            "annotation_uri_seq",
            "wake_subscriptions",
            "unify_side_channel_notices",
            "drop_annotation_tables",
            "memory_intake_ledger",
            "add_is_workspace_to_projects",
            "memory_triage_batches_and_drop_when_to_use",
            "memory_scope_node_id_and_status_lattice",
            "memory_triage_decision",
            "jobs_memory_review_state",
            "memory_canon_v2_consolidation",
            "memory_review_sent_state",
            "add_message_urgency",
            "add_event_thinking_tokens",
            "event_vibes_session_id",
            "session_skyline_cache_vibe_watermark",
            "clear_skyline_cache_for_content_bar_decomposition",
            "clear_skyline_cache_for_visual_height_sizing",
            "job_pack_anchor",
            "archival_storage",
            "archival_backfill_state",
            "archival_blobs",
            "event_read_tokens",
            "terminal_exit_wakes",
            "jobs_needs_fresh_session",
            "attention_items",
            "attention_escalate_at",
            "attention_fingerprint",
            "comment_seq",
            "clear_skyline_cache_for_system_event_filter",
            "merge_request_is_local",
            "config_disables",
            "tool_invocations",
            "job_browsers",
            "add_event_cost_usd",
            "attention_pushes",
            "attention_push_fingerprint",
            "merge_request_head_sha",
            "attention_read_cursors",
            "drop_attention_ledger",
            "drop_messages_delivered_at",
            "terminal_output_wakes",
            "event_content_change_id",
            "browser_last_active_at",
            "index_runs_session_id_created_at",
            "token_rollup",
            "drop_runs_backend",
            "team_routing",
            "cas_cache",
            "archival_pack_hash",
            "token_rollup_hourly",
            "project_routes_local_path",
            "analytics_rollup_backfill_state",
            "reopen_analytics_backfill",
            "check_result_cache",
            "check_result_cache_input_hash",
            "drop_projects_server_id_and_servers",
            "tool_invocation_durations",
            "check_result_cache_job_id",
            "tool_invocation_result_backfill_state",
            "relink_merge_request_jobs",
            "jobs_child_base",
            "jobs_owns_ephemeral_worktree",
            "call_output_contract_and_run_tags",
            "workflow_progress",
            "check_result_cache_failure_kind",
            "executions_runner_device_id",
            "clear_invalid_job_worktree_paths",
            "workflow_journal",
            "workflow_restart_durability",
            "add_turn_end_reason",
            "index_hot_gui_status_queries",
            "normalize_openai_token_usage_components",
            "executor_enrollment",
            "check_result_cache_provenance",
            "executor_enrollment_expiry",
            "command_resource_profiles",
            "pack_catalog",
            "bind_agent_terminals_to_lifetime_leases",
            "add_jj_reconcile_intents",
            "add_agent_waits",
            "add_jj_reconcile_quarantines",
            "workflow_executor_anchor",
            "virtual_reconcile_coordinates",
            "virtual_workflow_coordinates",
            "integrity_sweep_state",
            "check_result_cache_recency_index",
            "session_account",
            "job_repls",
            "repl_exchanges",
            "rebind_terminals_to_residencies",
            "agent_waits_concurrent_calls",
            "image_refs",
            "write_replay_ledger",
            "mcp_continuation_prompts",
            "retire_snapshot_child_wakes",
            "unique_event_sequence",
            "check_result_cache_infra_suppression",
            "executor_enrollment_names",
            "check_result_observations",
            "check_definition_provenance",
            "conflict_resolution_sessions",
            "thread_compaction",
            "command_duration_profiles",
            "quarantine_saturation_memory_profiles",
            "channel_persistence",
            "channel_outbound_expired",
            "channel_thread_state",
            "channel_thread_suppression",
            "issue_kind",
            "pr_resolution_attribution",
            "add_check_observation_public_handle",
            "repair_check_observation_public_handle",
            "verdict_reuse_facts",
            "command_contention_profiles",
            "rebase_replay_status",
            "response_invocations",
            "route_firings",
            "channel_outbound_route_kind",
            "route_firing_content",
            "threads_entity",
            "migrate_issue_threads",
            "executor_desktop_automation",
            "thread_title_retires",
            "thread_compaction_seed_bytes",
            "thread_compaction_capacity_trigger",
            "clear_skyline_cache_for_compact_bars",
            "turn_embeddings",
            "turns_created_at_index",
            "turn_embedding_state",
            "check_result_cache_ran_at_millis",
            "authority_grants",
            "inherit_thread_id_for_child_jobs",
            "turn_end_check_attempts",
            "route_fact_samples",
            "build_change_ride_alongs",
            "check_result_cache_row_family",
            "disclosure_remediation",
            "lowercase_project_keys",
            "lowercase_project_routes",
            "canonicalize_uri_identity_columns",
            "channel_inbound_rejection_reason",
            "tool_analytics_hourly",
            "github_relay_delivery_health",
            "github_relay_pending_key",
            "discord_surface",
            "channel_conversation_binding",
            "channel_ask_resolution",
            "authority_attribution",
            "ask_resolution_provenance",
            "repair_attention_pushes_index_parity",
            "repair_prompts_column_order_parity",
            "issue_authorship",
            "codex_watchdog_ledger",
            "github_relay_key_rotation_time",
            "canonicalize_channel_permission_answers",
            "canonical_project_keys",
            "canonical_discord_surface_project_keys",
            "canonical_project_routes",
            "posts",
            "index_liveness_joins",
            "attention_push_retirement",
            "attention_push_retirement_backfill",
            "index_thread_status_rollup",
            "project_thread_number",
            "thread_read_positions",
            "job_file_activity",
            "job_presence",
            "codemap_cache",
            "runtime_admission",
            "prepared_runtime_calls",
            "wake_schedules",
            "index_thread_unread_scan",
            "thread_eras",
            "channel_ask_action_park",
            "check_result_cache_job_check_recency_index",
            "channel_outbound_retry",
            "project_home_indexes",
            "github_relay_unmapped_mentions",
            "wake_conditions",
            "repair_codex_watchdog_lifecycle_kind",
            "channel_state_card",
            "thread_automations",
            "kind_scoped_device_enrollment",
            "human_base_merge_policy",
            "merge_attempt_journal",
            "thread_branches",
            "write_replay_ownership",
            "retire_needs_fresh_session",
            "close_replaced_sessions",
            "home_prose_index",
            "executor_repairs",
            "attachments",
            "contended_identifier_obligations",
            "event_vibe_revision",
            "execution_canonical_lineage",
            "state_card_pin_attempts",
            "issue_resolution_generation",
            "attention_push_key_lookup",
            "executor_enrollment_supersession",
            "execution_queue",
            "response_invocation_account",
            "execution_queue_project_provisioning",
            "channel_agent_messages",
            "condition_evaluation_outcome",
            "prepared_ordinary_launches",
            "team_ordinary_admission_authority",
            "purge_poisoned_duration_profiles",
            "fact_log",
            "drop_route_fact_samples",
            "channel_outbound_last_attempt",
            "executor_preparation_refusals",
            "fact_log_wakes",
            "post_feed_watch_as_fact_clause",
            "account_credential_events",
            "permission_resume_error",
            "thread_compaction_unconfirmed_start_trigger",
            "terminal_exit_reason",
            "ref_store_maintenance",
            "prompt_withdrawal",
            "provider_limit_holds",
            "execution_after_gates",
            "retire_issue_dependencies",
            "reconcile_resolution_basis",
            "held_publications",
            "provider_limit_failover",
            "tenets",
            "tenet_ruling_imports",
            "tenet_evidence",
            "tenet_evidence_measured_by",
            "command_outcome_history",
            "pr_publish_attempts",
            "index_sibling_job_lookup",
            "inference_records",
            "object_store_maintenance",
            "ingress_events",
            "tenet_statements",
            "check_observation_platform_relabels",
            "subscription_periods",
            "runner_events",
            "job_artifact_inputs",
            "check_deferred_tests",
            "prepared_ordinary_launch_origin",
            "index_execution_gates_execution",
            "drop_check_test_outcomes_view",
            "execution_queue_build_volume_absent",
            "job_goal_intent",
            "purpose_debts",
            "compile_facts",
            "turn_end_check_attempt_plan",
            "embedding_space",
            "tenet_rationale",
            "command_resource_memory_kills",
            "run_activity_minutes",
        ],
    );
}
