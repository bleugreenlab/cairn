macro_rules! shared_tail_execution_canonical_lineage {
    () => {
        migration!("0230_execution_canonical_lineage")
    };
}

macro_rules! shared_tail_issue_resolution_generation {
    () => {
        migration!("0232_issue_resolution_generation")
    };
}

macro_rules! shared_tail_condition_evaluation_outcome {
    () => {
        migration!("0239_condition_evaluation_outcome")
    };
}

macro_rules! shared_tail_terminal_exit_reason {
    () => {
        migration!("0252_terminal_exit_reason")
    };
}

macro_rules! shared_tail_provider_limit_holds {
    () => {
        migration!("0255_provider_limit_holds")
    };
}

macro_rules! shared_tail_provider_limit_failover {
    () => {
        migration!("0260_provider_limit_failover")
    };
}

macro_rules! shared_tail_permission_resume_error {
    () => {
        migration!("0250_permission_resume_error")
    };
}

macro_rules! shared_tail_execution_after_gates {
    () => {
        migration!("0256_execution_after_gates")
    };
}

macro_rules! shared_tail_retire_issue_dependencies {
    () => {
        migration!("0257_retire_issue_dependencies")
    };
}

macro_rules! shared_tail_check_observation_platform_relabels {
    () => {
        migration!("0272_check_observation_platform_relabels")
    };
}

macro_rules! shared_tail_pr_publish_attempts {
    () => {
        migration!("0266_pr_publish_attempts")
    };
}

macro_rules! shared_tail_sibling_job_lookup_indexes {
    () => {
        migration!("0267_index_sibling_job_lookup")
    };
}

macro_rules! shared_tail_job_artifact_inputs {
    () => {
        migration!("0275_job_artifact_inputs")
    };
}

macro_rules! shared_tail_check_deferred_tests {
    () => {
        migration!("0276_check_deferred_tests")
    };
}

macro_rules! shared_tail_execution_gates_execution_index {
    () => {
        migration!("0277_index_execution_gates_execution")
    };
}

macro_rules! shared_tail_drop_check_test_outcomes_view {
    () => {
        migration!("0279_drop_check_test_outcomes_view")
    };
}

macro_rules! shared_tail_job_goal_intent {
    () => {
        migration!("0281_job_goal_intent")
    };
}

macro_rules! shared_tail_compile_facts {
    () => {
        migration!("0283_compile_facts")
    };
}

macro_rules! shared_tail_turn_end_check_attempt_plan {
    () => {
        migration!("0284_turn_end_check_attempt_plan")
    };
}

macro_rules! shared_tail_tenet_rationale {
    () => {
        migration!("0286_tenet_rationale")
    };
}

macro_rules! shared_tail_run_activity_minutes {
    () => {
        migration!("0288_run_activity_minutes")
    };
}

macro_rules! shared_tail_reconcile_resolution_basis {
    () => {
        migration!("0258_reconcile_resolution_basis")
    };
}

macro_rules! shared_tail_tenets {
    () => {
        migration!("0261_tenets")
    };
}

macro_rules! shared_tail_tenet_ruling_imports {
    () => {
        migration!("0262_tenet_ruling_imports")
    };
}

macro_rules! shared_tail_tenet_evidence {
    () => {
        migration!("0263_tenet_evidence")
    };
}

macro_rules! shared_tail_tenet_evidence_measured_by {
    () => {
        migration!("0264_tenet_evidence_measured_by")
    };
}

macro_rules! shared_tail_tenet_statements {
    () => {
        migration!(
            "0271_tenet_statements",
            rebuild_fk_off: &[
                RebuildCheck::Conserved("tenets"),
                RebuildCheck::Conserved("tenet_evidence"),
            ]
        )
    };
}

macro_rules! shared_tail_post_feed_watch_as_fact_clause {
    () => {
        migration!("0248_post_feed_watch_as_fact_clause")
    };
}

macro_rules! shared_tail_prompt_withdrawal {
    () => {
        migration!("0254_prompt_withdrawal")
    };
}

macro_rules! shared_tail_merge_attempt_journal {
    () => {
        migration!("0220_merge_attempt_journal")
    };
}

macro_rules! shared_tail_human_base_merge_policy {
    () => {
        migration!("0219_human_base_merge_policy")
    };
}

macro_rules! shared_tail_thread_branches {
    () => {
        migration!("0221_thread_branches")
    };
}

macro_rules! shared_tail_attachments {
    () => {
        migration!("0227_attachments")
    };
}

macro_rules! shared_tail_event_vibe_revision {
    () => {
        migration!("0229_event_vibe_revision")
    };
}

macro_rules! shared_tail_retire_needs_fresh_session {
    () => {
        migration!(
            "0223_retire_needs_fresh_session",
            rebuild_fk_off: &[RebuildCheck::Conserved("jobs")]
        )
    };
}

macro_rules! shared_tail_close_replaced_sessions {
    () => {
        migration!("0224_close_replaced_sessions")
    };
}

macro_rules! shared_tail_check_result_cache_job_check_recency_index {
    () => {
        migration!("0209_check_result_cache_job_check_recency_index")
    };
}

macro_rules! shared_tail_liveness_join_indexes {
    () => {
        migration!("0195_index_liveness_joins")
    };
}

macro_rules! shared_tail_attention_push_retirement {
    () => {
        migration!("0196_attention_push_retirement")
    };
}

macro_rules! shared_tail_canonical_project_keys {
    () => {
        migration!("0191_canonical_project_keys")
    };
}

macro_rules! shared_tail_project_thread_number {
    () => {
        migration!("0199_project_thread_number")
    };
}

macro_rules! shared_tail_job_file_activity {
    () => {
        migration!("0201_job_file_activity")
    };
}

macro_rules! shared_tail_job_presence {
    () => {
        migration!("0210_job_presence")
    };
}

macro_rules! shared_tail_thread_unread_scan_index {
    () => {
        migration!("0206_index_thread_unread_scan")
    };
}

macro_rules! shared_tail_thread_status_rollup_index {
    () => {
        migration!("0198_index_thread_status_rollup")
    };
}

macro_rules! shared_tail_issue_authorship {
    () => {
        migration!("0187_issue_authorship")
    };
}

macro_rules! shared_tail_tool_analytics_hourly {
    () => {
        migration!("0177_tool_analytics_hourly")
    };
}

macro_rules! shared_tail_lowercase_project_keys {
    () => {
        migration!("0173_lowercase_project_keys")
    };
}

macro_rules! shared_tail_check_result_cache_row_family {
    () => {
        migration!("0171_check_result_cache_row_family")
    };
}

macro_rules! shared_tail {
    () => {
        migration!("0084_archival_pack_hash")
    };
}

macro_rules! shared_tail_turns_created_at_index {
    () => {
        migration!("0163_turns_created_at_index")
    };
}

macro_rules! shared_tail_inherit_thread_id_for_child_jobs {
    () => {
        migration!("0167_inherit_thread_id_for_child_jobs")
    };
}

macro_rules! shared_tail_turn_end_check_attempts {
    () => {
        migration!("0168_turn_end_check_attempts")
    };
}

macro_rules! shared_tail_thread_title_retires {
    () => {
        migration!("0160_thread_title_retires")
    };
}

macro_rules! shared_tail_migrate_issue_threads {
    () => {
        migration!("0157_migrate_issue_threads")
    };
}

macro_rules! shared_tail_threads_entity {
    () => {
        migration!("0156_threads_entity")
    };
}

macro_rules! shared_tail_check_result_cache_ran_at_millis {
    () => {
        migration!("0165_check_result_cache_ran_at_millis")
    };
}

macro_rules! shared_tail_verdict_reuse_facts {
    () => {
        migration!("0155_verdict_reuse_facts")
    };
}

macro_rules! shared_tail_repair_check_observation_public_handle {
    () => {
        migration!("0154_repair_check_observation_public_handle")
    };
}

macro_rules! shared_tail_rebase_replay_status {
    () => {
        migration!("0150_rebase_replay_status")
    };
}

macro_rules! shared_tail_check_observation_public_handle {
    () => {
        migration!("0146_add_check_observation_public_handle")
    };
}

macro_rules! shared_tail_pr_resolution_attribution {
    () => {
        migration!("0145_pr_resolution_attribution")
    };
}

macro_rules! shared_tail_virtual_reconcile_coordinates {
    () => {
        migration!(
            "0118_virtual_reconcile_coordinates",
            rebuild_fk_off: &[
                RebuildCheck::Conserved("jobs"),
                RebuildCheck::Conserved("jj_reconcile_items"),
            ]
        )
    };
}

macro_rules! shared_tail_jj_reconcile_quarantines {
    () => {
        migration!("0116_add_jj_reconcile_quarantines")
    };
}

macro_rules! shared_tail_agent_waits {
    () => {
        migration!("0115_add_agent_waits")
    };
}

macro_rules! shared_tail_pack_catalog {
    () => {
        migration!("0112_pack_catalog")
    };
}

macro_rules! shared_tail_terminal_lifetime_lease {
    () => {
        migration!("0113_bind_agent_terminals_to_lifetime_leases")
    };
}

macro_rules! shared_tail_jj_reconcile_intents {
    () => {
        migration!("0114_add_jj_reconcile_intents")
    };
}

macro_rules! shared_tail_token_rollup_hourly {
    () => {
        migration!("0087_token_rollup_hourly")
    };
}

macro_rules! shared_tail_check_result_cache {
    () => {
        migration!("0089_check_result_cache")
    };
}

macro_rules! shared_tail_check_result_input_hash {
    () => {
        migration!("0090_check_result_cache_input_hash")
    };
}

macro_rules! shared_tail_tool_invocation_durations {
    () => {
        migration!("0092_tool_invocation_durations")
    };
}

macro_rules! shared_tail_check_result_job_id {
    () => {
        migration!("0093_check_result_cache_job_id")
    };
}

macro_rules! shared_tail_relink_merge_request_jobs {
    () => {
        migration!("0095_relink_merge_request_jobs")
    };
}

macro_rules! shared_tail_jobs_child_base {
    () => {
        migration!("0096_jobs_child_base")
    };
}

macro_rules! shared_tail_jobs_owns_ephemeral_worktree {
    () => {
        migration!("0097_jobs_owns_ephemeral_worktree")
    };
}

macro_rules! shared_tail_call_output_contract {
    () => {
        migration!("0098_call_output_contract_and_run_tags")
    };
}

macro_rules! shared_tail_workflow_progress {
    () => {
        migration!("0101_workflow_progress")
    };
}

macro_rules! shared_tail_check_result_failure_kind {
    () => {
        migration!("0102_check_result_cache_failure_kind")
    };
}

macro_rules! shared_tail_executions_runner_device_id {
    () => {
        migration!("0103_executions_runner_device_id")
    };
}

macro_rules! shared_tail_clear_invalid_job_worktree_paths {
    () => {
        migration!("0104_clear_invalid_job_worktree_paths")
    };
}

macro_rules! shared_tail_add_turn_end_reason {
    () => {
        migration!("0105_add_turn_end_reason")
    };
}

macro_rules! shared_tail_index_hot_gui_status_queries {
    () => {
        migration!("0106_index_hot_gui_status_queries")
    };
}

macro_rules! shared_tail_check_result_cache_provenance {
    () => {
        migration!("0109_check_result_cache_provenance")
    };
}

macro_rules! shared_tail_check_result_cache_recency_index {
    () => {
        migration!("0121_check_result_cache_recency_index")
    };
}

macro_rules! shared_tail_session_account {
    () => {
        migration!("0122_session_account")
    };
}

macro_rules! shared_tail_job_repls {
    () => {
        migration!("0123_job_repls")
    };
}

macro_rules! shared_tail_repl_exchanges {
    () => {
        migration!("0124_repl_exchanges")
    };
}

macro_rules! shared_tail_rebind_terminals_to_residencies {
    () => {
        migration!("0125_rebind_terminals_to_residencies")
    };
}

macro_rules! shared_tail_agent_waits_concurrent_calls {
    () => {
        migration!("0126_agent_waits_concurrent_calls")
    };
}

macro_rules! shared_tail_image_refs {
    () => {
        migration!("0127_image_refs")
    };
}

macro_rules! shared_tail_mcp_continuation_prompts {
    () => {
        migration!("0129_mcp_continuation_prompts")
    };
}

macro_rules! shared_tail_retire_snapshot_child_wakes {
    () => {
        migration!("0130_retire_snapshot_child_wakes")
    };
}

macro_rules! shared_tail_unique_event_sequence {
    () => {
        migration!("0131_unique_event_sequence")
    };
}

macro_rules! shared_tail_check_result_cache_infra_suppression {
    () => {
        migration!("0132_check_result_cache_infra_suppression")
    };
}

macro_rules! shared_tail_check_result_observations {
    () => {
        migration!(
            "0134_check_result_observations",
            rebuild_fk_off: &[RebuildCheck::Conserved("check_result_cache")]
        )
    };
}

macro_rules! shared_tail_check_definition_provenance {
    () => {
        migration!("0135_check_definition_provenance")
    };
}

macro_rules! shared_tail_conflict_resolution_sessions {
    () => {
        migration!("0136_conflict_resolution_sessions")
    };
}

macro_rules! shared_tail_issue_kind {
    () => {
        migration!("0138_issue_kind")
    };
}
