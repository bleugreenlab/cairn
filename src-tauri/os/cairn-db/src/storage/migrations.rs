include!(concat!(env!("OUT_DIR"), "/migration_tail.rs"));

macro_rules! migration {
    ($stem:literal) => {
        Migration::new(
            version_from_stem($stem),
            name_from_stem($stem),
            include_str!(concat!("../../../../turso_migrations/", $stem, ".sql")),
        )
    };
    ($stem:literal, rebuild_fk_off: $verify:expr $(,)?) => {
        Migration::rebuild_fk_off(
            version_from_stem($stem),
            name_from_stem($stem),
            include_str!(concat!("../../../../turso_migrations/", $stem, ".sql")),
            $verify,
        )
    };
}

macro_rules! private_purge_poisoned_duration_profiles {
    () => {
        migration!("0242_purge_poisoned_duration_profiles")
    };
}

macro_rules! private_command_outcome_history {
    () => {
        migration!("0265_command_outcome_history")
    };
}

macro_rules! private_inference_records {
    () => {
        migration!("0268_inference_records")
    };
}

macro_rules! private_ingress_events {
    () => {
        migration!("0270_ingress_events")
    };
}

macro_rules! private_subscription_periods {
    () => {
        migration!("0273_subscription_periods")
    };
}

macro_rules! private_executor_preparation_refusals {
    () => {
        migration!("0246_executor_preparation_refusals")
    };
}

macro_rules! private_account_credential_events {
    () => {
        migration!("0249_account_credential_events")
    };
}

macro_rules! private_thread_compaction_unconfirmed_start_trigger {
    () => {
        migration!("0251_thread_compaction_unconfirmed_start_trigger")
    };
}

macro_rules! private_ref_store_maintenance {
    () => {
        migration!("0253_ref_store_maintenance")
    };
}

macro_rules! private_runner_events {
    () => {
        migration!("0274_runner_events")
    };
}

macro_rules! private_object_store_maintenance {
    () => {
        migration!(
            "0269_object_store_maintenance",
            rebuild_fk_off: &[RebuildCheck::Conserved("ref_store_samples")]
        )
    };
}

macro_rules! private_prepared_ordinary_launches {
    () => {
        migration!("0241_prepared_ordinary_launches")
    };
}

macro_rules! private_prepared_ordinary_launch_origin {
    () => {
        migration!("0278_prepared_ordinary_launch_origin")
    };
}

macro_rules! private_execution_queue_build_volume_absent {
    () => {
        migration!("0280_execution_queue_build_volume_absent")
    };
}

macro_rules! private_purpose_debts {
    () => {
        migration!("0282_purpose_debts")
    };
}

macro_rules! private_embedding_space {
    () => {
        migration!("0285_embedding_space")
    };
}

macro_rules! private_command_resource_memory_kills {
    () => {
        migration!("0287_command_resource_memory_kills")
    };
}

macro_rules! private_team_ordinary_admission_authority {
    () => {
        migration!("0240_team_ordinary_admission_authority")
    };
}

macro_rules! private_state_card_pin_attempts {
    () => {
        migration!("0231_state_card_pin_attempts")
    };
}

macro_rules! private_contended_identifier_obligations {
    () => {
        migration!("0228_contended_identifier_obligations")
    };
}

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

macro_rules! private_held_publications {
    () => {
        migration!("0259_held_publications")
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

macro_rules! private_execution_queue {
    () => {
        migration!("0235_execution_queue")
    };
}

macro_rules! private_response_invocation_account {
    () => {
        migration!("0236_response_invocation_account")
    };
}

macro_rules! private_execution_queue_project_provisioning {
    () => {
        migration!("0237_execution_queue_project_provisioning")
    };
}

macro_rules! private_channel_agent_messages {
    () => {
        migration!("0238_channel_agent_messages")
    };
}

macro_rules! private_fact_log {
    () => {
        migration!("0243_fact_log")
    };
}

macro_rules! private_drop_route_fact_samples {
    () => {
        migration!("0244_drop_route_fact_samples")
    };
}

macro_rules! private_channel_outbound_last_attempt {
    () => {
        migration!("0245_channel_outbound_last_attempt")
    };
}

macro_rules! private_fact_log_wakes {
    () => {
        migration!("0247_fact_log_wakes")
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

macro_rules! private_executor_enrollment_supersession {
    () => {
        migration!("0234_executor_enrollment_supersession")
    };
}

macro_rules! private_write_replay_ownership {
    () => {
        migration!("0222_write_replay_ownership")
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

macro_rules! private_thread_automations {
    () => {
        migration!("0217_thread_automations")
    };
}

macro_rules! private_repair_codex_watchdog_lifecycle_kind {
    () => {
        migration!("0215_repair_codex_watchdog_lifecycle_kind")
    };
}

macro_rules! private_github_relay_unmapped_mentions {
    () => {
        migration!("0213_github_relay_unmapped_mentions")
    };
}

macro_rules! private_wake_conditions {
    () => {
        migration!("0214_wake_conditions")
    };
}

macro_rules! private_channel_state_card {
    () => {
        migration!("0216_channel_state_card")
    };
}

macro_rules! private_channel_outbound_retry {
    () => {
        migration!("0211_channel_outbound_retry")
    };
}

macro_rules! shared_tail_check_result_cache_job_check_recency_index {
    () => {
        migration!("0209_check_result_cache_job_check_recency_index")
    };
}

macro_rules! private_codex_watchdog_ledger {
    () => {
        migration!("0188_codex_watchdog_ledger")
    };
}

macro_rules! private_prepared_runtime_calls {
    () => {
        migration!("0204_prepared_runtime_calls")
    };
}

macro_rules! private_wake_schedules {
    () => {
        migration!("0205_wake_schedules")
    };
}

macro_rules! private_thread_eras {
    () => {
        migration!("0207_thread_eras")
    };
}

macro_rules! private_channel_ask_action_park {
    () => {
        migration!("0208_channel_ask_action_park")
    };
}

macro_rules! private_codemap_cache {
    () => {
        migration!("0202_codemap_cache")
    };
}

macro_rules! private_runtime_admission {
    () => {
        migration!("0203_runtime_admission")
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

macro_rules! private_attention_push_retirement_backfill {
    () => {
        migration!("0197_attention_push_retirement_backfill")
    };
}

macro_rules! private_posts {
    () => {
        migration!("0194_posts")
    };
}

macro_rules! private_canonical_project_routes {
    () => {
        migration!("0193_canonical_project_routes")
    };
}

macro_rules! shared_tail_canonical_project_keys {
    () => {
        migration!("0191_canonical_project_keys")
    };
}

macro_rules! private_canonical_discord_surface_project_keys {
    () => {
        migration!("0192_canonical_discord_surface_project_keys")
    };
}

macro_rules! private_canonicalize_channel_permission_answers {
    () => {
        migration!("0190_canonicalize_channel_permission_answers")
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

macro_rules! private_thread_read_positions {
    () => {
        migration!("0200_thread_read_positions")
    };
}

macro_rules! shared_tail_thread_status_rollup_index {
    () => {
        migration!("0198_index_thread_status_rollup")
    };
}

macro_rules! private_github_relay_key_rotation_time {
    () => {
        migration!("0189_github_relay_key_rotation_time")
    };
}

macro_rules! private_repair_prompts_column_order_parity {
    () => {
        migration!(
            "0186_repair_prompts_column_order_parity",
            rebuild_fk_off: &[RebuildCheck::Conserved("prompts")]
        )
    };
}

macro_rules! private_ask_resolution_provenance {
    () => {
        migration!("0184_ask_resolution_provenance")
    };
}

macro_rules! private_repair_attention_pushes_index_parity {
    () => {
        migration!("0185_repair_attention_pushes_index_parity")
    };
}

macro_rules! shared_tail_issue_authorship {
    () => {
        migration!("0187_issue_authorship")
    };
}

macro_rules! private_channel_ask_resolution {
    () => {
        migration!("0182_channel_ask_resolution")
    };
}

macro_rules! private_channel_conversation_binding {
    () => {
        migration!("0181_channel_conversation_binding")
    };
}

macro_rules! private_discord_surface {
    () => {
        migration!("0180_discord_surface")
    };
}

macro_rules! private_channel_inbound_rejection_reason {
    () => {
        migration!("0176_channel_inbound_rejection_reason")
    };
}

macro_rules! private_github_relay_pending_key {
    () => {
        migration!("0179_github_relay_pending_key")
    };
}

macro_rules! private_github_relay_delivery_health {
    () => {
        migration!("0178_github_relay_delivery_health")
    };
}

use super::migration::{name_from_stem, version_from_stem, RebuildCheck};
use super::Migration;

macro_rules! shared_tail_tool_analytics_hourly {
    () => {
        migration!("0177_tool_analytics_hourly")
    };
}

macro_rules! private_canonicalize_uri_identity_columns {
    () => {
        migration!("0175_canonicalize_uri_identity_columns")
    };
}

macro_rules! shared_tail_lowercase_project_keys {
    () => {
        migration!("0173_lowercase_project_keys")
    };
}

macro_rules! private_lowercase_project_routes {
    () => {
        migration!("0174_lowercase_project_routes")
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

macro_rules! private_build_change_ride_alongs {
    () => {
        migration!("0170_build_change_ride_alongs")
    };
}

macro_rules! private_route_fact_samples {
    () => {
        migration!("0169_route_fact_samples")
    };
}

macro_rules! shared_tail_turns_created_at_index {
    () => {
        migration!("0163_turns_created_at_index")
    };
}

macro_rules! private_authority_grants {
    () => {
        migration!("0166_authority_grants")
    };
}

macro_rules! private_authority_attribution {
    () => {
        migration!("0183_authority_attribution")
    };
}

macro_rules! private_disclosure_remediation {
    () => {
        migration!("0172_disclosure_remediation")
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

macro_rules! private_route_firing_content {
    () => {
        migration!("0159_route_firing_content")
    };
}

macro_rules! private_channel_outbound_route_kind {
    () => {
        migration!("0153_channel_outbound_route_kind")
    };
}

macro_rules! shared_tail_rebase_replay_status {
    () => {
        migration!("0150_rebase_replay_status")
    };
}

macro_rules! private_command_contention_profiles {
    () => {
        migration!("0149_command_contention_profiles")
    };
}

macro_rules! private_channel_thread_suppression {
    () => {
        migration!("0148_channel_thread_suppression")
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

macro_rules! private_channel_thread_state {
    () => {
        migration!("0144_channel_thread_state")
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

macro_rules! private_write_replay_ledger {
    () => {
        migration!("0128_write_replay_ledger")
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

macro_rules! private_channel_persistence {
    () => {
        migration!("0137_channel_persistence")
    };
}

macro_rules! private_command_duration_profiles {
    () => {
        migration!("0143_command_duration_profiles")
    };
}

macro_rules! private_route_firings {
    () => {
        migration!("0152_route_firings")
    };
}

macro_rules! private_response_invocations {
    () => {
        migration!("0151_response_invocations")
    };
}

macro_rules! private_quarantine_saturation_memory_profiles {
    () => {
        migration!("0147_quarantine_saturation_memory_profiles")
    };
}

macro_rules! private_thread_compaction {
    () => {
        migration!("0139_thread_compaction")
    };
}

macro_rules! private_channel_outbound_expired {
    () => {
        migration!("0142_channel_outbound_expired")
    };
}

macro_rules! private_lineage {
    ($($head:expr),* $(,)?) => {
        with_private_tail![
            $($head,)*
            shared_tail!(),
            shared_tail_token_rollup_hourly!(),
            migration!("0085_project_routes_local_path"),
            migration!("0086_analytics_rollup_backfill_state"),
            migration!("0088_reopen_analytics_backfill"),
            shared_tail_check_result_cache!(),
            shared_tail_check_result_input_hash!(),
            migration!(
                "0091_drop_projects_server_id_and_servers",
                rebuild_fk_off: &[RebuildCheck::Conserved("projects")]
            ),
            shared_tail_tool_invocation_durations!(),
            shared_tail_check_result_job_id!(),
            migration!("0094_tool_invocation_result_backfill_state"),
            shared_tail_relink_merge_request_jobs!(),
            shared_tail_jobs_child_base!(),
            shared_tail_jobs_owns_ephemeral_worktree!(),
            shared_tail_call_output_contract!(),
            shared_tail_workflow_progress!(),
            shared_tail_check_result_failure_kind!(),
            shared_tail_executions_runner_device_id!(),
            shared_tail_clear_invalid_job_worktree_paths!(),
            migration!("0099_workflow_journal"),
            migration!("0100_workflow_restart_durability"),
            shared_tail_add_turn_end_reason!(),
            shared_tail_index_hot_gui_status_queries!(),
            migration!("0107_normalize_openai_token_usage_components"),
            migration!("0108_executor_enrollment"),
            shared_tail_check_result_cache_provenance!(),
            migration!("0110_executor_enrollment_expiry"),
            migration!("0111_command_resource_profiles"),
            shared_tail_pack_catalog!(),
            shared_tail_terminal_lifetime_lease!(),
            shared_tail_jj_reconcile_intents!(),
            shared_tail_agent_waits!(),
            shared_tail_jj_reconcile_quarantines!(),
            migration!("0117_workflow_executor_anchor"),
            shared_tail_virtual_reconcile_coordinates!(),
            migration!("0119_virtual_workflow_coordinates"),
            migration!("0120_integrity_sweep_state"),
            shared_tail_check_result_cache_recency_index!(),
            shared_tail_session_account!(),
            shared_tail_job_repls!(),
            shared_tail_repl_exchanges!(),
            shared_tail_rebind_terminals_to_residencies!(),
            shared_tail_agent_waits_concurrent_calls!(),
            shared_tail_image_refs!(),
            private_write_replay_ledger!(),
            shared_tail_mcp_continuation_prompts!(),
            shared_tail_retire_snapshot_child_wakes!(),
            shared_tail_unique_event_sequence!(),
            shared_tail_check_result_cache_infra_suppression!(),
            migration!("0133_executor_enrollment_names"),
            shared_tail_check_result_observations!(),
            shared_tail_check_definition_provenance!(),
            shared_tail_conflict_resolution_sessions!(),
            private_thread_compaction!(),
            private_command_duration_profiles!(),
            private_quarantine_saturation_memory_profiles!(),
            private_channel_persistence!(),
            private_channel_outbound_expired!(),
            private_channel_thread_state!(),
            private_channel_thread_suppression!(),
            shared_tail_issue_kind!(),
            shared_tail_pr_resolution_attribution!(),
            shared_tail_check_observation_public_handle!(),
            shared_tail_repair_check_observation_public_handle!(),
            shared_tail_verdict_reuse_facts!(),
            private_command_contention_profiles!(),
            shared_tail_rebase_replay_status!(),
            private_response_invocations!(),
            private_route_firings!(),
            private_channel_outbound_route_kind!(),
            private_route_firing_content!(),
            shared_tail_threads_entity!(),
            shared_tail_migrate_issue_threads!(),
            migration!("0158_executor_desktop_automation"),
            shared_tail_thread_title_retires!(),
            migration!("0140_thread_compaction_seed_bytes"),
            migration!("0141_thread_compaction_capacity_trigger"),
            migration!("0161_clear_skyline_cache_for_compact_bars"),
            migration!("0162_turn_embeddings"),
            shared_tail_turns_created_at_index!(),
            migration!("0164_turn_embedding_state"),
            shared_tail_check_result_cache_ran_at_millis!(),
            private_authority_grants!(),
            shared_tail_inherit_thread_id_for_child_jobs!(),
            shared_tail_turn_end_check_attempts!(),
            private_route_fact_samples!(),
            private_build_change_ride_alongs!(),
            shared_tail_check_result_cache_row_family!(),
            private_disclosure_remediation!(),
            shared_tail_lowercase_project_keys!(),
            private_lowercase_project_routes!(),
            private_canonicalize_uri_identity_columns!(),
            private_channel_inbound_rejection_reason!(),
            shared_tail_tool_analytics_hourly!(),
            private_github_relay_delivery_health!(),
            private_github_relay_pending_key!(),
            private_discord_surface!(),
            private_channel_conversation_binding!(),
            private_channel_ask_resolution!(),
            private_authority_attribution!(),
            private_ask_resolution_provenance!(),
            private_repair_attention_pushes_index_parity!(),
            private_repair_prompts_column_order_parity!(),
            shared_tail_issue_authorship!(),
            private_codex_watchdog_ledger!(),
            private_github_relay_key_rotation_time!(),
            private_canonicalize_channel_permission_answers!(),
            shared_tail_canonical_project_keys!(),
            private_canonical_discord_surface_project_keys!(),
            private_canonical_project_routes!(),
            private_posts!(),
            shared_tail_liveness_join_indexes!(),
            shared_tail_attention_push_retirement!(),
            private_attention_push_retirement_backfill!(),
            shared_tail_thread_status_rollup_index!(),
            shared_tail_project_thread_number!(),
            private_thread_read_positions!(),
            shared_tail_job_file_activity!(),
            shared_tail_job_presence!(),
            private_codemap_cache!(),
            private_runtime_admission!(),
            private_prepared_runtime_calls!(),
            private_wake_schedules!(),
            shared_tail_thread_unread_scan_index!(),
            private_thread_eras!(),
            private_channel_ask_action_park!(),
            shared_tail_check_result_cache_job_check_recency_index!(),
            private_channel_outbound_retry!(),
            migration!("0212_project_home_indexes"),
            private_github_relay_unmapped_mentions!(),
            private_wake_conditions!(),
            private_repair_codex_watchdog_lifecycle_kind!(),
            private_channel_state_card!(),
            private_thread_automations!(),
            migration!("0218_kind_scoped_device_enrollment"),
            shared_tail_human_base_merge_policy!(),
            shared_tail_merge_attempt_journal!(),
            shared_tail_thread_branches!(),
            private_write_replay_ownership!(),
            shared_tail_retire_needs_fresh_session!(),
            shared_tail_close_replaced_sessions!(),
            migration!("0225_home_prose_index"),
            migration!("0226_executor_repairs"),
            shared_tail_attachments!(),
            private_contended_identifier_obligations!(),
            shared_tail_event_vibe_revision!(),
            shared_tail_execution_canonical_lineage!(),
            private_state_card_pin_attempts!(),
            shared_tail_issue_resolution_generation!(),
            migration!("0233_attention_push_key_lookup"),
            private_executor_enrollment_supersession!(),
            private_execution_queue!(),
            private_response_invocation_account!(),
            private_execution_queue_project_provisioning!(),
            private_channel_agent_messages!(),
            shared_tail_condition_evaluation_outcome!(),
            private_prepared_ordinary_launches!(),
            private_team_ordinary_admission_authority!(),
            private_purge_poisoned_duration_profiles!(),
            private_fact_log!(),
            private_drop_route_fact_samples!(),
            private_channel_outbound_last_attempt!(),
            private_executor_preparation_refusals!(),
            private_fact_log_wakes!(),
            shared_tail_post_feed_watch_as_fact_clause!(),
            private_account_credential_events!(),
            shared_tail_permission_resume_error!(),
            private_thread_compaction_unconfirmed_start_trigger!(),
            shared_tail_terminal_exit_reason!(),
            private_ref_store_maintenance!(),
            shared_tail_prompt_withdrawal!(),
            shared_tail_provider_limit_holds!(),
            shared_tail_execution_after_gates!(),
            shared_tail_retire_issue_dependencies!(),
            shared_tail_reconcile_resolution_basis!(),
            private_held_publications!(),
            shared_tail_provider_limit_failover!(),
            shared_tail_tenets!(),
            shared_tail_tenet_ruling_imports!(),
            shared_tail_tenet_evidence!(),
            shared_tail_tenet_evidence_measured_by!(),
            private_command_outcome_history!(),
            shared_tail_pr_publish_attempts!(),
            shared_tail_sibling_job_lookup_indexes!(),
            private_inference_records!(),
            private_object_store_maintenance!(),
            private_ingress_events!(),
            shared_tail_tenet_statements!(),
            shared_tail_check_observation_platform_relabels!(),
            private_subscription_periods!(),
            private_runner_events!(),
            shared_tail_job_artifact_inputs!(),
            shared_tail_check_deferred_tests!(),
            private_prepared_ordinary_launch_origin!(),
            shared_tail_execution_gates_execution_index!(),
            shared_tail_drop_check_test_outcomes_view!(),
            private_execution_queue_build_volume_absent!(),
            shared_tail_job_goal_intent!(),
            private_purpose_debts!(),
            shared_tail_compile_facts!(),
            shared_tail_turn_end_check_attempt_plan!(),
            private_embedding_space!(),
            shared_tail_tenet_rationale!(),
            private_command_resource_memory_kills!(),
            shared_tail_run_activity_minutes!(),
        ]
    };
}

pub fn migration_lineage() -> Vec<(&'static str, &'static str)> {
    TURSO_MIGRATIONS
        .iter()
        .map(|migration| (migration.version, migration.name))
        .collect()
}

pub const TURSO_MIGRATIONS: &[Migration] = private_lineage![
    migration!("0001_initial_schema"),
    migration!("0002_search_outbox"),
    migration!("0003_seed_default_workspace"),
    migration!("0004_add_issue_dependencies"),
    migration!("0005_change_preview_events"),
    migration!("0006_uri_segments"),
    migration!("0007_add_uri_segment_to_prompts"),
    migration!("0008_add_job_id_to_prompts"),
    migration!("0009_cohere_embeddings"),
    migration!("0010_anon_device"),
    migration!("0011_session_current_pos"),
    migration!("0012_resource_surfacings"),
    migration!("0013_memory_redux"),
    migration!("0014_add_tool_use_id_to_prompts"),
    migration!("0015_add_artifact_confirmed"),
    migration!("0016_remove_ready_status"),
    migration!("0017_messages_delivered_at"),
    migration!("0018_pr_node_port_fires"),
    migration!("0019_merge_request_owner"),
    migration!("0020_add_uri_segment_to_action_runs"),
    migration!("0021_vibe_axes"),
    migration!("0022_add_segments_to_permission_requests"),
    migration!("0023_add_labels"),
    migration!("0024_add_parent_issue"),
    migration!(
        "0025_remove_managers",
        rebuild_fk_off: &[
            RebuildCheck::Conserved("issues"),
            RebuildCheck::Conserved("jobs"),
            RebuildCheck::Conserved("turns"),
            RebuildCheck::Conserved("messages"),
            RebuildCheck::Conserved("merge_requests"),
        ]
    ),
    migration!("0026_child_side_channel_notices"),
    migration!("0027_session_channel_cursor"),
    migration!("0028_issue_parent_job"),
    migration!("0029_queued_messages"),
    migration!("0030_checkpoint_runs"),
    migration!(
        "0031_drop_dead_chats_table",
        rebuild_fk_off: &[
            RebuildCheck::Conserved("runs"),
            RebuildCheck::Conserved("sessions"),
        ]
    ),
    migration!("0032_drop_workspaces_timezone_column"),
    migration!("0033_annotations"),
    migration!("0034_annotation_message_links"),
    migration!("0035_annotation_uri_seq"),
    migration!("0036_wake_subscriptions"),
    migration!("0037_unify_side_channel_notices"),
    migration!(
        "0038_drop_annotation_tables",
        rebuild_fk_off: &[]
    ),
    migration!("0039_memory_intake_ledger"),
    migration!("0040_add_is_workspace_to_projects"),
    migration!("0041_memory_triage_batches_and_drop_when_to_use"),
    migration!(
        "0042_memory_scope_node_id_and_status_lattice",
        rebuild_fk_off: &[RebuildCheck::Conserved("memories")]
    ),
    migration!("0043_memory_triage_decision"),
    migration!("0044_jobs_memory_review_state"),
    migration!(
        "0045_memory_canon_v2_consolidation",
        rebuild_fk_off: &[RebuildCheck::Reshaped("memories")]
    ),
    migration!(
        "0046_memory_review_sent_state",
        rebuild_fk_off: &[RebuildCheck::Conserved("jobs")]
    ),
    migration!("0047_add_message_urgency"),
    migration!("0048_add_event_thinking_tokens"),
    migration!("0049_event_vibes_session_id"),
    migration!("0050_session_skyline_cache_vibe_watermark"),
    migration!("0051_clear_skyline_cache_for_content_bar_decomposition"),
    migration!("0052_clear_skyline_cache_for_visual_height_sizing"),
    migration!("0053_job_pack_anchor"),
    migration!("0054_archival_storage"),
    migration!("0055_archival_backfill_state"),
    migration!("0056_archival_blobs"),
    migration!("0057_event_read_tokens"),
    migration!("0058_terminal_exit_wakes"),
    migration!("0059_jobs_needs_fresh_session"),
    migration!("0060_attention_items"),
    migration!("0061_attention_escalate_at"),
    migration!("0062_attention_fingerprint"),
    migration!("0063_comment_seq"),
    migration!("0064_clear_skyline_cache_for_system_event_filter"),
    migration!("0065_merge_request_is_local"),
    migration!("0066_config_disables"),
    migration!("0067_tool_invocations"),
    migration!("0068_job_browsers"),
    migration!("0069_add_event_cost_usd"),
    migration!("0070_attention_pushes"),
    migration!("0071_attention_push_fingerprint"),
    migration!("0072_merge_request_head_sha"),
    migration!("0073_attention_read_cursors"),
    migration!("0074_drop_attention_ledger"),
    migration!("0075_drop_messages_delivered_at"),
    migration!("0076_terminal_output_wakes"),
    migration!("0077_event_content_change_id"),
    migration!("0078_browser_last_active_at"),
    migration!("0079_index_runs_session_id_created_at"),
    migration!("0080_token_rollup"),
    migration!("0081_drop_runs_backend"),
    migration!("0082_team_routing"),
    migration!("0083_cas_cache"),
];

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use tempfile::tempdir;

    use super::*;
    use crate::storage::plan_audit::{explain, Instr, Listing, Object, SchemaView};
    use crate::storage::{DbError, DbResult, LocalDb, MigrationRunner, RowExt};

    fn migration_position(name: &str) -> usize {
        TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == name)
            .unwrap()
    }

    fn thread_addresses_migration() -> super::Migration {
        TURSO_MIGRATIONS[migration_position("thread_addresses_under_t")]
    }

    #[test]
    fn the_thread_address_migration_spells_out_the_closed_name_list() {
        let sql = thread_addresses_migration().sql();
        let (_, list) = sql.split_once("(name) VALUES").unwrap();
        let (list, _) = list.split_once(';').unwrap();
        let listed: BTreeSet<&str> = list.split('\'').skip(1).step_by(2).collect();
        assert_eq!(
            listed,
            cairn_uri::thread_name::NAMES_NEVER_FLAT_THREADS
                .iter()
                .copied()
                .collect()
        );
    }

    #[tokio::test]
    async fn the_thread_address_migration_marks_threads_and_nothing_else() {
        let db = crate::storage::migrated_test_db("thread-address-rule.db").await;
        let rewritten = [
            ("cairn://p/cairn/general", "cairn://p/cairn/t/general"),
            (
                "cairn://p/CAIRN/general/latency/chat?offset=1",
                "cairn://p/cairn/t/general/latency/chat?offset=1",
            ),
            ("cairn://p/cairn/root", "cairn://p/cairn/t/root"),
            (
                "message:9f:cairn://p/cairn/channels",
                "message:9f:cairn://p/cairn/t/channels",
            ),
            (
                "cairn://p/cairn/channels:event:12",
                "cairn://p/cairn/t/channels:event:12",
            ),
        ];
        let kept = [
            "cairn://p/cairn",
            "cairn://p/cairn/42/1/builder/task/x",
            "cairn://p/cairn/issues",
            "cairn://p/cairn/camps/base",
            "cairn://p/cairn/check-requests/7",
            "cairn://p/cairn/t/issues",
            "cairn://p/cairn/t/general/pages/board",
            "cairn://p/cairn/Not_A_Name",
            "cairn://p/cairn?next=a/b",
            "cairn://posts/3",
        ];
        // WHY: a twin already under `t` keeps its row, and the flat one stays readable.
        let twin = ["cairn://p/cairn/twin", "cairn://p/cairn/t/twin"];
        for uri in rewritten
            .iter()
            .map(|(old, _)| *old)
            .chain(kept)
            .chain(twin)
        {
            db.execute(
                "INSERT INTO resource_embeddings(uri, embedding, model, dims, created_at, updated_at)
                 VALUES (?1, x'00', 'm', 1, 1, 1)",
                (uri,),
            )
            .await
            .unwrap();
            assert!(
                rewritten
                    .iter()
                    .all(|(old, new)| *old != uri
                        || cairn_uri::canonicalize_uri_identity(old) == *new),
                "the migration and the grammar disagree on {uri}"
            );
        }
        db.execute_batch(thread_addresses_migration().sql())
            .await
            .unwrap();
        let stored: BTreeSet<String> = db
            .query_all("SELECT uri FROM resource_embeddings", (), |row| row.text(0))
            .await
            .unwrap()
            .into_iter()
            .collect();
        let expected: BTreeSet<String> = rewritten
            .iter()
            .map(|(_, new)| *new)
            .chain(kept)
            .chain(twin)
            .map(str::to_string)
            .collect();
        assert_eq!(stored, expected);
    }

    #[tokio::test]
    async fn clears_only_proven_stale_job_selections() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("job-selections.db"))
            .await
            .unwrap();
        db.execute_batch(
            r#"
            CREATE TABLE executions (id TEXT PRIMARY KEY, snapshot TEXT);
            CREATE TABLE jobs (
                id TEXT PRIMARY KEY, model TEXT, selection TEXT, execution_id TEXT,
                agent_config_id TEXT, thread_id TEXT, parent_job_id TEXT
            );
            INSERT INTO executions VALUES
                ('host', '{"agents":{"agent.v1":{"selection":{"model":"same","backend":"custom"}},"other":{"selection":{"model":"same","backend":"claude"}}}}'),
                ('unpinned', '{"agents":{"agent.v1":{}}}'),
                ('old_pin', '{"agents":{"agent.v1":{"selection":{"model":"old","backend":"claude"}}}}'),
                ('bad_snapshot', '{bad');
            "#,
        )
        .await
        .unwrap();

        let cases = [
            (
                "model_edit",
                Some("old"),
                "host",
                "agent.v1",
                true,
                false,
                true,
            ),
            (
                "recipe_model_edit",
                Some("old"),
                "host",
                "agent.v1",
                false,
                false,
                true,
            ),
            (
                "provider_edit",
                Some("same"),
                "host",
                "agent.v1",
                true,
                false,
                true,
            ),
            (
                "matching",
                Some("same"),
                "host",
                "other",
                true,
                false,
                false,
            ),
            (
                "different_agent",
                Some("same"),
                "host",
                "absent",
                true,
                false,
                false,
            ),
            (
                "recipe_provider",
                Some("same"),
                "host",
                "agent.v1",
                false,
                false,
                false,
            ),
            (
                "child_provider",
                Some("same"),
                "host",
                "agent.v1",
                true,
                true,
                false,
            ),
            (
                "unpinned",
                Some("same"),
                "unpinned",
                "agent.v1",
                true,
                false,
                false,
            ),
            (
                "old_pin",
                Some("same"),
                "old_pin",
                "agent.v1",
                true,
                false,
                false,
            ),
            ("no_job_model", None, "host", "agent.v1", true, false, false),
            (
                "bad_snapshot",
                Some("same"),
                "bad_snapshot",
                "agent.v1",
                true,
                false,
                false,
            ),
        ];
        let selection = r#"{"chosen":{"model":"same","backend":"claude"},"extras":{"reasoningEffort":"medium"}}"#;
        for (id, model, execution, agent, thread, child, _) in cases {
            db.execute(
                "INSERT INTO jobs VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                (
                    id,
                    model,
                    selection,
                    execution,
                    agent,
                    thread.then_some("thread"),
                    child.then_some("parent"),
                ),
            )
            .await
            .unwrap();
        }

        let migration = &TURSO_MIGRATIONS[migration_position("clear_stale_job_selections")];
        db.execute_batch(migration.sql()).await.unwrap();
        for (id, model, _, _, _, _, cleared) in cases {
            let actual = db
                .query_one(
                    "SELECT model, selection FROM jobs WHERE id = ?1",
                    (id,),
                    |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(
                actual,
                (
                    model.map(str::to_owned),
                    (!cleared).then(|| selection.to_owned())
                ),
                "{id}"
            );
        }
    }

    #[tokio::test]
    async fn preview_failure_log_backfills_legacy_output() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("preview-log.db"))
            .await
            .unwrap();
        db.execute_batch("CREATE TABLE previews (id TEXT PRIMARY KEY, failure TEXT)")
            .await
            .unwrap();
        let cases = [
            (
                "envelope",
                "Build failed\n[{\"header\":\"cargo build\",\"body\":\"one\\ntwo\"}]".to_owned(),
            ),
            (
                "plain",
                format!("Vite exited\r\n{}last line", "a".repeat(20_000)),
            ),
            ("invalid", "Build failed\n[{\"header\":".to_owned()),
            ("summary", "Already short".to_owned()),
        ];
        for (id, failure) in cases {
            db.execute("INSERT INTO previews VALUES (?1, ?2)", (id, failure))
                .await
                .unwrap();
        }
        let migration = &TURSO_MIGRATIONS[migration_position("preview_failure_log")];
        db.execute_batch(migration.sql()).await.unwrap();
        let rows = db
            .query_all(
                "SELECT failure, failure_log FROM previews ORDER BY id",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        let section = |index: usize| -> serde_json::Value {
            serde_json::from_str(rows[index].1.as_deref().unwrap()).unwrap()
        };
        assert_eq!(rows[0].0, "Build failed");
        assert_eq!(
            section(0),
            serde_json::json!([{"header": "cargo build", "body": "one\ntwo"}])
        );
        assert_eq!(
            section(1),
            serde_json::json!([{"header": "output", "body": "[{\"header\":"}])
        );
        assert_eq!(rows[2].0, "Vite exited");
        assert_eq!(
            section(2),
            serde_json::json!([{"header": "output", "body": format!("{}last line", "a".repeat(16_375))}])
        );
        assert_eq!(rows[3], ("Already short".to_owned(), None));
    }

    async fn seed_restart_rollout(db: &LocalDb, cases: &[(&str, &str, Option<i64>, i64)]) {
        db.execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1)",
            (),
        )
        .await
        .unwrap();
        for &(id, reason, ended, updated) in cases {
            db.execute(
                "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                   VALUES (?1, 'p', 'pending', 1, 1)",
                (id,),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO sessions(id, job_id, created_at, updated_at)
                   VALUES (?1, ?2, 1, 1)",
                (format!("s-{id}"), id),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                   VALUES (?1, 'p', ?2, ?3, 'exited', 1, 1)",
                (format!("r-{id}"), id, format!("s-{id}")),
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, end_reason,
                                   created_at, ended_at, updated_at)
                   VALUES (?1, ?1, ?2, ?3, 1, 'interrupted', ?4, 1, ?5, ?6)",
                (
                    id,
                    format!("s-{id}"),
                    format!("r-{id}"),
                    reason,
                    ended,
                    updated,
                ),
            )
            .await
            .unwrap();
        }
    }

    async fn rollout_events(db: &LocalDb) -> Vec<crate::models::Event> {
        use crate::storage::events::columns::{event_from_row, EVENT_COLUMNS};

        db.query_all(
            format!("SELECT {EVENT_COLUMNS} FROM events ORDER BY id"),
            (),
            event_from_row,
        )
        .await
        .unwrap()
    }

    const ROLLOUT_CORRECTED: &str = "system:restart_resume_rollout_corrected";
    const RESUME_GIVEN_UP: &str = "system:restart_resume_given_up";

    #[tokio::test]
    async fn restart_resume_rollout_corrects_cuts_when_upgrading_directly() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("direct.db"))
            .await
            .unwrap();
        let rollout = migration_position("restart_resume_obligation");
        MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        let now = query_i64(&db, "SELECT unixepoch()").await.unwrap();
        seed_restart_rollout(
            &db,
            &[
                ("fresh", "host_restart", Some(now - 5), now - 5),
                ("old", "orphaned_pending", Some(now - 90 * 86400), now),
            ],
        )
        .await;

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        let events = rollout_events(&db).await;
        assert_eq!(events.len(), 2, "no synthetic attempt or other ledger row");
        assert_eq!(events[0].event_type, ROLLOUT_CORRECTED);
        assert_eq!(events[0].turn_id.as_deref(), Some("fresh"));
        assert_eq!(events[1].event_type, RESUME_GIVEN_UP);
        assert_eq!(events[1].turn_id.as_deref(), Some("old"));
        let old: serde_json::Value = serde_json::from_str(&events[1].data).unwrap();
        assert_eq!(old["raw"]["permanent"], true);
        use crate::storage::cut_resume_ledger::{ordered_transitions, Transition};
        assert!(ordered_transitions(&db, "fresh").await.unwrap().is_empty());
        assert!(matches!(
            &ordered_transitions(&db, "old").await.unwrap()[..],
            [(
                _,
                Transition::GiveUp {
                    permanent: true,
                    reported_attempts: Some(0),
                    ..
                }
            )]
        ));
    }

    #[tokio::test]
    async fn restart_resume_rollout_repairs_an_already_applied_migration() {
        use crate::storage::events::{compress, reconstruct_events_reporting, Reconstruction};
        use serde_json::{json, Value};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("already-applied.db"))
            .await
            .unwrap();
        let rollout = migration_position("restart_resume_obligation");
        let correction = migration_position("correct_restart_resume_rollout");
        MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        let applied_at = 1_700_000_000;
        seed_restart_rollout(
            &db,
            &[
                ("boundary", "orphaned_pending", None, applied_at - 3600),
                (
                    "successor",
                    "host_restart",
                    Some(applied_at - 5),
                    applied_at,
                ),
                (
                    "too-old",
                    "host_restart",
                    Some(applied_at - 3601),
                    applied_at,
                ),
                ("crash", "crash", Some(applied_at), applied_at),
            ],
        )
        .await;
        MigrationRunner::new(TURSO_MIGRATIONS[rollout..=rollout].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute(
            "UPDATE cairn_schema_migrations SET applied_at = ?1
               WHERE name = 'restart_resume_obligation'",
            (applied_at,),
        )
        .await
        .unwrap();
        let boundary_id = "restart-resume-legacy-boundary";
        let original = db
            .query_opt_text("SELECT data FROM events WHERE id = ?1", (boundary_id,))
            .await
            .unwrap()
            .unwrap();
        let blob = compress(original.as_bytes()).unwrap();
        let stub = json!({"eventType": RESUME_GIVEN_UP, "archived": "zstd"});
        db.execute(
            "UPDATE events SET data = ?1, data_blob = ?2, storage_mode = 'zstd',
                               codec = 'zstd_v1', created_at = ?3, timestamp = ?3
               WHERE id = ?4",
            (stub.to_string(), blob.clone(), applied_at - 1, boundary_id),
        )
        .await
        .unwrap();
        db.execute_script(
            r#"UPDATE jobs SET status = 'complete', parent_job_id = 'too-old',
                               recipe_node_id = 'delegated-boundary-agent' WHERE id = 'boundary';
               INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, predecessor_id,
                                 created_at, ended_at, updated_at)
                 VALUES ('manual', 'successor', 's-successor', 'r-successor', 2, 'complete',
                         'successor', 1700000001, 1700000001, 1700000001);
               UPDATE jobs SET current_turn_id = 'manual' WHERE id = 'successor';
               INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                  event_type, data, created_at)
                 VALUES ('runtime', 'r-successor', 's-successor', 'successor', 2, 1700000001,
                         'system:restart_resume_given_up',
                         '{"eventType":"system:restart_resume_given_up","raw":{"reason":"runtime","permanent":true}}',
                         1700000001);"#,
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[rollout + 1..correction].to_vec())
            .run(&db)
            .await
            .unwrap();
        let before = rollout_events(&db).await;
        assert_eq!(before.len(), 5, "three original markers, 0683, and runtime");
        let plan = explain_plan(&db, TURSO_MIGRATIONS[correction].sql()).await;
        assert!(
            plan.iter().any(|line| line.starts_with("SEARCH events ")),
            "the repair must seek events by ID, not scan the event table: {plan:?}"
        );
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        runner.run(&db).await.unwrap();
        let after = rollout_events(&db).await;
        assert_eq!(after.len(), before.len());
        for (old, new) in before.iter().zip(&after) {
            assert_eq!(
                (
                    &new.id,
                    &new.run_id,
                    &new.session_id,
                    &new.turn_id,
                    new.sequence,
                    new.timestamp,
                    new.created_at
                ),
                (
                    &old.id,
                    &old.run_id,
                    &old.session_id,
                    &old.turn_id,
                    old.sequence,
                    old.timestamp,
                    old.created_at
                ),
            );
            assert_eq!(
                (
                    &new.storage_mode,
                    &new.codec,
                    &new.data_blob,
                    &new.content_commit,
                    &new.content_render_sha,
                    &new.content_change_id
                ),
                (
                    &old.storage_mode,
                    &old.codec,
                    &old.data_blob,
                    &old.content_commit,
                    &old.content_render_sha,
                    &old.content_change_id
                ),
            );
            match new.id.as_str() {
                "restart-resume-legacy-boundary" | "restart-resume-legacy-successor" => {
                    assert_eq!(new.event_type, ROLLOUT_CORRECTED);
                    let mut expected: Value = serde_json::from_str(&old.data).unwrap();
                    expected["eventType"] = json!(ROLLOUT_CORRECTED);
                    assert_eq!(serde_json::from_str::<Value>(&new.data).unwrap(), expected);
                }
                _ => {
                    assert_eq!(new.event_type, RESUME_GIVEN_UP);
                    assert_eq!(new.data, old.data);
                }
            }
        }
        let archived = after
            .into_iter()
            .find(|event| event.id == boundary_id)
            .unwrap();
        assert_eq!(archived.data_blob.as_deref(), Some(blob.as_slice()));
        let mut expected: Value = serde_json::from_str(&original).unwrap();
        assert_eq!(
            expected["raw"]["reason"],
            "cut before the restart-resume ledger existed"
        );
        expected["eventType"] = json!(ROLLOUT_CORRECTED);
        let restored = reconstruct_events_reporting(&db, vec![archived]).await;
        assert_eq!(restored[0].1, Reconstruction::Restored);
        assert_eq!(
            serde_json::from_str::<Value>(&restored[0].0.data).unwrap(),
            expected
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT current_turn_id FROM jobs WHERE id = 'successor'"
            )
            .await
            .unwrap(),
            "manual"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM jobs WHERE id = 'boundary'")
                .await
                .unwrap(),
            "complete"
        );

        assert!(runner.run(&db).await.unwrap().is_empty());
        assert_eq!(
            query_i64(&db,
                "SELECT COUNT(*) FROM cut_resume_ledger
                  WHERE source_event_id IN ('restart-resume-legacy-too-old', 'cut-resume-legacy-crash')
                    AND kind = 'give_up' AND permanent = 1 AND reported_attempts = 0",
            ).await.unwrap(), 2,
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn cut_resume_ledger_upgrade_decodes_archives_and_preserves_audit() {
        use crate::storage::cut_resume_ledger::{
            ordered_transitions, Transition, ATTEMPT_EVENT, GIVE_UP_EVENT,
            INVALIDATED_RECEIPT_EVENT, OUTAGE_HELD, RECEIPT_EVENT,
        };
        use crate::storage::events::{compress, reconstruct_events_reporting, CODEC_ZSTD_V1};
        use serde_json::json;
        use turso::params;

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-upgrade.db"))
            .await
            .unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        seed_restart_rollout(
            &db,
            &[
                ("full", "host_restart", Some(3), 3),
                ("compressed", "host_restart", Some(3), 3),
                ("broken", "crash", Some(3), 3),
                ("rollout", "orphaned_pending", Some(3), 3),
            ],
        )
        .await;
        let put = |turn: &'static str,
                   seq: i64,
                   kind: &'static str,
                   body: String,
                   blob: Option<Vec<u8>>| {
            let db = &db;
            async move {
                let (mode, data, codec) = if blob.is_some() {
                    (
                        "zstd",
                        json!({"eventType": kind, "archived": "zstd"}).to_string(),
                        Some(CODEC_ZSTD_V1),
                    )
                } else {
                    ("full", body, None)
                };
                db.execute(
                    "INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp,
                                         created_at, event_type, data, storage_mode, codec, data_blob)
                     VALUES (?1 || '-' || ?2, 'r-' || ?1, 's-' || ?1, ?1, ?2,
                             70 + ?2, 50, ?3, ?4, ?5, ?6, ?7)",
                    params![turn, seq, kind, data, mode, codec, blob],
                ).await.unwrap();
            }
        };
        for (seq, kind, raw) in [
            (5, RECEIPT_EVENT, json!({})),
            (
                4,
                GIVE_UP_EVENT,
                json!({"reason":"closed", "attempts":1, "permanent":true, "firstAttemptAt":50}),
            ),
            (
                3,
                ATTEMPT_EVENT,
                json!({"outcome": OUTAGE_HELD, "reason":"network off"}),
            ),
            (
                2,
                ATTEMPT_EVENT,
                json!({"attempt":1, "outcome":"held", "reason":"no seat"}),
            ),
            (1, ATTEMPT_EVENT, serde_json::Value::Null),
        ] {
            let body =
                json!({"eventType": kind, "raw": raw, "isError": false, "sessionId": "s-fixture"})
                    .to_string();
            let blob = compress(body.as_bytes()).unwrap();
            put("full", seq, kind, body.clone(), None).await;
            put("compressed", seq, kind, body, Some(blob)).await;
        }
        let bad_json = compress(b"not JSON").unwrap();
        put("broken", 1, ATTEMPT_EVENT, String::new(), Some(bad_json)).await;
        put(
            "broken",
            2,
            ATTEMPT_EVENT,
            String::new(),
            Some(vec![0, 1, 2]),
        )
        .await;
        put(
            "broken",
            3,
            ATTEMPT_EVENT,
            json!({"eventType":ATTEMPT_EVENT,"archived":"zstd"}).to_string(),
            None,
        )
        .await;
        put("rollout", 1, GIVE_UP_EVENT, json!({
            "eventType":GIVE_UP_EVENT, "raw":{"permanent":true,"attempts":0,"reason":"legacy closure"}
        }).to_string(), None).await;
        let invalid_blob = compress(
            json!({"eventType":RECEIPT_EVENT,"raw":{}})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        put(
            "rollout",
            2,
            RECEIPT_EVENT,
            String::new(),
            Some(invalid_blob.clone()),
        )
        .await;
        put(
            "rollout",
            3,
            RECEIPT_EVENT,
            json!({"eventType":RECEIPT_EVENT,"raw":{}}).to_string(),
            None,
        )
        .await;
        let corrected = "system:restart_resume_rollout_corrected";
        put(
            "rollout",
            4,
            corrected,
            json!({"eventType":corrected,"raw":{"permanent":true}}).to_string(),
            None,
        )
        .await;

        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        db.execute_batch(
            "CREATE TRIGGER reject_receipt_relabel BEFORE UPDATE OF event_type ON events
              WHEN OLD.id = 'rollout-2'
              BEGIN SELECT RAISE(ABORT, 'reject test relabel'); END;",
        )
        .await
        .unwrap();
        assert!(runner
            .run(&db)
            .await
            .unwrap_err()
            .to_string()
            .contains("reject test relabel"));
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'cut_resume_ledger'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM cairn_schema_migrations WHERE name = 'cut_resume_ledger'"
            )
            .await
            .unwrap(),
            0
        );
        db.execute_batch("DROP TRIGGER reject_receipt_relabel;")
            .await
            .unwrap();

        runner.run(&db).await.unwrap();
        let plan = db
            .query_all(
                format!(
                    "EXPLAIN QUERY PLAN {}",
                    crate::storage::cut_resume_ledger::HOT_BACKFILL_SQL
                ),
                (ATTEMPT_EVENT,),
                |row| row.text(3),
            )
            .await
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH e") && line.contains("idx_events_type_run")),
            "{plan:?}"
        );
        let full = ordered_transitions(&db, "full").await.unwrap();
        assert_eq!(full, ordered_transitions(&db, "compressed").await.unwrap());
        assert!(matches!(&full[..], [
            (50, Transition::Attempt { ordinal: None, outcome: None, .. }),
            (50, Transition::Attempt { ordinal: Some(1), .. }),
            (50, Transition::Attempt { ordinal: None, outcome: Some(outcome), .. }),
            (50, Transition::GiveUp { permanent: true, reported_attempts: Some(1), first_attempt_at: Some(50), .. }),
            (50, Transition::Receipt),
        ] if outcome == OUTAGE_HELD));
        let broken = ordered_transitions(&db, "broken").await.unwrap();
        assert_eq!(broken.len(), 3);
        assert!(broken
            .iter()
            .all(|(_, row)| matches!(row, Transition::Unreadable(_))));
        assert!(matches!(
            &ordered_transitions(&db, "rollout").await.unwrap()[..],
            [(
                50,
                Transition::GiveUp {
                    permanent: true,
                    reported_attempts: Some(0),
                    ..
                }
            )]
        ));
        let events: Vec<_> = rollout_events(&db)
            .await
            .into_iter()
            .filter(|event| event.id == "rollout-2" || event.id == "rollout-3")
            .collect();
        assert_eq!(events.len(), 2);
        assert!(events
            .iter()
            .all(|event| event.event_type == INVALIDATED_RECEIPT_EVENT));
        assert_eq!(
            events[0].data_blob.as_deref(),
            Some(invalid_blob.as_slice())
        );
        for (event, _) in reconstruct_events_reporting(&db, events).await {
            let envelope: serde_json::Value = serde_json::from_str(&event.data).unwrap();
            assert_eq!(envelope["eventType"], INVALIDATED_RECEIPT_EVENT);
            assert_eq!(envelope["raw"], json!({}));
        }
        db.execute("DELETE FROM events WHERE id = 'full-1'", ())
            .await
            .unwrap();
        assert_eq!(ordered_transitions(&db, "full").await.unwrap(), full);
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cut_resume_pack_upgrade_hydrates_only_the_eligible_episode() {
        use crate::storage::cut_resume_ledger::{
            hydrate_packed_history, ordered_transitions, Transition,
        };
        use crate::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-pack-upgrade.db"))
            .await
            .unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        seed_fixture_execution(&db, "ledger-pack").await;
        db.execute_script(
            "UPDATE turns SET state = 'interrupted', end_reason = 'crash' WHERE id IN ('turn-1', 'turn-2');
             UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'job-1';
             INSERT INTO jobs(id, execution_id, project_id, status, recipe_node_id, created_at, updated_at)
                VALUES ('job-terminal', 'exec-1', 'p', 'complete', 'terminal', 1, 1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                VALUES ('sess-terminal', 'job-terminal', 'active', 1, 1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                VALUES ('run-terminal', 'p', 'job-terminal', 'sess-terminal', 'exited', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, end_reason, created_at, updated_at)
                VALUES ('turn-terminal', 'sess-terminal', 'run-terminal', 'job-terminal', 1, 'interrupted', 'crash', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-terminal' WHERE id = 'job-terminal';
             INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, created_at, event_type, data)
             SELECT 'ledger-' || id, run_id, session_id, id, 101, 25, 25, 'system:restart_resume_attempt',
                    json_object('eventType', 'system:restart_resume_attempt',
                                'raw', json_object('attempt', 1, 'outcome', 'held', 'reason', 'no seat'))
               FROM turns WHERE id IN ('turn-1', 'turn-2', 'turn-terminal');"
        ).await.unwrap();
        publish_for_test(&db, "exec-1").await;
        db.mark_history_evicted();
        db.execute_script(
            "UPDATE history_tier SET evicted_at = 30;
             DELETE FROM events WHERE run_id IN ('run-1', 'run-2', 'run-terminal');
             UPDATE jobs SET status = 'idle' WHERE id = 'job-1';",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        assert!(
            ordered_transitions(&db, "turn-2").await.is_err(),
            "an evicted eligible cut is not empty"
        );
        assert!(
            ordered_transitions(&db, "turn-1").await.unwrap().is_empty(),
            "a cut outside the head episode is not rebuilt"
        );
        assert!(
            ordered_transitions(&db, "turn-terminal")
                .await
                .unwrap()
                .is_empty(),
            "a terminal job's cut cannot re-enter recovery"
        );
        let hash = query_text(&db, "SELECT content_hash FROM history_tier")
            .await
            .unwrap();
        db.execute("UPDATE history_tier SET content_hash = 'missing-pack'", ())
            .await
            .unwrap();
        hydrate_packed_history(&db).await.unwrap();
        assert!(matches!(
            ordered_transitions(&db, "turn-2").await,
            Err(DbError::CutResumePackPending(turn)) if turn == "turn-2"
        ));
        db.execute("UPDATE history_tier SET content_hash = ?1", (hash,))
            .await
            .unwrap();
        hydrate_packed_history(&db).await.unwrap();
        assert!(
            matches!(&ordered_transitions(&db, "turn-2").await.unwrap()[..],
            [(25, Transition::Attempt { ordinal: Some(1), reason: Some(reason), .. })] if reason == "no seat")
        );
        assert!(ordered_transitions(&db, "turn-1").await.unwrap().is_empty());
        hydrate_packed_history(&db).await.unwrap();
        assert_eq!(ordered_transitions(&db, "turn-2").await.unwrap().len(), 1);
    }

    #[tokio::test]
    #[ignore = "requires CAIRN_MEASURE_DB pointing to a disposable preview seed clone"]
    async fn rehearse_cut_resume_ledger_upgrade() {
        let path = std::env::var_os("CAIRN_MEASURE_DB").expect("preview seed clone path");
        let db = LocalDb::open(path).await.unwrap();
        let migration = migration_position("cut_resume_ledger");
        MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
            .run(&db)
            .await
            .unwrap();
        let applied = db.query_all(
            "SELECT event_type, storage_mode, COUNT(*) FROM events
              WHERE event_type IN ('system:restart_resume_attempt', 'system:restart_resume_given_up',
                                   'system:restart_resume_told')
              GROUP BY event_type, storage_mode",
            (), |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        ).await.unwrap();
        let started = std::time::Instant::now();
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        let upgraded = runner.run(&db).await.unwrap();
        let elapsed = started.elapsed();
        assert!(upgraded
            .iter()
            .any(|name| name.ends_with("_cut_resume_ledger")));
        let unreadable = query_i64(
            &db,
            "SELECT COUNT(*) FROM cut_resume_ledger WHERE kind = 'unreadable'",
        )
        .await
        .unwrap();
        let pending = query_i64(&db, "SELECT COUNT(*) FROM cut_resume_pack_backfill")
            .await
            .unwrap();
        let migrated = db
            .query_all(
                "SELECT e.event_type, e.storage_mode, COUNT(*) FROM events e
               JOIN cut_resume_ledger l ON l.source_event_id = e.id
              GROUP BY e.event_type, e.storage_mode",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        let corrected = query_i64(&db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'").await.unwrap();
        let invalidated = query_i64(&db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_receipt_invalidated'").await.unwrap();
        eprintln!("events read by kind and shape: {applied:?}; migrated by audit type and shape: {migrated:?}; unreadable={unreadable}; invalidated_receipts={invalidated}; corrected_rollout={corrected}; pending pack mappings={pending}; cut ledger migration elapsed={elapsed:?}; applied={upgraded:?}");
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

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
        let directory =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../turso_migrations");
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

    async fn migrated_db() -> DbResult<LocalDb> {
        let temp = tempdir()?;
        let path = temp.keep().join("cairn-real-turso-schema.db");
        let db = LocalDb::open_migrated_for_test(path).await?;
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('projects') WHERE name='human_base_merge_policy'"
            )
            .await?,
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='merge_attempt_events'"
            )
            .await?,
            1
        );
        Ok(db)
    }

    #[tokio::test]
    async fn shared_thread_records_preserve_thread_local_behavior() {
        use cairn_uri::{CairnResource, ThreadHome};

        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-records.db"))
            .await
            .unwrap();
        let (before, tail) = TURSO_MIGRATIONS.split_at(
            TURSO_MIGRATIONS
                .iter()
                .position(|migration| migration.name() == "thread_records")
                .unwrap(),
        );
        MigrationRunner::new(before.to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','alpha','/tmp/alpha',1,1),
                      ('q','default','Q','beta','/tmp/beta',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES ('parent','p','parent',1,1), ('other','q','probe',1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES ('child','p','probe','parent',1,1);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![tail[0]]).run(&db).await.unwrap();

        for (thread_id, project, home) in [
            ("parent", "alpha", ThreadHome::top("parent")),
            ("child", "alpha", ThreadHome::nested("parent", "probe")),
            ("other", "beta", ThreadHome::top("probe")),
        ] {
            let expected = CairnResource::ThreadDb {
                project: project.into(),
                home,
            }
            .to_uri();
            let actual = db
                .query_opt_text(
                    "SELECT db_root FROM thread_db_roots WHERE thread_id = ?1 AND project = ?2",
                    crate::turso::params![thread_id, project],
                )
                .await
                .unwrap();
            // WHY: this migration predates the `t` segment; a later one redefines the view.
            assert_eq!(actual, Some(expected.replace("/t/", "/")));
        }

        let tables = [
            "thread_intent",
            "thread_journal",
            "thread_headlines",
            "thread_grant_writes",
            "thread_objects",
        ];
        for table in tables {
            let sql = format!("SELECT count(*) FROM {table}");
            assert_eq!(
                db.query_opt_i64(&sql, ()).await.unwrap(),
                Some(0),
                "{table}"
            );
        }

        db.execute_script(
            "INSERT INTO thread_intent(thread_id, id) VALUES ('child',1), ('other',1);
             INSERT INTO thread_journal(thread_id,id,kind,note)
               VALUES ('child',1,'watch','child watch'), ('other',1,'watch','other watch');
             UPDATE thread_intent SET current_intent='changed' WHERE thread_id='child' AND id=1;
             UPDATE thread_journal SET resolution='done' WHERE thread_id='child' AND id=1;
             INSERT INTO thread_headlines(thread_id,id,ts,line,ref,until)
               VALUES ('child',1,'2026-01-01T00:00:00Z','retired','https://example.org','2026-01-01T00:00:00Z');
             WITH RECURSIVE ids(n) AS (SELECT 2 UNION ALL SELECT n+1 FROM ids WHERE n<11)
               INSERT INTO thread_headlines(thread_id,id,line,ref,until)
                 SELECT 'child',n,'live','https://example.org','9999-01-01T00:00:00Z' FROM ids;
             INSERT INTO thread_headlines(thread_id,id,line,ref)
               VALUES ('other',1,'other','https://example.org');
             INSERT INTO thread_grant_writes(thread_id,id,grant_id,issue,node,table_name,action,changed)
               VALUES ('child',1,'g','i','node','journal','update',1),
                      ('other',1,'g','i','node','journal','update',1);
             INSERT INTO thread_objects(thread_id,kind,name)
               VALUES ('child','table','Notes'), ('other','table','notes');",
        )
        .await
        .unwrap();

        for sql in [
            "SELECT count(*) FROM thread_intent WHERE thread_id='child' AND updated_at IS NOT NULL",
            "SELECT count(*) FROM thread_intent WHERE thread_id='other' AND updated_at IS NULL",
            "SELECT count(*) FROM thread_journal WHERE thread_id='child' AND resolved_at IS NOT NULL",
            "SELECT count(*) FROM thread_journal WHERE thread_id='other' AND resolved_at IS NULL",
            "SELECT count(*) FROM thread_objects WHERE thread_id='child' AND name='NOTES'",
        ] {
            assert_eq!(query_i64(&db, sql).await.unwrap(), 1, "{sql}");
        }

        for (sql, message) in [
            ("DELETE FROM thread_intent WHERE thread_id='child'",
             "intent is one row: patch cairn:~/db/intent/1 instead"),
            ("INSERT INTO thread_headlines(thread_id,id,line,ref)
                VALUES ('child',12,'one too many','https://example.org')",
             "10 headlines are live: retire one with patch cairn:~/db/headlines/<id> {retire:true}"),
            ("UPDATE thread_headlines SET ref='cairn:~/db' WHERE thread_id='other'",
             "a headline ref is one canonical link"),
            ("UPDATE thread_headlines SET until='tomorrow' WHERE thread_id='other'",
             "a headline until is UTC to the second"),
            ("INSERT INTO thread_objects(thread_id,kind,name) VALUES ('child','view','notes')",
             "UNIQUE constraint failed"),
        ] {
            let error = db.execute_script(sql).await.unwrap_err();
            assert!(error.to_string().contains(message), "{sql}: {error}");
        }

        let allocate_index = "INSERT INTO thread_objects(thread_id,kind,name,of_table)
            SELECT thread_id,'index','note_order',n FROM thread_objects
            WHERE thread_id='child' AND kind='table'";
        db.execute_script(allocate_index).await.unwrap();
        let index_number = query_i64(&db, "SELECT n FROM thread_objects WHERE kind='index'")
            .await
            .unwrap();
        db.execute_script("DELETE FROM thread_objects WHERE kind='index'")
            .await
            .unwrap();
        db.execute_script(allocate_index).await.unwrap();
        let replacement = query_i64(
            &db,
            "SELECT attached.n FROM thread_objects attached
             JOIN thread_objects owner ON owner.n=attached.of_table
             WHERE owner.name='Notes' AND owner.thread_id='child' AND attached.kind='index'",
        )
        .await
        .unwrap();
        assert!(replacement > index_number);

        let error = db
            .execute_script("DELETE FROM threads WHERE id='child'")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("FOREIGN KEY"), "{error}");
        db.execute_script(
            "DELETE FROM thread_objects WHERE thread_id='child';
             DELETE FROM threads WHERE id='child';",
        )
        .await
        .unwrap();
        for table in tables {
            for (owner, expected) in [("child", 0), ("other", 1)] {
                let sql = format!("SELECT count(*) FROM {table} WHERE thread_id=?1");
                assert_eq!(
                    db.query_opt_i64(&sql, crate::turso::params![owner])
                        .await
                        .unwrap(),
                    Some(expected),
                    "{table}: {owner}",
                );
            }
        }
    }

    #[tokio::test]
    async fn pending_withdrawal_migration_deduplicates_deterministically() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("pending-migration.db"))
            .await
            .unwrap();
        db.execute_script(
            "CREATE TABLE executions(id TEXT PRIMARY KEY, issue_id TEXT, lifecycle TEXT, status TEXT, seq INTEGER);
             CREATE TABLE projects(id TEXT PRIMARY KEY, key TEXT);
             CREATE TABLE threads(id TEXT PRIMARY KEY, project_id TEXT, name TEXT, created_at INTEGER);
             CREATE TABLE recipe_resolutions(execution_id TEXT UNIQUE, project_id TEXT, created_by_kind TEXT, created_by TEXT, created_at INTEGER);
             CREATE TABLE execution_supersessions(id TEXT PRIMARY KEY, issue_id TEXT, superseded_execution_id TEXT, successor_execution_id TEXT, reason TEXT, actor_kind TEXT, actor_ref TEXT, created_at INTEGER);
             CREATE TABLE execution_gates(id TEXT PRIMARY KEY, execution_id TEXT);
             INSERT INTO projects VALUES('p', 'p');
             INSERT INTO threads VALUES('t', 'p', 'owner', 1), ('recreated', 'p', 'missing', 10);
             INSERT INTO executions VALUES
                ('canonical', 'i', 'canonical', 'running', 1),
                ('parallel', 'i', 'parallel', 'held', 99),
                ('a', 'i', 'pending', 'held', 2),
                ('b', 'i', 'pending', 'held', 3),
                ('c', 'i', 'pending', 'held', 3),
                ('d', 'j', 'pending', 'held', NULL),
                ('e', 'j', 'pending', 'held', 0),
                ('solo', 'k', 'pending', 'held', 1),
                ('project-a', NULL, 'pending', 'held', 1),
                ('project-b', NULL, 'pending', 'held', 2);
             INSERT INTO execution_gates VALUES('ga', 'a'), ('gb', 'b'), ('gc', 'c');
             INSERT INTO recipe_resolutions VALUES
                ('a', 'p', 'thread', 'cairn://p/p/owner', 2),
                ('b', 'p', 'agent', 'cairn://p/p/1/1/builder', 2),
                ('c', 'p', 'cli', NULL, 2),
                ('d', 'p', 'thread', 'cairn://p/p/missing', 2);"
        ).await.unwrap();
        db.execute_script(include_str!(
            "../../../../turso_migrations/0493_execution_pending_withdrawal.sql"
        ))
        .await
        .unwrap();
        let states = db
            .query_all(
                "SELECT id || ':' || lifecycle FROM executions ORDER BY rowid",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            states,
            [
                "canonical:canonical",
                "parallel:parallel",
                "a:superseded",
                "b:superseded",
                "c:pending",
                "d:superseded",
                "e:pending",
                "solo:pending",
                "project-a:pending",
                "project-b:pending"
            ]
        );
        let audits = db.query_all(
            "SELECT superseded_execution_id || ':' || successor_execution_id || ':' || reason || ':' || actor_kind || ':' || actor_ref FROM execution_supersessions ORDER BY superseded_execution_id",
            (), |row| row.text(0)).await.unwrap();
        assert_eq!(
            audits,
            [
                "a:c:successor_created:system:migration:execution_pending_withdrawal",
                "b:c:successor_created:system:migration:execution_pending_withdrawal",
                "d:e:successor_created:system:migration:execution_pending_withdrawal"
            ]
        );
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM execution_gates", (), |row| row.i64(0))
                .await
                .unwrap(),
            3
        );
        assert_eq!(db.query_one("SELECT filing_principal_kind || ':' || filing_principal_id FROM executions WHERE id='a'", (), |row| row.text(0)).await.unwrap(), "thread:t");
        assert_eq!(db.query_one("SELECT COUNT(*) FROM executions WHERE id IN ('b','c','d') AND filing_principal_kind IS NULL AND filing_principal_id IS NULL", (), |row| row.i64(0)).await.unwrap(), 3);
        assert!(db.execute_script("INSERT INTO executions(id,issue_id,lifecycle,status,seq) VALUES('duplicate','i','pending','held',4);").await.is_err());
    }

    #[tokio::test]
    async fn inline_check_request_payloads_move_to_their_slots_before_the_columns_drop() {
        const NAME: &str = "drop_inline_check_request_payloads";
        let temp = tempdir().unwrap();
        let path = temp.path().join("inline-payloads.db");
        let position = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == NAME)
            .unwrap();
        let db = LocalDb::open(&path).await.unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..position].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            r#"INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','/unused',1,1);
             INSERT INTO check_requests(rowid,id,project_id,suite,consumer,requester_ref,priority,state,
                    accepted_at_ms,state_since_ms,updated_ms,context_json,outcome_json) VALUES
                (3,'manual','p','s','requested','r','review_check','recorded',1,1,1,
                    '{"capture":"c","terminal":"kept"}','{"state":"complete"}'),
                (7,'settled','p','s','write','r','write_check','recorded',1,1,1,
                    '{"write_lane":{"phase":"fixer","transport":[["K","V"]]},"returned":{"results":[1]},"recorded":true,"delivery_refused":"a \"q\"","terminal":null}',NULL),
                (11,'open','p','s','write','r','write_check','running',1,1,1,
                    '{"write_lane":{"phase":"verifier","transport":[["K","V"]]},"recorded":false}',NULL),
                (13,'text','p','s','requested','r','review_check','failed',1,1,1,'not json',NULL),
                (17,'moved','p','s','requested','r','review_check','recorded',1,1,1,'{"stale":1}','{"stale":1}');
             INSERT INTO check_request_payloads(request_id,slot,payload_json) VALUES
                ('moved','context','{"current":1}'),('moved','outcome','{"current":1}');"#,
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
            .run(&db)
            .await
            .unwrap();
        drop(db);
        let db = LocalDb::open(&path).await.unwrap();

        assert_eq!(
            db.query_all(
                "SELECT r.rowid || ' ' || r.id || ' ' || p.slot || ' ' || p.payload_json
                   FROM check_requests r JOIN check_request_payloads p ON p.request_id = r.id
                  ORDER BY r.rowid, p.slot",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            [
                r#"3 manual context {"capture":"c","terminal":"kept"}"#,
                r#"3 manual outcome {"state":"complete"}"#,
                r#"7 settled context {"write_lane":{"phase":"fixer"}}"#,
                r#"7 settled delivery_refused "a \"q\"""#,
                "7 settled recorded true",
                r#"7 settled returned {"results":[1]}"#,
                r#"11 open context {"write_lane":{"phase":"verifier","transport":[["K","V"]]}}"#,
                "11 open recorded false",
                "13 text context not json",
                r#"17 moved context {"current":1}"#,
                r#"17 moved outcome {"current":1}"#,
            ]
        );
        assert_eq!(
            db.query_all(
                "SELECT name FROM pragma_table_info('check_requests')
                  WHERE name IN ('context_json','outcome_json')
                 UNION ALL
                 SELECT name FROM sqlite_schema GROUP BY type, name HAVING count(*) > 1",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            Vec::<String>::new()
        );
    }

    #[tokio::test]
    async fn misfired_legacy_write_requests_are_deleted_and_their_consumers_cancelled() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("legacy-write-misfire.db"))
            .await
            .unwrap();
        db.execute_script(
            r#"CREATE TABLE check_requests(id TEXT PRIMARY KEY, consumer TEXT, requester_ref TEXT, context_json TEXT);
             CREATE TABLE check_lane_adoption_waiters(request_id TEXT, attempt_id TEXT, consumer TEXT, consumer_ref TEXT, state TEXT, evidence TEXT, updated_ms INTEGER);
             INSERT INTO check_requests VALUES
                ('misfired', 'write', 'retired-handle', '{"write_lane":{"phase":"legacy_fixer"}}'),
                ('verifier', 'write', 'live-job', '{"write_lane":{"phase":"verifier"}}'),
                ('requested', 'requested', 'live-job', NULL);
             INSERT INTO check_lane_adoption_waiters VALUES
                ('r', 'a', 'write', 'misfired', 'running', NULL, 5),
                ('r', 'a', 'write', 'retired-handle', 'cancelled', 'branch_retired', 4),
                ('s', 'b', 'write', 'verifier', 'running', NULL, 5);"#,
        )
        .await
        .unwrap();
        for script in [
            include_str!(
                "../../../../turso_migrations/0534_retire_misfired_legacy_write_waiters.sql"
            ),
            include_str!(
                "../../../../turso_migrations/0535_retire_misfired_legacy_write_requests.sql"
            ),
        ] {
            db.execute_script(script).await.unwrap();
        }
        assert_eq!(
            db.query_all("SELECT id FROM check_requests ORDER BY id", (), |row| row
                .text(0))
                .await
                .unwrap(),
            ["requested", "verifier"]
        );
        assert_eq!(
            db.query_all(
                "SELECT consumer_ref || ':' || state || ':' || COALESCE(evidence, '')
                   FROM check_lane_adoption_waiters ORDER BY consumer_ref",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            [
                "misfired:cancelled:legacy import misfire: original write consumer retired-handle was already settled; re-filed request retired",
                "retired-handle:cancelled:branch_retired",
                "verifier:running:",
            ]
        );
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

    #[tokio::test]
    async fn merge_queue_retirement_preserves_incidents_and_retires_requests() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-merge-queue.db"))
            .await
            .unwrap();
        let name = "retire_merge_queue";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|m| m.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|m| m.name() == name)
            .copied()
            .expect("retirement migration");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/p', 1, 1);
             INSERT INTO check_requests (id, project_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms, merge_queue_batch_id, merge_queue_lane)
             VALUES ('queue', 'p', 'suite', 'merge_queue', 'queue', 'normal', 'queued', 1, 1, 1, 'batch', 'lane'),
                    ('ordinary', 'p', 'suite', 'requested', 'user', 'normal', 'queued', 1, 1, 1, NULL, NULL);
             INSERT INTO check_requests (id, project_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms, request_id, attempt_id, executor)
             VALUES ('live-queue', 'p', 'suite', 'merge_queue', 'queue', 'normal', 'running', 1, 1, 1, 'request', 'attempt', 'executor'),
                    ('live-ordinary', 'p', 'suite', 'requested', 'user', 'normal', 'running', 1, 1, 1, 'other-request', 'other-attempt', 'other-executor');
             INSERT INTO merge_queue_entries (id, project_id, issue_id, branch, head_sha, authorization_ref, priority, risk_tier, checked_in_at_ms, first_checked_in_at_ms, state, state_since_ms, updated_ms)
             VALUES ('entry', 'p', 'issue', 'branch', 'head', 'authorization', 'normal', 'low', 1, 1, 'queued', 1, 1);
             INSERT INTO merge_queue_batches (id, project_id, pool, purpose, base_sha, state, created_at_ms, state_since_ms, updated_ms)
             VALUES ('batch', 'p', 'h', 'ordinary', 'base', 'queued', 1, 1, 1);
             INSERT INTO merge_queue_batch_members (batch_id, entry_id, project_id, position)
             VALUES ('batch', 'entry', 'p', 0);
             INSERT INTO merge_queue_batch_lanes (batch_id, lane_key, project_id, check_request_id, created_at_ms)
             VALUES ('batch', 'lane', 'p', 'queue', 1);
             INSERT INTO main_incidents (project_id, fingerprint, generation, identity, signature, class, issue_id, created_at)
             VALUES ('p', 'fingerprint', 1, 'identity', 'signature', 'class', 'incident', 1);
             INSERT INTO main_incident_fixes (id, project_id, incident_issue_id, fix_issue_id, stamped_by_json, stamped_at)
             VALUES ('fix', 'p', 'incident', 'fix-issue', '{}', 1);"
        ).await.unwrap();
        MigrationRunner::new(vec![target]).run(&db).await.unwrap();
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'merge_queue_%'").await.unwrap(), 0);
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM pragma_table_info('check_requests') WHERE name IN ('merge_queue_batch_id','merge_queue_lane','merge_queue_recovery','merge_queue_isolation')").await.unwrap(), 0);
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='queue' AND state NOT IN ('accepted','queued','granted','running')").await.unwrap(), 1);
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM check_requests WHERE id='ordinary' AND state='queued'"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='live-queue' AND state='running' AND cancel_requested_by IS NOT NULL AND request_id='request' AND attempt_id='attempt' AND executor='executor'").await.unwrap(), 1);
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='live-ordinary' AND state='running' AND cancel_requested_by IS NULL AND request_id='other-request' AND attempt_id='other-attempt' AND executor='other-executor'").await.unwrap(), 1);
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM main_incidents WHERE project_id='p' AND fingerprint='fingerprint' AND generation=1 AND issue_id='incident'").await.unwrap(), 1);
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM main_incident_fixes WHERE id='fix' AND incident_issue_id='incident' AND fix_issue_id='fix-issue'").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn snapshot_child_wakes_are_retired_without_touching_deliberate_rows() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-child-wakes.turso.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0130")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        const DEFAULT_KINDS: &str = r#"["message","permission","question","resolved","review"]"#;
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, created_at, updated_at)
             VALUES ('stale', 'project', 'complete', 1, 1), ('live', 'project', 'running', 2, 2);
             INSERT INTO wake_subscriptions
               (id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
             VALUES
               ('seeded', 'stale', 'issue', 'cairn://p/PRJ/2', '{DEFAULT_KINDS}', 'active', 'system', 1, 1, 0),
               ('muted-seed', 'stale', 'issue', 'cairn://p/PRJ/3', '{DEFAULT_KINDS}', 'muted', 'system', 1, 1, 0),
               ('refused-seed', 'stale', 'issue', 'cairn://p/PRJ/5', '{DEFAULT_KINDS}', 'unsubscribed', 'system', 1, 1, 0),
               ('agent-muted', 'live', 'issue', 'cairn://p/PRJ/6', NULL, 'muted', 'agent', 1, 1, 0),
               ('agent-watch', 'live', 'issue', 'cairn://p/PRJ/4', NULL, 'active', 'agent', 1, 1, 0),
               ('job-default', 'live', 'user', NULL, NULL, 'active', 'system', 1, 1, 0),
               ('terminal', 'live', 'process', 'cairn://p/PRJ/4/1/builder/terminal/dev', '[\"terminal_exit\"]', 'active', 'system', 1, 1, 1);"
        ))
        .await
        .unwrap();

        let retirement = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0130")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(retirement).run(&db).await.unwrap(),
            vec!["0130_retire_snapshot_child_wakes".to_string()]
        );

        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions WHERE id IN ('seeded', 'muted-seed')"
            )
            .await
            .unwrap(),
            0,
            "every snapshot default that would keep the job watching is gone, \
             muted included"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM wake_subscriptions
                 WHERE id IN ('refused-seed', 'agent-muted', 'agent-watch', 'job-default', 'terminal')"
            )
            .await
            .unwrap(),
            5,
            "suppressing refusals, deliberate rows, and non-derivable sources survive"
        );
    }

    #[tokio::test]
    async fn invalid_job_worktree_paths_are_cleared() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("invalid-worktree-paths.turso.db"))
                .await
                .unwrap();
        let before_0104 = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0104")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before_0104).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (id, project_id, status, worktree_path, branch, created_at, updated_at)
             VALUES ('root', 'project', 'complete', '/', 'agent/root', 1, 1),
                    ('empty', 'project', 'complete', '  ', 'agent/empty', 1, 1),
                    ('valid', 'project', 'complete', '/managed/worktree', 'agent/valid', 1, 1);",
        )
        .await
        .unwrap();

        let cleanup = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0104")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(cleanup).run(&db).await.unwrap(),
            vec!["0104_clear_invalid_job_worktree_paths".to_string()]
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE id IN ('root', 'empty') AND worktree_path IS NULL AND branch IS NULL"
            )
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            db.query_text("SELECT worktree_path FROM jobs WHERE id = 'valid'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("/managed/worktree")
        );
    }

    #[tokio::test]
    async fn virtual_coordinates_preserve_job_and_reconcile_state() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("virtual-coordinates.turso.db"))
            .await
            .unwrap();
        let before_0118 = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0118")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before_0118).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project', 'default', 'Project', 'PRJ', '/repo', 1, 1);
             INSERT INTO jobs (
                 id, project_id, status, worktree_path, owns_ephemeral_worktree,
                 branch, base_branch, base_commit, created_at, updated_at
             ) VALUES (
                 'job', 'project', 'running', '/legacy/job', 1,
                 'agent/job', 'main', 'base-sha', 1, 1
             );
             INSERT INTO jj_reconcile_intents (
                 id, project_id, store_path, target_branch, destination_commit,
                 created_at, updated_at
             ) VALUES ('intent', 'project', '/store', 'main', 'destination-sha', 1, 1);
             INSERT INTO jj_reconcile_items (
                 intent_id, bookmark, workspace_path, observed_tip, workspace_lineage,
                 status, updated_at
             ) VALUES ('intent', 'agent/job', '/legacy/job', 'observed-sha', 'lineage', 'pending', 1);",
        )
        .await
        .unwrap();

        let migration = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.version == "0118")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(
            MigrationRunner::new(migration).run(&db).await.unwrap(),
            vec!["0118_virtual_reconcile_coordinates".to_string()]
        );
        assert_eq!(
            db.query_text(
                "SELECT branch || '|' || base_branch || '|' || base_commit FROM jobs WHERE id = 'job'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("agent/job|main|base-sha")
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('jobs') WHERE name IN ('worktree_path', 'owns_ephemeral_worktree')",
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            db.query_text(
                "SELECT bookmark || '|' || observed_tip || '|' || status FROM jj_reconcile_items WHERE intent_id = 'intent'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("agent/job|observed-sha|pending")
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('jj_reconcile_items') WHERE name IN ('workspace_path', 'workspace_lineage')",
            )
            .await
            .unwrap(),
            0
        );
    }

    async fn explain_plan(db: &LocalDb, sql: &str) -> Vec<String> {
        db.query_all(format!("EXPLAIN QUERY PLAN {sql}"), (), |row| row.text(3))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn event_vibe_revision_is_assigned_from_the_index_edge() {
        const NEWEST_REVISION: &str =
            "SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1";

        let db = migrated_db().await.unwrap();
        let plan = explain_plan(&db, NEWEST_REVISION).await;

        assert!(
            plan.iter()
                .any(|step| step.contains("idx_event_vibes_revision")),
            "the revision edge must be reached through its index, got {plan:?}"
        );
        assert!(
            !plan.iter().any(|step| crate::storage::plan_has_sort(step)),
            "the index order must satisfy ORDER BY without a sort, got {plan:?}"
        );
    }

    async fn query_i64(db: &LocalDb, sql: &'static str) -> DbResult<i64> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing integer row".to_string()))?;
                row.i64(0)
            })
        })
        .await
    }

    async fn query_text(db: &LocalDb, sql: &'static str) -> DbResult<String> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query(sql, ()).await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing text row".to_string()))?;
                row.text(0)
            })
        })
        .await
    }

    #[tokio::test]
    async fn uri_segment_backfill_handles_natural_suffix_collisions() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-uri-collision.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..5].to_vec())
            .run(&db)
            .await
            .unwrap();

        db.execute_script(
            "
            INSERT OR IGNORE INTO workspaces(id, name, created_at, updated_at)
             VALUES ('default', 'Default', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PROJ', '/tmp/project', 1, 1);
            INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Issue', 1, 1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-1', 'recipe-1', 'issue-1', 'project-1', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('parent-1', 'exec-1', 'parent', 'issue-1', 'project-1', 'Parent', 'running', 1, 1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, status, created_at, updated_at)
             VALUES ('unsafe-parent', 'exec-1', 'unsafe', 'issue-1', 'project-1', 'Build / Test?#', 'running', 2, 2);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-1', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 0, 3, 3);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-2', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore', 'running', 1, 4, 4);
            INSERT INTO jobs(id, execution_id, parent_job_id, issue_id, project_id, node_name, status, task_index, created_at, updated_at)
             VALUES ('task-3', 'exec-1', 'parent-1', 'issue-1', 'project-1', 'Explore 2', 'running', 2, 5, 5);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-1', 'project-1', 'running', 6, 6);
            INSERT INTO chats(id, project_id, status, created_at, updated_at)
             VALUES ('chat-2', 'project-1', 'running', 7, 7);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![TURSO_MIGRATIONS[5]])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'parent-1'")
                .await
                .unwrap(),
            "parent"
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT uri_segment FROM jobs WHERE id = 'unsafe-parent'"
            )
            .await
            .unwrap(),
            "build-test"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE uri_segment GLOB '*[^a-z0-9-]*'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(DISTINCT uri_segment) FROM jobs WHERE parent_job_id = 'parent-1'"
            )
            .await
            .unwrap(),
            3
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-1'")
                .await
                .unwrap(),
            "explore"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-2'")
                .await
                .unwrap(),
            "explore-task-2"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM jobs WHERE id = 'task-3'")
                .await
                .unwrap(),
            "explore-2"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'parent-1' AND uri_segment IS NOT NULL"
            )
            .await
            .unwrap(),
            3
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-1'")
                .await
                .unwrap(),
            "chat"
        );
        assert_eq!(
            query_text(&db, "SELECT uri_segment FROM chats WHERE id = 'chat-2'")
                .await
                .unwrap(),
            "chat-chat-2"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(DISTINCT uri_segment) FROM chats WHERE project_id = 'project-1'"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn migration_0042_backfills_memory_spine_columns() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-memory-0042.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

        let pre = MigrationRunner::new(TURSO_MIGRATIONS[..41].to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(pre.len(), 41);

        db.execute_script(
            "
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
             VALUES ('workspace', 'default', 'Workspace', 'WKS', '/tmp/workspace', 1, 1, 1);
            INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-1', 'default', 'Project', 'PRJ', '/tmp/project', 1, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('workspace-memory', NULL, 'workspace content', 'tentative', 'handled', NULL, 1, 1, 0, 1);
            INSERT INTO memories(id, project_id, content, confidence, status, provenance_uri, created_at, updated_at, surfaced_count, active)
             VALUES ('project-memory', 'project-1', 'project content', 'tentative', 'pending', NULL, 2, 2, 0, 1);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-1', 'project-1', 1, 'Memory triage', 'active', 1, 1);
            INSERT INTO memory_triage_issue_memories(issue_id, memory_id)
             VALUES ('issue-1', 'project-memory');
            ",
        )
        .await
        .unwrap();

        let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[41]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied,
            vec!["0042_memory_scope_node_id_and_status_lattice".to_string()]
        );

        assert_eq!(
            query_text(
                &db,
                "SELECT status FROM memories WHERE id = 'workspace-memory'"
            )
            .await
            .unwrap(),
            "claimed"
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT project_id || ':' || scope || ':' || scope_value FROM memories WHERE id = 'workspace-memory'"
            )
            .await
            .unwrap(),
            "workspace:workspace:workspace"
        );
        let applied_0043 = MigrationRunner::new(vec![TURSO_MIGRATIONS[42]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0043,
            vec!["0043_memory_triage_decision".to_string()]
        );

        assert_eq!(
            query_text(
                &db,
                "SELECT scope || ':' || scope_value FROM memories WHERE id = 'project-memory'"
            )
            .await
            .unwrap(),
            "project:project-1"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memories WHERE status = 'handled'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memories WHERE job_id IS NULL AND node_seq IS NULL AND promoted_commit_sha IS NULL AND reason IS NULL"
            )
            .await
            .unwrap(),
            2
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('scope', 'scope_value', 'job_id', 'node_seq', 'promoted_commit_sha', 'reason')"
            )
            .await
            .unwrap(),
            6
        );
        assert_eq!(
            query_text(
                &db,
                "SELECT dflt_value FROM pragma_table_info('memories') WHERE name = 'status'"
            )
            .await
            .unwrap(),
            "'draft'"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_memories_job_node_seq'"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM memory_triage_issue_memories WHERE issue_id = 'issue-1' AND memory_id = 'project-memory'"
            )
            .await
            .unwrap(),
            1
        );

        let applied_0044 = MigrationRunner::new(vec![TURSO_MIGRATIONS[43]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0044,
            vec!["0044_jobs_memory_review_state".to_string()]
        );
        let applied_0045 = MigrationRunner::new(vec![TURSO_MIGRATIONS[44]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            applied_0045,
            vec!["0045_memory_canon_v2_consolidation".to_string()]
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memories")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memory_triage_issue_memories")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('confidence', 'active', 'surfaced_count', 'last_surfaced_at')"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name = 'name'"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('memories') WHERE name IN ('job_id', 'node_seq') AND \"notnull\" = 1"
            )
            .await
            .unwrap(),
            2
        );
    }

    #[tokio::test]
    async fn migration_0025_removes_managers_with_referencing_data() {
        let temp = tempdir().unwrap();
        let path = temp.keep().join("cairn-remove-managers.db");
        let db = LocalDb::open_unsynced_for_test(path).await.unwrap();

        let pre = MigrationRunner::new(TURSO_MIGRATIONS[..24].to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(pre.len(), 24);

        db.execute_script(
            "
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO managers(id,project_id,name,branch,created_at,updated_at) VALUES('m','p','M','b',1,1);
            INSERT INTO issues(id,project_id,number,title,description,manager_id,created_at,updated_at) VALUES('i','p',1,'Issue title','Index me','m',1,1);
            INSERT INTO jobs(id,project_id,node_name,status,manager_id,created_at,updated_at) VALUES('j','p','N','running','m',1,1);
            INSERT INTO turns(id,session_id,sequence,manager_id,created_at,updated_at) VALUES('t','sess',1,'m',1,1);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,recipient_manager_id,created_at) VALUES('msg','direct','i','system','hello','m',1);
            INSERT INTO merge_requests(id,job_id,project_id,issue_id,manager_id,title,source_branch,target_branch,opened_at,updated_at) VALUES('mr','j','p','i','m','PR','src','dst',1,1);
            ",
        )
        .await
        .unwrap();

        let applied = MigrationRunner::new(vec![TURSO_MIGRATIONS[24]])
            .run(&db)
            .await
            .unwrap();
        assert_eq!(applied, vec!["0025_remove_managers".to_string()]);

        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name LIKE '%manager%'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '%_new' OR name LIKE '%_old'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM issues WHERE id = 'i'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id = 'j'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM turns WHERE id = 't'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM messages WHERE id = 'msg'")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM merge_requests WHERE id = 'mr'")
                .await
                .unwrap(),
            1
        );

        let (manager_fks, jobs_to_projects) = db
            .read(|conn| {
                Box::pin(async move {
                    let mut tables = Vec::new();
                    let mut rows = conn
                        .query("SELECT name FROM sqlite_master WHERE type = 'table'", ())
                        .await?;
                    while let Some(row) = rows.next().await? {
                        tables.push(row.text(0)?);
                    }
                    drop(rows);

                    let mut manager_fks = 0i64;
                    let mut jobs_to_projects = 0i64;
                    for table in &tables {
                        let q = format!("PRAGMA foreign_key_list('{table}')");
                        let mut rows = conn.query(&q, ()).await?;
                        while let Some(row) = rows.next().await? {
                            let target = row.text(2)?;
                            if target.starts_with("manager") {
                                manager_fks += 1;
                            }
                            if table == "jobs" && target == "projects" {
                                jobs_to_projects += 1;
                            }
                        }
                    }
                    Ok((manager_fks, jobs_to_projects))
                })
            })
            .await
            .unwrap();
        assert_eq!(
            manager_fks, 0,
            "no FK should still point at a manager table"
        );
        assert!(
            jobs_to_projects >= 1,
            "jobs must retain its non-manager FK to projects"
        );

        let before = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO issues(id,project_id,number,title,description,created_at,updated_at) VALUES('i2','p',2,'Another','Index me too',2,2)",
            (),
        )
        .await
        .unwrap();
        let after = query_i64(&db, "SELECT COUNT(*) FROM search_outbox")
            .await
            .unwrap();
        assert_eq!(after, before + 1, "issues search trigger must still fire");
    }

    #[tokio::test]
    async fn migrates_issue_backed_threads_to_first_class_ownership() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-cutover.turso.db"))
            .await
            .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0157")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('thread','p',3404,'General','active','thread',2,3);
            INSERT INTO issues(id,project_id,number,title,status,kind,created_at,updated_at)
              VALUES('fake','p',3443,'Settings','closed','issue',2,3);
            INSERT INTO issues(id,project_id,number,title,parent_issue_id,kind,created_at,updated_at)
              VALUES('child','p',4000,'Child','thread','issue',2,3);
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
              VALUES('exec','build','thread','p','running',4,1);
            INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at)
              VALUES('job','exec','thread','p','builder','running',4,4);
            INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
              VALUES('run','thread','p','job','running',4,4);
            INSERT INTO messages(id,channel_type,channel_id,sender_name,content,created_at)
              VALUES('message','issue','CAIRN/3404','user','hello',5);
            INSERT INTO comments(id,issue_id,content,source,created_at)
              VALUES('comment','thread','note','user',5);
            INSERT INTO labels(id,workspace_id,name,color,created_at,updated_at)
              VALUES('label','default','thread','#000000',5,5);
            INSERT INTO issue_labels(issue_id,label_id,created_at) VALUES('thread','label',5);
            INSERT INTO issue_workspaces(issue_id,execution_id,surface,layout_json,schema_version,updated_at,revision)
              VALUES('thread','exec','desktop','{}',1,5,1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_migrate_issue_threads!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT name FROM threads WHERE id='thread'")
                .await
                .unwrap(),
            "general"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM threads WHERE id='fake'")
                .await
                .unwrap(),
            "closed"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='job'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT channel_id FROM messages WHERE id='message'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM jobs WHERE id='job' AND issue_id IS NULL AND execution_id IS NULL").await.unwrap(), 1);
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM runs WHERE id='run' AND issue_id IS NULL"
            )
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            query_text(&db, "SELECT channel_type FROM messages WHERE id='message'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM comments WHERE id='comment'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_text(&db, "SELECT parent_thread_id FROM issues WHERE id='child'")
                .await
                .unwrap(),
            "thread"
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM executions WHERE id='exec'")
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM issues WHERE id IN ('thread','fake')"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM issue_labels WHERE issue_id='thread'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM pragma_table_info('issues') WHERE name='kind'"
            )
            .await
            .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn backfills_thread_ownership_onto_children_of_thread_jobs() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("thread-child-backfill.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0167")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','CAIRN','/tmp/cairn',1,1);
            INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
              VALUES('t','p','general','active','none',1,1);
            INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('session','t','p','idle','thread','Thread',1,1);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('task','session','p','complete','survey','Survey',2,2);
            INSERT INTO jobs(id, parent_job_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('subtask','task','p','complete','probe','Probe',3,3);
            INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
              VALUES('i','p',1,'Work','active',1,1);
            INSERT INTO jobs(id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('builder','i','p','running','builder','Builder',1,1);
            INSERT INTO jobs(id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
              VALUES('issue-task','builder','i','p','complete','explore','Explore',2,2);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_inherit_thread_id_for_child_jobs!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='task'")
                .await
                .unwrap(),
            "t",
            "a task spawned by a thread's session belongs to that thread"
        );
        assert_eq!(
            query_text(&db, "SELECT thread_id FROM jobs WHERE id='subtask'")
                .await
                .unwrap(),
            "t",
            "ownership carries down every generation, not just the first"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM jobs WHERE thread_id IS NOT NULL AND id IN ('builder','issue-task')"
            )
            .await
            .unwrap(),
            0,
            "an issue execution's jobs belong to no thread"
        );
    }

    #[tokio::test]
    async fn backfill_closes_only_the_sessions_something_replaced() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("close-replaced-sessions.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.version != "0224")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','Cairn','cairn','/tmp/cairn',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','failed',1,1);
            -- `replaced_by_id` and `jobs.current_session_id` are enforced
            -- references, so the lineage seeds newest-first and the job adopts
            -- its head afterwards.
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
              VALUES('s5','j','codex','open',5,41,41);
            INSERT INTO sessions(id, job_id, backend, status, replaced_by_id,
                                 sequence, created_at, updated_at)
              VALUES('s4','j','codex','open','s5',4,31,40);
            INSERT INTO sessions(id, job_id, backend, status, terminal_reason, replaced_by_id,
                                 sequence, created_at, closed_at, updated_at)
              VALUES('s3','j','codex','closed','provider_silence_already_terminal_reconciled',
                     's4',3,1,30,30);
            UPDATE jobs SET current_session_id='s5' WHERE id='j';
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared_tail_close_replaced_sessions!()])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(
                &db,
                "SELECT status || ' ' || terminal_reason FROM sessions WHERE id='s4'"
            )
            .await
            .unwrap(),
            "closed rotated",
            "a session something replaced can never take another turn"
        );
        assert_eq!(
            query_i64(&db, "SELECT closed_at FROM sessions WHERE id='s4'")
                .await
                .unwrap(),
            40,
            "a backfilled close dates from the replacement, not from the migration"
        );
        assert_eq!(
            query_text(&db, "SELECT terminal_reason FROM sessions WHERE id='s3'")
                .await
                .unwrap(),
            "provider_silence_already_terminal_reconciled",
            "a row that already recorded why it died keeps that reason"
        );
        assert_eq!(
            query_text(&db, "SELECT status FROM sessions WHERE id='s5'")
                .await
                .unwrap(),
            "open",
            "the job's current session is not replaced, so the backfill leaves it alone — \
             a terminal job is not evidence its conversation is unusable"
        );
    }

    #[tokio::test]
    async fn resolution_verdict_backfill_reads_the_record_and_not_its_output() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("verdict.turso.db"))
            .await
            .unwrap();
        let name = "agent_waits_resolution_verdict";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO sessions(id,job_id,status,created_at,updated_at)
               VALUES('s','j','open',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at)
               VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j',1,'running','initial',1,1);",
        )
        .await
        .unwrap();
        let released = "Cairn restarted while this batch was running, and exec-a has not reported in the 5 minutes since. Nothing was cancelled: when it does, the batch's result settles `h`, and reaches this job as a notice. Do not re-run it. That handle reads its whole lifecycle.";
        let detached = r#"{"batch":"h","outcome":"detached_for_message"}"#;
        let abandoned = r#"{"error":"e","outcome":"abandoned"}"#;
        let printed = format!(
            "1 of 1 item failed: item 1 exited 1.\n\n{detached}\n{abandoned}\n{released}\nExit code: 1"
        );
        let printed_after_opening = format!("{released}\nExit code: 0");
        let nested = r#"{"rows":[{"outcome":"detached_for_message"}]}"#;
        let cases = [
            (
                "plain",
                "run_batch",
                "resolving",
                "built it",
                Some("finished"),
            ),
            (
                "printed",
                "run_batch",
                "resolving",
                printed.as_str(),
                Some("finished"),
            ),
            (
                "printed-first",
                "run_batch",
                "resolving",
                printed_after_opening.as_str(),
                Some("finished"),
            ),
            ("nested", "run_batch", "resolving", nested, Some("finished")),
            (
                "cancelled",
                "run_batch",
                "resolving",
                "Run cancelled before it finished.",
                Some("it was cancelled"),
            ),
            ("detached", "run_batch", "resolving", detached, None),
            ("abandoned", "run_batch", "resolving", abandoned, None),
            ("released", "run_batch", "resolving", released, None),
            ("resolved", "run_batch", "resolved", "built it", None),
            ("duration", "duration", "resolving", "elapsed", None),
        ];
        for (id, kind, state, text, _) in cases {
            db.execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,resolution_json,created_at)
                 VALUES(?1,'j','r','s','t',?1,'{}',?2,?3,?4,1)",
                (id, kind, state, text),
            )
            .await
            .unwrap();
        }
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        for (id, _, _, _, expected) in cases {
            let verdict = db
                .query_one(
                    "SELECT resolution_verdict FROM agent_waits WHERE id=?1",
                    (id.to_string(),),
                    |row| row.opt_text(0),
                )
                .await
                .unwrap();
            assert_eq!(verdict.as_deref(), expected, "{id}");
        }
    }

    #[tokio::test]
    async fn write_replay_input_digest_keeps_existing_rows_without_a_digest() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("replay-digest.turso.db"))
            .await
            .unwrap();
        let name = "write_replay_input_digest";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES('r','running',1,1);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at)
               VALUES('r','settled','{\"applied\":[]}',1),
                     ('r','pending','__cairn_write_resource_pending__',2);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at,
                                             owner_token, finalized, claimed_at)
               VALUES('r','owned','{\"applied\":[]}',3,'owner',0,3);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        let rows = db
            .query_all(
                "SELECT tool_use_id, report, finalized, owner_token, input_digest
                 FROM write_replay_ledger ORDER BY created_at",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.i64(2)?,
                        row.opt_text(3)?,
                        row.opt_text(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("settled".into(), "{\"applied\":[]}".into(), 1, None, None),
                (
                    "pending".into(),
                    "__cairn_write_resource_pending__".into(),
                    1,
                    None,
                    None
                ),
                (
                    "owned".into(),
                    "{\"applied\":[]}".into(),
                    0,
                    Some("owner".into()),
                    None
                ),
            ]
        );
    }

    #[tokio::test]
    async fn queued_answer_authorship_backfills_only_prompt_rows() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("queued-answer-authorship.turso.db"))
                .await
                .unwrap();
        let name = "queued_answer_authorship";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES('r','j','p','live',1,1);
             INSERT INTO prompts(id,run_id,job_id,questions,response,created_at,answered_at,
                                 resolution_id,resolution_surface,resolution_actor)
               VALUES('answer','r','j','[]','stored answer',1,2,
                      'resolution','resource_patch','cairn://p/p/execution'),
                     ('unknown','r','j','[]','legacy answer',1,2,NULL,NULL,NULL);
             INSERT INTO queued_messages(id,job_id,content,delivery,created_at,delivered_at)
               VALUES('operator','j','typed words','queue',1,NULL),
                     ('answer','j','answer text','steer',2,NULL),
                     ('unknown','j','old answer text','steer',2,3);",
        )
        .await
        .unwrap();
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();
        let rows = db
            .query_all(
                "SELECT id, kind, resolution, delivered_at FROM queued_messages ORDER BY id",
                (),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_i64(3)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(rows[1].0, "operator");
        assert_eq!(rows[1].1, "operator");
        assert!(rows[1].2.is_none());
        assert_eq!(rows[0].1, "question_answer");
        let receipt: crate::models::ResolutionReceipt =
            serde_json::from_str(rows[0].2.as_ref().unwrap()).unwrap();
        assert_eq!(receipt.id.as_deref(), Some("resolution"));
        assert_eq!(receipt.surface, "resource_patch");
        assert_eq!(receipt.actor.as_deref(), Some("cairn://p/p/execution"));
        assert_eq!(receipt.resolved_at, 2000);
        assert_eq!(rows[2].1, "question_answer");
        let legacy: crate::models::ResolutionReceipt =
            serde_json::from_str(rows[2].2.as_ref().unwrap()).unwrap();
        assert_eq!(legacy.surface, "legacy_unknown");
        assert!(
            legacy.actor.is_none(),
            "unknown authorship must stay unknown"
        );
        assert_eq!(rows[2].3, Some(3), "delivery stamps survive the migration");
    }

    #[tokio::test]
    async fn message_recipients_backfill_moves_each_direct_s_recipient_off_messages() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("message-recipients.turso.db"))
            .await
            .unwrap();
        let name = "message_recipients";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let migration = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("the migration is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','running',1,1);
            INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
              VALUES('r','j','p','live',1,1);
            INSERT INTO messages(id, channel_type, sender_name, recipient_run_id, content, created_at)
              VALUES('live','direct','a','r','to a live run',10),
                    ('orphan','direct','a','gone','to a deleted run',11),
                    ('unaddressed','direct','a',NULL,'to nobody',12),
                    ('channel','issue','a',NULL,'not a direct',13);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            query_text(
                &db,
                "SELECT group_concat(message_id || ':' || position || ':' || COALESCE(recipient_job_id, '-')
                        || ':' || COALESCE(recipient_run_id, '-') || ':' || created_at
                        || ':' || COALESCE(wake, '-'), ' ')
                   FROM (SELECT * FROM message_recipients ORDER BY message_id)"
            )
            .await
            .unwrap(),
            "live:0:j:r:10:- orphan:0:-:gone:11:-",
            "a live run maps to its job, a gone run keeps its id, and no other row is written"
        );
        db.execute(
            "INSERT OR IGNORE INTO message_recipients
               (message_id, position, recipient_job_id, recipient_run_id, created_at)
             VALUES('live', 0, 'j', 'r', 10)",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM message_recipients")
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master
                  WHERE type = 'table' AND name = 'messages' AND sql LIKE '%recipient_run_id%'"
            )
            .await
            .unwrap(),
            0,
            "the column is gone"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'messages'"
            )
            .await
            .unwrap(),
            3,
            "the search triggers survive"
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name IN
                   ('idx_messages_channel', 'idx_messages_created_at', 'idx_messages_channel_created',
                    'idx_messages_channel_seq', 'idx_messages_sender', 'idx_message_recipients_job')"
            )
            .await
            .unwrap(),
            6
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'idx_messages_recipient'"
            )
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM messages")
                .await
                .unwrap(),
            4,
            "every message survives"
        );
    }

    #[tokio::test]
    async fn address_numbers_backfill_in_creation_order_and_are_never_reused() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("address-numbers.turso.db"))
            .await
            .unwrap();
        let named = |name: &str| {
            TURSO_MIGRATIONS
                .iter()
                .find(|migration| migration.name() == name)
                .copied()
                .expect("the migration is in the private lineage")
        };
        let (shared, private) = (named("address_numbers"), named("operator_address_numbers"));
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "address_numbers")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1), ('q','default','Q','q','/tmp/q',1,1);
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('c','p','s','requested','operator','review_check','recorded',30,30,30),
                    ('a','p','s','requested','operator','review_check','recorded',10,10,10),
                    ('z','q','s','requested','operator','review_check','recorded',5,5,5),
                    ('b','p','s','requested','operator','review_check','recorded',20,20,20);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o2','p','c','t','rust','i2','env',0,'passed',1,1,1,1,2,1,'manual','ok'),
                    ('o1','p','c','t','rust','i1','env',0,'passed',1,1,1,1,1,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m2','project','a','second',2), ('m1','project','a','first',1);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r2','j','run','p',2), ('r3','k','run','p',0), ('r1','j','run','p',1);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om2','p','h','j','app','second',2), ('om1','p','h','j','app','first',1);
            INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
              VALUES('cohort','default','rebuild','open',1,1);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q2','default','rebuild','t','cohort','declined',2,2),
                    ('q1','default','rebuild','t','cohort','open',1,1);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![shared, private])
            .run(&db)
            .await
            .unwrap();

        for (sql, expected) in [
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests ORDER BY id)",
                "a:1 b:2 c:3 z:1",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations ORDER BY id)",
                "o1:1 o2:2",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages ORDER BY id)",
                "m1:1 m2:2",
            ),
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests ORDER BY request_id)",
                "r1:1 r2:2 r3:1",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages ORDER BY id)",
                "om1:1 om2:2",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM requests ORDER BY id)",
                "q1:1 q2:2",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }

        db.execute_script(
            "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('d','p','s','requested','operator','review_check','recorded',40,40,40);
            DELETE FROM check_requests WHERE id = 'd';
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('e','p','s','requested','operator','review_check','recorded',50,50,50);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('oq','q','c','t','rust','iq','env',0,'passed',1,1,1,1,3,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m3','project','a','third',3);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('rn','n','run','p',3);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om3','p','h','j','app','third',3);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q3','default','rebuild','t','cohort','open',3,3);
            ",
        )
        .await
        .unwrap();
        for (sql, expected) in [
            ("SELECT number FROM check_requests WHERE id = 'e'", 5),
            (
                "SELECT number FROM check_result_observations WHERE id = 'oq'",
                1,
            ),
            ("SELECT number FROM messages WHERE id = 'm3'", 3),
            (
                "SELECT number FROM run_batch_requests WHERE request_id = 'rn'",
                1,
            ),
            ("SELECT number FROM operator_messages WHERE id = 'om3'", 3),
            ("SELECT number FROM requests WHERE id = 'q3'", 3),
        ] {
            assert_eq!(query_i64(&db, sql).await.unwrap(), expected, "{sql}");
        }

        assert!(db
            .execute(
                "UPDATE check_result_observations SET output_tail = 'x' WHERE id = 'o1'",
                ()
            )
            .await
            .is_err());
        assert!(db
            .execute("UPDATE requests SET updated_at = 9 WHERE id = 'q2'", ())
            .await
            .is_err());

        db.execute_script(
            "
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r5','j','run','p',5,2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r4','j','run','p',4,2);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m4','project','a','fourth',4,3);
            ",
        )
        .await
        .unwrap();
        let repair = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.name().ends_with("address_numbers_policy_safe"))
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(repair.len(), 2);
        MigrationRunner::new(repair).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT OR IGNORE INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r6','j','run','p',6);
            INSERT OR IGNORE INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m5','project','a','fifth',5);
            INSERT OR IGNORE INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om4','p','h','j','app','fourth',4);
            ",
        )
        .await
        .unwrap();
        for (sql, expected) in [
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE job_id = 'j' ORDER BY request_id)",
                "r1:1 r2:2 r4:3 r5:4 r6:5",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m3','m4','m5') ORDER BY id)",
                "m3:3 m4:4 m5:5",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages WHERE id IN ('om3','om4') ORDER BY id)",
                "om3:3 om4:4",
            ),
            (
                "SELECT group_concat(kind || ':' || last, ' ') FROM (SELECT * FROM address_counters WHERE scope IN ('j', '') AND kind IN ('run_batch','message') ORDER BY kind)",
                "message:5 run_batch:5",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }

        db.execute_script(
            "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms, number)
              VALUES('f','p','s','requested','operator','review_check','recorded',60,60,60,5);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail,number)
              VALUES('o3','p','c','t','rust','i3','env',0,'passed',1,1,1,1,9,1,'manual','ok',2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r7','j','run','p',7,5);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m6','project','a','sixth',6,5);
            ",
        )
        .await
        .unwrap();
        let unique = TURSO_MIGRATIONS
            .iter()
            .filter(|migration| migration.name() == "address_numbers_unique")
            .copied()
            .collect::<Vec<_>>();
        assert_eq!(unique.len(), 1);
        MigrationRunner::new(unique).run(&db).await.unwrap();
        for (sql, expected) in [
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests WHERE id IN ('e','f') ORDER BY id)",
                "e:5 f:6",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations WHERE project_id = 'p' ORDER BY id)",
                "o1:1 o2:2 o3:3",
            ),
            (
                "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE request_id IN ('r6','r7') ORDER BY request_id)",
                "r6:5 r7:6",
            ),
            (
                "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m5','m6') ORDER BY id)",
                "m5:5 m6:6",
            ),
        ] {
            assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
        }
        db.execute(
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o4','p','c','t','rust','i4','env',0,'passed',1,1,1,1,10,1,'manual','ok')",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            query_i64(
                &db,
                "SELECT number FROM check_result_observations WHERE id = 'o4'"
            )
            .await
            .unwrap(),
            4
        );
        assert!(db
            .execute(
                "INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
                 VALUES('m7','project','a','seventh',7,6)",
                ()
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn pin_backfill_separates_pin_outcomes_from_delivery_failures() {
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("state-card-pin-attempts.turso.db"))
                .await
                .unwrap();
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != "state_card_pin_attempts")
            .copied()
            .collect::<Vec<_>>();
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "
            INSERT INTO channel_state_card(provider, conversation, subject_uri, target_uri,
                project_key, job_id, pinned, status, attempts, next_attempt_at, last_error,
                created_at, updated_at)
            VALUES
              ('discord','c','cairn://p/cairn/1/1/a','cairn://p/cairn/1','cairn','j1',
               1,'settled',0,0,NULL,100,1000000),
              ('discord','c','cairn://p/cairn/2/1/a','cairn://p/cairn/2','cairn','j2',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',500,999000),
              ('discord','c','cairn://p/cairn/3/1/a','cairn://p/cairn/3','cairn','j3',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',200,800000),
              ('discord','c','cairn://p/cairn/4/1/a','cairn://p/cairn/4','cairn','j4',
               0,'failed',8,123,'Discord edit failed: 500',300,950000);
            ",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![private_state_card_pin_attempts!()])
            .run(&db)
            .await
            .unwrap();

        macro_rules! outcome {
            ($subject:literal) => {
                concat!(
                    "SELECT status || ' ' || COALESCE(pin_attempted_at, -1) || ' '",
                    " || COALESCE(pin_error, '-') || ' ' || attempts || ' '",
                    " || COALESCE(last_error, '-') FROM channel_state_card",
                    " WHERE subject_uri = 'cairn://p/cairn/",
                    $subject,
                    "/1/a'"
                )
            };
        }

        assert_eq!(
            query_text(&db, outcome!("1")).await.unwrap(),
            "settled 100 - 0 -",
            "a card that is already pinned has spent its one attempt, so the first \
             sweep after upgrade must not pin it again — and it is dated by its \
             creation, not by its last edit at 1000000, which would forge a pin \
             success newer than card 2's failure and hide a live permission gap"
        );
        assert_eq!(
            query_text(&db, outcome!("2")).await.unwrap(),
            "live 500 could not pin Discord message: Missing Permissions 0 -",
            "a card the pin killed within the last day is revived to keep editing, \
             carrying the pin error in its own slot"
        );
        assert_eq!(
            query_text(&db, outcome!("3")).await.unwrap(),
            "failed 200 could not pin Discord message: Missing Permissions 8 \
             could not pin Discord message: Missing Permissions",
            "an older pin-killed card records the attempt but stays failed: its agent \
             is long finished and reviving it would re-edit a historical thread"
        );
        assert_eq!(
            query_text(&db, outcome!("4")).await.unwrap(),
            "failed -1 - 8 Discord edit failed: 500",
            "a genuine delivery failure never attempted a pin, so it keeps its \
             retry state and gains no pin record"
        );
    }

    #[tokio::test]
    async fn memory_kill_migration_retires_only_unsupported_host_inference() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("kill-cause.db"))
            .await
            .unwrap();
        let name = "memory_kill_cause";
        let previous = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("memory_kill_cause is in the private lineage");
        MigrationRunner::new(previous).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO command_resource_profiles
             (identity_version,command_identity,executor_class,os,arch,toolchain_fingerprint,
              sample_count,updated_at_unix_ms,confidence_millis,oom_victim_rss_bytes,
              oom_killed_at_unix_ms,oom_alone_machine_bytes)
             VALUES (1,'identity','device:bbs','linux','x86_64','rust',0,10,0,
                     17495982080,10,66482995200);
             INSERT INTO suite_memory_evidence
             (suite_key,executor_class,os,arch,oom_kill_count,oom_machine_total_bytes,
              updated_at_unix_ms,oom_kill_memory_brake)
             VALUES ('rust-tests','device:bbs','linux','x86_64',1,66482995200,10,1);",
        )
        .await
        .unwrap();
        let applied = MigrationRunner::new(vec![target]).run(&db).await.unwrap();
        assert_eq!(applied.len(), 1, "{applied:?}");
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_alone_machine_bytes IS NOT NULL").await.unwrap(),
            0
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT oom_victim_rss_bytes FROM command_resource_profiles"
            )
            .await
            .unwrap(),
            17_495_982_080
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT oom_killed_at_unix_ms FROM command_resource_profiles"
            )
            .await
            .unwrap(),
            10
        );
        assert_eq!(
            query_i64(&db, "SELECT oom_kill_count FROM suite_memory_evidence")
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            query_i64(
                &db,
                "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_event_json IS NOT NULL"
            )
            .await
            .unwrap(),
            0,
            "lossy legacy aggregates cannot manufacture causal events"
        );
        assert_eq!(
            query_i64(&db, "SELECT COUNT(*) FROM memory_kill_events")
                .await
                .unwrap(),
            0
        );
        let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
        runner.run(&db).await.unwrap();
        assert!(runner.run(&db).await.unwrap().is_empty());
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ChildLookup {
        Seek,
        Walk,
    }

    #[derive(Debug)]
    struct ChildAccess {
        table: String,
        columns: BTreeSet<String>,
        lookup: ChildLookup,
    }

    struct LookupSchema {
        view: SchemaView,
        index_columns: HashMap<String, Vec<Option<String>>>,
        rowid_alias: HashMap<String, String>,
    }

    fn positions_a_cursor(opcode: &str) -> bool {
        matches!(
            opcode,
            "Rewind"
                | "Last"
                | "SeekGE"
                | "SeekGT"
                | "SeekLE"
                | "SeekLT"
                | "SeekRowid"
                | "NotExists"
        )
    }

    fn child_access(
        program: &[Instr],
        at: usize,
        object: &Object,
        schema: &LookupSchema,
    ) -> Option<ChildAccess> {
        let instr = &program[at];
        let table = object.table().to_string();
        let rowid = || {
            schema
                .rowid_alias
                .get(&table)
                .map(|alias| BTreeSet::from([alias.clone()]))
        };
        let (lookup, columns) = match (instr.opcode.as_str(), object) {
            ("Rewind" | "Last", _) => {
                let prefix = format!("{table}.");
                let columns = program[at + 1..]
                    .iter()
                    .take_while(|next| {
                        matches!(
                            next.opcode.as_str(),
                            "Column"
                                | "IsNull"
                                | "NotNull"
                                | "Eq"
                                | "Ne"
                                | "Goto"
                                | "Copy"
                                | "Affinity"
                        )
                    })
                    .filter(|next| next.opcode == "Column" && next.p1 == instr.p1)
                    .filter_map(|next| {
                        let (_, read) = next.comment.split_once('=')?;
                        read.trim().strip_prefix(&prefix).map(str::to_string)
                    })
                    .collect();
                (ChildLookup::Walk, columns)
            }
            ("SeekGE" | "SeekGT" | "SeekLE" | "SeekLT", Object::Index { name, .. }) => {
                let span = instr.comment.split("key=[").nth(1)?.split(']').next()?;
                let (first, last) = span.split_once("..")?;
                let width =
                    last.trim().parse::<usize>().ok()? + 1 - first.trim().parse::<usize>().ok()?;
                let columns = schema
                    .index_columns
                    .get(name)?
                    .iter()
                    .take(width)
                    .cloned()
                    .collect::<Option<BTreeSet<String>>>()?;
                (ChildLookup::Seek, columns)
            }
            (
                "SeekGE" | "SeekGT" | "SeekLE" | "SeekLT" | "SeekRowid" | "NotExists",
                Object::Table(_),
            ) => (ChildLookup::Seek, rowid()?),
            _ => return None,
        };
        Some(ChildAccess {
            table,
            columns,
            lookup,
        })
    }

    fn child_accesses(listing: &Listing, schema: &LookupSchema) -> Vec<ChildAccess> {
        let mut accesses = Vec::new();
        let main = listing.main();
        for (at, open) in main.iter().enumerate() {
            if open.opcode != "OpenRead" || !open.comment.trim_start().starts_with('=') {
                continue;
            }
            let Some(object) = schema.view.object_at_root(open.p2) else {
                continue;
            };
            let end = main[at + 1..]
                .iter()
                .position(|instr| instr.opcode == "Close" && instr.p1 == open.p1)
                .map_or(main.len(), |offset| at + 1 + offset);
            let block = &main[at + 1..end];
            if !block
                .iter()
                .any(|instr| instr.opcode == "FkCounter" && instr.p1 > 0)
            {
                continue;
            }
            if let Some(offset) = block
                .iter()
                .position(|instr| instr.p1 == open.p1 && positions_a_cursor(&instr.opcode))
            {
                accesses.extend(child_access(main, at + 1 + offset, object, schema));
            }
        }
        for program in listing.subprograms() {
            if !program
                .iter()
                .any(|instr| instr.opcode == "Halt" && instr.p4 == "fk action")
            {
                continue;
            }
            let mut cursors: HashMap<i64, &Object> = HashMap::new();
            for (at, instr) in program.iter().enumerate() {
                if matches!(instr.opcode.as_str(), "OpenRead" | "OpenWrite") {
                    if let Some(object) = schema.view.object_at_root(instr.p2) {
                        cursors.insert(instr.p1, object);
                    }
                } else if positions_a_cursor(&instr.opcode) {
                    if let Some(object) = cursors.get(&instr.p1) {
                        accesses.extend(child_access(program, at, object, schema));
                    }
                    break;
                }
            }
        }
        accesses
    }

    struct ForeignKeyLookup {
        child: String,
        columns: Vec<String>,
        parent: String,
        on_delete: String,
        lookup: Option<ChildLookup>,
    }

    impl ForeignKeyLookup {
        fn render(&self) -> String {
            format!(
                "{}({}) -> {} (ON DELETE {})",
                self.child,
                self.columns.join(", "),
                self.parent,
                self.on_delete
            )
        }
    }

    async fn foreign_key_lookups(db: &LocalDb) -> Vec<ForeignKeyLookup> {
        let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        let tables = db
            .query_all(
                "SELECT name FROM sqlite_master WHERE type = 'table' \
                 AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__turso_internal_%' \
                 ORDER BY name",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let mut keys = Vec::new();
        let mut index_columns = HashMap::new();
        let mut rowid_alias = HashMap::new();
        for table in &tables {
            let mut fk_rows = db
                .query_all(
                    format!("PRAGMA foreign_key_list({})", quote(table)),
                    (),
                    |row| {
                        Ok((
                            row.i64(0)?,
                            row.i64(1)?,
                            row.text(2)?,
                            row.text(3)?,
                            row.text(6)?,
                        ))
                    },
                )
                .await
                .unwrap();
            fk_rows.sort_by_key(|(id, seq, ..)| (*id, *seq));
            let mut by_id: BTreeMap<i64, ForeignKeyLookup> = BTreeMap::new();
            for (id, _seq, parent, from, on_delete) in fk_rows {
                by_id
                    .entry(id)
                    .or_insert_with(|| ForeignKeyLookup {
                        child: table.clone(),
                        columns: Vec::new(),
                        parent,
                        on_delete: on_delete.to_ascii_uppercase(),
                        lookup: None,
                    })
                    .columns
                    .push(from);
            }
            keys.extend(by_id.into_values());

            let indexes = db
                .query_all(format!("PRAGMA index_list({})", quote(table)), (), |row| {
                    row.text(1)
                })
                .await
                .unwrap();
            for index in indexes {
                let mut columns = db
                    .query_all(format!("PRAGMA index_info({})", quote(&index)), (), |row| {
                        Ok((row.i64(0)?, row.opt_text(2)?))
                    })
                    .await
                    .unwrap();
                columns.sort_by_key(|(seqno, _)| *seqno);
                index_columns.insert(index, columns.into_iter().map(|(_, name)| name).collect());
            }
            let primary_key = db
                .query_all(format!("PRAGMA table_info({})", quote(table)), (), |row| {
                    Ok((row.text(1)?, row.text(2)?, row.i64(5)?))
                })
                .await
                .unwrap()
                .into_iter()
                .filter(|(_, _, pk)| *pk > 0)
                .collect::<Vec<_>>();
            if let [(name, kind, _)] = primary_key.as_slice() {
                if kind.eq_ignore_ascii_case("INTEGER") {
                    rowid_alias.insert(table.clone(), name.clone());
                }
            }
        }

        let parents: Vec<String> = keys
            .iter()
            .map(|key| key.parent.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (view, listings) = db
            .read(move |conn| {
                Box::pin(async move {
                    let view = SchemaView::load(conn, &[]).await?;
                    let mut listings = HashMap::new();
                    for parent in parents {
                        let sql = format!("DELETE FROM {} WHERE rowid = ?", quote(&parent));
                        listings.insert(parent, explain(conn, &sql).await?);
                    }
                    Ok((view, listings))
                })
            })
            .await
            .unwrap();
        let schema = LookupSchema {
            view,
            index_columns,
            rowid_alias,
        };
        let accesses: HashMap<&String, Vec<ChildAccess>> = listings
            .iter()
            .map(|(parent, listing)| (parent, child_accesses(listing, &schema)))
            .collect();

        for key in &mut keys {
            let wanted: BTreeSet<String> = key.columns.iter().cloned().collect();
            let matched = accesses[&key.parent].iter().filter(|access| {
                access.table == key.child
                    && match access.lookup {
                        ChildLookup::Seek => access.columns == wanted,
                        ChildLookup::Walk => wanted.is_subset(&access.columns),
                    }
            });
            key.lookup = matched
                .map(|access| access.lookup)
                .max_by_key(|lookup| *lookup == ChildLookup::Walk);
        }
        keys.sort_by_key(ForeignKeyLookup::render);
        keys
    }

    const PENDING_PARENT_DELETE_WALKS: &[(&str, &str, &str, &str, &str)] = &[];

    #[tokio::test]
    async fn every_parent_delete_seeks_its_children() {
        let private = migrated_db().await.unwrap();
        let mut walking = Vec::new();
        let mut unmeasured = Vec::new();
        let mut pending_seen = BTreeSet::new();
        let lineage = "private";
        for key in foreign_key_lookups(&private).await {
            match key.lookup {
                Some(ChildLookup::Seek) => {}
                None => unmeasured.push(format!("{lineage}: {}", key.render())),
                Some(ChildLookup::Walk) => {
                    let columns = key.columns.join(", ");
                    let pending = PENDING_PARENT_DELETE_WALKS.iter().position(
                        |(pending_lineage, child, pending_columns, parent, _)| {
                            *pending_lineage == lineage
                                && *child == key.child
                                && *pending_columns == columns
                                && *parent == key.parent
                        },
                    );
                    match pending {
                        Some(index) => {
                            pending_seen.insert(index);
                        }
                        None => walking.push(format!("{lineage}: {}", key.render())),
                    }
                }
            }
        }
        let stale: Vec<String> = PENDING_PARENT_DELETE_WALKS
            .iter()
            .enumerate()
            .filter(|(index, _)| !pending_seen.contains(index))
            .map(|(_, (lineage, child, columns, parent, owner))| {
                format!("{lineage}: {child}({columns}) -> {parent} ({owner})")
            })
            .collect();
        assert!(
            unmeasured.is_empty(),
            "the parent delete's EXPLAIN shows no child access for these foreign keys, so \
             the census cannot say whether they seek; read the listing and teach \
             `child_accesses` its shape:\n  {}",
            unmeasured.join("\n  ")
        );
        assert!(
            stale.is_empty(),
            "these pending parent-delete walks now seek; remove them from \
             PENDING_PARENT_DELETE_WALKS: {stale:?}"
        );
        assert!(
            walking.is_empty(),
            "{} foreign key(s) are walked on a parent delete, so each delete reads the whole \
             child table. Give the child a dedicated full index (no WHERE) on the key \
             column(s) in a migration, and confirm the walk is gone:\n  {}",
            walking.len(),
            walking.join("\n  ")
        );
    }

    #[tokio::test]
    async fn the_census_reads_each_childs_lookup_from_the_bytecode() {
        let db = migrated_db().await.unwrap();
        db.execute_script(
            "CREATE TABLE census_parent (id TEXT PRIMARY KEY);
             CREATE TABLE census_indexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id) ON DELETE CASCADE
             );
             CREATE INDEX idx_census_indexed_child_parent ON census_indexed_child(parent_id);
             CREATE TABLE census_unindexed_child (
                 id INTEGER PRIMARY KEY,
                 parent_id TEXT REFERENCES census_parent(id)
             );",
        )
        .await
        .unwrap();
        let lookups: BTreeMap<String, Option<ChildLookup>> = foreign_key_lookups(&db)
            .await
            .into_iter()
            .filter(|key| key.parent == "census_parent")
            .map(|key| (key.child, key.lookup))
            .collect();
        assert_eq!(
            lookups,
            BTreeMap::from([
                ("census_indexed_child".to_string(), Some(ChildLookup::Seek)),
                (
                    "census_unindexed_child".to_string(),
                    Some(ChildLookup::Walk)
                ),
            ])
        );
    }

    #[tokio::test]
    async fn unsalted_act_digests_are_scrubbed_from_cards_and_grants() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("scrub-act-digests.turso.db"))
            .await
            .unwrap();
        let name = "scrub_unsalted_act_digests";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let scrub = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("the scrub is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        let unsalted = r#"{"algorithm":"sha256","encoding_version":1,"digest":"UNSALTED"}"#;
        let salted = r#"{"algorithm":"sha256","encoding_version":2,"salt":"SALT","digest":"KEEP"}"#;
        let card = format!(
            r#"{{"kind":"authority_request","verb":"write","authority":{{"summary":"s","facts":{{"act":{unsalted}}}}}}}"#
        );
        let crossing = r#"{"kind":"external_host_write","authority":{"facts":{"act":"UNSALTED-but-not-a-card"}}}"#;
        let modes = r#"{"constraint":"mutation_modes","modes":["update"]}"#;
        let mcp = r#"{"constraint":"mcp_config","fingerprint":{"algorithm":"sha256","encoding_version":1,"digest":"cfg"}}"#;
        let set = |constraints: &[&str]| {
            format!(
                r#"{{"version":3,"constraints":[{}]}}"#,
                constraints.join(",")
            )
        };
        let act = |binding: &str| format!(r#"{{"constraint":"exact_act","digest":{binding}}}"#);
        let grants = [
            ("settings", set(&[modes, &act(unsalted)])),
            ("mcp", set(&[modes, mcp, &act(unsalted)])),
            ("salted", set(&[modes, &act(salted)])),
        ];
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'project', '/tmp/project', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO runs(id, job_id, created_at, updated_at) VALUES ('run', 'job', 1, 1);",
        )
        .await
        .unwrap();
        let mut script = String::new();
        for (id, tool_use, input) in [("card", "t1", card.as_str()), ("crossing", "t2", crossing)] {
            script.push_str(&format!(
                "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at)
                   VALUES ('{id}', 'run', '{tool_use}', 'write', '{input}', 1);\n"
            ));
        }
        for (id, constraints) in &grants {
            script.push_str(&format!(
                "INSERT INTO authority_grants(id, scope_key, place_kind, action, scope_json,
                   constraints_json, principal_json, audience_json, workspace_id, lifetime_kind,
                   lifetime_anchor, provenance_json, created_at)
                   VALUES ('{id}', 'k', 'settings', 'write', '{{}}', '{constraints}', '{{}}', '{{}}',
                     'default', 'once', 'perm', '{{}}', 1);\n"
            ));
        }
        db.execute_script(&script).await.unwrap();

        MigrationRunner::new(vec![scrub]).run(&db).await.unwrap();

        let card = query_text(
            &db,
            "SELECT tool_input FROM permission_requests WHERE id = 'card'",
        )
        .await
        .unwrap();
        assert!(!card.contains("UNSALTED"), "{card}");
        assert!(
            card.contains("authority_request") && card.contains("\"summary\""),
            "{card}"
        );
        let crossing = query_text(
            &db,
            "SELECT tool_input FROM permission_requests WHERE id = 'crossing'",
        )
        .await
        .unwrap();
        assert!(crossing.contains("UNSALTED-but-not-a-card"), "{crossing}");
        for (id, sql) in [
            (
                "settings",
                "SELECT constraints_json FROM authority_grants WHERE id = 'settings'",
            ),
            (
                "mcp",
                "SELECT constraints_json FROM authority_grants WHERE id = 'mcp'",
            ),
        ] {
            let stored = query_text(&db, sql).await.unwrap();
            assert!(!stored.contains("UNSALTED"), "{id}: {stored}");
            assert!(stored.contains("exact_act"), "{id}: {stored}");
        }
        let kept = query_text(
            &db,
            "SELECT constraints_json FROM authority_grants WHERE id = 'salted'",
        )
        .await
        .unwrap();
        assert!(kept.contains("KEEP") && kept.contains("SALT"), "{kept}");
    }

    #[tokio::test]
    async fn the_artifact_embedding_walk_reads_only_its_covering_index() {
        const ARTIFACT_VERSIONS: &str =
            "SELECT id, job_id, COALESCE(output_name, artifact_type), version, created_at, rowid
       FROM artifacts INDEXED BY idx_artifacts_embedding_scan
      WHERE job_id IS NOT NULL";
        const INDEX: &str = "idx_artifacts_embedding_scan";
        const MIGRATION: &str = "index_artifacts_embedding_scan";

        async fn assert_index_only(db: &LocalDb, lineage: &str) {
            assert_eq!(
                explain_plan(db, ARTIFACT_VERSIONS).await,
                [format!("SCAN artifacts USING COVERING INDEX {INDEX}")],
                "{lineage}"
            );
            let program = db
                .query_all(format!("EXPLAIN {ARTIFACT_VERSIONS}"), (), |row| {
                    Ok((row.text(1)?, row.text(7)?))
                })
                .await
                .unwrap();
            let opens: Vec<&str> = program
                .iter()
                .filter(|(opcode, _)| opcode == "OpenRead")
                .map(|(_, comment)| comment.as_str())
                .collect();
            assert!(
                opens.len() == 1 && opens[0].starts_with(&format!("index={INDEX}")),
                "{lineage}: only the covering index is opened: {program:#?}"
            );
            assert!(
                !program.iter().any(|(opcode, _)| matches!(
                    opcode.as_str(),
                    "DeferredSeek" | "SeekRowid" | "NotExists" | "SorterOpen"
                )),
                "{lineage}: no table seek and no sort: {program:#?}"
            );
            db.query_all(ARTIFACT_VERSIONS, (), |row| row.text(0))
                .await
                .unwrap();
        }

        let private = migrated_db().await.unwrap();
        assert_index_only(&private, "private").await;

        let lineage = "private";
        let migrations = TURSO_MIGRATIONS.to_vec();
        let temp = tempdir().unwrap();
        let db =
            LocalDb::open_unsynced_for_test(temp.path().join("artifact-embedding-scan.turso.db"))
                .await
                .unwrap();
        let before = migrations
            .iter()
            .take_while(|migration| migration.name() != MIGRATION)
            .copied()
            .collect::<Vec<_>>();
        assert!(
            before.len() < migrations.len(),
            "{lineage} carries {MIGRATION}"
        );
        MigrationRunner::new(before).run(&db).await.unwrap();
        assert_eq!(index_sql(&db, INDEX).await, None, "{lineage}");
        MigrationRunner::new(migrations).run(&db).await.unwrap();
        assert_index_only(&db, &format!("{lineage} upgraded")).await;
    }

    #[tokio::test]
    async fn deleting_events_with_final_streams_does_not_scan_streams() {
        async fn delete_program(db: &LocalDb) -> Vec<(String, String)> {
            db.query_all("EXPLAIN DELETE FROM events WHERE id = 'e'", (), |row| {
                Ok((row.text(1)?, row.text(7)?))
            })
            .await
            .unwrap()
        }
        fn scans_streams(program: &[(String, String)]) -> bool {
            program
                .iter()
                .any(|(opcode, comment)| opcode == "Rewind" && comment.contains("message_streams"))
        }

        let db = migrated_db().await.unwrap();
        let program = delete_program(&db).await;
        assert!(
            program.iter().any(|(opcode, comment)| opcode == "OpenRead"
                && comment.contains("index=idx_message_streams_final_event")),
            "the final_event_id SET NULL action must seek its index: {program:#?}"
        );
        assert!(
            !scans_streams(&program),
            "deleting an event must not scan message_streams: {program:#?}"
        );

        db.execute_script(
            "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('r', 'running', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('e0', 'r', 's', 0, 1, 'assistant', '{}', 1),
                      ('e1', 'r', 's', 1, 1, 'assistant', '{}', 1),
                      ('e2', 'r', 's', 2, 1, 'assistant', '{}', 1);
             INSERT INTO message_streams(id, run_id, backend, sequence, status, final_event_id,
                                         created_at, updated_at)
               VALUES ('m0', 'r', 'b', 0, 'finalized', 'e0', 1, 1),
                      ('m1', 'r', 'b', 1, 'finalized', 'e1', 1, 1),
                      ('m2', 'r', 'b', 2, 'finalized', 'e2', 1, 1);
             DELETE FROM events WHERE id IN ('e1', 'e2');",
        )
        .await
        .unwrap();
        let nulled = db
            .query_one(
                "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        let kept = db
            .query_one(
                "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NOT NULL",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            (nulled, kept),
            (2, 1),
            "deleted events' streams survive with final_event_id cleared; the rest are untouched"
        );

        db.execute("DROP INDEX idx_message_streams_final_event", ())
            .await
            .unwrap();
        let unindexed = delete_program(&db).await;
        assert!(
            scans_streams(&unindexed),
            "without its index the action must scan message_streams: {unindexed:#?}"
        );
    }

    async fn index_sql(db: &LocalDb, name: &str) -> Option<String> {
        let name = name.to_string();
        db.read(move |conn| {
            let name = name.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sql FROM sqlite_master WHERE type='index' AND name=?1",
                        (name,),
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => None,
                })
            })
        })
        .await
        .unwrap()
    }
}

#[cfg(test)]
mod rebuild_migration_tests {
    use super::*;
    use crate::storage::{LocalDb, MigrationRunner, RowExt};

    async fn text(db: &LocalDb, sql: &str) -> Option<String> {
        db.query_opt_text(sql, ()).await.unwrap()
    }

    async fn count(db: &LocalDb, sql: &str) -> i64 {
        db.query_opt_i64(sql, ()).await.unwrap().unwrap_or_default()
    }

    #[tokio::test]
    async fn dropping_branch_previews_keeps_published_screenshots() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("drop-previews.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "drop_branch_previews")
            .expect("the drop branch previews migration is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO preview_events(id, project_id, branch, kind, source, at)
               VALUES ('e', 'p', 'b', 'started', 'agent', 1);
             INSERT INTO preview_captures(id, project_id, branch, label, image_uri, captured_at, sort_order)
               VALUES ('c', 'p', 'b', 'Card', 'cairn://p/prj/1/images/1', 1, 0);",
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "SELECT COUNT(*) FROM previews").await, 0);

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        for gone in ["previews", "preview_events"] {
            assert!(
                db.query_opt_i64(format!("SELECT COUNT(*) FROM {gone}"), ())
                    .await
                    .is_err(),
                "{gone} is dropped"
            );
        }
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM preview_captures WHERE id = 'c' AND label = 'Card'"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn dropping_camps_keeps_posts_and_job_subscriptions() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.keep().join("drop-camps.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "drop_camps")
            .expect("the drop camps migration is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads(id, project_id, name, status, created_at, updated_at)
               VALUES ('ta', 'p', 'alpha', 'active', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1);
             INSERT INTO camps(id, project_id, slug, title, kind, status, created_at, updated_at)
               VALUES ('cb', 'p', 'base', 'Base camp', 'base', 'active', 1, 1),
                      ('cx', 'p', 'x', 'X', 'camp', 'active', 2, 2);
             INSERT INTO wake_subscriptions(id, source_kind, camp_id, subject_key, subject_json, created_at, updated_at)
               VALUES ('member', 'camp', 'cx', 'ta', '{}', 3, 3);
             INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
               VALUES ('watch', 'j1', 'issue', 'cairn://p/prj/1', 'muted', 'agent', 4, 4);
             INSERT INTO suppressed_wakes(id, subscription_id, job_id, source_kind, created_at, updated_at)
               VALUES ('kept', 'watch', 'j1', 'issue', 5, 5),
                      ('orphan', 'member', 'j1', 'camp', 5, 5);
             INSERT INTO posts(id, project_id, content, author_principal_json, appearance_snapshot_json, created_at, camp_id)
               VALUES (1, 'p', 'to camp x', '{}', '{}', 6, 'cx'),
                      (2, 'p', 'to the project', '{}', '{}', 7, NULL);
             INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
               VALUES (1, 'on the camp post', '{}', '{}'), (2, 'on the plain post', '{}', '{}');
             INSERT INTO camp_read_cursors(reader, camp_id, seen_through_post_id, seen_at)
               VALUES ('operator', 'cx', 1, 8);
             INSERT INTO delivery_receipts(id, fact_key, recipient_kind, recipient_id, project_id, fact_row_id, level, reasons_json, state, created_at, updated_at)
               VALUES ('queued', 'fact_log:camp_notice:1', 'thread', 'ta', 'p', 1, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'queued', 1, 1),
                      ('history', 'fact_log:camp_notice:2', 'thread', 'ta', 'p', 2, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'delivered', 1, 1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        for gone in ["camps", "camp_read_cursors"] {
            assert!(
                db.query_opt_i64(format!("SELECT COUNT(*) FROM {gone}"), ())
                    .await
                    .is_err(),
                "{gone} is dropped"
            );
        }
        assert!(db
            .query_opt_text("SELECT camp_id FROM posts", ())
            .await
            .is_err());
        let posts = db
            .query_all(
                "SELECT id, project_id, content FROM posts ORDER BY id",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            posts,
            [
                (1, "p".to_string(), "to camp x".to_string()),
                (2, "p".to_string(), "to the project".to_string())
            ],
            "a camp post stays an ordinary project post"
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM post_comments").await, 2);
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM wake_subscriptions").await,
            1,
            "only the job's subscription is left"
        );
        assert_eq!(
            text(
                &db,
                "SELECT subscription_id FROM suppressed_wakes WHERE id = 'kept'"
            )
            .await
            .as_deref(),
            Some("watch")
        );
        assert_eq!(
            text(
                &db,
                "SELECT subscription_id FROM suppressed_wakes WHERE id = 'orphan'"
            )
            .await,
            None
        );
        assert!(
            db.execute(
                "INSERT INTO wake_subscriptions(id, source_kind, created_at, updated_at)
                 VALUES ('ownerless', 'fact', 1, 1)",
                (),
            )
            .await
            .is_err(),
            "every subscription belongs to a job"
        );
        assert_eq!(
            text(
                &db,
                "SELECT reasons_json FROM delivery_receipts WHERE id = 'queued'"
            )
            .await
            .as_deref(),
            Some(r#"[{"kind":"project","camp":"cb","level":"passive"}]"#)
        );
        assert!(text(
            &db,
            "SELECT reasons_json FROM delivery_receipts WHERE id = 'history'"
        )
        .await
        .unwrap()
        .contains("\"kind\":\"camp\""));
        let violations = db
            .query_all("PRAGMA foreign_key_check", (), |row| row.text(0))
            .await
            .unwrap();
        assert!(violations.is_empty(), "{violations:?}");
    }

    #[tokio::test]
    async fn thread_address_aliases_folds_migrated_numbers_and_keeps_threads() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("aliases.turso.db"))
            .await
            .unwrap();
        let name = "thread_address_aliases";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let target = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .expect("thread_address_aliases is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, migrated_from_number, hierarchy_revision, created_at, updated_at)
               VALUES('t-general','p','general',3404,0,5,5), ('t-harness','p','harness',NULL,3,1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-probe','p','probe','t-harness',2,2);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-general',1,1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        for (sql, expected) in [
            (
                "SELECT COUNT(*) FROM thread_address_aliases
                  WHERE project_id = 'p' AND parent_thread_id IS NULL AND name = '3404'
                    AND thread_id = 't-general' AND kind = 'migrated_number' AND created_at = 5",
                1,
            ),
            ("SELECT COUNT(*) FROM thread_address_aliases", 1),
            (
                "SELECT COUNT(*) FROM threads WHERE id = 'c-probe' AND parent_thread_id = 't-harness'",
                1,
            ),
            (
                "SELECT hierarchy_revision FROM threads WHERE id = 't-harness'",
                3,
            ),
            (
                "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
                1,
            ),
        ] {
            assert_eq!(count(&db, sql).await, expected, "{sql}");
        }
        assert!(db
            .query_opt_i64("SELECT migrated_from_number FROM threads LIMIT 1", ())
            .await
            .is_err());
        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','general',9,9);"
            )
            .await
            .is_err());
        assert!(db
            .execute_script(
                "INSERT INTO thread_address_aliases(project_id, name, thread_id, kind, created_at)
                   VALUES('p','3404','t-harness','renamed',9);"
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn drop_thread_db_grants_discards_legacy_rows_without_changing_authority() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-db-grants.turso.db"))
            .await
            .unwrap();
        let mut migrations = TURSO_MIGRATIONS.iter().copied();
        let mut before = Vec::new();
        let target = loop {
            let migration = migrations
                .next()
                .expect("drop_thread_db_grants is in the lineage");
            if migration.name() == "drop_thread_db_grants" {
                break migration;
            }
            before.push(migration);
        };
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            r#"INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES('p','default','P','p','/tmp/p',1,1);
               INSERT INTO threads(id, project_id, name, created_at, updated_at)
                 VALUES('t','p','owner',1,1);
               INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
                 VALUES('i','p',1,'Child','t',1,1);
               INSERT INTO thread_db_grants(id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at, revoked_at)
                 VALUES('legacy-live','p','t','i','["journal"]','t',1,NULL),
                       ('legacy-revoked','p','t','i','["journal"]','t',1,2);
               INSERT INTO authority_grants(id, scope_key, place_kind, action, scope_json,
                   constraints_json, principal_json, audience_json, workspace_id, lifetime_kind,
                   provenance_json, created_at, label)
                 VALUES('existing','k','settings','write','{}','{}','{}','{}','default','standing','{}',1,'Existing grant');"#,
        )
        .await
        .unwrap();
        assert_eq!(count(&db, "SELECT COUNT(*) FROM thread_db_grants").await, 2);
        let authority = "SELECT COUNT(*) FROM authority_grants
                          WHERE id = 'existing' AND scope_key = 'k' AND place_kind = 'settings'
                            AND action = 'write' AND scope_json = '{}' AND constraints_json = '{}'
                            AND principal_json = '{}' AND audience_json = '{}'
                            AND workspace_id = 'default' AND lifetime_kind = 'standing'
                            AND lifetime_anchor IS NULL AND provenance_json = '{}' AND created_at = 1
                            AND expires_at IS NULL AND consumed_at IS NULL AND revoked_at IS NULL
                            AND revoked_by IS NULL AND label = 'Existing grant'
                            AND actor_principal_json IS NULL AND appearance_snapshot_json IS NULL
                            AND holder_key IS NULL AND widening_json IS NULL AND issuer_thread_id IS NULL
                            AND lapsed_at IS NULL AND ended_reason IS NULL
                            AND ended_by_principal_json IS NULL AND ended_by_appearance_json IS NULL";
        assert_eq!(count(&db, authority).await, 1);

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM sqlite_schema WHERE tbl_name = 'thread_db_grants'"
            )
            .await,
            0
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM authority_grants").await, 1);
        assert_eq!(count(&db, authority).await, 1);
    }

    #[tokio::test]
    async fn child_threads_rebuild_keeps_threads_and_their_referencing_rows() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("child-threads.turso.db"))
            .await
            .unwrap();
        let name = "child_threads";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let target = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .expect("child_threads is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('t-exec','p','execution',1,1), ('t-harness','p','harness',1,1);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-exec',1,1), ('i2','p',2,'Owned too','t-harness',1,1);
             INSERT INTO thread_db_grants(id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at)
               VALUES('g1','p','t-exec','i2','[\"journal\"]','t-exec',1);
             INSERT INTO metrics(id, project_id, name, owner_thread_id, owner_name, source_kind,
                                 created_by, created_at_ms, updated_at_ms)
               VALUES(1,'p','latency.p95','t-harness','harness','push','t-harness',1,1);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM threads WHERE id IN ('t-exec','t-harness')
                   AND parent_thread_id IS NULL AND hierarchy_revision = 0"
            )
            .await,
            2
        );
        for (sql, expected) in [
            (
                "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
                2,
            ),
            (
                "SELECT COUNT(*) FROM thread_db_grants g JOIN threads t ON t.id = g.thread_id
                  WHERE g.id = 'g1' AND t.name = 'execution'",
                1,
            ),
            (
                "SELECT COUNT(*) FROM metrics m JOIN threads t ON t.id = m.owner_thread_id
                  WHERE m.id = 1 AND t.name = 'harness'",
                1,
            ),
        ] {
            assert_eq!(count(&db, sql).await, expected, "{sql}");
        }

        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','execution',2,2);"
            )
            .await
            .is_err());
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-exec','p','execution','t-exec',2,2), ('c-harness','p','execution','t-harness',2,2);",
        )
        .await
        .unwrap();
        assert!(db
            .execute_script(
                "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
                   VALUES('c-dup','p','execution','t-exec',3,3);"
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn operator_act_migration_preserves_ceremony_receipts() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("ceremonies.turso.db"))
            .await
            .unwrap();
        let name = "operator_act_ceremonies";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("operator act migration");
        MigrationRunner::new(before).run(&db).await.unwrap();

        let request = format!("skc_{}", "1".repeat(32));
        let secret = format!("skc_{}", "2".repeat(32));
        db.execute_script(format!(
            "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms,settled_at_ms)
             VALUES
                ('{request}','install','desktop','operator_request',zeroblob(32),'{{}}','consumed',1,100,2),
                ('{secret}','install','desktop','secret_store',zeroblob(32),'{{}}','consumed',1,100,2);
             INSERT INTO security_key_proofs
                (ceremony_id,attempt_id,authorization_event_id,key_id,algorithm,protocol,
                 user_verified,sign_count,coverage_json,client_data_hash,authenticator_data,
                 signature,verified_at_ms)
             VALUES ('{request}','attempt','event','key','ed25519','ctap2',
                     0,42,'{{}}',zeroblob(32),zeroblob(37),x'00',2);
             INSERT INTO security_key_effect_claims
                (ceremony_id,act,key_id,algorithm,protocol,user_verified,sign_count,
                 coverage_json,client_data_hash,authenticator_data,signature,claimed_at_ms,outcome)
             VALUES ('{secret}','reset','key','ed25519','ctap2',0,43,
                     '{{}}',zeroblob(32),zeroblob(37),x'00',2,'claimed');"
        )).await.unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            db.query_opt_i64(
                "SELECT p.sign_count FROM security_key_proofs p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
                (),
            )
            .await
            .unwrap(),
            Some(42)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT p.sign_count FROM security_key_effect_claims p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
                (),
            )
            .await
            .unwrap(),
            Some(43)
        );

        let act = format!("skc_{}", "3".repeat(32));
        db.execute_script(format!(
            "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms)
             VALUES ('{act}','install','desktop','operator_act',zeroblob(32),'{{}}','open',20,100);"
        ))
        .await
        .unwrap();
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM security_key_ceremonies").await,
            3
        );
    }

    #[tokio::test]
    async fn operator_messages_rebuild_keeps_every_outbound_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("operator-messages.turso.db"))
            .await
            .unwrap();
        let name = "operator_messages";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("operator_messages is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        let kinds = ["question", "permission", "review", "route", "message"];
        let statuses = [
            "pending",
            "sent",
            "cleanup_pending",
            "resolved",
            "failed",
            "expired",
        ];
        let mut script = String::new();
        let mut expected = Vec::new();
        for (k, kind) in kinds.iter().enumerate() {
            for (s, status) in statuses.iter().enumerate() {
                let n = k * statuses.len() + s;
                let row = format!(
                    "o{n}|imessage|{kind}|ref-{n}|imessage:+1555|job-{k}|text {n}|text|{{\"n\":{n}}}|{status}|g{n}|c{n}|{n}|{sent}|{resolved}|err {n}|{s}|{next}|{last}",
                    sent = 100 + n,
                    resolved = 200 + n,
                    next = 300 + n,
                    last = 400 + n,
                );
                script.push_str(&format!(
                    "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, job_id,
                       rendered_text, rendering, options_json, status, provider_guid, caption_guid,
                       created_at, sent_at, resolved_at, last_error, attempts, next_attempt_at, last_attempt_at)
                     VALUES ('o{n}', 'imessage', '{kind}', 'ref-{n}', 'imessage:+1555', 'job-{k}',
                       'text {n}', 'text', '{{\"n\":{n}}}', '{status}', 'g{n}', 'c{n}',
                       {n}, {sent}, {resolved}, 'err {n}', {s}, {next}, {last});\n",
                    sent = 100 + n,
                    resolved = 200 + n,
                    next = 300 + n,
                    last = 400 + n,
                ));
                expected.push(row);
            }
        }
        db.execute_script(&script).await.unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let survived = db
            .query_all(
                "SELECT id || '|' || channel || '|' || kind || '|' || binding_ref || '|' ||
                        conversation || '|' || job_id || '|' || rendered_text || '|' || rendering
                        || '|' || options_json || '|' || status || '|' || provider_guid || '|' ||
                        caption_guid || '|' || created_at || '|' || sent_at || '|' || resolved_at
                        || '|' || last_error || '|' || attempts || '|' || next_attempt_at || '|' ||
                        last_attempt_at
                   FROM channel_outbound ORDER BY created_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(survived, expected);
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM channel_outbound WHERE read_at IS NOT NULL"
            )
            .await,
            0
        );

        db.execute_script(
            "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, rendered_text,
               rendering, status, created_at)
             VALUES ('op', 'imessage', 'operator', 'operator:m1', 'imessage:+1555', 'hi', 'text',
               'pending', 999);",
        )
        .await
        .unwrap();
        assert!(db
            .execute_script(
                "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation,
                   rendered_text, rendering, status, created_at)
                 VALUES ('bogus', 'imessage', 'bogus', 'b', 'imessage:+1555', 'x', 'text',
                   'pending', 1);",
            )
            .await
            .is_err());

        for index in [
            "idx_channel_outbound_status_created",
            "idx_channel_outbound_provider_guid",
            "idx_channel_outbound_caption_guid",
            "idx_channel_outbound_conversation",
            "operator_messages_project",
            "operator_messages_sender",
            "operator_messages_headline",
            "operator_messages_waiting",
        ] {
            assert_eq!(
                count(
                    &db,
                    &format!(
                        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'"
                    )
                )
                .await,
                1,
                "{index} exists"
            );
        }
    }

    #[tokio::test]
    async fn decision_feedback_preserves_seeded_ambient_labels_and_cursor() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("decision-feedback.turso.db"))
            .await
            .unwrap();
        let name = "route_decision_feedback";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("feedback migration");
        MigrationRunner::new(before).run(&db).await.unwrap();
        db.execute_script(
            "INSERT INTO ambient_routing_feedback
             (id,project_key,event_id,recipient_thread,outcome,pick,probability,measured_by,revision,picks_json,addresses_from,verdict,reroute_to,note,labelled_by,first_labelled_at,labelled_at,engaged,engaged_by,engagement_checked_at,event_at,swept_at)
             VALUES (41,'cairn',7,'cairn://p/cairn/devops','admitted','devops',0.9,'native','rev','[]','firings','reroute','cairn://p/cairn/docs','note','operator',10,20,1,'cairn://p/cairn/docs',30,1,2),
                    (42,'cairn',8,NULL,'below_threshold',NULL,NULL,NULL,NULL,NULL,'none',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,31,3,4);
             INSERT INTO ambient_routing_feedback_cursor VALUES (1,99);"
        ).await.unwrap();
        MigrationRunner::new(vec![target]).run(&db).await.unwrap();
        let row = super::super::route_feedback::get(&db, 41)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                row.route_id.as_str(),
                row.decision_node.as_str(),
                row.question.as_str(),
                row.source.as_str()
            ),
            ("ambient-channel", "pick", "thread", "channel_message")
        );
        assert_eq!(
            (
                row.event_id,
                row.probability,
                row.first_labelled_at,
                row.labelled_at,
                row.engaged,
                row.engagement_checked_at
            ),
            (7, Some(0.9), Some(10), Some(20), Some(true), Some(30))
        );
        assert_eq!(
            (
                row.verdict.as_deref(),
                row.note.as_deref(),
                row.revision.as_deref(),
                row.reroute_to.as_deref(),
                row.labelled_by.as_deref()
            ),
            (
                Some("reroute"),
                Some("note"),
                Some("rev"),
                Some("cairn://p/cairn/docs"),
                Some("operator")
            )
        );
        let refused = super::super::route_feedback::get(&db, 42)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refused.question_text, None);
        assert_eq!(refused.recipient_thread, None);
        assert_eq!(refused.outcome, "below_threshold");
        assert_eq!(
            super::super::route_feedback::sweep_cursor(&db)
                .await
                .unwrap(),
            99
        );
        assert_eq!(count(&db,"SELECT COUNT(*) FROM sqlite_master WHERE name IN ('ambient_routing_feedback','ambient_routing_feedback_cursor')").await,0);
    }

    #[tokio::test]
    async fn retiring_channel_following_drops_follows_and_keeps_every_inbound_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-following.turso.db"))
            .await
            .unwrap();
        let name = "retire_channel_following";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("retire_channel_following is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        db.execute_script(
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, followed_at, cursor_rowid, suppressed_updates,
               selected_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/1', 'follow', 7, 100, 42, 3, 150),
                    ('imessage', 'imessage:legacy', 'cairn://p/cairn/2', 'follow', 7, 110, 0, 0, NULL),
                    ('discord', 'discord:g/c1', 'cairn://p/cairn/general', 'structural', 15, 200, 0, 0, NULL),
                    ('discord', 'discord:g/c2', 'cairn://p/cairn', 'ambient', 8, 300, 0, 0, NULL);
             INSERT INTO channel_inbound(id, channel, provider_guid, sender, text, received_at,
               acknowledged_at, rejection_reason, conversation, target_uri, binding_kind,
               addressed_by, message_guid)
             VALUES ('i1', 'imessage', 'g1', '+1555', 'via follow', 10, 11, NULL,
                       'imessage:+1555', 'cairn://p/cairn/1', 'follow', NULL, 'm1'),
                    ('i2', 'discord', 'g2', 'u1', 'structural', 20, NULL, NULL,
                       'discord:g/c1', 'cairn://p/cairn/general', 'structural', NULL, NULL),
                    ('i3', 'discord', 'g3', 'u1', 'ambient', 30, 31, NULL,
                       'discord:g/c2', 'cairn://p/cairn/general', 'ambient', '@general', 'm3'),
                    ('i4', 'discord', 'g4', 'u2', 'unbound', 40, NULL, 'unbound_conversation',
                       'discord:g/c3', NULL, 'none', NULL, NULL),
                    ('i5', 'imessage', NULL, '+1555', 'legacy', 50, NULL, NULL,
                       NULL, NULL, NULL, NULL, NULL);",
        )
        .await
        .unwrap();

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let bindings = db
            .query_all(
                "SELECT provider || '|' || conversation || '|' || target_uri || '|' ||
                        binding_kind || '|' || message_classes || '|' || bound_at
                   FROM channel_conversation_binding ORDER BY bound_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            bindings,
            [
                "discord|discord:g/c1|cairn://p/cairn/general|structural|15|200",
                "discord|discord:g/c2|cairn://p/cairn|ambient|8|300",
            ]
        );

        let inbound = db
            .query_all(
                "SELECT id || '|' || channel || '|' || COALESCE(provider_guid, '-') || '|' ||
                        sender || '|' || text || '|' || received_at || '|' ||
                        COALESCE(acknowledged_at, '-') || '|' || COALESCE(rejection_reason, '-')
                        || '|' || COALESCE(conversation, '-') || '|' || COALESCE(target_uri, '-')
                        || '|' || COALESCE(binding_kind, '-') || '|' || COALESCE(addressed_by, '-')
                        || '|' || COALESCE(message_guid, '-')
                   FROM channel_inbound ORDER BY received_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            inbound,
            [
                "i1|imessage|g1|+1555|via follow|10|11|-|imessage:+1555|cairn://p/cairn/1|none|-|m1",
                "i2|discord|g2|u1|structural|20|-|-|discord:g/c1|cairn://p/cairn/general|structural|-|-",
                "i3|discord|g3|u1|ambient|30|31|-|discord:g/c2|cairn://p/cairn/general|ambient|@general|m3",
                "i4|discord|g4|u2|unbound|40|-|unbound_conversation|discord:g/c3|-|none|-|-",
                "i5|imessage|-|+1555|legacy|50|-|-|-|-|-|-|-",
            ]
        );

        db.execute_script(
            "INSERT INTO channel_inbound(id, channel, sender, text, received_at, rejection_reason,
               conversation, binding_kind)
             VALUES ('i6', 'imessage', '+1555', 'nowhere', 60, 'no_default_thread',
               'imessage:+1555', 'none');",
        )
        .await
        .unwrap();
        for refused in [
            "INSERT INTO channel_inbound(id, channel, sender, text, received_at, binding_kind)
             VALUES ('i7', 'imessage', '+1555', 'x', 70, 'follow');",
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/3', 'follow', 7, 400);",
            "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('discord', 'discord:g/c4', 'cairn://p/cairn', 'ambient', 7, 400);",
        ] {
            assert!(db.execute_script(refused).await.is_err(), "{refused}");
        }

        let index_count = |index: &str| {
            format!("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'")
        };
        assert_eq!(
            count(&db, &index_count("channel_conversation_binding_focus")).await,
            0
        );
        for index in [
            "channel_conversation_binding_structural",
            "channel_conversation_binding_ambient",
            "idx_channel_binding_target",
            "idx_channel_inbound_received",
            "idx_channel_inbound_target",
            "idx_channel_inbound_conversation",
        ] {
            assert_eq!(count(&db, &index_count(index)).await, 1, "{index} exists");
        }
    }

    #[tokio::test]
    async fn queue_placement_retirement_conserves_pushes_and_retires_pending_legacy_bundles() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-retire.turso.db"))
            .await
            .unwrap();
        let name = "queue_placement_retirement";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("queue_placement_retirement is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        const S_PEND: &str =
            r#"{"text":"A: queued 1","placements":[{"issue":"cairn://p/prj/1","position":1}]}"#;
        const S_DELIV: &str =
            r#"{"text":"B: queued 2","placements":[{"issue":"cairn://p/prj/2","position":2}]}"#;
        const L_PEND: &str = r#"{"text":"C: queued 3"}"#;
        const L_DELIV: &str = r#"{"text":"D: queued 4"}"#;
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1), ('j2', 'p', 'running', 1, 1);
             INSERT INTO branch_conflict_episodes(id, project_id, branch, source_head, base_head,
               paths_json, delivery, message_key, reason, created_at)
               VALUES ('e1', 'p', 'b', 'h1', 'h0', '[]', 'queued', 'conflict-episode:e1', 'waiting', 1);
             INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\",
               created_at, delivered_event_id, fingerprint, retired_at, retirement_reason, generation)
             VALUES ('s-pend', 'j1', '{S_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 10, NULL, 'fp-s', NULL, NULL, 3),
                    ('s-deliv', 'j1', '{S_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 11, 'ev-s', 'fp-sd', NULL, NULL, 2),
                    ('l-pend', 'j2', '{L_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 12, NULL, 'fp-l', NULL, NULL, 5),
                    ('l-deliv', 'j2', '{L_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 13, 'ev-l', 'fp-ld', NULL, NULL, 4),
                    ('r-old', 'j1', 'cairn://p/prj/3', 'wake', 'event', 'review:cairn://p/prj/3', 14, NULL, NULL, 77, 'review_resolved', 1),
                    ('c-conf', 'j1', 'cairn://p/prj/b', 'wake', 'event', 'direct:reconcile:conflict-episode:e1', 15, NULL, NULL, NULL, NULL, 1),
                    ('u-pend', 'j2', 'not json', 'passive', 'turn', 'queue-placement:thread:t3', 16, NULL, 'fp-u', NULL, NULL, 1);"
        ))
        .await
        .unwrap();
        assert!(
            db.execute_script(
                "UPDATE attention_pushes SET retired_at = 1, retirement_reason = 'queue_placement_settled'
                 WHERE id = 's-pend';"
            )
            .await
            .is_err(),
            "the reason is new with this migration"
        );
        let indexes = "SELECT name FROM sqlite_master WHERE type = 'index'
                         AND name LIKE 'idx_attention_pushes_%' ORDER BY name";
        let indexes_before = db.query_all(indexes, (), |row| row.text(0)).await.unwrap();
        let migrated_from = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        let survived = db
            .query_all(
                "SELECT id || '|' || recipient || '|' || content_ref || '|' || wake || '|' ||
                        boundary || '|' || \"key\" || '|' || created_at || '|' ||
                        COALESCE(delivered_event_id, '-') || '|' || COALESCE(fingerprint, '-')
                        || '|' || COALESCE(retirement_reason, '-') || '|' || generation
                   FROM attention_pushes ORDER BY created_at",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            survived,
            [
                format!("s-pend|j1|{S_PEND}|passive|turn|queue-placement:thread:t1|10|-|fp-s|-|3"),
                format!("s-deliv|j1|{S_DELIV}|passive|turn|queue-placement:thread:t2|11|ev-s|fp-sd|-|2"),
                format!("l-pend|j2|{L_PEND}|passive|turn|queue-placement:thread:t1|12|-|-|queue_placement_settled|5"),
                format!("l-deliv|j2|{L_DELIV}|passive|turn|queue-placement:thread:t2|13|ev-l|fp-ld|-|4"),
                "r-old|j1|cairn://p/prj/3|wake|event|review:cairn://p/prj/3|14|-|-|review_resolved|1".to_string(),
                "c-conf|j1|cairn://p/prj/b|wake|event|direct:reconcile:conflict-episode:e1|15|-|-|-|1".to_string(),
                "u-pend|j2|not json|passive|turn|queue-placement:thread:t3|16|-|fp-u|-|1".to_string(),
            ]
        );
        let retired = db
            .query_all(
                format!(
                    "SELECT id || '|' || CASE WHEN retired_at >= {migrated_from} THEN 'now' ELSE retired_at END
                       FROM attention_pushes WHERE retired_at IS NOT NULL ORDER BY id"
                ),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(retired, ["l-pend|now", "r-old|77"]);

        assert_eq!(
            db.query_all(indexes, (), |row| row.text(0)).await.unwrap(),
            indexes_before
        );
        assert_eq!(
            indexes_before,
            [
                "idx_attention_pushes_delivered_event",
                "idx_attention_pushes_key",
                "idx_attention_pushes_recipient",
                "idx_attention_pushes_supersede",
            ]
        );
        for (index, column, value, ids) in [
            ("delivered_event", "delivered_event_id", "ev-l", "l-deliv"),
            (
                "key",
                "\"key\"",
                "queue-placement:thread:t1",
                "l-pend,s-pend",
            ),
            ("recipient", "recipient", "j2", "l-deliv,l-pend,u-pend"),
        ] {
            let found = db
                .query_all(
                    format!(
                        "SELECT id FROM attention_pushes INDEXED BY idx_attention_pushes_{index}
                          WHERE {column} = '{value}' ORDER BY id"
                    ),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(found.join(","), ids, "idx_attention_pushes_{index}");
        }
        let push = |id: &str, recipient: &str, key: &str| {
            format!(
                "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\", created_at)
                 VALUES ('{id}', '{recipient}', 'x', 'passive', 'turn', '{key}', 20);"
            )
        };
        assert!(
            db.execute_script(push("dup", "j1", "queue-placement:thread:t1"))
                .await
                .is_err(),
            "the pending structured push still holds its supersession slot"
        );
        db.execute_script(push("republish", "j2", "queue-placement:thread:t1"))
            .await
            .unwrap();

        db.execute_script(
            "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'queue_placement_settled'
             WHERE id = 's-pend';",
        )
        .await
        .unwrap();
        for refused in [
            "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'bogus' WHERE id = 'u-pend';",
            "UPDATE attention_pushes SET retirement_reason = 'queue_placement_settled' WHERE id = 'u-pend';",
        ] {
            assert!(db.execute_script(refused).await.is_err(), "{refused}");
        }

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger'
                   AND name = 'branch_conflict_episode_consumed' AND tbl_name = 'attention_pushes'"
            )
            .await,
            1
        );
        db.execute_script(
            "UPDATE attention_pushes SET delivered_event_id = 'ev-c' WHERE id = 'c-conf';",
        )
        .await
        .unwrap();
        assert_eq!(
            text(
                &db,
                "SELECT delivery || '|' || COALESCE(reason, '-') FROM branch_conflict_episodes WHERE id = 'e1'"
            )
            .await
            .as_deref(),
            Some("delivered|-")
        );
    }

    #[tokio::test]
    async fn queue_placements_plain_rowid_conserves_placements_and_leaves_sqlite_sequence() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-rowid.turso.db"))
            .await
            .unwrap();
        let name = "queue_placements_plain_rowid";
        let before = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect::<Vec<_>>();
        let target = TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("queue_placements_plain_rowid is in the private lineage");
        MigrationRunner::new(before).run(&db).await.unwrap();

        db.execute_script(
            "INSERT INTO queue_placements(sequence, id, project_id, owner_key, execution_id,
               membership_id, job_id, generation, status, context_version, scorer, scorer_version,
               reason, application_key, applied_at, created_at, payload, terminal_at, archive_hash)
             VALUES (3, 'p-applied', 'prj', 'thread:t', 'e1', 'm1', 'j1', 2, 'applied', 'v2',
                     'pairwise', 1, 'Ranked by pairwise v1', 'j1:e1', 40, 30, '{\"rank\":2}', NULL, NULL),
                    (7, 'p-archived', 'prj', 'thread:t', 'e1', 'm0', 'j0', 1, 'applied', 'v1',
                     'demand', 1, 'demand', 'demand:e1', 20, 10, '{}', 50, 'hash-1'),
                    (12, 'p-provisional', 'prj', 'thread:t', 'e2', 'm2', 'j2', 0, 'provisional', '',
                     'pairwise', 1, '', NULL, NULL, 60, '{\"forecast\":{}}', NULL, NULL);
             INSERT INTO queue_placements(id) VALUES ('p-defaults');",
        )
        .await
        .unwrap();
        let sequenced = "SELECT COUNT(*) FROM sqlite_sequence WHERE name = 'queue_placements'";
        assert_eq!(count(&db, sequenced).await, 1, "AUTOINCREMENT before");

        let rows = "SELECT json_array(sequence, id, project_id, owner_key, execution_id,
                      membership_id, job_id, generation, status, context_version, scorer,
                      scorer_version, reason, application_key, applied_at, created_at, payload,
                      terminal_at, archive_hash)
                      FROM queue_placements ORDER BY sequence";
        let columns = "SELECT json_array(cid, name, type, \"notnull\", dflt_value, pk)
                         FROM pragma_table_info('queue_placements') ORDER BY cid";
        let indexes = "SELECT name || '|' || COALESCE(sql, '-') FROM sqlite_master
                         WHERE type = 'index' AND tbl_name = 'queue_placements' ORDER BY name";
        let triggers = "SELECT COUNT(*) FROM sqlite_master
                          WHERE type = 'trigger' AND tbl_name = 'queue_placements'";
        let all = |sql: &'static str| {
            let db = &db;
            async move { db.query_all(sql, (), |row| row.text(0)).await.unwrap() }
        };
        let (rows_before, columns_before, indexes_before) =
            (all(rows).await, all(columns).await, all(indexes).await);
        assert_eq!(rows_before.len(), 4);
        assert_eq!(count(&db, triggers).await, 0);

        MigrationRunner::new(vec![target]).run(&db).await.unwrap();

        assert_eq!(
            all(rows).await,
            rows_before,
            "every row and sequence survives"
        );
        assert_eq!(all(columns).await, columns_before, "same columns");
        assert_eq!(all(indexes).await, indexes_before, "same indexes");
        assert_eq!(count(&db, triggers).await, 0);
        assert_eq!(
            indexes_before
                .iter()
                .filter(|index| index.starts_with("idx_"))
                .count(),
            7,
            "{indexes_before:?}"
        );
        let table_sql = text(
            &db,
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'queue_placements'",
        )
        .await
        .unwrap();
        assert!(
            !table_sql.to_uppercase().contains("AUTOINCREMENT"),
            "{table_sql}"
        );
        assert_eq!(
            count(&db, sequenced).await,
            0,
            "the rebuild leaves no counter"
        );

        for duplicate in [
            "INSERT INTO queue_placements(id) VALUES ('p-applied')",
            "INSERT INTO queue_placements(id, application_key) VALUES ('p-dup-key', 'j1:e1')",
        ] {
            assert!(db.execute_script(duplicate).await.is_err(), "{duplicate}");
        }
        db.execute_script(
            "INSERT INTO queue_placements(id) VALUES ('p-new');
             INSERT OR IGNORE INTO queue_placements(id) VALUES ('p-new');",
        )
        .await
        .unwrap();
        assert_eq!(
            count(
                &db,
                "SELECT (SELECT sequence FROM queue_placements WHERE id = 'p-new')
                      > (SELECT MAX(sequence) FROM queue_placements WHERE id <> 'p-new')"
            )
            .await,
            1,
            "a new placement sorts after every surviving one"
        );
        assert_eq!(count(&db, sequenced).await, 0, "inserts take no counter");
        for (index, sql, ids) in [
            (
                "job",
                "WHERE job_id = 'j1' AND status = 'applied'",
                "p-applied",
            ),
            (
                "membership",
                "WHERE execution_id = 'e1'",
                "p-applied,p-archived",
            ),
            (
                "archive",
                "WHERE terminal_at IS NULL AND archive_hash IS NULL AND id LIKE 'p-%'",
                "p-applied,p-defaults,p-new,p-provisional",
            ),
        ] {
            let found = db
                .query_all(
                    format!(
                        "SELECT id FROM queue_placements INDEXED BY idx_queue_placements_{index}
                           {sql} ORDER BY id"
                    ),
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(found.join(","), ids, "idx_queue_placements_{index}");
        }
    }
}

#[cfg(test)]
mod publication_triggers_migration_tests {
    use super::*;
    use crate::storage::{
        migrated_test_db, run_integrity_sweep, IntegritySweepOutcome, LocalDb, MigrationRunner,
        RowExt,
    };

    const REDEFINED_BY_0455: [&str; 3] = [
        "publications_identity_immutable",
        "publication_legs_shadow_never_uploads_insert",
        "publication_legs_shadow_never_uploads_update",
    ];

    const TRIGGERS_AS_0438_WROTE_THEM: &str = "
        DROP TRIGGER publications_identity_immutable;
        DROP TRIGGER publication_legs_shadow_never_uploads_insert;
        DROP TRIGGER publication_legs_shadow_never_uploads_update;
        CREATE TRIGGER publications_identity_immutable
        BEFORE UPDATE OF id, project_id, kind, trigger, requested_by, force_targets_json, tool, mode, created_at
        ON publications
        BEGIN
            SELECT RAISE(ABORT, 'a publication''s identity is immutable');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_insert
        BEFORE INSERT ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_update
        BEFORE UPDATE OF artifact_location ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;";

    async fn trigger_sql(db: &LocalDb, name: &'static str) -> Vec<String> {
        db.query_all(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1 ORDER BY rowid",
            (name,),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn the_0455_publication_triggers_replace_the_0438_text() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.keep().join("publication-triggers.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "publication_triggers_reasserted")
            .expect("the reassertion is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO publications(id, project_id, kind, trigger, mode, state, created_at)
             VALUES ('p', 'prj', 'executor', 'merge', 'live', 'running', 1)",
        )
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        let fresh = migrated_test_db("publication-triggers-fresh").await;
        for name in REDEFINED_BY_0455 {
            let created = trigger_sql(&fresh, name).await;
            assert_eq!(created.len(), 1, "a fresh chain records {name} once");
            assert_eq!(
                trigger_sql(&db, name).await,
                created,
                "{name} is recorded once, with the text a fresh chain gives it"
            );
        }
        let refused = db
            .execute(
                "UPDATE publications SET live_targets_json = '[\"x\"]' WHERE id = 'p'",
                (),
            )
            .await
            .expect_err("live_targets_json is part of a publication's identity");
        assert!(
            refused.to_string().contains("identity is immutable"),
            "{refused}"
        );
        let refused = db
            .execute(
                "INSERT INTO publication_legs(publication_id, target, leg, seq, builder_kind, state, mode, artifact_location)
                 VALUES ('p', 't', 'publish', 1, 'fleet', 'running', 'shadow', 's3://bucket/key')",
                (),
            )
            .await
            .expect_err("a shadow leg of a live publication uploads nothing");
        assert!(
            refused.to_string().contains("a shadow leg never uploads"),
            "{refused}"
        );
    }

    // WHY: on Turso before a999ec53e this boot left all three triggers listed twice in the
    // main file (turso#9284). Only a reopen shows it: until then the engine lists its
    // in-memory rows.
    #[tokio::test]
    async fn a_fold_after_a_table_rebuild_deletes_the_triggers_a_later_migration_dropped() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("rebuild-then-drop.db");
        let at = |name: &str| {
            TURSO_MIGRATIONS
                .iter()
                .position(|migration| migration.name() == name)
                .unwrap()
        };
        let boots = [at("channel_reply"), at("publication_live_legs") + 1];
        for end in boots {
            let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
            MigrationRunner::new(TURSO_MIGRATIONS[..end].to_vec())
                .run(&db)
                .await
                .unwrap();
            let report = db
                .checkpoint(
                    3,
                    std::time::Duration::from_millis(20),
                    crate::storage::DrainBudget::fixed(std::time::Duration::from_millis(200)),
                )
                .await
                .unwrap();
            assert_eq!(report.error, None);
        }
        let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
        let duplicated = db
            .query_all(
                "SELECT name FROM sqlite_schema GROUP BY type, name HAVING count(*) > 1",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(duplicated.is_empty(), "{duplicated:?}");
    }

    #[tokio::test]
    async fn the_integrity_sweep_reports_a_trigger_the_chain_would_not_create() {
        let db = migrated_test_db("stale-trigger-sweep").await;
        db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
            .await
            .unwrap();
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
            (),
        )
        .await
        .unwrap();

        let IntegritySweepOutcome::SchemaDrift(findings) = run_integrity_sweep(&db).await.unwrap()
        else {
            panic!("a stale trigger is schema drift");
        };
        assert_eq!(findings.len(), REDEFINED_BY_0455.len(), "{findings:#?}");
        for name in REDEFINED_BY_0455 {
            assert!(
                findings
                    .iter()
                    .any(|finding| finding.starts_with(&format!("trigger {name} is stale: "))),
                "{name} is reported: {findings:#?}"
            );
        }
    }

    #[tokio::test]
    async fn reseed_boundary_edit_repair_narrows_only_its_row() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.path().join("reseed-boundary.turso.db"))
            .await
            .unwrap();
        let name = "repair_reseed_boundary_edit";
        let before: Vec<_> = TURSO_MIGRATIONS
            .iter()
            .take_while(|migration| migration.name() != name)
            .copied()
            .collect();
        let migration = *TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .unwrap();
        MigrationRunner::new(before).run(&db).await.unwrap();
        const MESSAGE: &str = "f60b06d8-1a92-4935-bd30-d7a1990f2811";
        const BOUNDARY: &str = "5682dcf0-b018-493f-8adc-54bfd090ea8a";
        let bad_suffix = format!("[\"{MESSAGE}\",\"{BOUNDARY}\"]");
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);",
        )
        .await
        .unwrap();
        for (id, key, revision, suffix) in [
            (
                "aadb8909-f0bb-4319-86a1-3125f58f0e64",
                "k1",
                1,
                bad_suffix.as_str(),
            ),
            ("other", "k2", 2, bad_suffix.as_str()),
        ] {
            db.execute(
                "INSERT INTO message_replacements
                 (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
                  target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
                  cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
                  new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at)
                 VALUES (?1,'j',?2,'{}',0,0,'delivery',0,'turn','s','{}',?3,0,?4,'{}','installed',
                         ?2,?2,?2,?2,?5,1)",
                crate::turso::params![id, key, MESSAGE, suffix, revision],
            )
            .await
            .unwrap();
        }
        MigrationRunner::new(vec![migration])
            .run(&db)
            .await
            .unwrap();

        let suffixes = db
            .query_all(
                "SELECT id, abandoned_event_ids FROM message_replacements ORDER BY installed_revision",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            suffixes,
            vec![
                (
                    "aadb8909-f0bb-4319-86a1-3125f58f0e64".to_string(),
                    format!("[\"{MESSAGE}\"]")
                ),
                ("other".to_string(), bad_suffix.clone()),
            ]
        );
        let refused = db
            .execute(
                "UPDATE message_replacements SET abandoned_event_ids = '[]'
                 WHERE id = 'aadb8909-f0bb-4319-86a1-3125f58f0e64'",
                (),
            )
            .await
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("replacement terminal metadata is immutable"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn backup_destinations_keep_old_rows_and_the_journal_immutable() {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(temp.keep().join("destinations.db"))
            .await
            .unwrap();
        let at = TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == "backup_destinations")
            .expect("the backup destinations migration is registered");
        MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
            .run(&db)
            .await
            .unwrap();
        let journal = "INSERT INTO storage_settings_events (id, section, act_type, raised, \
             from_descriptor, to_descriptor, verification_level, verification_method, \
             actor_principal_json, appearance_snapshot_json, installation_id, outcome, created_at)";
        db.execute_script(format!(
            "INSERT INTO backup_runs (stream, subject, trigger, started_at, outcome)
               VALUES ('db', 'cairn.db', 'schedule', 1, 'ok');
             {journal} VALUES
               (7, 'backend', NULL, 0, 'local', 'local', 'operator_credential', NULL, '{{}}', '{{}}', 'd', 'applied', 1),
               (8, 'backup', 'storage.backup.reduce', 1, 'a', 'b', 'local_user_verification',
                'device_owner_authentication', '{{}}', '{{}}', 'd', 'applied', 2);"
        ))
        .await
        .unwrap();

        MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
            .run(&db)
            .await
            .unwrap();

        assert_eq!(
            db.query_opt_text("SELECT destination FROM backup_runs", ())
                .await
                .unwrap()
                .as_deref(),
            Some("default")
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM storage_settings_events \
                 WHERE id IN (7, 8) AND destination_id IS NULL",
                ()
            )
            .await
            .unwrap(),
            Some(2)
        );
        for id in [7, 8] {
            for sql in [
                "UPDATE storage_settings_events SET to_descriptor = 'x' WHERE id = ?1",
                "UPDATE storage_settings_events SET destination_id = 'x' WHERE id = ?1",
                "DELETE FROM storage_settings_events WHERE id = ?1",
            ] {
                assert!(db.execute(sql, (id,)).await.is_err(), "{id}: {sql}");
            }
        }
        assert!(
            db.execute(
                "INSERT INTO storage_settings_events (section, raised, from_descriptor, \
                 to_descriptor, verification_level, actor_principal_json, \
                 appearance_snapshot_json, installation_id, created_at) \
                 VALUES ('destination', 0, 'a', 'b', 'operator_credential', '{}', '{}', 'd', 3)",
                (),
            )
            .await
            .is_err(),
            "a destination row names its destination"
        );
        db.execute(
            "INSERT INTO storage_settings_events (id, section, destination_id, raised, \
             from_descriptor, to_descriptor, verification_level, actor_principal_json, \
             appearance_snapshot_json, installation_id, created_at) \
             VALUES (9, 'destination', 'nas', 0, 'a', 'b', 'operator_credential', '{}', '{}', 'd', 3)",
            (),
        )
        .await
        .unwrap();
        assert!(db
            .execute(
                "UPDATE storage_settings_events SET destination_id = 'x', outcome = 'applied' \
                 WHERE id = 9",
                (),
            )
            .await
            .is_err());
        db.execute(
            "UPDATE storage_settings_events SET outcome = 'applied' WHERE id = 9",
            (),
        )
        .await
        .unwrap();
        for sql in [
            "UPDATE storage_settings_events SET outcome = 'aborted' WHERE id = 9",
            "UPDATE storage_settings_events SET destination_id = 'x' WHERE id = 9",
            "DELETE FROM storage_settings_events WHERE id = 9",
        ] {
            assert!(db.execute(sql, ()).await.is_err(), "{sql}");
        }
    }
}
