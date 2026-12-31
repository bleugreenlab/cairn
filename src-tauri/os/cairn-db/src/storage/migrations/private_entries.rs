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

macro_rules! private_held_publications {
    () => {
        migration!("0259_held_publications")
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

macro_rules! private_thread_read_positions {
    () => {
        migration!("0200_thread_read_positions")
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

macro_rules! private_canonicalize_uri_identity_columns {
    () => {
        migration!("0175_canonicalize_uri_identity_columns")
    };
}

macro_rules! private_lowercase_project_routes {
    () => {
        migration!("0174_lowercase_project_routes")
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

macro_rules! private_channel_thread_state {
    () => {
        migration!("0144_channel_thread_state")
    };
}

macro_rules! private_write_replay_ledger {
    () => {
        migration!("0128_write_replay_ledger")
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
