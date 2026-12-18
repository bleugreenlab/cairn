//! The two lists the plan audit is held to: the tables whose rows carry a blob
//! large enough that walking them is a defect, and every trigger the migrations
//! create.
//!
//! Both are audited against `sqlite_master` the way `TABLE_RETENTION` is
//! (`plan_audit::tests`): an entry naming nothing fails, and so does a trigger
//! nobody declared. Adding a trigger is therefore a visible decision, made
//! here, beside the reason its body stays keyed to the row that fired it.

/// A table whose rows overflow, and the columns that make them do so.
///
/// Column positions are read from the schema, never declared: `ALTER TABLE ADD
/// COLUMN` appends after the blob, which is how `executions.released_at` and
/// `lifecycle` came to sit after `snapshot` (cairn/5894).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WideRowTable {
    pub table: &'static str,
    /// The large columns. The first of them, by position, is where a row read
    /// starts walking the overflow chain.
    pub blob_columns: &'static [&'static str],
    pub reason: &'static str,
}

const fn wide(
    table: &'static str,
    blob_columns: &'static [&'static str],
    reason: &'static str,
) -> WideRowTable {
    WideRowTable {
        table,
        blob_columns,
        reason,
    }
}

/// Every table a statement must not walk.
pub const WIDE_ROW_TABLES: &[WideRowTable] = &[
    wide(
        "executions",
        &["snapshot"],
        "the execution snapshot, ~158 KB per row on the 11-02 clone (cairn/5894)",
    ),
    wide(
        "events",
        &["data", "data_blob"],
        "every event body; the largest table in the database",
    ),
    wide(
        "agent_waits",
        &["condition_json", "resolution_json"],
        "durable-suspend state, read row by row by the 11-02 scheduler (cairn/5866)",
    ),
    wide(
        "check_result_cache",
        &["target_results_json"],
        "cached per-target check verdicts",
    ),
    wide(
        "session_skyline_cache_chunks",
        &["bars_json"],
        "128 of a session's rendered skyline bars per row",
    ),
    wide("artifacts", &["data"], "artifact bodies"),
    wide(
        "artifact_content",
        &["data"],
        "content-addressed artifact bodies",
    ),
    wide(
        "message_stream_chunks",
        &["data"],
        "streamed message chunk bodies",
    ),
    wide("delegated_packets", &["spec"], "delegation packet specs"),
    wide(
        "execution_history",
        &["pack", "pack_idx"],
        "an execution's packed event history and its index",
    ),
    wide("archival_blobs", &["content"], "archived blob bodies"),
    wide("cas_cache", &["content"], "content-addressed cache bodies"),
    wide(
        "prepared_ordinary_launches",
        &["prompt"],
        "a prepared launch's prompt, walked by the reaper on 11-02 (cairn/5864)",
    ),
    wide(
        "prepared_runtime_calls",
        &["prepared_json"],
        "a prepared runtime call, walked by the reaper on 11-02 (cairn/5864)",
    ),
    wide(
        "runtime_admission_requests",
        &["claim_json"],
        "an admission request's resource claim (cairn/5864)",
    ),
    wide(
        "pr_resolution_attributions",
        &["lane_snapshot"],
        "the check-lane snapshot an attribution was made against (cairn/5585 census)",
    ),
    wide(
        "codemap_cache",
        &["codemap_json"],
        "rendered code maps (cairn/5585 census)",
    ),
    wide(
        "check_transport_payloads",
        &["payload_json"],
        "a write wave's launch transport, up to ~3 MB with the executor bundle (cairn/8783)",
    ),
    wide(
        "effect_outbox",
        &["payload_json"],
        "effect payloads; building an index over them took 39 s on the 10-30 clone",
    ),
];

/// The registry entry for `table`, if it is wide.
pub fn wide_row_table(table: &str) -> Option<&'static WideRowTable> {
    WIDE_ROW_TABLES.iter().find(|entry| entry.table == table)
}

/// A trigger the migrations create, and why its body is keyed to the row that
/// fired it. The trigger sweep (`every_trigger_body_seeks`) is what holds the
/// reason true.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuditedTrigger {
    pub trigger: &'static str,
    pub table: &'static str,
    pub reason: &'static str,
}

const fn trigger(
    trigger: &'static str,
    table: &'static str,
    reason: &'static str,
) -> AuditedTrigger {
    AuditedTrigger {
        trigger,
        table,
        reason,
    }
}

const SEARCH_OUTBOX: &str = "queues one search_outbox row for the written row; reads no table";
const IMMUTABLE: &str = "refuses the write with RAISE; reads no table";
const ADDRESS_NUMBER: &str = "creates its (kind, scope) address_counters row if absent and bumps it, both by primary key, then stamps the inserted row by its primary key (cairn/7650, cairn/7793)";
const ROW_CHECK: &str = "checks the written row's own columns with RAISE; reads no table";
const DISJOINT: &str =
    "probes the sibling table by its (observation_id, test_id) key, which a unique index serves";
const TOOL_ANALYTICS: &str = "upserts the invocation's hour bucket by its id and reads runs and jobs by primary key; the zero-count delete is scoped to that bucket (cairn/5907)";

/// Every trigger the migrations create.
pub const AUDITED_TRIGGERS: &[AuditedTrigger] = &[
    trigger("_cairn_intent_touch", "thread_intent",
        "stamps the changed row by its (thread_id,id) primary key"),
    trigger("_cairn_intent_singleton", "thread_intent",
        "probes the parent thread by its id primary key before protecting the singleton"),
    trigger("_cairn_journal_resolve", "thread_journal",
        "stamps the resolved row by its (thread_id,id) primary key"),
    trigger("_cairn_headlines_cap", "thread_headlines",
        "counts one thread's live range using _cairn_headlines_live (thread_id,until)"),
    trigger("_cairn_headlines_ref_insert", "thread_headlines", ROW_CHECK),
    trigger("_cairn_headlines_ref_update", "thread_headlines", ROW_CHECK),
    trigger("_cairn_headlines_until_insert", "thread_headlines", ROW_CHECK),
    trigger("_cairn_headlines_until_update", "thread_headlines", ROW_CHECK),
    trigger("check_result_cache_config_revision_insert", "check_result_cache", ROW_CHECK),
    trigger("check_result_cache_config_revision_update", "check_result_cache", ROW_CHECK),
    trigger("check_result_observations_config_revision_insert", "check_result_observations", ROW_CHECK),
    trigger("check_result_observations_config_revision_update", "check_result_observations", ROW_CHECK),
    trigger("check_result_workspace_aliases_immutable", "check_result_workspace_aliases", IMMUTABLE),
    trigger("check_result_workspace_aliases_source", "check_result_workspace_aliases",
        "probes the source observation by its id primary key before validating source and coordinate"),
    trigger("check_main_promotions_immutable", "check_main_promotions", IMMUTABLE),
    trigger("check_main_promotions_source", "check_main_promotions",
        "probes the source observation by its id primary key before validating its verdict and seal"),
    trigger("check_main_filtered_receipts_immutable", "check_main_filtered_receipts", IMMUTABLE),
    trigger("check_main_filtered_receipts_source", "check_main_filtered_receipts",
        "probes the source observation by its id primary key before validating its verdict and seal"),
    trigger("check_result_commit_aliases_source", "check_result_commit_aliases",
        "probes the source observation by its id primary key to reject known Workspace evidence"),
    trigger("branch_conflict_episode_consumed", "attention_pushes",
        "updates the consumed or reverted conflict episode by its unique message_key index"),
    trigger("check_requests_number", "check_requests", ADDRESS_NUMBER),
    trigger("check_result_observations_number", "check_result_observations", ADDRESS_NUMBER),
    trigger("messages_number", "messages", ADDRESS_NUMBER),
    trigger("merge_requests_prose_hold_resolved", "merge_requests",
        "updates the resolved row itself by its id primary key; reads no table"),
    trigger("run_batch_requests_number", "run_batch_requests", ADDRESS_NUMBER),
    trigger("runs_run_seq", "runs", ADDRESS_NUMBER),
    trigger("runs_run_seq_on_attach", "runs", ADDRESS_NUMBER),
    trigger("jobs_delivery_first_completed", "jobs",
        "stamps the job's own first completion by its id primary key; reads no table"),
    trigger("turns_started_after_job_complete", "turns",
        "reads the turn's job by its id primary key and stamps the turn by its id primary key"),
    trigger("turns_started_after_job_complete_on_insert", "turns",
        "reads the turn's job by its id primary key and stamps the turn by its id primary key"),
    trigger("jobs_thread_session_pointer", "jobs",
        "stamps the session job on its thread by the thread's id primary key; reads no table"),
    trigger("operator_messages_number", "operator_messages", ADDRESS_NUMBER),
    trigger("requests_number", "requests", ADDRESS_NUMBER),
    trigger("main_incident_sources_immutable", "main_incident_sources", IMMUTABLE),
    trigger("main_incident_source_retention_guard", "check_result_observations",
        "probes pending sources by idx_main_incident_sources_observation_pending; ignores deletion until ack"),
    trigger("main_incident_source_enqueue", "check_result_observations",
        "enqueues one prospective main source by its (project_id,event_key) primary key; reads no table"),
    trigger("main_incidents_immutable", "main_incidents", IMMUTABLE),
    trigger("main_incident_fixes_immutable", "main_incident_fixes", IMMUTABLE),
    trigger("merge_queue_batches_identity_immutable", "merge_queue_batches", IMMUTABLE),
    trigger("merge_queue_batch_members_immutable", "merge_queue_batch_members", IMMUTABLE),
    trigger("merge_queue_incidents_identity_immutable", "merge_queue_incidents", IMMUTABLE),
    trigger("merge_queue_fixes_identity_immutable", "merge_queue_fixes", IMMUTABLE),
    trigger("merge_queue_fixes_settle_once", "merge_queue_fixes", IMMUTABLE),
    trigger("pr_submissions_identity_immutable", "pr_submissions", IMMUTABLE),
    trigger("pr_submissions_supersede_once", "pr_submissions", IMMUTABLE),
    trigger("message_replacements_terminal_stage", "message_replacements", IMMUTABLE),
    trigger("message_replacements_immutable_identity", "message_replacements", IMMUTABLE),
    trigger("message_replacements_immutable_terminal_metadata", "message_replacements", IMMUTABLE),
    trigger("operator_deliveries_immutable_source", "operator_deliveries", IMMUTABLE),
    trigger("queued_operator_invalidates_replacement", "queued_messages",
        "upserts the job's job_history_revisions row by its job_id primary key, then fails the job's one reserved replacement through the message_replacements_one_reserved partial unique index"),
    trigger("resolution_cleanups_cancelled_turn", "turns",
        "records one calls entry by resolution_cleanups' (kind,subject_id) primary key; reads no table"),
    trigger("wake_subscriptions_one_shots_end_with_resolution", "issues",
        "reads the issue's jobs by idx_jobs_issue_id; deletes their one-shots by idx_wake_subscriptions_job's job_id prefix"),
    trigger("wake_subscriptions_one_shots_end_with_fence", "executions",
        "reads the execution's jobs by idx_jobs_execution_id; deletes their one-shots by idx_wake_subscriptions_job's job_id prefix"),
    trigger("publications_settled_immutable", "publications", IMMUTABLE),
    trigger("publications_identity_immutable", "publications", IMMUTABLE),
    trigger("publications_dev_channel_desktop_only", "publications", ROW_CHECK),
    trigger("publications_stable_desktop_version", "publications", ROW_CHECK),
    trigger("publication_legs_terminal_immutable", "publication_legs", IMMUTABLE),
    trigger("publication_legs_mode_immutable", "publication_legs", IMMUTABLE),
    trigger("publication_legs_shadow_never_uploads_insert", "publication_legs", ROW_CHECK),
    trigger("publication_legs_shadow_never_uploads_update", "publication_legs", ROW_CHECK),
    trigger(
        "main_incident_evidence_immutable",
        "main_incident_evidence",
        IMMUTABLE,
    ),
    trigger(
        "main_incident_evidence_filed_immutable",
        "main_incident_evidence",
        IMMUTABLE,
    ),
    trigger("authorization_events_no_update", "authorization_events", IMMUTABLE),
    trigger("authorization_events_no_delete", "authorization_events", IMMUTABLE),
    trigger(
        "secret_store_escrow_events_no_update",
        "secret_store_escrow_events",
        IMMUTABLE,
    ),
    trigger(
        "secret_store_escrow_events_no_delete",
        "secret_store_escrow_events",
        IMMUTABLE,
    ),
    trigger("security_keys_material_immutable", "security_keys", ROW_CHECK),
    trigger("security_keys_state_forward", "security_keys", ROW_CHECK),
    trigger("security_keys_counter_monotonic", "security_keys", ROW_CHECK),
    trigger("security_keys_tombstones_kept", "security_keys", ROW_CHECK),
    trigger("security_key_events_no_update", "security_key_events", IMMUTABLE),
    trigger("security_key_events_no_delete", "security_key_events", IMMUTABLE),
    trigger("security_key_ceremonies_settle_once", "security_key_ceremonies", ROW_CHECK),
    trigger("security_key_ceremonies_consumed_in_time", "security_key_ceremonies", ROW_CHECK),
    trigger(
        "security_key_proofs_settle_consumed",
        "security_key_proofs",
        "reads the proof's ceremony by primary key before refusing a proof of any other challenge",
    ),
    trigger("security_key_proofs_no_update", "security_key_proofs", IMMUTABLE),
    trigger("security_key_proofs_kept", "security_key_proofs", IMMUTABLE),
    trigger(
        "security_key_effect_claims_claim_consumed",
        "security_key_effect_claims",
        "reads the claim's ceremony by primary key before refusing a claim of any other challenge",
    ),
    trigger(
        "security_key_effect_claims_settle_once",
        "security_key_effect_claims",
        ROW_CHECK,
    ),
    trigger("security_key_effect_claims_kept", "security_key_effect_claims", IMMUTABLE),
    trigger(
        "mac_key_forced_removals_settle_once",
        "mac_key_forced_removals",
        ROW_CHECK,
    ),
    trigger("mac_key_forced_removals_kept", "mac_key_forced_removals", IMMUTABLE),
    trigger("request_attempt_members_no_update", "request_attempt_members", IMMUTABLE),
    trigger("request_attempt_members_no_delete", "request_attempt_members", IMMUTABLE),
    trigger("request_attempt_inputs_immutable", "request_attempts", ROW_CHECK),
    trigger("request_attempts_no_delete", "request_attempts", IMMUTABLE),
    trigger("request_accepted_facts_no_update", "request_facts", "checks acceptance history by indexed cohort_id before refusing mutation of an accepted facts version"),
    trigger("request_accepted_facts_no_delete", "request_facts", "checks acceptance history by indexed cohort_id before refusing deletion of an accepted facts version"),
    trigger("request_receipts_no_update", "request_report_receipts", IMMUTABLE),
    trigger("request_receipts_no_delete", "request_report_receipts", IMMUTABLE),
    trigger("request_decline_immutable", "requests", ROW_CHECK),
    trigger("request_identity_no_delete", "requests", IMMUTABLE),
    trigger("search_artifacts_insert", "artifacts", SEARCH_OUTBOX),
    trigger("search_artifacts_update", "artifacts", SEARCH_OUTBOX),
    trigger("search_artifacts_delete", "artifacts", SEARCH_OUTBOX),
    trigger("search_events_insert", "events", SEARCH_OUTBOX),
    trigger("search_events_update", "events", SEARCH_OUTBOX),
    trigger("search_events_delete", "events", SEARCH_OUTBOX),
    trigger("reproject_operator_delivery_insert", "operator_deliveries", SEARCH_OUTBOX),
    trigger("reproject_operator_delivery_delete", "operator_deliveries", SEARCH_OUTBOX),
    trigger("reproject_operator_delivery_move", "operator_deliveries",
        "queues old and new carrier coordinates in search_outbox; reads no table"),
    trigger("search_operator_carrier_change", "events",
        "seeks operator_deliveries by the event_id prefix of its unique (event_id, item_ordinal) key before queueing the changed carrier"),
    trigger("search_issues_insert", "issues", SEARCH_OUTBOX),
    trigger("search_issues_update", "issues", SEARCH_OUTBOX),
    trigger("search_issues_delete", "issues", SEARCH_OUTBOX),
    trigger("search_issues_thread_edge", "issues", SEARCH_OUTBOX),
    trigger("search_comments_insert", "comments", SEARCH_OUTBOX),
    trigger("search_comments_update", "comments", SEARCH_OUTBOX),
    trigger("search_comments_delete", "comments", SEARCH_OUTBOX),
    trigger("search_messages_insert", "messages", SEARCH_OUTBOX),
    trigger("search_messages_update", "messages", SEARCH_OUTBOX),
    trigger("search_messages_delete", "messages", SEARCH_OUTBOX),
    trigger("search_issue_labels_insert", "issue_labels", SEARCH_OUTBOX),
    trigger("search_issue_labels_delete", "issue_labels", SEARCH_OUTBOX),
    trigger("search_labels_rename", "labels",
        "queues one search_outbox row per issue carrying the renamed label, seeking idx_issue_labels_label_id"),
    trigger("search_tenets_insert", "tenets", SEARCH_OUTBOX),
    trigger("search_tenets_update", "tenets", SEARCH_OUTBOX),
    trigger("search_tenets_delete", "tenets", SEARCH_OUTBOX),
    trigger("search_posts_insert", "posts", SEARCH_OUTBOX),
    trigger("search_posts_delete", "posts", SEARCH_OUTBOX),
    trigger(
        "search_post_comments_insert",
        "post_comments",
        SEARCH_OUTBOX,
    ),
    trigger(
        "search_post_comments_delete",
        "post_comments",
        SEARCH_OUTBOX,
    ),
    trigger(
        "check_test_results_immutable",
        "check_test_results",
        IMMUTABLE,
    ),
    trigger(
        "check_compile_holds_evidence_immutable",
        "check_compile_holds",
        IMMUTABLE,
    ),
    trigger(
        "check_result_commit_aliases_immutable",
        "check_result_commit_aliases",
        IMMUTABLE,
    ),
    trigger(
        "check_result_observations_immutable",
        "check_result_observations",
        IMMUTABLE,
    ),
    trigger(
        "check_result_observations_private_immutable",
        "check_result_observations",
        IMMUTABLE,
    ),
    trigger(
        "check_deferred_tests_immutable",
        "check_deferred_tests",
        IMMUTABLE,
    ),
    trigger(
        "check_audit_findings_immutable",
        "check_audit_findings",
        IMMUTABLE,
    ),
    trigger("execution_queue_immutable", "execution_queue", IMMUTABLE),
    trigger(
        "merge_attempt_events_immutable",
        "merge_attempt_events",
        IMMUTABLE,
    ),
    trigger(
        "human_base_merge_policy_events_immutable",
        "human_base_merge_policy_events",
        IMMUTABLE,
    ),
    trigger(
        "storage_settings_events_settle_once",
        "storage_settings_events",
        ROW_CHECK,
    ),
    trigger(
        "storage_settings_events_no_delete",
        "storage_settings_events",
        IMMUTABLE,
    ),
    trigger(
        "account_credential_events_no_update",
        "account_credential_events",
        IMMUTABLE,
    ),
    trigger(
        "account_credential_events_no_delete",
        "account_credential_events",
        IMMUTABLE,
    ),
    trigger(
        "validate_channel_ask_resolution_provenance_insert",
        "channel_ask_resolution",
        ROW_CHECK,
    ),
    trigger(
        "validate_channel_ask_resolution_provenance_update",
        "channel_ask_resolution",
        ROW_CHECK,
    ),
    trigger(
        "validate_permission_provenance_update",
        "permission_requests",
        ROW_CHECK,
    ),
    trigger("validate_prompt_provenance_update", "prompts", ROW_CHECK),
    trigger("validate_issue_authorship_insert", "issues", ROW_CHECK),
    trigger("validate_issue_authorship_update", "issues", ROW_CHECK),
    trigger("preserve_issue_authorship_update", "issues", ROW_CHECK),
    trigger(
        "validate_attachment_authorship_insert",
        "attachments",
        ROW_CHECK,
    ),
    trigger(
        "validate_attachment_authorship_update",
        "attachments",
        ROW_CHECK,
    ),
    trigger(
        "preserve_attachment_authorship_update",
        "attachments",
        ROW_CHECK,
    ),
    trigger(
        "check_deferred_tests_disjoint",
        "check_deferred_tests",
        DISJOINT,
    ),
    trigger(
        "check_test_results_not_deferred",
        "check_test_results",
        DISJOINT,
    ),
    trigger(
        "tool_analytics_after_insert",
        "tool_invocations",
        TOOL_ANALYTICS,
    ),
    trigger(
        "tool_analytics_before_update",
        "tool_invocations",
        TOOL_ANALYTICS,
    ),
    trigger(
        "tool_analytics_after_update",
        "tool_invocations",
        TOOL_ANALYTICS,
    ),
    trigger(
        "run_activity_after_event_insert",
        "events",
        "inserts the event's (run_id, minute) pair, ignoring a duplicate; reads no table",
    ),
];
