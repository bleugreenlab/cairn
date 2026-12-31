use super::super::plan_audit::KeyForm;
use super::KeyStep;

pub static PROJECT_BY_KEY: KeyStep = KeyStep::point(
    "project by key",
    "projects",
    &["key"],
    "SELECT id, key FROM projects WHERE key = ?1",
);

pub static ISSUE_BY_NUMBER: KeyStep = KeyStep::point(
    "issue by number",
    "issues",
    &["project_id", "number"],
    "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2",
);

pub static EXECUTION_BY_SEQ: KeyStep = KeyStep::point(
    "execution by seq",
    "executions",
    &["issue_id", "seq"],
    "SELECT id FROM executions WHERE issue_id = ?1 AND seq = ?2",
);

pub static NODE_JOB_BY_SEGMENT: KeyStep = KeyStep::point(
    "node job by segment",
    "jobs",
    &["execution_id", "uri_segment"],
    "SELECT id FROM jobs WHERE execution_id = ?1 AND uri_segment = ?2 \
     AND (parent_job_id IS NULL OR agent_config_id = 'workflow')",
);

pub static TASK_JOB_BY_SEGMENT: KeyStep = KeyStep::point(
    "task job by segment",
    "jobs",
    &["parent_job_id", "uri_segment"],
    "SELECT id FROM jobs WHERE parent_job_id = ?1 AND uri_segment = ?2 \
     AND parent_job_id IS NOT NULL AND uri_segment IS NOT NULL",
);

pub static COMMENT_BY_SEQ: KeyStep = KeyStep::point(
    "comment by seq",
    "comments",
    &["issue_id", "seq"],
    "SELECT id FROM comments WHERE issue_id = ?1 AND seq = ?2",
);

pub static THREAD_SESSION_JOB: KeyStep = KeyStep::point(
    "thread session job",
    "threads",
    &["id"],
    "SELECT session_job_id FROM threads WHERE id = ?1",
);

pub static THREAD_INTENT_BY_ID: KeyStep = KeyStep::point(
    "thread intent by id",
    "thread_intent",
    &["thread_id", "id"],
    "SELECT current_intent, updated_at, text_written_at \
     FROM thread_intent INDEXED BY sqlite_autoindex_thread_intent_1 \
     WHERE thread_id = ?1 AND id = ?2",
);

pub static THREAD_JOURNAL_BY_ID: KeyStep = KeyStep::point(
    "thread journal row by id",
    "thread_journal",
    &["thread_id", "id"],
    "SELECT note, kind, ts, resolved_at, text_written_at \
     FROM thread_journal INDEXED BY sqlite_autoindex_thread_journal_1 \
     WHERE thread_id = ?1 AND id = ?2",
);

pub static THREAD_HEADLINE_BY_ID: KeyStep = KeyStep::point(
    "thread headline by id",
    "thread_headlines",
    &["thread_id", "id"],
    "SELECT line, ts, until, text_written_at \
     FROM thread_headlines INDEXED BY sqlite_autoindex_thread_headlines_1 \
     WHERE thread_id = ?1 AND id = ?2",
);

pub static THREAD_SERVICE_HEAD: KeyStep = KeyStep {
    name: "thread service by name",
    table: "thread_services",
    unique_key: &["thread_id", "name", "version"],
    form: KeyForm::ChainHead,
    sql: "SELECT name, version, data, source_hash, created_at FROM thread_services \
          WHERE thread_id = ?1 AND name = ?2 ORDER BY version DESC LIMIT 1",
};

pub static THREAD_SERVICE_BY_VERSION: KeyStep = KeyStep::point(
    "thread service by version",
    "thread_services",
    &["thread_id", "name", "version"],
    "SELECT name, version, data, source_hash, created_at FROM thread_services \
     WHERE thread_id = ?1 AND name = ?2 AND version = ?3",
);

pub static RUN_BY_SEQ: KeyStep = KeyStep::point(
    "run by seq",
    "runs",
    &["job_id", "run_seq"],
    "SELECT id, session_id FROM runs WHERE job_id = ?1 AND run_seq = ?2",
);

pub static EVENT_BY_RUN_SEQUENCE: KeyStep = KeyStep::point(
    "event by run and sequence",
    "events",
    &["run_id", "sequence"],
    "SELECT rowid FROM events WHERE run_id = ?1 AND sequence = ?2",
);

pub static TURN_BY_SEQUENCE: KeyStep = KeyStep::point(
    "turn by sequence",
    "turns",
    &["session_id", "sequence"],
    "SELECT id FROM turns WHERE session_id = ?1 AND sequence = ?2",
);

pub static ARTIFACT_LATEST_FOR_JOB: KeyStep = KeyStep {
    name: "artifact alias by latest write",
    table: "artifacts",
    unique_key: &["job_id", "created_at"],
    form: KeyForm::EdgeLatest {
        index: "idx_artifacts_job_id",
    },
    sql: "SELECT id FROM artifacts WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
};

pub static ARTIFACT_HEAD: KeyStep = KeyStep {
    name: "artifact by name",
    table: "artifacts",
    unique_key: &["output_name", "job_id", "version"],
    form: KeyForm::ChainHead,
    sql: "SELECT id FROM artifacts WHERE output_name = ?2 AND job_id = ?1 \
          ORDER BY version DESC LIMIT 1",
};

pub static ERA_BY_SEQ: KeyStep = KeyStep::point(
    "era by seq",
    "thread_eras",
    &["job_id", "seq"],
    "SELECT seq FROM thread_eras WHERE job_id = ?1 AND seq = ?2",
);

pub static WRITE_BY_CALLBACK: KeyStep = KeyStep::point(
    "write by callback id",
    "write_replay_ledger",
    &["callback_id"],
    "SELECT run_id, report, descriptor FROM write_replay_ledger \
     WHERE callback_id = ?1 AND callback_id IS NOT NULL",
);

pub static QUESTION_BY_SEGMENT: KeyStep = KeyStep::point(
    "question by segment",
    "prompts",
    &["job_id", "uri_segment"],
    "SELECT id FROM prompts WHERE job_id = ?1 AND uri_segment = ?2 \
     AND job_id IS NOT NULL AND uri_segment IS NOT NULL",
);

pub static PERMISSION_BY_SEGMENT: KeyStep = KeyStep::point(
    "permission by segment",
    "permission_requests",
    &["job_id", "uri_segment"],
    "SELECT id FROM permission_requests WHERE job_id = ?1 AND uri_segment = ?2 \
     AND job_id IS NOT NULL AND uri_segment IS NOT NULL",
);

macro_rules! execution_output_columns {
    () => {
        "id, terminal_id, job_id, project_id, slug, owner_uri, expiry_basis, \
         capture, capture_note, dropped_bytes, bytes, exit_code, exit_reason, exited_at, resolved_at, \
         expires_at, created_at, storage_root, root_identity, relative_path, writer_attempt, evicted_at, pinned, generation"
    };
}

pub const EXECUTION_OUTPUT_COLUMNS: &str = execution_output_columns!();
pub static EXECUTION_OUTPUT_HEAD: KeyStep = KeyStep {
    name: "execution output by owner",
    table: "execution_outputs",
    unique_key: &["owner_uri", "generation"],
    form: KeyForm::ChainHead,
    sql: concat!(
        "SELECT ",
        execution_output_columns!(),
        " FROM execution_outputs WHERE owner_uri = ?1 ORDER BY generation DESC LIMIT 1",
    ),
};

pub static JOB_TERMINAL_BY_SLUG: KeyStep = KeyStep::point(
    "terminal by slug",
    "job_terminals",
    &["job_id", "slug"],
    "SELECT id FROM job_terminals WHERE job_id = ?1 AND slug = ?2 \
     AND job_id IS NOT NULL AND slug IS NOT NULL",
);

pub static PROJECT_TERMINAL_BY_SLUG: KeyStep = KeyStep::point(
    "project terminal by slug",
    "job_terminals",
    &["project_id", "slug"],
    "SELECT id FROM job_terminals WHERE project_id = ?1 AND slug = ?2 \
     AND project_id IS NOT NULL AND job_id IS NULL AND slug IS NOT NULL",
);

pub static JOB_BROWSER_BY_SLUG: KeyStep = KeyStep::point(
    "browser by slug",
    "job_browsers",
    &["job_id", "slug"],
    "SELECT id FROM job_browsers WHERE job_id = ?1 AND slug = ?2 AND job_id IS NOT NULL",
);

pub static PROJECT_BROWSER_BY_SLUG: KeyStep = KeyStep::point(
    "project browser by slug",
    "job_browsers",
    &["project_id", "slug"],
    "SELECT id FROM job_browsers WHERE project_id = ?1 AND slug = ?2 \
     AND project_id IS NOT NULL AND job_id IS NULL",
);

pub static JOB_REPL_BY_SLUG: KeyStep = KeyStep::point(
    "repl by slug",
    "job_repls",
    &["job_id", "slug"],
    "SELECT id FROM job_repls WHERE job_id = ?1 AND slug = ?2",
);

// WHY: a team replica's number index is not unique, so a number step fetches several
// holders for the ambiguity refusal; the private store's index is unique.
pub static MESSAGE_BY_NUMBER: KeyStep = KeyStep::point(
    "message by number",
    "messages",
    &["number"],
    "SELECT id FROM messages WHERE number = ?1 LIMIT 6",
);

pub static OPERATOR_REQUEST_BY_NUMBER: KeyStep = KeyStep::point(
    "operator request by number",
    "requests",
    &["number"],
    "SELECT id FROM requests WHERE number = ?1 LIMIT 6",
);

pub static CHECK_REQUEST_BY_NUMBER: KeyStep = KeyStep::point(
    "check request by number",
    "check_requests",
    &["project_id", "number"],
    "SELECT id FROM check_requests WHERE number = ?1 AND project_id = ?2 LIMIT 6",
);

pub static OPERATOR_REQUEST_BY_ID: KeyStep = KeyStep::point(
    "operator request by legacy id",
    "requests",
    &["id"],
    "SELECT id, number FROM requests WHERE id = ?1",
);

pub static CHECK_REQUEST_BY_ID: KeyStep = KeyStep::point(
    "check request by legacy id",
    "check_requests",
    &["id"],
    "SELECT id, number FROM check_requests WHERE id = ?1 AND project_id = ?2",
);

pub static CHECK_OBSERVATION_BY_NUMBER: KeyStep = KeyStep::point(
    "check observation by number",
    "check_result_observations",
    &["project_id", "number"],
    "SELECT id FROM check_result_observations WHERE number = ?1 AND project_id = ?2 LIMIT 6",
);

pub static RUN_BATCH_BY_NUMBER: KeyStep = KeyStep::point(
    "run batch by number",
    "run_batch_requests",
    &["job_id", "number"],
    "SELECT request_id FROM run_batch_requests WHERE number = ?1 AND job_id = ?2 LIMIT 6",
);

pub static RUN_BATCH_BY_ID: KeyStep = KeyStep::point(
    "run batch by legacy id",
    "run_batch_requests",
    &["request_id"],
    "SELECT request_id FROM run_batch_requests WHERE job_id = ?1 AND request_id = ?2",
);

pub static DETACHED_BATCH_BY_ID: KeyStep = KeyStep::point(
    "detached batch by legacy id",
    "run_batch_detached",
    &["request_id"],
    "SELECT request_id FROM run_batch_detached WHERE job_id = ?1 AND request_id = ?2",
);

pub static MESSAGE_BY_ID: KeyStep = KeyStep::point(
    "message by legacy id",
    "messages",
    &["id"],
    "SELECT id FROM messages WHERE id = ?1 AND number IS NOT NULL",
);

pub static CHECK_OBSERVATION_BY_ID: KeyStep = KeyStep::point(
    "check observation by legacy id",
    "check_result_observations",
    &["id"],
    "SELECT id FROM check_result_observations WHERE id = ?1 AND project_id = ?2",
);

pub static CHECK_OBSERVATION_BY_HANDLE: KeyStep = KeyStep::point(
    "check observation by legacy handle",
    "check_result_observations",
    &["project_id", "public_handle"],
    "SELECT id FROM check_result_observations WHERE public_handle = ?1 AND project_id = ?2 AND public_handle IS NOT NULL",
);

pub static TOOL_CALL_BY_NUMBER: KeyStep = KeyStep::point(
    "tool call by number",
    "tool_calls",
    &["job_id", "number"],
    "SELECT id FROM tool_calls WHERE number = ?1 AND job_id = ?2 LIMIT 6",
);

pub static TENET_BY_NUMBER: KeyStep = KeyStep::point(
    "tenet by number",
    "tenets",
    &["project_id", "number"],
    "SELECT id FROM tenets WHERE project_id = ?1 AND number = ?2",
);

pub static TENET_BY_SLUG: KeyStep = KeyStep::point(
    "tenet by slug",
    "tenets",
    &["project_id", "slug"],
    "SELECT id, number FROM tenets WHERE project_id = ?1 AND slug = ?2",
);

pub static METRIC_BY_NAME: KeyStep = KeyStep::point(
    "metric by name",
    "metrics",
    &["project_id", "name"],
    "SELECT id FROM metrics WHERE project_id = ?1 AND name = ?2",
);

pub static ROADMAP_BY_SLUG: KeyStep = KeyStep::point(
    "roadmap by slug",
    "roadmaps",
    &["project_id", "slug"],
    "SELECT id FROM roadmaps WHERE project_id = ?1 AND slug = ?2",
);

pub static LINEAR_SESSION_BY_NUMBER: KeyStep = KeyStep::point(
    "Linear session by number",
    "linear_sessions",
    &["project_id", "number"],
    "SELECT id FROM linear_sessions WHERE project_id = ?1 AND number = ?2",
);

pub static IMAGE_BY_ORDINAL: KeyStep = KeyStep::point(
    "image by ordinal",
    "image_refs",
    &["project_id", "issue_number", "ordinal"],
    "SELECT content_hash FROM image_refs WHERE project_id = ?1 AND issue_number = ?2 AND ordinal = ?3",
);

pub static ATTACHMENT_BY_ORDINAL: KeyStep = KeyStep::point(
    "attachment by ordinal",
    "attachments",
    &["project_id", "scope", "scope_key", "ordinal"],
    "SELECT content_hash FROM attachments \
     WHERE project_id = ?1 AND scope = ?2 AND scope_key = ?3 AND ordinal = ?4",
);

pub static PUBLICATION_BY_ID: KeyStep = KeyStep::point(
    "publication by id",
    "publications",
    &["id"],
    "SELECT id FROM publications WHERE id = ?1",
);

pub static ROUTE_FIRING_BY_SEQ: KeyStep = KeyStep::point(
    "route firing by seq",
    "route_firings",
    &["scope_key", "route_id", "seq"],
    "SELECT id FROM route_firings WHERE scope_key = ?1 AND route_id = ?2 AND seq = ?3",
);

pub static RESPONSE_INVOCATION_BY_SEQ: KeyStep = KeyStep::point(
    "response invocation by seq",
    "response_invocations",
    &["scope_key", "response_id", "seq"],
    "SELECT id FROM response_invocations WHERE scope_key = ?1 AND response_id = ?2 AND seq = ?3",
);

pub static FACT_BY_ID: KeyStep = KeyStep::point(
    "event by id",
    "fact_log",
    &["id"],
    "SELECT id FROM fact_log WHERE id = ?1",
);

pub static INGRESS_ENDPOINT_BY_NAME: KeyStep = KeyStep::point(
    "event endpoint by name",
    "ingress_endpoints",
    &["project_id", "name"],
    "SELECT id FROM ingress_endpoints WHERE project_id = ?1 AND name = ?2 AND status = 'active'",
);

pub static INGRESS_EVENT_BY_ID: KeyStep = KeyStep::point(
    "event delivery by id",
    "ingress_events",
    &["id"],
    "SELECT fact_id FROM ingress_events WHERE id = ?1",
);

pub static STORED_SEARCH_BY_ID: KeyStep = KeyStep::point(
    "kept search by id",
    "search_reads",
    &["id"],
    "SELECT id FROM search_reads WHERE id = ?1",
);

pub static POST_BY_ID: KeyStep = KeyStep::point(
    "post by id",
    "posts",
    &["id"],
    "SELECT id FROM posts WHERE id = ?1",
);

pub static POST_COMMENT_BY_ID: KeyStep = KeyStep::point(
    "post comment by id",
    "post_comments",
    &["id"],
    "SELECT id FROM post_comments WHERE id = ?1 AND post_id = ?2",
);

pub static LABEL_BY_ID: KeyStep = KeyStep::point(
    "label by id",
    "labels",
    &["id"],
    "SELECT id FROM labels WHERE id = ?1",
);

pub static REBUILD_BY_ID: KeyStep = KeyStep::point(
    "rebuild by id",
    "rebuilds",
    &["id"],
    "SELECT id FROM rebuilds WHERE id = ?1",
);

pub static GRANT_BY_ID: KeyStep = KeyStep::point(
    "grant by id",
    "authority_grants",
    &["id"],
    "SELECT id FROM authority_grants WHERE id = ?1",
);

pub static MODELS_CLIENT_BY_ID: KeyStep = KeyStep::point(
    "models client by id",
    "served_api_clients",
    &["id"],
    "SELECT id FROM served_api_clients WHERE id = ?1",
);

pub static INFERENCE_DEPLOYMENT_BY_ID: KeyStep = KeyStep::point(
    "inference deployment by id",
    "inference_deployments",
    &["id"],
    "SELECT body_json FROM inference_deployments WHERE id = ?1",
);

pub static INFERENCE_PROFILE_BY_ID: KeyStep = KeyStep::point(
    "inference profile by id",
    "inference_profiles",
    &["id"],
    "SELECT body_json FROM inference_profiles WHERE id = ?1",
);

pub static INFERENCE_VERIFICATION_BY_ID: KeyStep = KeyStep::point(
    "inference verification by id",
    "inference_verifications",
    &["id"],
    "SELECT id FROM inference_verifications WHERE id = ?1",
);

pub static INFERENCE_MODEL_BY_NAME: KeyStep = KeyStep::point(
    "inference model by name",
    "inference_models",
    &["id"],
    "SELECT body_json FROM inference_models WHERE id = ?1",
);

pub static INFERENCE_GENERATION_BY_ID: KeyStep = KeyStep::point(
    "inference generation by id",
    "inference_generations",
    &["id"],
    "SELECT id FROM inference_generations WHERE id = ?1",
);

pub static INFERENCE_RUN_BY_ID: KeyStep = KeyStep::point(
    "inference run by id",
    "inference_runs",
    &["id"],
    "SELECT id FROM inference_runs WHERE id = ?1",
);
