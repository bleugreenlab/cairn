-- lineage: private
CREATE TABLE remote_lifecycle_actions (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('continue_job', 'stop_job', 'restart_node', 'resume_job_from_digest')),
    actor TEXT NOT NULL CHECK (json_valid(actor)),
    created_at INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX idx_remote_lifecycle_actions_job ON remote_lifecycle_actions(job_id, id);
