-- lineage: private
CREATE TABLE remote_lifecycle_actions_new (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN (
        'continue_job', 'stop_job', 'restart_node', 'resume_job_from_digest',
        'stop_run', 'set_job_goal_intent', 'delete_queued_message',
        'set_queued_message_delivery', 'dismiss_pending_delivery',
        'dismiss_operator_replacement'
    )),
    actor TEXT NOT NULL CHECK (json_valid(actor)),
    created_at INTEGER NOT NULL DEFAULT (unixepoch())
);
INSERT INTO remote_lifecycle_actions_new (id, job_id, action, actor, created_at)
SELECT id, job_id, action, actor, created_at FROM remote_lifecycle_actions;
DROP TABLE remote_lifecycle_actions;
ALTER TABLE remote_lifecycle_actions_new RENAME TO remote_lifecycle_actions;
CREATE INDEX idx_remote_lifecycle_actions_job ON remote_lifecycle_actions(job_id, id);

ALTER TABLE artifacts ADD COLUMN seen_actor TEXT CHECK (seen_actor IS NULL OR json_valid(seen_actor));
