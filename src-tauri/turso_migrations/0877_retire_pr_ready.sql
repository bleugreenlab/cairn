-- lineage: private
-- rebuild-fk-off: none
-- Open pull requests are live inventory, read from merge_requests by the PR
-- Center, not notices owed to the operator. Nothing resolves these rows once
-- their writer is gone, so they leave with the kind.
DELETE FROM operator_notification_dismissals WHERE substr(entry_key, 1, 3) = 'pr:';

CREATE TABLE operator_notifications_rebuilt (
    kind TEXT NOT NULL CHECK (kind IN (
        'question', 'permission', 'tenet', 'agent_failed', 'awaiting_review',
        'child_dead_air')),
    source_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    job_id TEXT,
    turn_id TEXT,
    issue_id TEXT,
    at INTEGER NOT NULL,
    cause_open INTEGER NOT NULL CHECK (cause_open IN (0, 1)),
    resolved_at INTEGER,
    job_live INTEGER NOT NULL DEFAULT 1 CHECK (job_live IN (0, 1)),
    on_current_turn INTEGER NOT NULL DEFAULT 0 CHECK (on_current_turn IN (0, 1)),
    turn_cancelled INTEGER NOT NULL DEFAULT 0 CHECK (turn_cancelled IN (0, 1)),
    background INTEGER NOT NULL DEFAULT 0 CHECK (background IN (0, 1)),
    issue_resolved_at INTEGER,
    stale_at INTEGER,
    deferral_id TEXT,
    resurfaced_by TEXT,
    detail_json TEXT NOT NULL DEFAULT '{}',
    owed_until INTEGER,
    PRIMARY KEY (kind, source_id)
);
INSERT INTO operator_notifications_rebuilt(
    kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open, resolved_at,
    job_live, on_current_turn, turn_cancelled, background, issue_resolved_at, stale_at,
    deferral_id, resurfaced_by, detail_json, owed_until)
SELECT kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open, resolved_at,
       job_live, on_current_turn, turn_cancelled, background, issue_resolved_at, stale_at,
       deferral_id, resurfaced_by, detail_json, owed_until
  FROM operator_notifications WHERE kind <> 'pr_ready';
DROP TABLE operator_notifications;
ALTER TABLE operator_notifications_rebuilt RENAME TO operator_notifications;

CREATE INDEX idx_operator_notifications_owed
    ON operator_notifications(owed_until) WHERE owed_until IS NOT NULL;
CREATE INDEX idx_operator_notifications_open
    ON operator_notifications(project_id)
    WHERE cause_open = 1 AND job_live = 1 AND issue_resolved_at IS NULL;
CREATE INDEX idx_operator_notifications_resolved
    ON operator_notifications(project_id, resolved_at)
    WHERE resolved_at IS NOT NULL;
CREATE INDEX idx_operator_notifications_issue_resolved
    ON operator_notifications(project_id, issue_resolved_at)
    WHERE issue_resolved_at IS NOT NULL AND resolved_at IS NULL;
CREATE INDEX idx_operator_notifications_job
    ON operator_notifications(job_id, kind) WHERE job_id IS NOT NULL;
CREATE INDEX idx_operator_notifications_turn
    ON operator_notifications(turn_id) WHERE turn_id IS NOT NULL;
CREATE INDEX idx_operator_notifications_issue
    ON operator_notifications(issue_id) WHERE issue_id IS NOT NULL;
CREATE INDEX idx_operator_notifications_prunable
    ON operator_notifications(resolved_at)
    WHERE resolved_at IS NOT NULL AND cause_open = 0 AND owed_until IS NULL;
