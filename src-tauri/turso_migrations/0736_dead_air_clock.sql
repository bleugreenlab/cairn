-- lineage: private
-- rebuild-fk-off: none
-- Tenet 1548: the dead-air clock. A recipe node marked idle without handoff
-- (cairn/9130) is re-raised to its watchers on a backoff ladder while it still
-- holds a run-queue seat, and surfaced to the operator once if nobody acts.
-- `execution::dead_air` reads these; `orchestrator::lifecycle::dead_air`
-- writes them.
--
-- dead_air_anchor_at       start of the current silence: the latest of the
--                          mark, the latest work turn's end, the latest
--                          parent action, and a lapsed defer's end
-- dead_air_escalations     escalations fired since that anchor
-- dead_air_operator_anchor the anchor of the silence the operator was told
--                          about: identity, not time, so a later silence
--                          is never mistaken for one already reported
-- dead_air_deferred_until  a parent's `defer` holds the clock until then
-- dead_air_deferred_by     who deferred it: the writer's run or node URI
ALTER TABLE jobs ADD COLUMN dead_air_anchor_at INTEGER;
ALTER TABLE jobs ADD COLUMN dead_air_escalations INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN dead_air_operator_anchor INTEGER;
ALTER TABLE jobs ADD COLUMN dead_air_deferred_until INTEGER;
ALTER TABLE jobs ADD COLUMN dead_air_deferred_by TEXT;

-- `child_dead_air`: a child node that has sat idle without handing off, with
-- its seat held and no parent action, past the operator threshold. One row
-- per silence (`source_id` = `{job_id}:{anchor}`).
CREATE TABLE operator_notifications_rebuilt (
    kind TEXT NOT NULL CHECK (kind IN (
        'question', 'permission', 'tenet', 'pr_ready', 'agent_failed', 'awaiting_review',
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
  FROM operator_notifications;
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
