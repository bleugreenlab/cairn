-- lineage: shared
-- cairn/7687: the operator's notification center, stored where it changes.
--
-- One row per cause (a question, a permission request, a proposed tenet, a
-- PR, a failed turn, an artifact awaiting review), keyed by its kind and the
-- id of the row that is its cause. Its open state is a conjunction of
-- same-row columns, each written by the site whose action moved it, in that
-- action's transaction, through `cairn_db::stored_status::notifications`:
--
--   cause_open         the cause's own predicate (unanswered, pending,
--                      proposed, open, current-and-unsucceeded, newest
--                      unconfirmed with no PR)
--   resolved_at        the cause's own resolution time
--   job_live           its job has not ended (questions and reviews only)
--   on_current_turn    a question's turn is its job's current turn
--   turn_cancelled     a question's turn was cancelled
--   background         a non-blocking question not owned by an MCP wait
--   issue_resolved_at  when its issue merged or closed
--
-- A failure an automatic recovery owes a successor is a debt: its row has
-- cause_open = 0 and resolved_at NULL, so no read shows it, and owed_until
-- names when the recovery is due. A successor resolves it; a give-up, its
-- job ending, or the gate sweep pass past owed_until opens it.
--
-- Display (labels, addresses, the question text) is resolved at read by
-- primary-key joins to the cause and its job, so no row copies text that can
-- change under it. The entry key the operator's dismissals name is composed
-- from kind and source at read, which keeps every id column rekeyable.
CREATE TABLE operator_notifications (
    kind TEXT NOT NULL CHECK (kind IN (
        'question', 'permission', 'tenet', 'pr_ready', 'agent_failed', 'awaiting_review')),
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
    -- awaiting_review: when the wait turns stale (NULL while deferred), the
    -- open deferral, and the fired deferral that re-surfaced it.
    stale_at INTEGER,
    deferral_id TEXT,
    resurfaced_by TEXT,
    -- agent_failed: {"ending", "owed_by"?, "cause"?}; pr_ready: {"output_name"}.
    detail_json TEXT NOT NULL DEFAULT '{}',
    -- agent_failed: while a recovery owes it a successor, when it is due.
    owed_until INTEGER,
    PRIMARY KEY (kind, source_id)
);

-- The gate sweep's due debts and its sleep bound.
CREATE INDEX idx_operator_notifications_owed
    ON operator_notifications(owed_until) WHERE owed_until IS NOT NULL;

-- The open read. Only rows that can be open enter it; a question's turn rule
-- is applied to the few rows it returns.
CREATE INDEX idx_operator_notifications_open
    ON operator_notifications(project_id)
    WHERE cause_open = 1 AND job_live = 1 AND issue_resolved_at IS NULL;

-- The "all" view's two resolved halves: by the cause's own time, and by the
-- issue's for a cause still open when its issue resolved.
CREATE INDEX idx_operator_notifications_resolved
    ON operator_notifications(project_id, resolved_at)
    WHERE resolved_at IS NOT NULL;
CREATE INDEX idx_operator_notifications_issue_resolved
    ON operator_notifications(project_id, issue_resolved_at)
    WHERE issue_resolved_at IS NOT NULL AND resolved_at IS NULL;

-- Writers that address every row of a job, turn or issue.
CREATE INDEX idx_operator_notifications_job
    ON operator_notifications(job_id, kind) WHERE job_id IS NOT NULL;
CREATE INDEX idx_operator_notifications_turn
    ON operator_notifications(turn_id) WHERE turn_id IS NOT NULL;
CREATE INDEX idx_operator_notifications_issue
    ON operator_notifications(issue_id) WHERE issue_id IS NOT NULL;

-- Backfill once, from the rules the center derived at read time until now.
-- Resolved causes older than the center's seven-day window are not shown and
-- are not copied, except for the small tables copied whole.

-- Questions: every prompt (2k rows).
INSERT INTO operator_notifications(
    kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open, resolved_at,
    job_live, on_current_turn, turn_cancelled, background, issue_resolved_at)
SELECT 'question', p.id, j.project_id, j.id, p.turn_id, j.issue_id, p.created_at,
       CASE WHEN p.response IS NULL AND p.withdrawn_at IS NULL THEN 1 ELSE 0 END,
       CASE WHEN p.response IS NULL AND p.withdrawn_at IS NULL THEN NULL
            ELSE COALESCE(p.answered_at, p.withdrawn_at) END,
       CASE WHEN j.status IN ('complete', 'failed', 'cancelled') THEN 0 ELSE 1 END,
       CASE WHEN p.turn_id IS NOT NULL AND p.turn_id = j.current_turn_id THEN 1 ELSE 0 END,
       CASE WHEN COALESCE(pt.state, '') = 'cancelled' THEN 1 ELSE 0 END,
       CASE WHEN p.background = 1 AND p.mcp_wait_id IS NULL THEN 1 ELSE 0 END,
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = j.issue_id)
  FROM prompts p
  JOIN runs r ON r.id = p.run_id
  JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
  LEFT JOIN turns pt ON pt.id = p.turn_id;

-- Permission requests: every row (1k).
INSERT INTO operator_notifications(
    kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open, resolved_at,
    issue_resolved_at)
SELECT 'permission', pr.id, j.project_id, j.id, pr.turn_id, j.issue_id, pr.created_at,
       CASE WHEN pr.status = 'pending' THEN 1 ELSE 0 END,
       CASE WHEN pr.status = 'pending' THEN NULL ELSE pr.responded_at END,
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = j.issue_id)
  FROM permission_requests pr
  JOIN runs r ON r.id = pr.run_id
  JOIN jobs j ON j.id = COALESCE(pr.job_id, r.job_id);

-- Tenets: every row (2k).
INSERT INTO operator_notifications(
    kind, source_id, project_id, at, cause_open, resolved_at)
SELECT 'tenet', t.id, t.project_id, t.created_at,
       CASE WHEN t.status = 'proposed' THEN 1 ELSE 0 END,
       CASE WHEN t.status = 'proposed' THEN NULL ELSE COALESCE(t.answered_at, t.updated_at) END
  FROM tenets t;

-- PRs: every open one, and those merged or closed inside the window, each
-- with the output name of its job's newest artifact (its address).
INSERT INTO operator_notifications(
    kind, source_id, project_id, job_id, issue_id, at, cause_open, resolved_at,
    issue_resolved_at, detail_json)
SELECT 'pr_ready', mr.id, mr.project_id, mr.job_id, mr.issue_id, mr.opened_at,
       CASE WHEN mr.status = 'open' THEN 1 ELSE 0 END,
       CASE WHEN mr.status = 'open' THEN NULL ELSE COALESCE(mr.merged_at, mr.closed_at) END,
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = mr.issue_id),
       json_object('output_name',
           (SELECT a.output_name FROM artifacts a WHERE a.job_id = mr.job_id
             ORDER BY a.created_at DESC, a.version DESC LIMIT 1))
  FROM merge_requests mr
 WHERE mr.status = 'open'
    OR COALESCE(mr.merged_at, mr.closed_at) >= CAST(strftime('%s', 'now') AS INTEGER) - 604800;

-- Failed turns on top-level jobs: the current one of each job, open while it
-- has no successor.
INSERT INTO operator_notifications(
    kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open,
    issue_resolved_at, detail_json)
SELECT 'agent_failed', t.id, j.project_id, j.id, t.id, j.issue_id,
       COALESCE(t.ended_at, t.updated_at), 1,
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = j.issue_id),
       json_object('ending',
           CASE WHEN t.end_reason = 'provider_failure' THEN 'provider_failure' ELSE t.state END)
  FROM jobs j
  JOIN turns t ON t.id = j.current_turn_id
 WHERE j.parent_job_id IS NULL
   AND (t.state = 'failed' OR (t.state = 'interrupted' AND t.end_reason IN ('crash', 'provider_failure')));

-- ...and those inside the window a successor resolved.
INSERT OR IGNORE INTO operator_notifications(
    kind, source_id, project_id, job_id, turn_id, issue_id, at, cause_open, resolved_at,
    issue_resolved_at, detail_json)
SELECT 'agent_failed', t.id, j.project_id, j.id, t.id, j.issue_id,
       COALESCE(t.ended_at, t.updated_at), 0,
       (SELECT MIN(n.created_at) FROM turns n WHERE n.job_id = t.job_id AND n.created_at > t.created_at),
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = j.issue_id),
       json_object('ending',
           CASE WHEN t.end_reason = 'provider_failure' THEN 'provider_failure' ELSE t.state END)
  FROM turns t
  JOIN jobs j ON j.id = t.job_id
 WHERE t.created_at >= CAST(strftime('%s', 'now') AS INTEGER) - 604800
   AND j.parent_job_id IS NULL
   AND (j.current_turn_id IS NOT t.id)
   AND (t.state = 'failed' OR (t.state = 'interrupted' AND t.end_reason IN ('crash', 'provider_failure')));

-- Artifacts awaiting review: per top-level job with no PR, the newest
-- unconfirmed chain head, with its open deferral and its last re-surfacing.
INSERT INTO operator_notifications(
    kind, source_id, project_id, job_id, issue_id, at, cause_open, job_live,
    issue_resolved_at, stale_at, deferral_id, resurfaced_by)
SELECT 'awaiting_review', a.id, j.project_id, j.id, j.issue_id, a.created_at, 1,
       CASE WHEN j.status IN ('complete', 'failed', 'cancelled') THEN 0 ELSE 1 END,
       (SELECT CASE WHEN i.status IN ('merged', 'closed')
                    THEN COALESCE(i.merged_at, i.closed_at, i.updated_at) END
          FROM issues i WHERE i.id = j.issue_id),
       CASE WHEN EXISTS (SELECT 1 FROM ask_conditions c
                          WHERE c.ask_kind = 'artifact' AND c.ask_id = a.id AND c.fired_at IS NULL)
            THEN NULL ELSE a.created_at + 604801 END,
       (SELECT c.id FROM ask_conditions c
         WHERE c.ask_kind = 'artifact' AND c.ask_id = a.id AND c.fired_at IS NULL
         ORDER BY c.created_at DESC, c.id DESC LIMIT 1),
       (SELECT c.id FROM ask_conditions c
         WHERE c.ask_kind = 'artifact' AND c.ask_id = a.id AND c.fired_at IS NOT NULL
           AND c.fired_kind IN ('satisfied', 'foreclosed')
         ORDER BY c.created_at DESC, c.id DESC LIMIT 1)
  FROM jobs j
  JOIN artifacts a ON a.job_id = j.id
 WHERE j.parent_job_id IS NULL
   AND j.issue_id IS NOT NULL
   AND a.confirmed = 0
   AND NOT EXISTS (SELECT 1 FROM merge_requests mr WHERE mr.job_id = j.id)
   AND a.id = (SELECT h.id FROM artifacts h
                WHERE h.job_id = j.id AND h.confirmed = 0
                  AND NOT EXISTS (SELECT 1 FROM artifacts n
                                   WHERE n.job_id = h.job_id AND n.version > h.version
                                     AND n.output_name IS h.output_name)
                ORDER BY h.created_at DESC, h.version DESC LIMIT 1);
