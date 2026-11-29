-- lineage: shared
-- cairn/7687: an execution's gate standing, stored where it changes instead of
-- derived on every issue-list read. `gate_standing` is 'held' for a gated,
-- unreleased execution the sweep will release once its gates are met,
-- 'wont_start' for a gated, unreleased one that can never start, and NULL
-- for every execution that is not gated and unreleased. `gate_reason_json`
-- records what ended a won't-start execution, one key per cause:
-- `superseded` ({successor_seq}), `issue` ({merged, closed}) and `withdrawn`
-- ({kind, ref, at}); a NULL key is a cause that does not hold. The reader
-- renders the issue's `cairn/N merged` text from the issue and project rows,
-- whose number and key never change. `cairn_db::stored_status::executions` is
-- the only writer.
ALTER TABLE executions ADD COLUMN gate_standing TEXT
    CHECK (gate_standing IS NULL OR gate_standing IN ('held', 'wont_start'));
ALTER TABLE executions ADD COLUMN gate_reason_json TEXT;
-- The issue list's census rows, and an issue's: a few dozen executions in a
-- workspace of thousands, read without assembling an execution's row (whose
-- snapshot can run to hundreds of kilobytes).
CREATE INDEX idx_executions_gate_standing
    ON executions(issue_id, seq, id, gate_standing, gate_reason_json)
 WHERE gate_standing IS NOT NULL;

-- Backfill, once, with the census predicate the reads used to derive it by:
-- gated and unreleased (`gated_unreleased_sql!`), then live
-- (`live_execution_sql!`) or not.
UPDATE executions SET gate_standing = 'held'
 WHERE released_at IS NULL
   AND EXISTS (SELECT 1 FROM execution_gates held_gate
                WHERE held_gate.execution_id = executions.id)
   AND lifecycle NOT IN ('superseded', 'withdrawn')
   AND NOT EXISTS (SELECT 1 FROM issues resolved_issue
                    WHERE resolved_issue.id = executions.issue_id
                      AND (resolved_issue.merged_at IS NOT NULL
                           OR resolved_issue.closed_at IS NOT NULL));

UPDATE executions
   SET gate_standing = 'wont_start',
       gate_reason_json = json_object(
           'superseded', CASE WHEN lifecycle = 'superseded' THEN json(json_object(
               'successor_seq',
               (SELECT MAX(successor.seq)
                  FROM execution_supersessions supersession
                  JOIN executions successor
                    ON successor.id = supersession.successor_execution_id
                 WHERE supersession.superseded_execution_id = executions.id))) END,
           'issue', json((SELECT json_object(
               'merged', CASE WHEN resolved_issue.merged_at IS NOT NULL
                              THEN json('true') ELSE json('false') END,
               'closed', CASE WHEN resolved_issue.closed_at IS NOT NULL
                              THEN json('true') ELSE json('false') END)
                 FROM issues resolved_issue
                WHERE resolved_issue.id = executions.issue_id
                  AND (resolved_issue.merged_at IS NOT NULL
                       OR resolved_issue.closed_at IS NOT NULL))),
           'withdrawn', CASE WHEN lifecycle = 'withdrawn' THEN json(COALESCE(
               (SELECT json_object('kind', actor_kind, 'ref', actor_ref, 'at', created_at)
                  FROM execution_supersessions withdrawal
                 WHERE withdrawal.issue_id = executions.issue_id
                   AND withdrawal.superseded_execution_id = executions.id
                   AND withdrawal.reason = 'withdrawn'
                 ORDER BY withdrawal.created_at DESC, withdrawal.id DESC LIMIT 1),
               '{}')) END)
 WHERE released_at IS NULL
   AND gate_standing IS NULL
   AND EXISTS (SELECT 1 FROM execution_gates held_gate
                WHERE held_gate.execution_id = executions.id);
