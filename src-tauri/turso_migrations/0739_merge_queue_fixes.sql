-- lineage: private
-- The harness's record of a merge-queue repair (docs/checks.md, "Merge
-- queue", "Harness: check-in, freeze and outcomes"). One row per ejected
-- entry whose confirmed ejection opened a queue-fix execution.
-- `cairn_db::storage::merge_queue_fixes` is the only writer.
--
-- `execution_id` is minted before the queue-fix execution launches, so a
-- crash between this row's commit and the launch is recovered at boot by
-- launching that id. `deadline_ms` is the harness's budget for the repair
-- (`mergeQueue.breaker.window` from opening). `state` is open, reentered,
-- escalated, landed or withdrawn, validated by the storage module rather than
-- a CHECK, as 0703's vocabulary is. At most one fix per issue is open: that
-- row is what the branch freeze's exemption, the run queue's seat exclusion,
-- head-of-line scoping and the budget sweep read. Identity never changes and
-- a settled row is never reopened, which the triggers enforce.
-- `notified_at_ms` is when the filer was told of an escalation: an escalated
-- row without it still owes that notice, which the sweep sends again under
-- the same once key.
CREATE TABLE merge_queue_fixes (
    entry_id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    issue_id TEXT NOT NULL,
    incident_ref TEXT,
    ejection TEXT NOT NULL,
    landed_sha TEXT NOT NULL,
    original_head TEXT NOT NULL,
    diagnostics TEXT NOT NULL,
    fix_round INTEGER NOT NULL,
    execution_id TEXT NOT NULL,
    opened_at_ms INTEGER NOT NULL,
    deadline_ms INTEGER NOT NULL,
    state TEXT NOT NULL,
    reentry_entry_id TEXT,
    reason TEXT,
    settled_at_ms INTEGER,
    notified_at_ms INTEGER
);
CREATE UNIQUE INDEX idx_merge_queue_fixes_one_open
    ON merge_queue_fixes(issue_id)
    WHERE state = 'open';
CREATE INDEX idx_merge_queue_fixes_project
    ON merge_queue_fixes(project_id);
CREATE INDEX idx_merge_queue_fixes_execution
    ON merge_queue_fixes(execution_id);
CREATE INDEX idx_merge_queue_fixes_state_deadline
    ON merge_queue_fixes(state, deadline_ms);

CREATE TRIGGER merge_queue_fixes_identity_immutable
BEFORE UPDATE OF entry_id, project_id, issue_id, incident_ref, ejection,
    landed_sha, original_head, diagnostics, fix_round, execution_id,
    opened_at_ms, deadline_ms
ON merge_queue_fixes
BEGIN
    SELECT RAISE(ABORT, 'a merge queue fix''s identity is immutable');
END;

CREATE TRIGGER merge_queue_fixes_settle_once
BEFORE UPDATE OF state, reentry_entry_id, reason, settled_at_ms
ON merge_queue_fixes
WHEN OLD.state <> 'open'
BEGIN
    SELECT RAISE(ABORT, 'a merge queue fix is settled once');
END;
