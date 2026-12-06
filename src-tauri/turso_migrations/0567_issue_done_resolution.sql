-- lineage: shared
-- rebuild-fk-off: Conserved(resolution_cleanups)
-- cairn/8251: `done`, a third issue resolution beside `merged` (code landed)
-- and `closed` (abandoned): the issue's work succeeded without landing code.
--
-- issues.done_at             when the issue resolved done; the durable fact
--                            `status = 'done'` projects, like merged_at and
--                            closed_at.
-- issues.done_artifact_uri   the canonical node URI of the confirmed terminal
--                            artifact the resolution recorded, or NULL.
-- issues.done_title          that artifact's title, falling back to its name.
-- issues.done_via            how it resolved: 'handoff' (an auto-confirmed
--                            report), 'confirmation' (a gate owner confirmed
--                            it), or 'manual' (a status patch).
--
-- executions.report_resolution_artifact_id / _via / _at: the durable intent
-- to resolve the execution's issue done, written in the same transaction that
-- confirms a report-ending recipe's terminal artifact, and cleared by the write
-- that resolves the issue (or by the drain when the issue no longer can). Intent
-- is only ever written at a live confirmation, so nothing already finished is
-- resolved by this migration: there is no backfill.
--
-- `resolution_cleanups.resolution` is CHECK-constrained to merged/closed and
-- the constraint cannot be widened in place, so the table is rebuilt with every
-- current column (0508, 0536) and its rows copied. Its turn trigger is dropped
-- first and recreated to also enrol turns cancelled by a `done` resolution.
-- Nothing holds a foreign key into resolution_cleanups.
ALTER TABLE issues ADD COLUMN done_at INTEGER;
ALTER TABLE issues ADD COLUMN done_artifact_uri TEXT;
ALTER TABLE issues ADD COLUMN done_title TEXT;
ALTER TABLE issues ADD COLUMN done_via TEXT;

ALTER TABLE executions ADD COLUMN report_resolution_artifact_id TEXT;
ALTER TABLE executions ADD COLUMN report_resolution_via TEXT;
ALTER TABLE executions ADD COLUMN report_resolution_at INTEGER;
CREATE INDEX idx_executions_report_resolution_pending
    ON executions(report_resolution_at)
    WHERE report_resolution_artifact_id IS NOT NULL;

DROP TRIGGER IF EXISTS resolution_cleanups_cancelled_turn;

CREATE TABLE resolution_cleanups_new (
    kind TEXT NOT NULL CHECK (kind IN ('issue', 'calls')),
    subject_id TEXT NOT NULL,
    run_id TEXT,
    resolution TEXT NOT NULL CHECK (resolution IN ('merged', 'closed', 'done')),
    resolution_generation INTEGER,
    token TEXT,
    recorded_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    retry_at_ms INTEGER,
    pending_reason TEXT,
    PRIMARY KEY (kind, subject_id)
);
INSERT INTO resolution_cleanups_new (
    kind, subject_id, run_id, resolution, resolution_generation, token,
    recorded_at, attempts, retry_at_ms, pending_reason)
SELECT kind, subject_id, run_id, resolution, resolution_generation, token,
       recorded_at, attempts, retry_at_ms, pending_reason
  FROM resolution_cleanups;
DROP TABLE resolution_cleanups;
ALTER TABLE resolution_cleanups_new RENAME TO resolution_cleanups;

CREATE TRIGGER resolution_cleanups_cancelled_turn AFTER UPDATE OF state, end_reason ON turns
WHEN NEW.state = 'cancelled'
  AND NEW.end_reason IN ('issue_merged', 'issue_closed', 'issue_done')
  AND NEW.run_id IS NOT NULL
  AND (OLD.state IS NOT 'cancelled' OR OLD.end_reason IS NOT NEW.end_reason)
BEGIN
    INSERT OR IGNORE INTO resolution_cleanups (kind, subject_id, run_id, resolution, resolution_generation, recorded_at)
    VALUES ('calls', NEW.id, NEW.run_id,
            CASE NEW.end_reason
                WHEN 'issue_merged' THEN 'merged'
                WHEN 'issue_done' THEN 'done'
                ELSE 'closed'
            END,
            NULL, unixepoch());
END;
