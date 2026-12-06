-- lineage: shared
-- Make the pending report-resolution index covering for the drain that walks it
-- (execution::report_resolution::drain_all), which selects the id of every
-- execution still holding a resolution intent, oldest first.
--
-- 0567 indexed only report_resolution_at, so each pending row the drain listed
-- was sought back into executions to read its id, and Turso assembles the whole
-- row, snapshot included, to read any column of it (docs/database.md). Carrying
-- id in the index lets the drain read the index alone. The predicate is spelled
-- exactly as the drain spells its WHERE, so the partial index still applies.
DROP INDEX IF EXISTS idx_executions_report_resolution_pending;
CREATE INDEX idx_executions_report_resolution_pending
    ON executions(report_resolution_at, id)
    WHERE report_resolution_artifact_id IS NOT NULL;
