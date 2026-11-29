-- lineage: shared
-- cairn/7687: the retention evictor's walk over notification entries the
-- center no longer shows. An entry its own cause resolved enters this index;
-- an open entry, or a failure a recovery still owes a successor (cause_open
-- 0, resolved_at NULL, owed_until set), never does. The evictor deletes the
-- ones resolved before the center's seven-day window, oldest first.
CREATE INDEX idx_operator_notifications_prunable
    ON operator_notifications(resolved_at)
    WHERE resolved_at IS NOT NULL AND cause_open = 0 AND owed_until IS NULL;
