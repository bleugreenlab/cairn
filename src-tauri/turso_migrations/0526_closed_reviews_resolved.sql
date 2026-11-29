-- lineage: shared
-- cairn/7687: a closed review records when it closed, like every other cause,
-- so it enters idx_operator_notifications_prunable and the retention evictor
-- deletes it after the center's seven-day window. Rows closed before the
-- writers recorded it take the latest time known for them: their artifact's
-- last write (a confirmation stamps it), or the review's own start.
UPDATE operator_notifications
   SET resolved_at = MAX(at, COALESCE(
           (SELECT a.updated_at FROM artifacts a WHERE a.id = operator_notifications.source_id),
           at))
 WHERE kind = 'awaiting_review' AND cause_open = 0 AND resolved_at IS NULL;
