-- lineage: private
-- cairn/8823: a metric accepted with its validation pending (its query names
-- a table or column its `issue` adds, and the running build lacked it) was
-- read at once and recorded a failed reading. A pending or failed metric is
-- now unscheduled until its validation settles, so:
--
-- 1. Remove those false failures: failed readings of a metric that names an
--    issue, whose error is the missing schema, in a generation that never read
--    successfully. Its history starts at its first real read.
-- 2. Unschedule every SQL metric not yet validated, so the boot that
--    validates it is what makes it due.
DELETE FROM metric_readings
 WHERE status = 'failed'
   AND (error LIKE '%no such table%' OR error LIKE '%no such column%')
   AND metric_id IN (SELECT id FROM metrics WHERE validation_issue_uri IS NOT NULL)
   AND NOT EXISTS (
     SELECT 1 FROM metric_readings ok
      WHERE ok.metric_id = metric_readings.metric_id
        AND ok.generation = metric_readings.generation
        AND ok.status = 'ok'
   );

UPDATE metrics
   SET scheduled_due_at_ms = NULL, next_due_at_ms = NULL
 WHERE source_kind = 'sql' AND validation <> 'validated' AND current_attempt_id IS NULL;
