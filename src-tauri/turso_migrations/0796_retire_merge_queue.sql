-- lineage: private
UPDATE check_requests
   SET state = 'cancelled',
       open_key = NULL,
       diagnostic = 'Merge queue retired',
       state_since_ms = MAX(state_since_ms, unixepoch() * 1000),
       updated_ms = MAX(updated_ms, unixepoch() * 1000)
 WHERE consumer = 'merge_queue' AND state IN ('accepted', 'queued');

UPDATE check_requests
   SET cancel_requested_by = COALESCE(cancel_requested_by, 'merge queue retired'),
       updated_ms = MAX(updated_ms, unixepoch() * 1000)
 WHERE consumer = 'merge_queue' AND state IN ('granted', 'running');

DROP INDEX idx_check_requests_merge_queue_batch;
DROP INDEX idx_check_requests_merge_queue_lane;
ALTER TABLE check_requests DROP COLUMN merge_queue_batch_id;
ALTER TABLE check_requests DROP COLUMN merge_queue_lane;
ALTER TABLE check_requests DROP COLUMN merge_queue_recovery;
ALTER TABLE check_requests DROP COLUMN merge_queue_isolation;

DROP TABLE merge_queue_batch_lanes;
DROP TABLE merge_queue_batch_members;
DROP TABLE merge_queue_fixes;
DROP TABLE merge_queue_events;
DROP TABLE merge_queue_outbox;
DROP TABLE merge_queue_project_state;
DROP TABLE merge_queue_incidents;
DROP TABLE merge_queue_batches;
DROP TABLE merge_queue_entries;
