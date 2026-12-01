-- lineage: private
-- cairn/7863: the boot-time import of pre-durable write grants could not tell a
-- claim whose write request was never durable from one whose request settled
-- and was then deleted by retention, so it re-filed already-retired write lanes
-- as `legacy_fixer` check requests and moved the claim's write consumer onto
-- them. Those requests named a retired handle in their recording contract and
-- retried recording forever. The import is gone; its consumers are retired
-- here, before `retire_misfired_legacy_write_requests` deletes the requests
-- they name, so each claim keeps only consumers that have ended, which is what
-- is true of it.
UPDATE check_lane_adoption_waiters
   SET state = CASE WHEN state = 'recorded' THEN 'recorded_undelivered' ELSE 'cancelled' END,
       evidence = 'legacy import misfire: original write consumer '
           || COALESCE((SELECT r.requester_ref FROM check_requests r
                         WHERE r.id = check_lane_adoption_waiters.consumer_ref), 'unknown')
           || ' was already settled; re-filed request retired',
       updated_ms = MAX(updated_ms, unixepoch() * 1000)
 WHERE consumer = 'write'
   AND state IN ('running', 'awaiting_adoption', 'joined', 'recorded')
   AND consumer_ref IN (
       SELECT id FROM check_requests
        WHERE consumer = 'write'
          AND json_extract(context_json, '$.write_lane.phase') = 'legacy_fixer');
