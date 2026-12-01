-- lineage: shared
-- cairn/7863: the write requests the retired legacy import filed. None was
-- legitimate (each re-filed a lane whose own request had already settled),
-- and the `legacy_fixer` phase they name no longer exists, so they are
-- deleted rather than settled. A private database has already retired the
-- consumers they held (`retire_misfired_legacy_write_waiters`).
DELETE FROM check_requests
 WHERE consumer = 'write'
   AND json_extract(context_json, '$.write_lane.phase') = 'legacy_fixer';
