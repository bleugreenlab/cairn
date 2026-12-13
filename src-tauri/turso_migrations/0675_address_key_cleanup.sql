-- lineage: private
-- cairn/9100: two address keys the gate found in the way.
--
-- `idx_thread_services_thread_name_version` duplicates the table's own
-- UNIQUE (thread_id, name, version) constraint without its uniqueness, and
-- the planner preferred it, so a thread service address did not seek a unique
-- key. It is dropped; the constraint's index serves every reader it served.
--
-- A permission address (`.../permissions/{segment}`) resolves by
-- `permission_requests (job_id, uri_segment)`. The read matched
-- `COALESCE(pr.job_id, r.job_id)`, which no index serves, because 25 legacy
-- rows on the 12-11 live store held neither a job nor a segment; their address
-- was a list position (`perm-{N}`) that could repeat a stored segment. Each
-- takes its run's job and a stable segment, `perm-legacy-{rowid}`.

DROP INDEX idx_thread_services_thread_name_version;

UPDATE permission_requests
   SET job_id = (SELECT r.job_id FROM runs r WHERE r.id = permission_requests.run_id)
 WHERE job_id IS NULL;

UPDATE permission_requests
   SET uri_segment = 'perm-legacy-' || rowid
 WHERE uri_segment IS NULL AND job_id IS NOT NULL;
