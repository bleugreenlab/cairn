-- lineage: private
-- Keep cuts from the installing shutdown owed, using the original rollout
-- clock even when this repair runs much later. Keep the historical payload
-- (including any compressed copy); only the marker's label changes.
UPDATE events
   SET event_type = 'system:restart_resume_rollout_corrected',
       data = json_set(data, '$.eventType', 'system:restart_resume_rollout_corrected')
 WHERE id IN (
    SELECT 'restart-resume-legacy-' || t.id
      FROM turns t
     WHERE t.end_reason IN ('host_restart', 'orphaned_pending')
       AND COALESCE(t.ended_at, t.updated_at) >= (
           SELECT applied_at - 3600 FROM cairn_schema_migrations
            WHERE name = 'restart_resume_obligation'
       )
 )
   AND id = 'restart-resume-legacy-' || turn_id
   AND event_type = 'system:restart_resume_given_up';
