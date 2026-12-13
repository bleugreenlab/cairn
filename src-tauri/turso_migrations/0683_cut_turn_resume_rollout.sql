-- lineage: private
-- cairn/9126: the resume ledger (`runs::queries::resume_owed_restart_turns`)
-- owns every cut turn, `crash` and `provider_failure` as well as a restart's.
--
-- The rollout boundary. A cut turn is owed a resume until the ledger closes
-- it, so a crash or provider failure that predates this would otherwise be
-- relaunched now, however old. Close each one still at its job's head
-- (counting past refused launches) with a permanent give-up, which tells
-- nobody: whatever stood on it before this change already had its chance. A
-- cut from the last hour is left owed: the runner that applies this may have
-- just made it, and the ledger resumes it like any other.
INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type, data,
                    created_at)
SELECT 'cut-resume-legacy-' || t.id,
       r.id,
       t.session_id,
       t.id,
       (SELECT COALESCE(MAX(e.sequence), 0) + 1 FROM events e WHERE e.run_id = r.id),
       CAST(strftime('%s', 'now') AS INTEGER),
       'system:restart_resume_given_up',
       json_object('eventType', 'system:restart_resume_given_up', 'sessionId', t.session_id,
                   'isError', json('false'),
                   'raw', json_object('reason', 'cut before the resume ledger owned it',
                                      'attempts', 0, 'permanent', json('true'))),
       CAST(strftime('%s', 'now') AS INTEGER)
  FROM turns t
  JOIN jobs j ON j.id = t.job_id
  JOIN runs r ON r.id = COALESCE(t.run_id,
                                 (SELECT lr.id FROM runs lr WHERE lr.job_id = j.id
                                   ORDER BY lr.created_at DESC, lr.rowid DESC LIMIT 1))
 WHERE t.end_reason IN ('crash', 'provider_failure')
   AND COALESCE(t.ended_at, t.updated_at) < CAST(strftime('%s', 'now') AS INTEGER) - 3600
   AND j.status NOT IN ('complete', 'failed', 'cancelled')
   AND NOT EXISTS (SELECT 1 FROM turns later
                    WHERE later.job_id = t.job_id
                      AND (later.created_at > t.created_at
                           OR (later.created_at = t.created_at AND later.sequence > t.sequence))
                      AND COALESCE(later.end_reason, '') != 'launch_refused')
   AND NOT EXISTS (SELECT 1 FROM events done
                    WHERE done.turn_id = t.id
                      AND done.event_type IN ('system:restart_resume_attempt',
                                              'system:restart_resume_given_up'));
