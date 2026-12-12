-- lineage: private
-- cairn/9067: the restart resume becomes an obligation kept on a ledger of
-- `system:restart_resume_*` events on the cut turn
-- (`runs::queries::resume_owed_restart_turns`).
--
-- A sub-agent task whose resume gives up is parked for its spawner exactly as
-- an operator's Stop parks it (`execution::delegation::runtime::operator_park`):
-- not finished, no result, resumable by a message. `cause` says which of the
-- two parked it, and `reason` carries the give-up's words for a restart park.
ALTER TABLE task_parks ADD COLUMN cause TEXT NOT NULL DEFAULT 'operator_stop'
    CHECK (cause IN ('operator_stop', 'restart_resume_given_up'));
ALTER TABLE task_parks ADD COLUMN reason TEXT;

-- `reported_at` is the claim a delivery path takes before it answers the
-- spawner; `delivered_at` is set only once that answer is persisted (the push
-- written, the resume launched, the inline answer returned), and
-- `report_claimant` names the process that took the claim. A claim a dead
-- process left undelivered binds nobody: a live path claims over it, and boot
-- wakes its waiters again (`operator_park::reconcile_undelivered_parks`).
-- Parks reported before these columns existed count as delivered.
ALTER TABLE task_parks ADD COLUMN delivered_at INTEGER;
ALTER TABLE task_parks ADD COLUMN report_claimant TEXT;
UPDATE task_parks SET delivered_at = reported_at WHERE reported_at IS NOT NULL;

-- The rollout boundary. Every turn a restart cut is owed a resume until the
-- ledger closes it, whichever boot first sees it, so a cut that predates the
-- ledger would otherwise be resumed now, however old. Close each one still at
-- its job's head (counting past refused launches) with a permanent give-up,
-- which tells nobody: the single-shot pass that preceded the ledger already
-- had its attempt and its report.
INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type, data,
                    created_at)
SELECT 'restart-resume-legacy-' || t.id,
       r.id,
       t.session_id,
       t.id,
       (SELECT COALESCE(MAX(e.sequence), 0) + 1 FROM events e WHERE e.run_id = r.id),
       CAST(strftime('%s', 'now') AS INTEGER),
       'system:restart_resume_given_up',
       json_object('eventType', 'system:restart_resume_given_up', 'sessionId', t.session_id,
                   'isError', json('false'),
                   'raw', json_object('reason', 'cut before the restart-resume ledger existed',
                                      'attempts', 0, 'permanent', json('true'))),
       CAST(strftime('%s', 'now') AS INTEGER)
  FROM turns t
  JOIN jobs j ON j.id = t.job_id
  JOIN runs r ON r.id = COALESCE(t.run_id,
                                 (SELECT lr.id FROM runs lr WHERE lr.job_id = j.id
                                   ORDER BY lr.created_at DESC, lr.rowid DESC LIMIT 1))
 WHERE t.end_reason IN ('host_restart', 'orphaned_pending')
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
