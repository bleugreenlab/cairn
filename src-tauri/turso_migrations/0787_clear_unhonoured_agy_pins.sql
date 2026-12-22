-- lineage: private
-- Antigravity launches recorded an account on the session but ran in the legacy
-- home, so every conversation recorded before this migration lives there. Its
-- pin is cleared to say so. A queued fork also reads its parent's conversation
-- from the legacy home, so its session is unpinned with it.
UPDATE sessions
   SET account_id = NULL
 WHERE backend = 'agy'
   AND account_id IS NOT NULL
   AND (backend_id IS NOT NULL
        OR id IN (SELECT session_id FROM prepared_ordinary_launches
                   WHERE json_extract(session_start_json, '$.kind') = 'fork'));

UPDATE prepared_ordinary_launches
   SET provider_account_id = NULL
 WHERE provider_account_id IS NOT NULL
   AND session_id IN (SELECT id FROM sessions
                       WHERE backend = 'agy' AND account_id IS NULL);

-- A yield hold armed on such a conversation records the legacy home's refusal,
-- not that account's.
UPDATE provider_limit_holds
   SET account_id = NULL,
       boundary_account_id = NULL
 WHERE backend = 'agy'
   AND state = 'active'
   AND kind = 'yield'
   AND job_id IN (SELECT j.id FROM jobs j
                    JOIN sessions s ON s.id = j.current_session_id
                   WHERE s.backend = 'agy'
                     AND s.account_id IS NULL
                     AND s.backend_id IS NOT NULL);
