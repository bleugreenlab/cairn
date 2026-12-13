-- lineage: private
-- cairn/9179: close the live Codex watchdog leases left armed after Cairn
-- settled the turn they guarded. A Codex lease names the provider's own turn,
-- which no `turns` row carries, so 0655 left them alone. The host now disarms a
-- Codex lease the moment it settles the Cairn turn; leases armed before that
-- stayed `active` (or `expired`, awaiting a recovery that would only stand
-- down) on runs with no turn in flight.
--
-- A lease whose run has no `pending` or `running` turn guards nothing.
-- `recovery_claimed` leases are recovery's to finish and are left alone. Each
-- close records a `disarmed` lifecycle row so the history says why it ended.
INSERT INTO codex_watchdog_lifecycle (
  id, run_id, session_id, provider_turn_id, generation, kind, phase, reason,
  details_json, successor_run_id, successor_turn_id, created_at
)
SELECT
  lower(hex(randomblob(16))), w.run_id, w.session_id, w.provider_turn_id,
  w.generation, 'disarmed', NULL, 'turn_settled',
  '{"source":"migration","issue":"cairn/9179"}', NULL, NULL, unixepoch()
FROM codex_watchdog_leases w
WHERE w.state IN ('active', 'expired')
  AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.id = w.provider_turn_id)
  AND NOT EXISTS (
    SELECT 1 FROM turns t
     WHERE t.run_id = w.run_id
       AND t.state IN ('pending', 'running')
  );

UPDATE codex_watchdog_leases
   SET state = 'disarmed',
       terminal_reason = 'turn_settled',
       updated_at = unixepoch()
 WHERE state IN ('active', 'expired')
   AND NOT EXISTS (
     SELECT 1 FROM turns t WHERE t.id = codex_watchdog_leases.provider_turn_id
   )
   AND NOT EXISTS (
     SELECT 1 FROM turns t
      WHERE t.run_id = codex_watchdog_leases.run_id
        AND t.state IN ('pending', 'running')
   );
