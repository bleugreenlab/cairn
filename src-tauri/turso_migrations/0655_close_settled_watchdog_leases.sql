-- lineage: private
-- cairn/9107: close the live watchdog leases whose Cairn turn has already
-- ended. A Claude or Antigravity lease names the Cairn turn it watches; the
-- reader disarms it when the provider ends that turn. Leases armed before the
-- Claude reader did so stayed `active` on settled turns until a restart closed
-- them under a reason that named a cut turn.
--
-- The `turns` match confines this to Cairn-turn leases: a Codex lease names the
-- provider's own turn, which no `turns` row carries. `recovery_claimed` leases
-- are recovery's to finish and are left alone. Each close records a
-- `disarmed` lifecycle row so the history says why the lease ended.
INSERT INTO codex_watchdog_lifecycle (
  id, run_id, session_id, provider_turn_id, generation, kind, phase, reason,
  details_json, successor_run_id, successor_turn_id, created_at
)
SELECT
  lower(hex(randomblob(16))), w.run_id, w.session_id, w.provider_turn_id,
  w.generation, 'disarmed', NULL, 'turn_settled',
  '{"source":"migration","issue":"cairn/9107"}', NULL, NULL, unixepoch()
FROM codex_watchdog_leases w
WHERE w.state IN ('active', 'expired')
  AND EXISTS (
    SELECT 1 FROM turns t
     WHERE t.id = w.provider_turn_id
       AND t.state NOT IN ('pending', 'running')
  );

UPDATE codex_watchdog_leases
   SET state = 'disarmed',
       terminal_reason = 'turn_settled',
       updated_at = unixepoch()
 WHERE state IN ('active', 'expired')
   AND EXISTS (
     SELECT 1 FROM turns t
      WHERE t.id = codex_watchdog_leases.provider_turn_id
        AND t.state NOT IN ('pending', 'running')
   );
