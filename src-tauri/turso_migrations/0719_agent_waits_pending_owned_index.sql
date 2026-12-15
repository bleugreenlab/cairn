-- lineage: private
-- The level-triggered waits still pending, which the scheduler's orphaned-wait
-- sweep reads every pass; the predicate is the one that read spells
-- (`durable_suspend::ORPHANED_PENDING_SQL`).
CREATE INDEX idx_agent_waits_pending_owned
ON agent_waits(created_at)
WHERE state = 'pending' AND kind IN ('duration', 'terminal', 'checks', 'check_requests', 'batch');
