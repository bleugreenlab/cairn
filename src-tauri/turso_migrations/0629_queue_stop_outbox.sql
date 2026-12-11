-- lineage: private
-- The turn transaction owns the stop. The queue runner copies its evidence
-- to its private ledger once, even when the turn lives in a team replica.
CREATE TABLE queue_turn_stop_outbox (
    turn_id TEXT PRIMARY KEY NOT NULL,
    runner_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    membership_id TEXT NOT NULL,
    loss_decision_id INTEGER NOT NULL,
    stopped_at INTEGER NOT NULL,
    cause TEXT NOT NULL,
    seated_external_at_decision INTEGER NOT NULL,
    published_at INTEGER
);
CREATE INDEX idx_queue_turn_stop_outbox_pending
    ON queue_turn_stop_outbox(runner_id, stopped_at) WHERE published_at IS NULL;

-- A resolved hold whose old head still owns the job has not handed off yet.
CREATE INDEX idx_provider_limit_holds_undriven_supply
    ON provider_limit_holds(job_id, turn_id)
    WHERE state='resolved' AND kind='resume'
      AND boundary_source IN ('supply_reset','recheck');
