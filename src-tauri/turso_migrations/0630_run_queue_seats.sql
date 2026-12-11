-- lineage: private
-- Only rows already present at migration need the positional bootstrap.
ALTER TABLE run_queue ADD COLUMN seat_place INTEGER NOT NULL DEFAULT 0;
ALTER TABLE run_queue ADD COLUMN move_intent INTEGER NOT NULL DEFAULT 0;
ALTER TABLE run_queue ADD COLUMN admitted_at INTEGER;
ALTER TABLE run_queue ADD COLUMN seat_epoch INTEGER NOT NULL DEFAULT 0;
UPDATE run_queue SET seat_place = -1;

ALTER TABLE run_queue ADD COLUMN external_wait TEXT;
ALTER TABLE run_queue ADD COLUMN observed_group TEXT;

CREATE TABLE queue_decisions (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    runner_id TEXT NOT NULL,
    observed_at INTEGER NOT NULL,
    cause TEXT NOT NULL,
    cap INTEGER NOT NULL,
    prior_seated_external INTEGER NOT NULL,
    seated_external INTEGER NOT NULL
);

CREATE TABLE queue_seat_losses (
    loss_decision_id INTEGER NOT NULL REFERENCES queue_decisions(seq) ON DELETE CASCADE,
    runner_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    membership_id TEXT NOT NULL,
    seat_epoch INTEGER NOT NULL,
    prior_place INTEGER NOT NULL,
    effective_place INTEGER,
    old_group TEXT NOT NULL,
    new_group TEXT,
    -- seat_displacement, own_slice_trade, or self_demotion (the mover's own entry).
    cause TEXT NOT NULL,
    PRIMARY KEY (loss_decision_id, membership_id)
);
CREATE INDEX idx_queue_seat_loss_current
    ON queue_seat_losses(membership_id, seat_epoch);
-- The engine's foreign-key counter on a queue_decisions delete seeks only an
-- index on exactly the child column; the composite primary key leading with
-- it is scanned (EXPLAIN shows Rewind queue_seat_losses). Pruning deletes
-- decisions every settle, so both cascade children need their exact index.
CREATE INDEX idx_queue_seat_losses_decision
    ON queue_seat_losses(loss_decision_id);

CREATE TABLE queue_thread_pressure (
    seq INTEGER NOT NULL REFERENCES queue_decisions(seq) ON DELETE CASCADE,
    runner_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    seated_external INTEGER NOT NULL,
    observed_at INTEGER NOT NULL,
    PRIMARY KEY (seq, project_id, thread_id)
);
CREATE INDEX idx_queue_thread_pressure_latest
    ON queue_thread_pressure(project_id, thread_id, runner_id, seq);
CREATE INDEX idx_queue_thread_pressure_seq
    ON queue_thread_pressure(seq);

CREATE TABLE queue_unseated_wakes (
    runner_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    membership_id TEXT NOT NULL,
    wait_cycle INTEGER NOT NULL REFERENCES queue_decisions(seq),
    ready_at INTEGER NOT NULL,
    seated_at INTEGER,
    closed_at INTEGER,
    PRIMARY KEY (membership_id, wait_cycle)
);
CREATE INDEX idx_queue_unseated_wakes_day
    ON queue_unseated_wakes(project_id, ready_at);
CREATE INDEX idx_queue_unseated_wakes_cycle
    ON queue_unseated_wakes(wait_cycle);

CREATE TABLE queue_turn_stops (
    runner_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    membership_id TEXT NOT NULL,
    loss_decision_id INTEGER NOT NULL,
    turn_id TEXT NOT NULL PRIMARY KEY,
    stopped_at INTEGER NOT NULL,
    cause TEXT NOT NULL,
    -- Seated waiters left by the losing decision, not recounted at the stop.
    seated_external_at_decision INTEGER NOT NULL
);
CREATE INDEX idx_queue_turn_stops_day
    ON queue_turn_stops(project_id, stopped_at);

CREATE TABLE queue_coverage (
    runner_id TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    observed_through INTEGER NOT NULL,
    PRIMARY KEY (runner_id, started_at)
);
