-- lineage: private

-- A turn whose turn-end tail a provider reader handed to its job's lane and
-- that has not finished yet (cairn-core orchestrator::lifecycle::turn_end_tail).
-- Written before the turn is settled and deleted when the tail ends, so boot
-- finishes a tail a crash cut off, and the live sweeps leave the job alone
-- while one is owed. No foreign keys: a job and its turns may live in a team
-- replica while this row stays in the host's private database.
CREATE TABLE turn_end_tails_owed (
    turn_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    owed_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_turn_end_tails_owed_job ON turn_end_tails_owed(job_id);
