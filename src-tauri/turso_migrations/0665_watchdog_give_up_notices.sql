-- lineage: private
-- One row per watchdog give-up notice (cairn/9104): the node notice a give-up
-- wrote, the lease whose recovery gave up, and whether that recovery has since
-- settled the node's job. The filer is told what the node now is, so its
-- notice is delivered only once `ready_at` is set, by the recovery's own
-- settlement: `settled` when it recomputed the job it released, or
-- `nothing_to_settle` when the give-up released no cut turn.
CREATE TABLE watchdog_give_up_notices (
    notice_id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL,
    provider_turn_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    settlement TEXT CHECK (settlement IS NULL OR settlement IN ('settled', 'nothing_to_settle')),
    ready_at INTEGER,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_watchdog_give_up_notices_lease
  ON watchdog_give_up_notices(run_id, session_id, provider_turn_id, generation);

CREATE INDEX idx_watchdog_give_up_notices_ready
  ON watchdog_give_up_notices(ready_at);

CREATE INDEX idx_watchdog_give_up_notices_job
  ON watchdog_give_up_notices(job_id);
