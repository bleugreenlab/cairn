-- lineage: private
-- cairn/8834: a sub-agent task stopped through its own address with
-- patch {action:"stop"}, by its spawner lineage or the operator. One row per
-- stopped task job, written in the transaction that cancels it
-- (`execution::delegation::runtime::spawner_stop`). The parent's blocked call,
-- a background task's notice and the task's summary read it to say who stopped
-- the task and why; stopped_at minus jobs.started_at is how long it had run.
CREATE TABLE task_stops (
    job_id TEXT NOT NULL PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    -- The stopping principal's home URI, or `operator`.
    stopped_by TEXT NOT NULL,
    by_operator INTEGER NOT NULL CHECK(by_operator IN (0, 1)),
    reason TEXT,
    stopped_at INTEGER NOT NULL
);
