-- lineage: private
-- cairn/8863: the operator's Stop on a sub-agent task interrupts its turn and
-- parks it warm; its job stays non-terminal and a message resumes it. One row
-- per such stop (`execution::delegation::runtime::operator_park`), written by
-- `operator_stop_job` / `operator_stop_run` when the stopped job is a delegated
-- task. A parent waiting on the task is answered from it, the task's summary
-- says it, and stops can be counted. A stop that ENDS a task is `task_stops`;
-- a park the task's spawner later turns into a stop has a row in both.
CREATE TABLE task_parks (
    id TEXT NOT NULL PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    -- The task's head turn (`jobs.current_turn_id`) the stop left. While it is
    -- still the head and the job is not terminal, the task is parked; a later
    -- head means a message resumed it.
    turn_id TEXT,
    parked_at INTEGER NOT NULL,
    -- When the waiting parent was told (its call answered, or a notice
    -- pushed); NULL while nobody has been. Set once, first writer wins.
    reported_at INTEGER
);
CREATE INDEX idx_task_parks_job_id ON task_parks(job_id);
