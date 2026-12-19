-- lineage: private
CREATE TABLE thread_tools (
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    definition TEXT NOT NULL,
    PRIMARY KEY (thread_id, name)
);

CREATE TABLE node_tools (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    definition TEXT NOT NULL,
    PRIMARY KEY (job_id, name)
);

ALTER TABLE run_batch_requests ADD COLUMN scoped_tool INTEGER NOT NULL DEFAULT 0 CHECK (scoped_tool IN (0, 1));
