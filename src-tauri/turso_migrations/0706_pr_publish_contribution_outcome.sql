-- lineage: private
-- A cut job's PR step settles its publish attempt as `contribution`: it hands
-- the branch to the upstream contribution request and publishes nothing.
CREATE TABLE pr_publish_attempts_next (
    id TEXT PRIMARY KEY,
    action_run_id TEXT NOT NULL REFERENCES action_runs(id) ON DELETE CASCADE,
    cycle INTEGER NOT NULL DEFAULT 1,
    attempt INTEGER NOT NULL,
    input_revision TEXT,
    outcome TEXT CHECK (outcome IN ('published', 'failed', 'contribution')),
    detail TEXT,
    started_at INTEGER NOT NULL,
    settled_at INTEGER,
    dispatched_at INTEGER,
    UNIQUE(action_run_id, cycle, attempt)
);
INSERT INTO pr_publish_attempts_next
    (id, action_run_id, cycle, attempt, input_revision, outcome, detail, started_at, settled_at, dispatched_at)
SELECT id, action_run_id, cycle, attempt, input_revision, outcome, detail, started_at, settled_at, dispatched_at
  FROM pr_publish_attempts;
DROP TABLE pr_publish_attempts;
ALTER TABLE pr_publish_attempts_next RENAME TO pr_publish_attempts;
CREATE INDEX idx_pr_publish_attempts_run ON pr_publish_attempts(action_run_id, cycle DESC, attempt DESC);
