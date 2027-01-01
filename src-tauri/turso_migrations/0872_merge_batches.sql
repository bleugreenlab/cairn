-- lineage: private

CREATE TABLE merge_batches (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    branch TEXT NOT NULL,
    parent_thread_id TEXT,
    issue_id TEXT,
    execution_id TEXT,
    state TEXT NOT NULL DEFAULT 'sealing'
        CHECK (state IN ('sealing', 'active', 'merged', 'abandoned')),
    remediation_execution_id TEXT,
    lane_retries INTEGER NOT NULL DEFAULT 0 CHECK (lane_retries >= 0),
    lane_retry_head TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK (state <> 'active' OR (issue_id IS NOT NULL AND execution_id IS NOT NULL))
);

CREATE UNIQUE INDEX idx_merge_batches_seq ON merge_batches(project_id, seq);
CREATE UNIQUE INDEX idx_merge_batches_open ON merge_batches(project_id)
    WHERE state IN ('sealing', 'active');
CREATE INDEX idx_merge_batches_issue ON merge_batches(issue_id)
    WHERE issue_id IS NOT NULL;
