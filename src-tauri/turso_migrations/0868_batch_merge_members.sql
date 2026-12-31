-- lineage: private

CREATE TABLE batch_merge_members (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL,
    merge_request_id TEXT NOT NULL REFERENCES merge_requests(id) ON DELETE CASCADE,
    issue_id TEXT,
    execution_id TEXT,
    job_id TEXT NOT NULL,
    pr_number INTEGER,
    head_sha TEXT NOT NULL,
    merge_method TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_identity TEXT,
    surface TEXT NOT NULL,
    notification_destination TEXT NOT NULL,
    precondition TEXT,
    enrolled_at INTEGER NOT NULL,
    batch_issue_id TEXT,
    batch_seq INTEGER,
    squash_commit_sha TEXT,
    status TEXT NOT NULL DEFAULT 'batched'
        CHECK (status IN ('batched', 'sealed', 'rebasing', 'merged', 'ejected', 'cancelled')),
    bounce_count INTEGER NOT NULL DEFAULT 0 CHECK (bounce_count >= 0),
    ejected_reason TEXT,
    outcome TEXT,
    notified INTEGER NOT NULL DEFAULT 0 CHECK (notified IN (0, 1)),
    updated_at INTEGER NOT NULL,
    CHECK ((status IN ('merged', 'ejected', 'cancelled')) = (outcome IS NOT NULL)),
    CHECK ((status = 'ejected') = (ejected_reason IS NOT NULL)),
    CHECK (status <> 'sealed' OR batch_issue_id IS NOT NULL),
    CHECK (notified = 0 OR outcome IS NOT NULL)
);

CREATE UNIQUE INDEX idx_batch_merge_members_active ON batch_merge_members(merge_request_id)
    WHERE status IN ('batched', 'sealed', 'rebasing');
CREATE INDEX idx_batch_merge_members_merge_request ON batch_merge_members(merge_request_id);
CREATE INDEX idx_batch_merge_members_execution ON batch_merge_members(execution_id)
    WHERE status IN ('batched', 'sealed', 'rebasing');
CREATE INDEX idx_batch_merge_members_waiting ON batch_merge_members(project_id, enrolled_at, id)
    WHERE status = 'batched';
CREATE INDEX idx_batch_merge_members_batch ON batch_merge_members(batch_issue_id)
    WHERE batch_issue_id IS NOT NULL;
CREATE INDEX idx_batch_merge_members_pending ON batch_merge_members(id)
    WHERE notified = 0;
