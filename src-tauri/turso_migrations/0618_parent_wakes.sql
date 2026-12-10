-- lineage: private
-- Tenet 1510: a child thread's own attention (a question its session or a
-- task beneath it asks, a failed turn of its session) is its parent's, not
-- the operator's. `cairn_db::stored_status::notifications` routes such a
-- cause here instead of to `operator_notifications`, in the cause's own
-- transaction, as a wake owed to the parent; the gate sweep pass delivers it
-- as one message to the parent and retries a failed delivery. One still
-- undelivered `parent_wakes::FALLBACK_AFTER_SECS` after it fell due becomes
-- the operator's notification after all, labelled with the child's address.
--
-- Keyed like the operator entry it stands in for (kind and the cause's id),
-- so a fallback writes exactly that entry and a cause is owed at most once.
--
--   state          owed: not yet delivered. delivered: the parent has the
--                  message. settled: the cause resolved first (a question
--                  answered or withdrawn, a successor turn). fell_back: the
--                  operator was given it.
--   due_at         deliverable from; for a failure an automatic recovery owes
--                  a successor, the recovery's deadline, so the parent hears
--                  of it only if the recovery never comes.
--   next_attempt_at the next delivery attempt: due_at, a claim while a pass
--                  delivers, or a retry after a failed one.
CREATE TABLE parent_wakes (
    kind TEXT NOT NULL CHECK (kind IN ('question', 'agent_failed')),
    source_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    turn_id TEXT,
    child_thread_id TEXT NOT NULL,
    parent_thread_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    background INTEGER NOT NULL DEFAULT 0 CHECK (background IN (0, 1)),
    detail_json TEXT NOT NULL DEFAULT '{}',
    state TEXT NOT NULL CHECK (state IN ('owed', 'delivered', 'settled', 'fell_back')),
    due_at INTEGER NOT NULL,
    next_attempt_at INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    finished_at INTEGER,
    PRIMARY KEY (kind, source_id)
);

-- The sweep's due wakes and its sleep bound.
CREATE INDEX idx_parent_wakes_owed
    ON parent_wakes(next_attempt_at) WHERE state = 'owed';

-- Writers that address every wake of a job; led by job_id, so the cascade
-- from a deleted job seeks its rows.
CREATE INDEX idx_parent_wakes_job ON parent_wakes(job_id, kind);
