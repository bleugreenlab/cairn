-- lineage: private
-- rebuild-fk-off: Conserved(parent_wakes)
-- cairn/9064 (tenet 1510): the operator's own acts on a child thread are its
-- parent's to know. Three kinds join the two a child's attention owes:
--
--   operator_message  the operator's messages to the child in one sitting,
--                     told passively as one line once he has been quiet on
--                     the child for `parent_wakes::SITTING_GAP_SECS`. Keyed
--                     by the sitting's first message; `at` is that message's
--                     time and `detail_json` carries the count and the last.
--   operator_stop     the operator pressed Stop on the child's session, keyed
--                     by the turn the Stop met, told with a wake.
--   operator_close    the operator closed the child, keyed by the child, told
--                     with a wake; a reopen settles it, so a later close is
--                     told again.
--
-- None of the three ever falls back to the operator: he did it himself.
CREATE TABLE parent_wakes_rebuilt (
    kind TEXT NOT NULL CHECK (kind IN (
        'question', 'agent_failed', 'operator_message', 'operator_stop', 'operator_close')),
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
INSERT INTO parent_wakes_rebuilt (kind, source_id, project_id, job_id, turn_id, child_thread_id,
    parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at, attempts,
    last_error, finished_at)
SELECT kind, source_id, project_id, job_id, turn_id, child_thread_id,
    parent_thread_id, at, background, detail_json, state, due_at, next_attempt_at, attempts,
    last_error, finished_at
  FROM parent_wakes;
DROP TABLE parent_wakes;
ALTER TABLE parent_wakes_rebuilt RENAME TO parent_wakes;

-- The sweep's due wakes and its sleep bound.
CREATE INDEX idx_parent_wakes_owed
    ON parent_wakes(next_attempt_at) WHERE state = 'owed';

-- Writers that address every wake of a job; led by job_id, so the cascade
-- from a deleted job seeks its rows.
CREATE INDEX idx_parent_wakes_job ON parent_wakes(job_id, kind);

-- A child's open sitting, and its close to settle on reopen.
CREATE INDEX idx_parent_wakes_child ON parent_wakes(child_thread_id, kind);
