-- lineage: private
-- rebuild-fk-off: Conserved(threads)
-- cairn/8650 (tenet 1510): a thread may have child threads, one level deep.
--
-- threads.parent_thread_id   the top-level thread a child thread belongs to;
--                            NULL for a top-level thread. One level deep is
--                            enforced by the write path (a parent must itself
--                            have no parent), not by a constraint.
-- threads.hierarchy_revision bumped on the PARENT row by every structural write
--                            beneath it (create, close, reopen of a child), so
--                            two concurrent structural writes under one parent
--                            conflict on a shared row instead of write-skewing.
--
-- A child's name is unique among its parent's children, and a top-level name
-- is unique among top-level threads: two parents may each have `latency`
-- beside a top-level `latency`. The old table constraint UNIQUE(project_id,
-- name) would forbid that and cannot be dropped in place, so the table is
-- rebuilt with every current column (0156, 0160, 0221, 0322/0323) and its rows
-- copied by id. A nullable composite UNIQUE could not protect top-level names
-- (NULLs are distinct), hence the two partial unique indexes.
--
-- Thirteen tables hold a foreign key into threads(id); ids are copied
-- unchanged, so every referencing row still resolves.
CREATE TABLE threads_new (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    jurisdiction TEXT,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'closed')),
    attention TEXT NOT NULL DEFAULT 'none',
    definition TEXT,
    migrated_from_number INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    next_branch_number INTEGER NOT NULL DEFAULT 1,
    parent_thread_id TEXT REFERENCES threads(id),
    hierarchy_revision INTEGER NOT NULL DEFAULT 0,
    UNIQUE (project_id, migrated_from_number)
);
INSERT INTO threads_new (
    id, project_id, name, jurisdiction, status, attention, definition,
    migrated_from_number, created_at, updated_at, next_branch_number)
SELECT id, project_id, name, jurisdiction, status, attention, definition,
       migrated_from_number, created_at, updated_at, next_branch_number
  FROM threads;
DROP TABLE threads;
ALTER TABLE threads_new RENAME TO threads;

CREATE UNIQUE INDEX idx_threads_top_level_name
    ON threads(project_id, name) WHERE parent_thread_id IS NULL;
CREATE UNIQUE INDEX idx_threads_child_name
    ON threads(parent_thread_id, name) WHERE parent_thread_id IS NOT NULL;
