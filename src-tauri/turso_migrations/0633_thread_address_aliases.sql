-- lineage: private
-- rebuild-fk-off: Conserved(threads)
-- cairn/8654 (tenet 1517): a thread's former addresses keep resolving.
--
-- thread_address_aliases   one row per former address: `name` in the project's
--                          top-level scope (parent_thread_id NULL) or among
--                          one parent's children. Each row names the thread
--                          by id, never another name, so a chain of renames
--                          is one lookup. A row lives until another thread
--                          takes the name, or its thread is deleted.
--
-- The issue number a thread migrated from at the cutover was the one alias
-- before this, kept in threads.migrated_from_number. It becomes a
-- 'migrated_number' row here, so there is one alias mechanism. The column sits
-- in a table-level UNIQUE constraint and cannot be dropped in place, so
-- `threads` is rebuilt without it, as 0611 rebuilt it: every other column and
-- both partial unique name indexes are kept, and rows are copied by id so
-- every table referencing threads(id) still resolves.
CREATE TABLE thread_address_aliases (
    id INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id),
    parent_thread_id TEXT REFERENCES threads(id),
    name TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads(id),
    kind TEXT NOT NULL CHECK (kind IN ('renamed', 'moved', 'migrated_number')),
    created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_thread_address_aliases_top_level
    ON thread_address_aliases(project_id, name) WHERE parent_thread_id IS NULL;
CREATE UNIQUE INDEX idx_thread_address_aliases_child
    ON thread_address_aliases(parent_thread_id, name) WHERE parent_thread_id IS NOT NULL;
CREATE INDEX idx_thread_address_aliases_thread ON thread_address_aliases(thread_id);
CREATE INDEX idx_thread_address_aliases_project ON thread_address_aliases(project_id);
CREATE INDEX idx_thread_address_aliases_parent ON thread_address_aliases(parent_thread_id);

INSERT INTO thread_address_aliases (project_id, parent_thread_id, name, thread_id, kind, created_at)
SELECT project_id, NULL, CAST(migrated_from_number AS TEXT), id, 'migrated_number', created_at
  FROM threads
 WHERE migrated_from_number IS NOT NULL;

CREATE TABLE threads_new (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    jurisdiction TEXT,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'closed')),
    attention TEXT NOT NULL DEFAULT 'none',
    definition TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    next_branch_number INTEGER NOT NULL DEFAULT 1,
    parent_thread_id TEXT REFERENCES threads(id),
    hierarchy_revision INTEGER NOT NULL DEFAULT 0
);
INSERT INTO threads_new (
    id, project_id, name, jurisdiction, status, attention, definition,
    created_at, updated_at, next_branch_number, parent_thread_id, hierarchy_revision)
SELECT id, project_id, name, jurisdiction, status, attention, definition,
       created_at, updated_at, next_branch_number, parent_thread_id, hierarchy_revision
  FROM threads;
DROP TABLE threads;
ALTER TABLE threads_new RENAME TO threads;

CREATE UNIQUE INDEX idx_threads_top_level_name
    ON threads(project_id, name) WHERE parent_thread_id IS NULL;
CREATE UNIQUE INDEX idx_threads_child_name
    ON threads(parent_thread_id, name) WHERE parent_thread_id IS NOT NULL;
-- The retired UNIQUE(project_id, migrated_from_number) was the one full index
-- leading with project_id, which a project delete walks.
CREATE INDEX idx_threads_project ON threads(project_id);
