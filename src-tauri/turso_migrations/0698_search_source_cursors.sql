-- lineage: private
-- cairn/9032: what the search index last ingested from each source outside
-- the database, per scope. `project_id` is the scope: a project id, or empty
-- for the workspace. `stamp` is the source's own change marker: the hash of
-- the generated help pages, a library listing's input stamps, or the default
-- branch commit a project's files were indexed at. A sweep compares it with
-- the source's current marker and queues a resync when they differ.
CREATE TABLE search_source_cursors (
    source TEXT NOT NULL,
    project_id TEXT NOT NULL,
    stamp TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (source, project_id)
);
