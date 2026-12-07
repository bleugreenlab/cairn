-- lineage: private
-- The grant belongs to the owning thread; the issue only receives row writes.
CREATE TABLE thread_db_grants (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
    tables_json TEXT NOT NULL CHECK (json_valid(tables_json) AND json_type(tables_json) = 'array' AND json_array_length(tables_json) > 0),
    granted_by TEXT NOT NULL,
    granted_at INTEGER NOT NULL,
    revoked_at INTEGER,
    revoked_by TEXT,
    lapsed_at INTEGER
);
CREATE UNIQUE INDEX thread_db_grants_live ON thread_db_grants(thread_id, issue_id)
    WHERE revoked_at IS NULL AND lapsed_at IS NULL;
CREATE INDEX thread_db_grants_issue ON thread_db_grants(issue_id) WHERE lapsed_at IS NULL;
CREATE INDEX thread_db_grants_project ON thread_db_grants(project_id);
-- Cascading deletes must also find historical (revoked or lapsed) grants.
CREATE INDEX thread_db_grants_thread ON thread_db_grants(thread_id);
CREATE INDEX thread_db_grants_issue_all ON thread_db_grants(issue_id);
