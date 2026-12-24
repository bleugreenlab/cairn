-- lineage: private
-- Keeps the first detection of an upgrade that changes operator configuration.
CREATE TABLE operator_upgrade_notices (
    entry_key TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL,
    category TEXT NOT NULL,
    resource TEXT NOT NULL,
    summary TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_operator_upgrade_notices_project
    ON operator_upgrade_notices (project_id);
