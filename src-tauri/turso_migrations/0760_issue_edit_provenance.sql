-- lineage: private

CREATE TABLE issue_edit_provenance (
    id TEXT PRIMARY KEY NOT NULL,
    issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
    actor_label TEXT NOT NULL,
    appearance_snapshot_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_issue_edit_provenance_issue
    ON issue_edit_provenance(issue_id, created_at);
