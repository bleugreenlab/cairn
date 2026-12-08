-- lineage: private
CREATE TABLE issue_endorsements (
 issue_id TEXT NOT NULL,
 principal_key TEXT NOT NULL,
 reason TEXT NOT NULL DEFAULT '',
 since INTEGER NOT NULL,
 ended_at INTEGER,
 ended_by TEXT,
 PRIMARY KEY (issue_id, principal_key)
);
CREATE INDEX idx_issue_endorsements_principal_active
 ON issue_endorsements(principal_key, issue_id) WHERE ended_at IS NULL;
CREATE TABLE issue_endorsement_events (
 id TEXT PRIMARY KEY,
 issue_id TEXT NOT NULL,
 principal_key TEXT NOT NULL,
 action TEXT NOT NULL,
 reason TEXT NOT NULL DEFAULT '',
 cause TEXT,
 actor_json TEXT NOT NULL,
 appearance_json TEXT,
 at INTEGER NOT NULL
);
CREATE INDEX idx_issue_endorsement_events_at ON issue_endorsement_events(at);
