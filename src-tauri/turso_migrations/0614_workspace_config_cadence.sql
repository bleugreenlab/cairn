-- lineage: private
-- One recoverable scheduling cursor per project; store CAS precedes this intent.
CREATE TABLE workspace_config_cadence (
    project_id TEXT PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE,
    reconciled_sha TEXT NOT NULL,
    pending_sha TEXT,
    pending_code_sha TEXT,
    pending_lanes_json TEXT,
    last_code_sha TEXT,
    last_config_sha TEXT
);
-- Replay needs the predecessor of an older running lane, not today's cursor.
CREATE TABLE workspace_config_cadence_passes (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    code_sha TEXT NOT NULL,
    config_sha TEXT NOT NULL,
    previous_code_sha TEXT,
    previous_config_sha TEXT,
    PRIMARY KEY (project_id, code_sha, config_sha)
);
