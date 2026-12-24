-- lineage: private

CREATE TABLE living_impact_edges (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    file_left TEXT NOT NULL CHECK (length(CAST(file_left AS BLOB)) BETWEEN 1 AND 1024),
    file_right TEXT NOT NULL CHECK (length(CAST(file_right AS BLOB)) BETWEEN 1 AND 1024),
    weight REAL NOT NULL CHECK (weight > 0 AND weight <= 8),
    observed_at INTEGER NOT NULL,
    CHECK (file_left < file_right),
    PRIMARY KEY (project_id, file_left, file_right)
);

CREATE INDEX idx_living_impact_edges_recent
    ON living_impact_edges (project_id, observed_at DESC, file_left, file_right);
