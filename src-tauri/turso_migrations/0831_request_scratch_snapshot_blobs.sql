-- lineage: private
CREATE TABLE request_scratch_snapshot_blobs (
    attempt_id TEXT NOT NULL REFERENCES request_attempts(id) ON DELETE CASCADE,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
    manifest_digest TEXT,
    PRIMARY KEY (attempt_id, sha256)
);
CREATE INDEX idx_request_scratch_snapshot_blobs_digest ON request_scratch_snapshot_blobs(sha256);
