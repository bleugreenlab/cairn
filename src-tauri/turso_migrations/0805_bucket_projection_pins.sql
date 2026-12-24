-- lineage: private
CREATE TABLE bucket_projection_pins (
    projection_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (projection_id, sha256)
);
CREATE INDEX idx_bucket_projection_pins_digest ON bucket_projection_pins(sha256, expires_at);
CREATE INDEX idx_bucket_projection_pins_expiry ON bucket_projection_pins(expires_at);
