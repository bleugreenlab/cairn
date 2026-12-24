-- lineage: private
ALTER TABLE node_scratches ADD COLUMN manifest_digest TEXT;

CREATE TABLE node_scratch_manifests (
    scratch_id TEXT PRIMARY KEY REFERENCES node_scratches(id) ON DELETE CASCADE,
    entries_json TEXT NOT NULL
);

CREATE TABLE node_scratch_blob_refs (
    scratch_id TEXT NOT NULL REFERENCES node_scratches(id) ON DELETE CASCADE,
    sha256 TEXT NOT NULL,
    PRIMARY KEY (scratch_id, sha256)
);
CREATE INDEX idx_node_scratch_blob_refs_digest ON node_scratch_blob_refs(sha256);

CREATE TABLE node_scratch_blob_pins (
    scratch_id TEXT NOT NULL REFERENCES node_scratches(id) ON DELETE CASCADE,
    pin_id TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (scratch_id, pin_id, sha256)
);
CREATE INDEX idx_node_scratch_blob_pins_digest ON node_scratch_blob_pins(sha256, expires_at);
CREATE INDEX idx_node_scratch_blob_pins_expiry ON node_scratch_blob_pins(expires_at);
