-- lineage: private
ALTER TABLE node_scratches ADD COLUMN manifest_blob_sha256 TEXT;
CREATE INDEX idx_node_scratches_manifest_blob ON node_scratches(manifest_blob_sha256);
