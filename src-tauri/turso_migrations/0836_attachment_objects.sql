-- lineage: private
-- attachment_objects: one row per attachment content hash and object-store
-- location that may hold its bytes. `uploading` is written before the first PUT,
-- `present` with the removal of the inline cas_cache copy, and `deleting` with
-- the act that ends the last reference, until the location confirms the delete.
CREATE TABLE attachment_objects (
    hash TEXT NOT NULL,
    location TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('uploading', 'present', 'deleting')),
    managed INTEGER NOT NULL CHECK (managed IN (0, 1)),
    in_doubt_at INTEGER,
    unreferenced_since INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    PRIMARY KEY (hash, location)
);

CREATE INDEX idx_attachment_objects_state ON attachment_objects(location, state, hash);
