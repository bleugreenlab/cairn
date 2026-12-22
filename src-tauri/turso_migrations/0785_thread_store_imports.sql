-- lineage: private
-- One row per thread whose own database file was copied into the shared tables.
-- It commits with the copied rows, so a file is never read again once it exists.
CREATE TABLE thread_store_imports (
    thread_id TEXT PRIMARY KEY REFERENCES threads(id) ON DELETE CASCADE,
    file_hash TEXT NOT NULL,
    tables_json TEXT NOT NULL,
    rows INTEGER NOT NULL,
    imported_at INTEGER NOT NULL
);
