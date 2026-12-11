-- lineage: private
-- archive_remote_migration: one row, the running totals of the pass that drains
-- the file archive into the S3 backend (cairn-core archival::remote_migration).
-- Its cursor lives in archival_progress (pass `remote_migration`). Counts named
-- `cycle_` are for the walk in progress; `corrupt_objects` and `failed_objects`
-- are the last completed walk's. A row with objects migrated is also how boot
-- knows archived objects now live in the bucket, and warns if storage is
-- switched back to local.
CREATE TABLE IF NOT EXISTS archive_remote_migration (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    objects_migrated INTEGER NOT NULL DEFAULT 0,
    objects_already_remote INTEGER NOT NULL DEFAULT 0,
    bytes_uploaded INTEGER NOT NULL DEFAULT 0,
    bytes_freed INTEGER NOT NULL DEFAULT 0,
    corrupt_objects INTEGER NOT NULL DEFAULT 0,
    failed_objects INTEGER NOT NULL DEFAULT 0,
    cycle_corrupt_objects INTEGER NOT NULL DEFAULT 0,
    cycle_failed_objects INTEGER NOT NULL DEFAULT 0,
    remaining_objects INTEGER,
    remaining_bytes INTEGER,
    last_pass_at INTEGER,
    last_halt TEXT,
    completed_at INTEGER,
    updated_at INTEGER NOT NULL
);
