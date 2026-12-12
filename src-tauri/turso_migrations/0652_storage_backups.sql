-- lineage: private
-- Continuous backup (cairn/8450): this instance's stable id, minted once, which
-- namespaces every backup key it writes; and one row per backup pass.
--
-- `stream` already admits 'secrets' for the sealed-store producer
-- (cairn/8501), so registering it later needs no table rebuild. `subject` is
-- what the pass backed up: 'cairn.db' for the database, a project id for a
-- jj-store. `generation` is the cheap fingerprint of the source a later pass
-- compares to skip an unchanged one.
CREATE TABLE backup_instance (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    instance_id TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE backup_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stream TEXT NOT NULL CHECK (stream IN ('db', 'jj', 'secrets')),
    subject TEXT NOT NULL,
    trigger TEXT NOT NULL CHECK (trigger IN ('schedule', 'manual')),
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    outcome TEXT NOT NULL CHECK (outcome IN ('running', 'ok', 'skipped', 'failed', 'interrupted')),
    detail TEXT,
    snapshot_id TEXT,
    generation TEXT,
    uncompressed_bytes INTEGER,
    compressed_bytes INTEGER,
    uploaded_bytes INTEGER,
    lock_held_ms INTEGER,
    pruned INTEGER
);

CREATE INDEX idx_backup_runs_stream_subject_started
    ON backup_runs (stream, subject, started_at);
