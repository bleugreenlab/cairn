-- lineage: private
-- rebuild-fk-off: Conserved(queue_placements)
-- `sequence` orders one execution's or one job's placements, which a plain
-- rowid alias does: a new rowid is larger than every rowid in the table, so it
-- sorts after every surviving row. AUTOINCREMENT tied every placement insert to the
-- `sqlite_sequence` row all AUTOINCREMENT tables share (both 2026-12-08 runner
-- wedges); the rebuild keeps every row with its sequence and drops that tie.
CREATE TABLE queue_placements_next (
    sequence INTEGER PRIMARY KEY,
    id TEXT UNIQUE NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    execution_id TEXT NOT NULL DEFAULT '',
    membership_id TEXT NOT NULL DEFAULT '',
    job_id TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'provisional',
    context_version TEXT NOT NULL DEFAULT '',
    scorer TEXT NOT NULL DEFAULT 'pairwise',
    scorer_version INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL DEFAULT '',
    application_key TEXT UNIQUE,
    applied_at INTEGER,
    created_at INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL DEFAULT '{}',
    terminal_at INTEGER,
    archive_hash TEXT
);
INSERT INTO queue_placements_next
    (sequence, id, project_id, owner_key, execution_id, membership_id, job_id,
     generation, status, context_version, scorer, scorer_version, reason,
     application_key, applied_at, created_at, payload, terminal_at, archive_hash)
    SELECT sequence, id, project_id, owner_key, execution_id, membership_id, job_id,
           generation, status, context_version, scorer, scorer_version, reason,
           application_key, applied_at, created_at, payload, terminal_at, archive_hash
    FROM queue_placements;
DROP TABLE queue_placements;
ALTER TABLE queue_placements_next RENAME TO queue_placements;
CREATE INDEX idx_queue_placements_execution ON queue_placements(execution_id, created_at, id);
CREATE INDEX idx_queue_placements_owner ON queue_placements(owner_key, generation, id, context_version, status);
CREATE INDEX idx_queue_placements_archive ON queue_placements(terminal_at, id) WHERE archive_hash IS NULL;
CREATE INDEX idx_queue_placements_project ON queue_placements(project_id, id);
CREATE INDEX idx_queue_placements_applied ON queue_placements(owner_key, status, applied_at DESC, id DESC, context_version);
CREATE INDEX idx_queue_placements_job ON queue_placements(job_id, status, sequence DESC, id, context_version);
CREATE INDEX idx_queue_placements_membership ON queue_placements(execution_id, membership_id, sequence DESC, id, status, reason);
