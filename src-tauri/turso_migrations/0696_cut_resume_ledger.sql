-- lineage: private
CREATE TABLE cut_resume_ledger (
    source_event_id TEXT PRIMARY KEY NOT NULL,
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    created_at INTEGER NOT NULL,
    timestamp INTEGER NOT NULL,
    sequence INTEGER NOT NULL,
    source_rowid INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('attempt', 'give_up', 'receipt', 'unreadable')),
    attempt INTEGER,
    outcome TEXT,
    reason TEXT,
    permanent INTEGER,
    reported_attempts INTEGER,
    first_attempt_at INTEGER
);

CREATE INDEX idx_cut_resume_ledger_order
    ON cut_resume_ledger(turn_id, created_at, sequence, source_rowid, source_event_id);
CREATE INDEX idx_cut_resume_ledger_kind
    ON cut_resume_ledger(kind, turn_id);

-- Pack bodies are read only after the archive store is installed. A pending
-- mapping is not an empty ledger.
CREATE TABLE cut_resume_pack_backfill (
    turn_id TEXT NOT NULL REFERENCES turns(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    PRIMARY KEY (turn_id, run_id)
);
CREATE INDEX idx_cut_resume_pack_backfill_run
    ON cut_resume_pack_backfill(run_id);
