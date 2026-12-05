-- lineage: private
-- One-shot scheduled measurements owned by a durable thread home: at due_at the
-- scheduler runs `sql` against `source` as the thread's own read and wakes the
-- thread with the result. The partial index is the scheduler's only access
-- path to pending rows, so a fired row costs nothing to keep for the listing.
CREATE TABLE wake_measures (
    id TEXT PRIMARY KEY,
    home_kind TEXT NOT NULL CHECK (home_kind IN ('thread')),
    home_id TEXT NOT NULL,
    due_at INTEGER NOT NULL,
    source TEXT NOT NULL,
    sql TEXT NOT NULL,
    reason TEXT NOT NULL,
    issue_uri TEXT,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'fired')),
    outcome TEXT CHECK (outcome IN ('rows', 'error', 'closed')),
    fired_at INTEGER,
    created_by TEXT NOT NULL CHECK (created_by IN ('agent', 'user', 'system')),
    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE INDEX idx_wake_measures_home ON wake_measures(home_kind, home_id);
CREATE INDEX idx_wake_measures_due ON wake_measures(due_at) WHERE state = 'pending';
