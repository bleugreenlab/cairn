CREATE TABLE _cairn_grant_writes (
    id INTEGER PRIMARY KEY,
    ts TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    grant_id TEXT NOT NULL,
    issue TEXT NOT NULL,
    node TEXT NOT NULL,
    run_id TEXT,
    table_name TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('insert','upsert','update','delete')),
    row_key TEXT,
    changed INTEGER NOT NULL
);
CREATE INDEX _cairn_grant_writes_grant ON _cairn_grant_writes(grant_id, id);
