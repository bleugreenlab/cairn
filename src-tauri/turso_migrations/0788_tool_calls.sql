-- lineage: private
-- One row per top-level `read`, `search`, `write` or `run` call an agent made,
-- addressed by its number within its job as `calls/{n}` and replayed with
-- `from` (docs/mcp-server.md, "Recorded calls").
-- `cairn_db::storage::tool_calls` owns every statement on it.
--
-- `payload_json` is what the call asked for, after any replay was expanded. It
-- is NULL when the payload was over the stored cap, when `withheld` says it
-- carried a credential, or once `batch_request_id` names a batch whose own
-- stored payload holds it. `items_json` is what each item did.
--
-- `expires_ms` is when the row may be deleted: 14 days after receipt, moved up
-- to 2 days when every item succeeded. Numbers come from `address_counters`, so
-- a deleted call's number is never reused. `job_id` carries no foreign key, so a
-- project's deletion sweeps the table by its jobs in one statement.
CREATE TABLE tool_calls (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    tool_use_id TEXT,
    number INTEGER NOT NULL,
    verb TEXT NOT NULL CHECK (verb IN ('read', 'search', 'write', 'run')),
    payload_json TEXT,
    payload_bytes INTEGER NOT NULL,
    withheld INTEGER NOT NULL DEFAULT 0 CHECK (withheld IN (0, 1)),
    status TEXT NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'succeeded', 'partial', 'failed', 'refused', 'interrupted')),
    items_json TEXT,
    changed_state INTEGER NOT NULL DEFAULT 0 CHECK (changed_state IN (0, 1)),
    source_uri TEXT,
    batch_request_id TEXT,
    received_ms INTEGER NOT NULL,
    settled_ms INTEGER,
    expires_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_tool_calls_number ON tool_calls(job_id, number);
CREATE INDEX idx_tool_calls_tool_use ON tool_calls(run_id, tool_use_id);
CREATE INDEX idx_tool_calls_expires ON tool_calls(expires_ms);
CREATE INDEX idx_tool_calls_batch ON tool_calls(batch_request_id)
    WHERE batch_request_id IS NOT NULL;
