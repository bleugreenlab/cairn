-- lineage: private
-- Bounded JSON state a JavaScript cell keeps for later cells of the same
-- owner: the acting thread for a thread's session, the job for an issue node.
-- `cairn_db::storage::js_cell_state` is the only writer and holds the bounds
-- (128-byte keys, 64 KiB values, 128 keys and 1 MiB per owner).
--
-- `js_cell_state_owners` is one guard row per owner that every accepted
-- store rewrites, so two stores to one owner always write a common row and
-- conflict, and the quota check inside the write sees the other's keys
-- (docs/database.md, "Write skew"). It holds no state of its own.
--
-- `bytes` is the key's plus the value's UTF-8 length, summed for the owner
-- quota. `value_json` sits last so owner, key and age predicates never read
-- past a large value. Retention evicts entries and guards 30 days after
-- their last update; both go with their job or thread by cascade.
CREATE TABLE js_cell_state_owners (
    job_id TEXT UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    thread_id TEXT UNIQUE REFERENCES threads(id) ON DELETE CASCADE,
    updated_at_ms INTEGER NOT NULL,
    CHECK ((job_id IS NULL) <> (thread_id IS NULL))
);
CREATE INDEX idx_js_cell_state_owners_updated ON js_cell_state_owners(updated_at_ms);
CREATE TABLE js_cell_state (
    job_id TEXT REFERENCES jobs(id) ON DELETE CASCADE,
    thread_id TEXT REFERENCES threads(id) ON DELETE CASCADE,
    key TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    value_json TEXT NOT NULL,
    CHECK ((job_id IS NULL) <> (thread_id IS NULL))
);
CREATE UNIQUE INDEX idx_js_cell_state_job_key ON js_cell_state(job_id, key);
CREATE UNIQUE INDEX idx_js_cell_state_thread_key ON js_cell_state(thread_id, key);
CREATE INDEX idx_js_cell_state_updated ON js_cell_state(updated_at_ms);
