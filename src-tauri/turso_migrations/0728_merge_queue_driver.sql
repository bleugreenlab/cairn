-- lineage: private
-- What the merge queue's effect driver persists beside 0703's state
-- (docs/checks.md, "Merge queue"). `cairn_db::storage::merge_queue` is the
-- only writer.
--
-- An entry records the harness provenance of its authorized head (the
-- publication, execution and node that asked for it, and the harness
-- submission it came from, named without a foreign key so the queue does not
-- depend on the submissions table) and the operational wait
-- it stands in while queued: `wait` is policy_blocked, awaiting_platform,
-- awaiting_placement, identifier_rules or coalescing, validated by the storage
-- module rather than a CHECK, as 0703's vocabulary is. `wait_since_ms` is when
-- the current wait began and `wait_notified_ms` when its owner was last told.
-- Every wait change appends a `merge_queue_events` row, so how long an entry
-- waited, and on what, is read from history.
ALTER TABLE merge_queue_entries ADD COLUMN publication_id TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN execution_id TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN node_id TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN submission_id TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN wait TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN wait_since_ms INTEGER;
ALTER TABLE merge_queue_entries ADD COLUMN wait_notified_ms INTEGER;

-- The queue's persisted recovery breaker: one row per red incident, keyed by
-- the failure signature it opened on. `rounds` counts the fix rounds spent on
-- it, so the bound survives restarts and re-entries. `state` is open,
-- escalated or resolved. Only identity is enforced here; the bound and window
-- are runtime policy (`mergeQueue.breaker`).
CREATE TABLE merge_queue_incidents (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    signature_json TEXT NOT NULL,
    opened_at_ms INTEGER NOT NULL,
    rounds INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL,
    escalated_at_ms INTEGER,
    updated_ms INTEGER NOT NULL
);
CREATE INDEX idx_merge_queue_incidents_project_state
    ON merge_queue_incidents(project_id, state);
CREATE TRIGGER merge_queue_incidents_identity_immutable
BEFORE UPDATE OF id, project_id, signature_json, opened_at_ms
ON merge_queue_incidents
BEGIN
    SELECT RAISE(ABORT, 'a merge queue incident''s identity is immutable');
END;
