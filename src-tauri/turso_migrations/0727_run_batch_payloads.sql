-- lineage: private
-- What a run batch ran, kept so `run({from: <handle>, patch})` can re-run it
-- (docs/mcp-server.md, "Re-running a recorded batch").
-- `cairn_core::runs::batches::ledger` writes both at the batch's receipt.
--
-- `run_batch_requests` is a never-pruned skeleton, so it gains only two small
-- facts that must outlive the payload: `replayed_from`, the request id of the
-- batch a re-run came from, and `input_bytes`, the size of the call's own
-- normalized input (a re-run's is its `from` and patch, not what it expands to).
--
-- `run_batch_payloads` holds the resolved batch (items and options, never
-- `commit_msg` or `conflict_markers_reason`) and is evicted 14 days after
-- receipt. `payload_json` is NULL when the payload was over the stored cap;
-- `payload_bytes` is its size either way. `patches_json` is the patch list a
-- re-run applied to produce it. `job_id` carries no foreign key, so a project's
-- deletion sweeps the table by its jobs in one statement.
ALTER TABLE run_batch_requests ADD COLUMN replayed_from TEXT;
ALTER TABLE run_batch_requests ADD COLUMN input_bytes INTEGER;
CREATE TABLE run_batch_payloads (
    request_id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL,
    payload_json TEXT,
    payload_bytes INTEGER NOT NULL,
    patches_json TEXT,
    received_ms INTEGER NOT NULL
);
CREATE INDEX idx_run_batch_payloads_received ON run_batch_payloads(received_ms);
CREATE INDEX idx_run_batch_payloads_job ON run_batch_payloads(job_id);
CREATE INDEX idx_run_batch_requests_replayed_from
    ON run_batch_requests(replayed_from)
    WHERE replayed_from IS NOT NULL;
