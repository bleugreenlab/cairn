-- lineage: private
-- One row per background snapshot of a job's session, taken to write the handoff
-- its successor session is seeded with. The covered range runs from `from_*`
-- through `through_*`, both inclusive, in (run_seq, sequence) order; the event
-- ids name the same rows for a reader that holds events rather than positions.
--
-- `status` moves pending -> ready or failed when the snapshot settles, ready ->
-- applied in the write that stores the successor's seed, and any live row ->
-- retired when an operator edit rolls the job's history back to a point at or
-- before `through_*`. `history_revision` is the revision the range was read at.
--
-- `idle_secs` is how long the session had gone without a model request when the
-- snapshot started. A `measure_only` row records what a provider's snapshot cost;
-- no seed, cutover or chat view uses it. `input_tokens` counts the whole prompt,
-- so `cached_tokens / input_tokens` is the share read from the prompt cache. That
-- share is the parent's cache only when `refused_calls` is 0: a snapshot that made
-- a tool call sent more than one request, and each reads the one before it.
CREATE TABLE session_rollovers (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_session_id TEXT NOT NULL,
    successor_session_id TEXT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'ready', 'failed', 'applied', 'retired')),
    trigger TEXT NOT NULL CHECK (trigger IN ('window', 'idle')),
    from_run_seq INTEGER NOT NULL,
    from_sequence INTEGER NOT NULL,
    from_event_id TEXT NOT NULL,
    through_run_seq INTEGER NOT NULL,
    through_sequence INTEGER NOT NULL,
    through_event_id TEXT NOT NULL,
    through_turn_id TEXT NOT NULL,
    history_revision INTEGER NOT NULL,
    summary TEXT,
    failure TEXT,
    backend TEXT NOT NULL,
    model TEXT,
    account_id TEXT,
    latency_ms INTEGER,
    input_tokens INTEGER,
    cached_tokens INTEGER,
    output_tokens INTEGER,
    cost_usd REAL,
    created_at INTEGER NOT NULL,
    settled_at INTEGER,
    applied_at INTEGER,
    retired_at INTEGER,
    idle_secs INTEGER,
    measure_only INTEGER NOT NULL DEFAULT 0,
    refused_calls INTEGER NOT NULL DEFAULT 0,
    CHECK (status <> 'ready' OR summary IS NOT NULL),
    CHECK (status <> 'applied' OR (summary IS NOT NULL AND successor_session_id IS NOT NULL))
);

CREATE INDEX idx_session_rollovers_job ON session_rollovers(job_id, created_at);

-- One snapshot at a time per session, and one applied handoff per session.
CREATE UNIQUE INDEX idx_session_rollovers_pending
    ON session_rollovers(source_session_id) WHERE status = 'pending';
CREATE UNIQUE INDEX idx_session_rollovers_applied
    ON session_rollovers(source_session_id) WHERE status = 'applied';
