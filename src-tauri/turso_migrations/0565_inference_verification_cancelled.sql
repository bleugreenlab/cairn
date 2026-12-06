-- lineage: private
-- rebuild-fk-off: Conserved(inference_verifications)
-- A running verification can be cancelled: by its requester, its generation's
-- requester or the operator, and whenever the run or generation that started
-- it ends without keeping its draft. It ends `cancelled`, which the outcome
-- CHECK 0317 wrote does not allow and cannot be widened in place, so the table
-- is rebuilt with every column it has gained since (0319's renames, 0538, 0539,
-- 0544, 0564) and both its indexes (0319's, and 0392's one running
-- verification per pool).
CREATE TABLE inference_verifications_new (
    id TEXT PRIMARY KEY,
    profile_id TEXT NOT NULL,
    profile_digest TEXT NOT NULL,
    pool_id TEXT NOT NULL,
    deployment_id TEXT NOT NULL,
    machines_json TEXT NOT NULL,
    requested_by TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    finished_at INTEGER,
    outcome TEXT NOT NULL CHECK (outcome IN ('running', 'passed', 'failed', 'cancelled')),
    stage TEXT NOT NULL,
    reason TEXT,
    load_ms INTEGER,
    footprint_json TEXT,
    context_tokens INTEGER,
    kv_tokens INTEGER,
    ttft_ms INTEGER,
    decode_tps REAL,
    prefill_tps REAL,
    embed_tps REAL,
    engine_version TEXT,
    generation_id TEXT,
    run_id INTEGER,
    created_deployment INTEGER NOT NULL DEFAULT 0,
    footprint_source TEXT,
    endpoint_max_tokens INTEGER,
    timing_json TEXT,
    decide_ms INTEGER
);

INSERT INTO inference_verifications_new
    (id, profile_id, profile_digest, pool_id, deployment_id, machines_json, requested_by,
     started_at, finished_at, outcome, stage, reason, load_ms, footprint_json, context_tokens,
     kv_tokens, ttft_ms, decode_tps, prefill_tps, embed_tps, engine_version, generation_id,
     run_id, created_deployment, footprint_source, endpoint_max_tokens, timing_json, decide_ms)
SELECT id, profile_id, profile_digest, pool_id, deployment_id, machines_json, requested_by,
       started_at, finished_at, outcome, stage, reason, load_ms, footprint_json, context_tokens,
       kv_tokens, ttft_ms, decode_tps, prefill_tps, embed_tps, engine_version, generation_id,
       run_id, created_deployment, footprint_source, endpoint_max_tokens, timing_json, decide_ms
  FROM inference_verifications;

DROP TABLE inference_verifications;
ALTER TABLE inference_verifications_new RENAME TO inference_verifications;

CREATE INDEX idx_inference_verifications_profile_pool
    ON inference_verifications (profile_id, pool_id, started_at);
CREATE UNIQUE INDEX idx_inference_verifications_running_pool
    ON inference_verifications (pool_id) WHERE outcome = 'running';
