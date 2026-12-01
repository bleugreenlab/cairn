-- lineage: private
-- One "run this model on this pool" intent (cairn/7917).
--
-- A run is the operator wanting `model` loaded on `pool`. When a current,
-- verified profile of the model fits the pool, the run is an ordinary load
-- request (`request_id`, `deployment_id`). Otherwise it starts a profile
-- generation (`generation_id`) whose approval-bound verification is kept
-- loaded under its final ordinary deployment once it passes, and the run then
-- holds the ordinary request for it. The run's stage is never stored: it is
-- read from the generation, approval, verification, deployment and request
-- each of these rows links. Only how it ended is stored: `ready` once its
-- ordinary deployment was seen healthy under its request, `failed` or
-- `cancelled` with a one-line `reason`.
CREATE TABLE inference_runs (
    id INTEGER PRIMARY KEY,
    model TEXT NOT NULL,
    pool_id TEXT NOT NULL,
    project_id TEXT,
    requested_by TEXT NOT NULL,
    generation_id TEXT,
    profile_id TEXT,
    deployment_id TEXT,
    request_id INTEGER,
    verification_id TEXT,
    outcome TEXT CHECK (outcome IN ('ready', 'failed', 'cancelled')),
    reason TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    finished_at INTEGER
);

-- At most one unfinished run per model and pool: two starts that each read
-- none conflict here, and the later one returns the earlier.
CREATE UNIQUE INDEX idx_inference_runs_active
    ON inference_runs (model, pool_id) WHERE outcome IS NULL;

CREATE INDEX idx_inference_runs_generation ON inference_runs (generation_id);

-- A verification's durable links, written in the transaction that claims its
-- pool: the generation whose draft revision it is the one claim of, the run
-- that wants what passes kept loaded, and whether this claim created its
-- deployment record (so a failure removes only what it wrote).
ALTER TABLE inference_verifications ADD COLUMN generation_id TEXT;
ALTER TABLE inference_verifications ADD COLUMN run_id INTEGER;
ALTER TABLE inference_verifications ADD COLUMN created_deployment INTEGER NOT NULL DEFAULT 0;

-- What the operator is shown beside a draft revision's runnable surface when
-- asked to approve it: snapshotted once per revision, so a later change to the
-- pool or the registered model cannot change what was consented to.
-- `rationale` is the generating agent's own one line, kept as its words.
CREATE TABLE inference_draft_summaries (
    generation_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    rationale TEXT,
    summary_json TEXT,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (generation_id, revision)
);
