-- lineage: private
-- Queue evidence is runner-local, including when executions live in team stores.
-- No foreign keys into executions: membership_id fences drop/rejoin.
ALTER TABLE run_queue ADD COLUMN project_id TEXT NOT NULL DEFAULT '';
ALTER TABLE run_queue ADD COLUMN owner_key TEXT NOT NULL DEFAULT '';
ALTER TABLE run_queue ADD COLUMN membership_id TEXT NOT NULL DEFAULT '';
ALTER TABLE run_queue ADD COLUMN version INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_run_queue_owner ON run_queue(owner_key, parked_at, rank, execution_id, project_id, membership_id, version);
CREATE TABLE queue_placements (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT UNIQUE NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    execution_id TEXT NOT NULL DEFAULT '',
    membership_id TEXT NOT NULL DEFAULT '',
    job_id TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'provisional',
    context_version TEXT NOT NULL DEFAULT '',
    scorer TEXT NOT NULL DEFAULT 'pairwise',
    scorer_version INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL DEFAULT '',
    application_key TEXT UNIQUE,
    applied_at INTEGER,
    created_at INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_queue_placements_execution ON queue_placements(execution_id, created_at, id);
CREATE INDEX idx_queue_placements_owner ON queue_placements(owner_key, generation, id, context_version, status);
CREATE TABLE queue_comparisons (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    job_id TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0,
    execution_id TEXT NOT NULL DEFAULT '',
    membership_id TEXT NOT NULL DEFAULT '',
    issue_a TEXT NOT NULL DEFAULT '',
    issue_b TEXT NOT NULL DEFAULT '',
    text_hash_a TEXT NOT NULL DEFAULT '',
    text_hash_b TEXT NOT NULL DEFAULT '',
    context_version TEXT NOT NULL DEFAULT '',
    scorer TEXT NOT NULL DEFAULT 'pairwise',
    scorer_version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_queue_comparisons_job ON queue_comparisons(job_id, generation, id);
CREATE INDEX idx_queue_comparisons_context ON queue_comparisons(issue_a, issue_b, context_version, text_hash_a, text_hash_b, scorer, scorer_version, id);
CREATE INDEX idx_queue_comparisons_execution ON queue_comparisons(execution_id, membership_id, created_at, id);
CREATE TABLE queue_overrides (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    execution_id TEXT NOT NULL,
    membership_id TEXT NOT NULL,
    actor_json TEXT NOT NULL,
    operation TEXT NOT NULL,
    before_json TEXT NOT NULL DEFAULT '{}',
    after_json TEXT NOT NULL DEFAULT '{}',
    protection_before INTEGER NOT NULL DEFAULT 0,
    protection_after INTEGER NOT NULL DEFAULT 0,
    comparison_ids_json TEXT NOT NULL DEFAULT '[]',
    created_at INTEGER NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_queue_overrides_execution ON queue_overrides(execution_id, created_at, id);
CREATE INDEX idx_queue_overrides_actor ON queue_overrides(actor_json, created_at, id);
CREATE TABLE queue_position_locks (
    execution_id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    membership_id TEXT NOT NULL,
    actor_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE queue_placement_jobs (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL DEFAULT '',
    owner_key TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'insertion',
    execution_id TEXT,
    membership_id TEXT,
    state TEXT NOT NULL DEFAULT 'pending',
    generation INTEGER NOT NULL DEFAULT 0,
    context_version TEXT NOT NULL DEFAULT '',
    queue_version TEXT NOT NULL DEFAULT '',
    lease_owner TEXT,
    lease_generation INTEGER NOT NULL DEFAULT 0,
    lease_expires_at INTEGER,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    started_at INTEGER,
    completed_at INTEGER,
    last_rescore_started_at INTEGER,
    summary_generation INTEGER NOT NULL DEFAULT 0,
    summary_delivered_generation INTEGER NOT NULL DEFAULT 0,
    decide_calls INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0,
    progress TEXT NOT NULL DEFAULT '{}',
    payload TEXT NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX idx_queue_jobs_insertion ON queue_placement_jobs(execution_id, membership_id) WHERE kind = 'insertion';
CREATE UNIQUE INDEX idx_queue_jobs_rescore ON queue_placement_jobs(owner_key) WHERE kind = 'rescore';
CREATE INDEX idx_queue_jobs_pending ON queue_placement_jobs(state, next_attempt_at, id, generation);
CREATE INDEX idx_queue_jobs_leases ON queue_placement_jobs(state, lease_expires_at, id, lease_generation);
CREATE INDEX idx_queue_jobs_terminal ON queue_placement_jobs(completed_at, id) WHERE state IN ('completed','cancelled');
CREATE INDEX idx_queue_jobs_summary ON queue_placement_jobs(owner_key, summary_generation, summary_delivered_generation, id);

-- Small replay locators stay queryable after payloads leave the hot database.
ALTER TABLE queue_placements ADD COLUMN terminal_at INTEGER;
ALTER TABLE queue_placements ADD COLUMN archive_hash TEXT;
ALTER TABLE queue_comparisons ADD COLUMN terminal_at INTEGER;
ALTER TABLE queue_comparisons ADD COLUMN archive_hash TEXT;
CREATE INDEX idx_queue_placements_archive ON queue_placements(terminal_at, id) WHERE archive_hash IS NULL;
CREATE INDEX idx_queue_comparisons_archive ON queue_comparisons(terminal_at, id) WHERE archive_hash IS NULL;
CREATE INDEX idx_queue_placements_project ON queue_placements(project_id, id);
CREATE INDEX idx_queue_comparisons_project ON queue_comparisons(project_id, id);
CREATE INDEX idx_queue_overrides_project ON queue_overrides(project_id, id);
CREATE INDEX idx_queue_jobs_project ON queue_placement_jobs(project_id, id);
CREATE INDEX idx_queue_locks_project ON queue_position_locks(project_id, execution_id);
CREATE INDEX idx_queue_comparisons_b ON queue_comparisons(issue_b, id);
CREATE INDEX idx_queue_placements_applied ON queue_placements(owner_key, status, applied_at DESC, id DESC, context_version);
CREATE INDEX idx_run_queue_issue ON run_queue(issue_id, execution_id, membership_id);
-- Delivered carriers remain eligible: failed handoffs can reverse attention receipts.
CREATE INDEX idx_queue_jobs_summary_carriers ON queue_placement_jobs(owner_key, id, summary_generation, summary_delivered_generation, kind) WHERE kind='rescore' AND summary_generation > 0;
CREATE INDEX idx_queue_placements_job ON queue_placements(job_id, status, sequence DESC, id, context_version);
CREATE INDEX idx_queue_placements_membership ON queue_placements(execution_id, membership_id, sequence DESC, id, status, reason);
ALTER TABLE queue_placement_jobs ADD COLUMN operational_payload_pruned_at INTEGER;
CREATE INDEX idx_queue_jobs_prune ON queue_placement_jobs(state, completed_at, id, summary_delivered_generation, summary_generation) WHERE operational_payload_pruned_at IS NULL;

-- Two fair, restart-safe scan positions; no historical carrier is excluded.
CREATE TABLE queue_summary_cursors (
    lane TEXT PRIMARY KEY CHECK(lane IN ('pending','reconcile')),
    after_id TEXT NOT NULL
);
CREATE INDEX idx_queue_jobs_summary_page ON queue_placement_jobs(id, owner_key, summary_generation, summary_delivered_generation, kind) WHERE kind='rescore' AND summary_generation > 0;
CREATE INDEX idx_queue_jobs_summary_pending_page ON queue_placement_jobs(id, owner_key, summary_generation, summary_delivered_generation, kind) WHERE kind='rescore' AND summary_generation > 0 AND summary_delivered_generation < summary_generation;

-- First observation is a baseline, not permission to reorder existing work.
ALTER TABLE queue_placement_jobs ADD COLUMN baseline_context_version TEXT;
