-- lineage: private
-- Phase 1 Check-In risk evaluation ledger, append-only outcome witnesses,
-- and versioned joint calibrator specs (judgment, tenet #1547, cairn/9432).

CREATE TABLE check_in_risk_evaluations (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    head_sha TEXT NOT NULL,
    base_commit_sha TEXT NOT NULL,
    evaluator_profile_id TEXT NOT NULL,
    queue_entry_id TEXT,
    status TEXT NOT NULL,
    error_text TEXT,
    preparer_version TEXT NOT NULL,
    calibrator_version TEXT NOT NULL,
    answerer_model TEXT NOT NULL,
    scoring_mode TEXT NOT NULL,
    shadow_only INTEGER NOT NULL DEFAULT 1,
    arm0_finding_count INTEGER NOT NULL DEFAULT 0,
    arm0_findings_json TEXT NOT NULL DEFAULT '[]',
    p_compile REAL,
    p_lint REAL,
    p_test REAL,
    p_joint REAL,
    localized_crates_json TEXT NOT NULL DEFAULT '[]',
    localized_files_json TEXT NOT NULL DEFAULT '[]',
    modified_api_symbols_json TEXT NOT NULL DEFAULT '[]',
    reverse_importer_crates_json TEXT NOT NULL DEFAULT '[]',
    symbol_delta_json TEXT,
    scored_unit_count INTEGER NOT NULL DEFAULT 0,
    latency_ms INTEGER,
    cost_usd REAL,
    created_at_ms INTEGER NOT NULL,
    completed_at_ms INTEGER,
    UNIQUE(project_id, head_sha, base_commit_sha, evaluator_profile_id)
);

CREATE INDEX idx_check_in_risk_evals_project_created
    ON check_in_risk_evaluations(project_id, created_at_ms DESC);

CREATE INDEX idx_check_in_risk_evals_key
    ON check_in_risk_evaluations(project_id, head_sha, base_commit_sha);

CREATE INDEX idx_check_in_risk_evals_queue_entry
    ON check_in_risk_evaluations(queue_entry_id)
    WHERE queue_entry_id IS NOT NULL;

CREATE TABLE check_in_risk_outcomes (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    risk_record_id TEXT NOT NULL REFERENCES check_in_risk_evaluations(id) ON DELETE CASCADE,
    witness_kind TEXT NOT NULL,
    witness_ref_id TEXT NOT NULL,
    suite TEXT,
    passed INTEGER,
    exact_base_verified INTEGER,
    crate_name TEXT,
    include_tests INTEGER,
    partner_record_id TEXT,
    survivor_verified_observation_id TEXT,
    non_training_reason TEXT,
    failure_codes_json TEXT NOT NULL DEFAULT '[]',
    evidence_observation_ids_json TEXT NOT NULL DEFAULT '[]',
    attached_at_ms INTEGER NOT NULL,
    UNIQUE(risk_record_id, witness_kind, witness_ref_id)
);

CREATE INDEX idx_check_in_risk_outcomes_project_kind
    ON check_in_risk_outcomes(project_id, witness_kind, attached_at_ms DESC);

CREATE INDEX idx_check_in_risk_outcomes_record
    ON check_in_risk_outcomes(risk_record_id);

CREATE TABLE check_in_risk_calibrators (
    calibrator_version TEXT PRIMARY KEY,
    answerer_model TEXT NOT NULL,
    preparer_version TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 0
);
