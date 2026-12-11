-- lineage: private
-- cairn/8940 (tenet 1230): an automatic review lane held before placement
-- because main's merge-base carries a recorded compile break this head does
-- not touch. One row per (producing job, sealed head, turn-end attempt, lane),
-- written by `execution::checks_base_compile::store`.
--
-- A hold is a non-verdict. It lives outside check_result_observations and the
-- verdict cache, and `reusable` is pinned to 0 so nothing can read it as a
-- recorded result for the tree.
--
-- `state` moves forward only:
--   intent        the lane is about to be omitted; retryable, never displayed
--   held          omission confirmed; the hold is shown and owes a rearm
--   rearm_pending the hold resolved; a successor wave is owed at the stored
--                 successor coordinates (head, merge-base, attempt id)
--   rearmed       the successor attempt claimed the demand
--   retired       no successor is owed (job ended, superseded)
-- The successor attempt id is minted with the demand, so a restart between the
-- demand and the successor's creation re-creates the same attempt rather than
-- a second one.
CREATE TABLE check_compile_holds (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    sealed_commit TEXT NOT NULL,
    attempt_id TEXT NOT NULL REFERENCES turn_end_check_attempts(id) ON DELETE CASCADE,
    check_name TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    input_hash TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin IN ('admission', 'result')),
    -- The exact merge-base of the sealed head with main, and the main commit
    -- whose observation recorded the break.
    merge_base TEXT NOT NULL,
    observed_commit TEXT NOT NULL,
    -- The evaluator's serialized normalized compile fingerprint (crates,
    -- compiler signature, source locations); opaque to storage.
    fingerprint_json TEXT NOT NULL,
    observation_id TEXT NOT NULL,
    observation_uri TEXT NOT NULL,
    incident_uri TEXT,
    reusable INTEGER NOT NULL DEFAULT 0 CHECK (reusable = 0),
    state TEXT NOT NULL
        CHECK (state IN ('intent', 'held', 'rearm_pending', 'rearmed', 'retired')),
    successor_commit TEXT,
    successor_merge_base TEXT,
    successor_attempt_id TEXT,
    rearm_reason TEXT,
    retire_reason TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    held_at_ms INTEGER,
    -- A result-origin hold's shared execution (the fleet publication its
    -- verdict is recorded under). An explicit request coalesced onto that
    -- execution records the same run's red, which answers the request and
    -- never retires this hold.
    source_publication_id TEXT,
    PRIMARY KEY (job_id, sealed_commit, attempt_id, check_name),
    CHECK (state NOT IN ('rearm_pending', 'rearmed')
        OR (successor_commit IS NOT NULL AND successor_merge_base IS NOT NULL
            AND successor_attempt_id IS NOT NULL)),
    CHECK (origin = 'result' OR source_publication_id IS NULL)
);
CREATE INDEX idx_check_compile_holds_job ON check_compile_holds(job_id);
CREATE INDEX idx_check_compile_holds_project ON check_compile_holds(project_id);
CREATE INDEX idx_check_compile_holds_attempt ON check_compile_holds(attempt_id);
CREATE INDEX idx_check_compile_holds_project_state ON check_compile_holds(project_id, state);
CREATE INDEX idx_check_compile_holds_state ON check_compile_holds(state);

-- The compiler witness is fixed once confirmed. The repair citation may change.
CREATE TRIGGER check_compile_holds_evidence_immutable
BEFORE UPDATE OF job_id, sealed_commit, attempt_id, check_name, project_id, input_hash,
    origin, merge_base, observed_commit, fingerprint_json, observation_id, observation_uri, source_publication_id, created_at_ms ON check_compile_holds
WHEN OLD.state <> 'intent'
BEGIN
    SELECT RAISE(ABORT, 'confirmed compile hold evidence is immutable');
END;

-- Structured compiler diagnostics preserved at ingestion, for the cases where
-- the stored output excerpt cannot prove the evidence complete. Written and
-- parsed by execution::checks_base_compile; NULL on every earlier row.
ALTER TABLE check_result_observations ADD COLUMN compile_diagnostic_json TEXT;

-- The diagnostics are part of the immutable observation: written with the row,
-- never afterwards. The guard is 0613's with the new column added.
DROP TRIGGER check_result_observations_immutable;
CREATE TRIGGER check_result_observations_immutable
BEFORE UPDATE ON check_result_observations
WHEN OLD.number IS NOT NULL AND NOT (
    OLD.verdict = 'passed' AND NEW.output_tail = ''
    AND OLD.ran_at < (unixepoch() - 7 * 86400) * 1000
    AND NEW.rowid IS OLD.rowid
    AND NEW.id IS OLD.id
    AND NEW.project_id IS OLD.project_id
    AND NEW.commit_sha IS OLD.commit_sha
    AND NEW.tree_hash IS OLD.tree_hash
    AND NEW.check_name IS OLD.check_name
    AND NEW.input_hash IS OLD.input_hash
    AND NEW.environment_fingerprint IS OLD.environment_fingerprint
    AND NEW.exit_code IS OLD.exit_code
    AND NEW.verdict IS OLD.verdict
    AND NEW.failure_kind IS OLD.failure_kind
    AND NEW.complete IS OLD.complete
    AND NEW.reusable IS OLD.reusable
    AND NEW.non_reusable_reason IS OLD.non_reusable_reason
    AND NEW.parser_version IS OLD.parser_version
    AND NEW.result_schema_version IS OLD.result_schema_version
    AND NEW.ran_at IS OLD.ran_at
    AND NEW.duration_ms IS OLD.duration_ms
    AND NEW.job_id IS OLD.job_id
    AND NEW.run_id IS OLD.run_id
    AND NEW.cadence IS OLD.cadence
    AND NEW.executor_id IS OLD.executor_id
    AND NEW.executor_device_id IS OLD.executor_device_id
    AND NEW.executor_connection_generation IS OLD.executor_connection_generation
    AND NEW.executor_slot_id IS OLD.executor_slot_id
    AND NEW.executor_lease_epoch IS OLD.executor_lease_epoch
    AND NEW.executor_started_at_unix_ms IS OLD.executor_started_at_unix_ms
    AND NEW.executor_finished_at_unix_ms IS OLD.executor_finished_at_unix_ms
    AND NEW.runner_build_id IS OLD.runner_build_id
    AND NEW.toolchain_fingerprint IS OLD.toolchain_fingerprint
    AND NEW.defined_by_commit_sha IS OLD.defined_by_commit_sha
    AND NEW.config_source IS OLD.config_source
    AND NEW.config_project_id IS OLD.config_project_id
    AND NEW.config_store_sha IS OLD.config_store_sha
    AND NEW.public_handle IS OLD.public_handle
    AND NEW.verdict_platform IS OLD.verdict_platform
    AND NEW.verdict_arch IS OLD.verdict_arch
    AND NEW.verdict_environment_hash IS OLD.verdict_environment_hash
    AND NEW.selection IS OLD.selection
    AND NEW.deferred_count IS OLD.deferred_count
    AND NEW.phase_setup_ms IS OLD.phase_setup_ms
    AND NEW.phase_compile_ms IS OLD.phase_compile_ms
    AND NEW.phase_test_ms IS OLD.phase_test_ms
    AND NEW.phase_doctest_ms IS OLD.phase_doctest_ms
    AND NEW.phase_publish_ms IS OLD.phase_publish_ms
    AND NEW.phase_origin IS OLD.phase_origin
    AND NEW.compiled_units IS OLD.compiled_units
    AND NEW.phase_passes_json IS OLD.phase_passes_json
    AND NEW.execution_warmth IS OLD.execution_warmth
    AND NEW.cell_origin_kind IS OLD.cell_origin_kind
    AND NEW.cell_origin_distance_files IS OLD.cell_origin_distance_files
    AND NEW.cell_origin_distance_crates IS OLD.cell_origin_distance_crates
    AND NEW.build_jobs IS OLD.build_jobs
    AND NEW.build_jobs_json IS OLD.build_jobs_json
    AND NEW.failure_signature IS OLD.failure_signature
    AND NEW.placement_facts IS OLD.placement_facts
    AND NEW.substrate_shape IS OLD.substrate_shape
    AND NEW.plan_audit_state IS OLD.plan_audit_state
    AND NEW.plan_audit_note IS OLD.plan_audit_note
    AND NEW.verdict_result_json IS OLD.verdict_result_json
    AND NEW.publication_id IS OLD.publication_id
    AND NEW.nested_sandbox_lane IS OLD.nested_sandbox_lane
    AND NEW.number IS OLD.number
    AND NEW.executor_protocol_version IS OLD.executor_protocol_version
    AND NEW.compile_diagnostic_json IS OLD.compile_diagnostic_json
)
BEGIN SELECT RAISE(ABORT, 'check result observations are immutable'); END;

-- A real compiler error ends a typed lane (rust-tests, rust-lint) before it can
-- enumerate its tests or findings, so the observation is incomplete and the
-- 0623 candidate indexes, partial on complete = 1, never see it. This one
-- seeks those rows by lane and chain commit without changing what complete or
-- the verdict mean. The predicate is spelled exactly as the evidence read
-- spells it: Turso uses a partial index only while the query's terms imply it.
CREATE INDEX idx_check_observations_partial_compile
    ON check_result_observations(project_id, check_name, verdict_platform, commit_sha, ran_at DESC)
    WHERE complete = 0 AND failure_kind IS NULL AND compile_diagnostic_json IS NOT NULL;
