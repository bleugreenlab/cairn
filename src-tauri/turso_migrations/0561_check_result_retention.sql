-- lineage: shared
-- Age seeks are required for bounded retention pages. The existing observation
-- indexes lead with job or check/input, so neither window has an age seek.
CREATE INDEX idx_check_observations_retention
    ON check_result_observations(cadence, ran_at DESC);
CREATE INDEX idx_check_observations_passed_tails
    ON check_result_observations(ran_at DESC)
    WHERE verdict = 'passed' AND output_tail <> '';

-- Verdicts and identity remain immutable. Only clearing an expired passed tail
-- is allowed after numbering; the insert trigger can still stamp its number.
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
)
BEGIN SELECT RAISE(ABORT, 'check result observations are immutable'); END;

-- NULL also describes old cache rows that never had an observation. Preserve
-- eviction provenance explicitly without keeping the observation itself.
ALTER TABLE check_result_cache ADD COLUMN source_observation_evicted INTEGER NOT NULL DEFAULT 0;

CREATE INDEX idx_main_incident_evidence_observation
    ON main_incident_evidence(observation_id, issue_id)
    WHERE observation_id IS NOT NULL;
DROP TRIGGER main_incident_source_retention_guard;
CREATE TRIGGER main_incident_source_retention_guard
BEFORE DELETE ON check_result_observations
WHEN EXISTS (
    SELECT 1 FROM main_incident_sources
     WHERE observation_id = OLD.id AND observation_id IS NOT NULL AND processed_at IS NULL
) OR EXISTS (
    SELECT 1 FROM main_incident_evidence e JOIN issues i ON i.id = e.issue_id
     WHERE e.observation_id = OLD.id AND e.observation_id IS NOT NULL
       AND e.project_id = OLD.project_id AND i.status NOT IN ('merged', 'closed')
)
BEGIN SELECT RAISE(IGNORE); END;
