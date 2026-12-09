-- lineage: private
-- Explicit immutable source coordinates; unknown legacy provenance stays unknown.
ALTER TABLE check_result_observations ADD COLUMN config_source TEXT;
ALTER TABLE check_result_observations ADD COLUMN config_project_id TEXT;
ALTER TABLE check_result_observations ADD COLUMN config_store_sha TEXT;
ALTER TABLE check_result_cache ADD COLUMN config_source TEXT;
ALTER TABLE check_result_cache ADD COLUMN config_project_id TEXT;
ALTER TABLE check_result_cache ADD COLUMN config_store_sha TEXT;
DROP TRIGGER check_result_observations_immutable;
-- Older diagnostic writers used an empty defining commit to mean unknown.
UPDATE check_result_observations SET defined_by_commit_sha = NULL WHERE defined_by_commit_sha = '';
UPDATE check_result_cache SET defined_by_commit_sha = NULL WHERE defined_by_commit_sha = '';
DROP TRIGGER check_result_commit_aliases_immutable;
UPDATE check_result_commit_aliases SET defined_by_commit_sha = NULL WHERE defined_by_commit_sha = '';
CREATE TRIGGER check_result_commit_aliases_immutable
BEFORE UPDATE ON check_result_commit_aliases
BEGIN SELECT RAISE(ABORT, 'check result commit aliases are immutable'); END;
UPDATE check_result_observations SET config_source = 'in_tree' WHERE defined_by_commit_sha IS NOT NULL;
UPDATE check_result_cache SET config_source = 'in_tree' WHERE defined_by_commit_sha IS NOT NULL;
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
)
BEGIN SELECT RAISE(ABORT, 'check result observations are immutable'); END;

CREATE TABLE check_result_workspace_aliases (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    commit_sha TEXT NOT NULL,
    config_store_sha TEXT NOT NULL CHECK (config_store_sha <> ''),
    check_name TEXT NOT NULL,
    environment_fingerprint TEXT NOT NULL,
    result_schema_version INTEGER NOT NULL,
    source_observation_id TEXT NOT NULL REFERENCES check_result_observations(id) ON DELETE CASCADE,
    tree_hash TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    disposition TEXT NOT NULL CHECK (disposition IN ('fresh', 'cached')),
    evaluated_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, commit_sha, config_store_sha, check_name, environment_fingerprint, result_schema_version)
);
CREATE TRIGGER check_result_workspace_aliases_immutable
BEFORE UPDATE ON check_result_workspace_aliases
BEGIN SELECT RAISE(ABORT, 'check result workspace aliases are immutable'); END;
CREATE TRIGGER check_result_observations_config_revision_insert BEFORE INSERT ON check_result_observations
WHEN NOT ((NEW.config_source IS NULL AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'in_tree' AND NEW.defined_by_commit_sha IS NOT NULL AND NEW.defined_by_commit_sha <> '' AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'workspace' AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NEW.project_id AND NEW.config_project_id <> '' AND NEW.config_store_sha IS NOT NULL AND NEW.config_store_sha <> ''))
BEGIN SELECT RAISE(ABORT, 'invalid check configuration revision'); END;
CREATE TRIGGER check_result_observations_config_revision_update BEFORE UPDATE ON check_result_observations
WHEN NOT ((NEW.config_source IS NULL AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'in_tree' AND NEW.defined_by_commit_sha IS NOT NULL AND NEW.defined_by_commit_sha <> '' AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'workspace' AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NEW.project_id AND NEW.config_project_id <> '' AND NEW.config_store_sha IS NOT NULL AND NEW.config_store_sha <> ''))
BEGIN SELECT RAISE(ABORT, 'invalid check configuration revision'); END;
CREATE TRIGGER check_result_cache_config_revision_insert BEFORE INSERT ON check_result_cache
WHEN NOT ((NEW.config_source IS NULL AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'in_tree' AND NEW.defined_by_commit_sha IS NOT NULL AND NEW.defined_by_commit_sha <> '' AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'workspace' AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NEW.project_id AND NEW.config_project_id <> '' AND NEW.config_store_sha IS NOT NULL AND NEW.config_store_sha <> ''))
BEGIN SELECT RAISE(ABORT, 'invalid check configuration revision'); END;
CREATE TRIGGER check_result_cache_config_revision_update BEFORE UPDATE ON check_result_cache
WHEN NOT ((NEW.config_source IS NULL AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'in_tree' AND NEW.defined_by_commit_sha IS NOT NULL AND NEW.defined_by_commit_sha <> '' AND NEW.config_project_id IS NULL AND NEW.config_store_sha IS NULL) OR (NEW.config_source IS 'workspace' AND NEW.defined_by_commit_sha IS NULL AND NEW.config_project_id IS NEW.project_id AND NEW.config_project_id <> '' AND NEW.config_store_sha IS NOT NULL AND NEW.config_store_sha <> ''))
BEGIN SELECT RAISE(ABORT, 'invalid check configuration revision'); END;

-- A Workspace alias may never launder evidence from another source or project.
CREATE TRIGGER check_result_workspace_aliases_source
BEFORE INSERT ON check_result_workspace_aliases
WHEN NOT EXISTS (
    SELECT 1 FROM check_result_observations o WHERE o.id = NEW.source_observation_id
      AND o.project_id = NEW.project_id AND o.config_source = 'workspace'
      AND o.config_project_id = NEW.project_id AND o.config_store_sha IS NOT NULL
      AND o.check_name = NEW.check_name AND o.input_hash = NEW.input_hash
      AND o.environment_fingerprint = NEW.environment_fingerprint
      AND o.result_schema_version = NEW.result_schema_version
)
BEGIN SELECT RAISE(ABORT, 'Workspace alias requires matching Workspace observation'); END;

-- The old relation remains the InTree coordinate space. Historical unknown
-- evidence stays valid there, but known Workspace evidence must use its own key.
CREATE TRIGGER check_result_commit_aliases_source
BEFORE INSERT ON check_result_commit_aliases
WHEN EXISTS (
    SELECT 1 FROM check_result_observations o
     WHERE o.id = NEW.source_observation_id AND o.config_source = 'workspace'
)
BEGIN SELECT RAISE(ABORT, 'Workspace observation requires a Workspace alias'); END;

CREATE INDEX idx_check_result_workspace_aliases_source
    ON check_result_workspace_aliases(source_observation_id);
