-- lineage: private
-- Main's ledger entries for landed merge-queue batch observations
-- (docs/checks.md, "Promotion to main's ledger"). Neither table copies an
-- observation: each row says that one immutable `merge_queue` observation
-- answers for one lane at one commit main landed. A full promotion is read as
-- main's verdict at the landed commit; a filtered receipt is read only by
-- scheduling, never by any reader of main's result, so a forgotten predicate
-- cannot turn a filtered run into whole-suite coverage.
-- `cairn_db::storage::check_promotions` is the only writer.

CREATE TABLE check_main_promotions (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    landed_commit_sha TEXT NOT NULL CHECK (landed_commit_sha <> ''),
    check_name TEXT NOT NULL,
    verdict_platform TEXT NOT NULL,
    source_observation_id TEXT NOT NULL REFERENCES check_result_observations(id) ON DELETE CASCADE,
    tree_hash TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    environment_fingerprint TEXT NOT NULL,
    verdict_environment_hash TEXT NOT NULL,
    result_schema_version INTEGER NOT NULL,
    landed_config_source TEXT NOT NULL,
    landed_defined_by_commit_sha TEXT,
    landed_config_project_id TEXT,
    landed_config_store_sha TEXT,
    base_commit_sha TEXT NOT NULL,
    publication_id TEXT NOT NULL,
    promoted_at INTEGER NOT NULL,
    UNIQUE (source_observation_id, landed_commit_sha),
    CHECK ((landed_config_source = 'in_tree' AND landed_defined_by_commit_sha IS NOT NULL
            AND landed_defined_by_commit_sha <> '' AND landed_config_project_id IS NULL
            AND landed_config_store_sha IS NULL)
        OR (landed_config_source = 'workspace' AND landed_defined_by_commit_sha IS NULL
            AND landed_config_project_id IS project_id AND landed_config_store_sha IS NOT NULL
            AND landed_config_store_sha <> ''))
);
CREATE INDEX idx_check_main_promotions_landed
    ON check_main_promotions(project_id, landed_commit_sha, check_name, verdict_platform);
CREATE INDEX idx_check_main_promotions_recent
    ON check_main_promotions(project_id, check_name, verdict_platform, promoted_at);
CREATE TRIGGER check_main_promotions_immutable
BEFORE UPDATE ON check_main_promotions
BEGIN SELECT RAISE(ABORT, 'main promotions are immutable'); END;
-- The database itself never holds a full promotion of a red row, of one whose
-- producer did not attest a full selection, of an unrepeatable one, or of one
-- whose seal differs from its source.
CREATE TRIGGER check_main_promotions_source
BEFORE INSERT ON check_main_promotions
WHEN NOT EXISTS (
    SELECT 1 FROM check_result_observations o WHERE o.id = NEW.source_observation_id
      AND o.project_id = NEW.project_id AND o.check_name = NEW.check_name
      AND o.verdict_platform = NEW.verdict_platform AND o.tree_hash = NEW.tree_hash
      AND o.input_hash = NEW.input_hash
      AND o.environment_fingerprint = NEW.environment_fingerprint
      AND o.verdict_environment_hash = NEW.verdict_environment_hash
      AND o.result_schema_version = NEW.result_schema_version
      AND o.cadence = 'merge_queue' AND o.verdict = 'passed' AND o.exit_code = 0
      AND o.complete = 1 AND o.failure_kind IS NULL AND o.reusable = 1
      AND COALESCE(o.deferred_count, 0) = 0 AND o.selection = 'full'
)
BEGIN SELECT RAISE(ABORT, 'main promotion requires a matching green whole-scope merge-queue observation'); END;

CREATE TABLE check_main_filtered_receipts (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    landed_commit_sha TEXT NOT NULL CHECK (landed_commit_sha <> ''),
    check_name TEXT NOT NULL,
    verdict_platform TEXT NOT NULL,
    source_observation_id TEXT NOT NULL REFERENCES check_result_observations(id) ON DELETE CASCADE,
    tree_hash TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    environment_fingerprint TEXT NOT NULL,
    verdict_environment_hash TEXT NOT NULL,
    result_schema_version INTEGER NOT NULL,
    landed_config_source TEXT NOT NULL,
    landed_defined_by_commit_sha TEXT,
    landed_config_project_id TEXT,
    landed_config_store_sha TEXT,
    base_commit_sha TEXT NOT NULL,
    publication_id TEXT NOT NULL,
    promoted_at INTEGER NOT NULL,
    UNIQUE (source_observation_id, landed_commit_sha),
    CHECK ((landed_config_source = 'in_tree' AND landed_defined_by_commit_sha IS NOT NULL
            AND landed_defined_by_commit_sha <> '' AND landed_config_project_id IS NULL
            AND landed_config_store_sha IS NULL)
        OR (landed_config_source = 'workspace' AND landed_defined_by_commit_sha IS NULL
            AND landed_config_project_id IS project_id AND landed_config_store_sha IS NOT NULL
            AND landed_config_store_sha <> ''))
);
CREATE INDEX idx_check_main_filtered_receipts_landed
    ON check_main_filtered_receipts(project_id, landed_commit_sha, check_name, verdict_platform);
CREATE TRIGGER check_main_filtered_receipts_immutable
BEFORE UPDATE ON check_main_filtered_receipts
BEGIN SELECT RAISE(ABORT, 'main filtered receipts are immutable'); END;
-- A scoped run's input key never equals the whole lane's, so no input-hash
-- equality is asked; it is the selection that keeps it out of coverage.
CREATE TRIGGER check_main_filtered_receipts_source
BEFORE INSERT ON check_main_filtered_receipts
WHEN NOT EXISTS (
    SELECT 1 FROM check_result_observations o WHERE o.id = NEW.source_observation_id
      AND o.project_id = NEW.project_id AND o.check_name = NEW.check_name
      AND o.verdict_platform = NEW.verdict_platform AND o.tree_hash = NEW.tree_hash
      AND o.input_hash = NEW.input_hash
      AND o.environment_fingerprint = NEW.environment_fingerprint
      AND o.verdict_environment_hash = NEW.verdict_environment_hash
      AND o.result_schema_version = NEW.result_schema_version
      AND o.cadence = 'merge_queue' AND o.verdict = 'passed' AND o.exit_code = 0
      AND o.complete = 1 AND o.failure_kind IS NULL AND o.reusable = 1
      AND COALESCE(o.deferred_count, 0) = 0 AND o.selection = 'filtered'
)
BEGIN SELECT RAISE(ABORT, 'filtered receipt requires a matching green filtered merge-queue observation'); END;
