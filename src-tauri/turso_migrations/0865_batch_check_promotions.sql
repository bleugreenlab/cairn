-- lineage: private
-- A batch pull request's own check runs may answer for main at the commit it
-- landed. Only the accepted cadence widens: every other condition of the two
-- source triggers is restated unchanged.
DROP TRIGGER check_main_promotions_source;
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
      AND o.cadence IN ('merge_queue', 'batch') AND o.verdict = 'passed' AND o.exit_code = 0
      AND o.complete = 1 AND o.failure_kind IS NULL AND o.reusable = 1
      AND COALESCE(o.deferred_count, 0) = 0 AND o.selection = 'full'
)
BEGIN SELECT RAISE(ABORT, 'main promotion requires a matching green whole-scope batch observation'); END;

DROP TRIGGER check_main_filtered_receipts_source;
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
      AND o.cadence IN ('merge_queue', 'batch') AND o.verdict = 'passed' AND o.exit_code = 0
      AND o.complete = 1 AND o.failure_kind IS NULL AND o.reusable = 1
      AND COALESCE(o.deferred_count, 0) = 0 AND o.selection = 'filtered'
)
BEGIN SELECT RAISE(ABORT, 'filtered receipt requires a matching green filtered batch observation'); END;
