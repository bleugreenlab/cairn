-- lineage: private
-- cell_class_age_ms exists only in the private lineage. Protect it separately
-- so the shared passed-tail guard never references a column team replicas lack.
CREATE TRIGGER check_result_observations_private_immutable
BEFORE UPDATE OF cell_class_age_ms ON check_result_observations
WHEN OLD.number IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'check result observations are immutable'); END;
