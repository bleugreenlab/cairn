-- lineage: private
-- A branch's red test lane is read against the complete whole-suite row that
-- answers for its base (checks_main::row_at_base). With no row at the base
-- commit itself, a row of another commit that observed the base's Git tree
-- answers, so the read asks one lane, (project, check, platform), for its
-- newest complete rows on one tree. ran_at last, so they come newest first with
-- no sort. The partial predicate is spelled exactly as the read spells it:
-- Turso uses a partial index only while the query's terms imply it.
CREATE INDEX idx_check_observations_tree_candidates
    ON check_result_observations(project_id, check_name, verdict_platform, tree_hash, ran_at DESC)
    WHERE complete = 1 AND failure_kind IS NULL;
