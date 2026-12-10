-- lineage: private
-- The main cadence's candidate read (checks_main::latest_complete_row) asks one
-- lane, (project, check, platform), for its newest complete rows that the
-- cadence armed or that observed one of main's commits. Without these indexes
-- Turso searched the project's whole history through its number index and
-- sorted it, once per lane on every main advance. Lane first, so each seeks
-- only its lane; ran_at last, so the cadence's rows come newest first with no
-- sort. The partial predicate is spelled exactly as the read spells it:
-- Turso uses a partial index only while the query's terms imply it.
CREATE INDEX idx_check_observations_main_candidates
    ON check_result_observations(project_id, check_name, verdict_platform, cadence, ran_at DESC)
    WHERE complete = 1 AND failure_kind IS NULL;

-- Turso does not seek an IN list on a non-leading column, so the read asks for
-- each chain commit by equality, and this index answers each one exactly.
CREATE INDEX idx_check_observations_commit_candidates
    ON check_result_observations(project_id, check_name, verdict_platform, commit_sha, ran_at DESC)
    WHERE complete = 1 AND failure_kind IS NULL;
