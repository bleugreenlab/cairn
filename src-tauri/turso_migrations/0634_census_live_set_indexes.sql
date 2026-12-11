-- lineage: private
-- The live-agent census reads only the live set: turns that are pending or
-- running, and prompts nobody has answered or withdrawn. Without these indexes
-- it scanned every turn and every prompt ever written to find them (232k turns
-- for 20 live ones on 2026-12-10), so its cost grew with resolved history.
--
-- Both are partial on exactly the census's own predicates, spelled identically,
-- because Turso substitutes a partial index only when the query's WHERE terms
-- imply the index's. Each holds only live rows: a turn is written to the index
-- when it enters pending/running and removed when it leaves, and a prompt when
-- it opens and when it is answered or withdrawn. `(state, job_id)` makes the
-- census's live-turn branch index-only. Pending permissions already seek
-- `idx_permission_requests_status`. The plan is pinned by
-- `jobs::queries::tests::the_census_seeks_only_the_live_set`.
CREATE INDEX idx_turns_live ON turns (state, job_id)
    WHERE state IN ('pending', 'running');
CREATE INDEX idx_prompts_open ON prompts (turn_id)
    WHERE response IS NULL AND withdrawn_at IS NULL;
