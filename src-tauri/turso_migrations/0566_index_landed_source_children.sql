-- lineage: shared
-- Index the live work that can be cut from a branch, so landing recovery's
-- sweep for landed sources that still have children
-- (pr_data::actions::landing_record::landed_sources_with_children) drives from
-- the few branches live work references instead of every merged pull request.
--
-- Before this the sweep scanned every merged pull request (7.7k on production)
-- and, per row, probed idx_mr_project_status for the project's open pull
-- requests twice: about 1 s of runtime-worker CPU a pass, long enough to trip
-- the runtime watchdog and hold a read open across the retention checkpoint's
-- drain. Selecting the referenced branches needs neither table walked: these
-- hold only live jobs that name a base, and only open pull requests that name
-- a target, a few hundred rows between them.
--
-- Each predicate is spelled exactly as the statements spell theirs. Turso
-- substitutes a partial index only when the query's terms imply its predicate,
-- and draws no such inference for `NOT IN` unprompted, so the statements name
-- both indexes with INDEXED BY, which turns any drift into a `no query
-- solution` error rather than a silent scan (docs/database.md).
--
-- landing_record::tests::landed_source_statements_seek_their_indexes pins the
-- plans.
CREATE INDEX idx_jobs_live_base_branch
    ON jobs(project_id, base_branch)
 WHERE base_branch IS NOT NULL AND status NOT IN ('complete', 'failed', 'cancelled');
CREATE INDEX idx_mr_open_target_branch
    ON merge_requests(project_id, target_branch)
 WHERE status = 'open' AND target_branch IS NOT NULL;
