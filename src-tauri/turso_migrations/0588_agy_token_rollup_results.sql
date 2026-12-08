-- lineage: shared
-- Antigravity records billable tokens on result events. Re-derive its runs
-- under that rule, leaving other backends' rows and watermarks untouched.
-- Keep rows until the fold replaces each run atomically (including cold runs
-- whose raw events are no longer available to the hot-table fold).
DELETE FROM token_rollup_runs
WHERE run_id IN (
    SELECT r.id FROM runs r JOIN sessions s ON s.id = r.session_id
    WHERE LOWER(s.backend) = 'agy'
);
