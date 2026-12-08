-- lineage: private
-- The shared agy token migration clears its run watermarks; startup must
-- revisit them even on installs that completed historical analytics repair.
UPDATE analytics_rollup_backfill_state SET backfilled_at = NULL WHERE id = 1;
