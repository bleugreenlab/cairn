-- lineage: private
-- The paths a `changed` replay added to the branch's own patch, as a JSON array
-- without the paths declared under `landing.regenerate`. NULL on every other
-- outcome and on rows recorded before this column.
ALTER TABLE replay_comparisons ADD COLUMN gained_paths TEXT;
