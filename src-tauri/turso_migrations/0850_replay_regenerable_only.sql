-- lineage: private
-- A `changed` replay whose patch differs only in paths the base declares under
-- `landing.regenerate`. The outcome stays `changed`, so a reader that needs a
-- byte-identical patch is right without knowing this column; only the walks
-- that carry a review approval read it.
ALTER TABLE replay_comparisons ADD COLUMN regenerable_only INTEGER NOT NULL DEFAULT 0;
