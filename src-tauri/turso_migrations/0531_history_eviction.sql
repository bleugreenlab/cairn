-- lineage: private
-- cairn/7801: packed history leaves the database (C2). The evictor's
-- `PackedHistory` rule proves a catalogued execution's hot rows are in its
-- pack, sets `history_tier.evicted_at` (which sends every read to the pack),
-- and then deletes the hot rows in pages.
--
--   history_tier.hot_drained_at   when the last hot row of an evicted scope
--                                 went; NULL while any may remain, so a pass
--                                 that stopped mid-scope resumes it.
--   history_tier_runs.event_rows  the run's events, as packed, and the newest
--   history_tier_runs.last_event_at   one's created_at: the counts and clock
--                                 readers of run metadata keep once the hot
--                                 rows are gone (node activity, child
--                                 activity, the empty-digest check). Written
--                                 when the scope is evicted; NULL before.
--
-- The index holds only scopes that may still have hot rows, so the rule's walk
-- reads what is left to do, never the whole catalog.
ALTER TABLE history_tier ADD COLUMN hot_drained_at INTEGER;
ALTER TABLE history_tier_runs ADD COLUMN event_rows INTEGER;
ALTER TABLE history_tier_runs ADD COLUMN last_event_at INTEGER;
CREATE INDEX idx_history_tier_undrained ON history_tier(kind, resolved_at, scope_id)
    WHERE hot_drained_at IS NULL;
