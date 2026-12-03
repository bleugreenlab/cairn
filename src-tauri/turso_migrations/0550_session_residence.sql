-- lineage: shared
-- A conversation a provider keeps in one machine's local state (Antigravity's
-- CLI) can resume only on that machine. `host_id` is the stable device id of
-- that machine, claimed by its first launch. `usage_baseline` is the
-- provider's cumulative usage counters (JSON) as of the last settled turn, so
-- a resumed process charges each turn only its own share. Both are NULL for
-- every other provider. No backfill: an Antigravity session recorded before
-- these columns could only have run on this installation's own machine, and
-- its first launch after this migration claims that host.
ALTER TABLE sessions ADD COLUMN host_id TEXT;
ALTER TABLE sessions ADD COLUMN usage_baseline TEXT;
