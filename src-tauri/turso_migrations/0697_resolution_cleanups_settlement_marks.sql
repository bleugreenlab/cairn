-- lineage: private
-- cairn/9183: after a resolution's row, `resolution_cleanups` is the one record
-- of what the resolution still owes. It owed only resources; a restart that cut
-- the settlement tail or the background teardown short left nothing to finish
-- them but a repeat of the whole resolution. An `issue` entry now records each
-- part, and clears only when all are settled.
--
--   resources_settled_at_ms  a settlement pass left no resource pending and no
--                            process live (unix ms). Reset by every write of
--                            the entry.
--   tail_settled_at_ms       the steps after the row (check cancellation, job
--                            projection, the announcement, the nudges) ran.
--   teardown_settled_at_ms   the background teardown (browsers, previews, dev
--                            instances, archival, branch retirement) ran.
--   scratch_settled_at_ms    the issue's scratch was removed. It waits for the
--                            resources, so it can be owed after the teardown.
--
-- A resolution's row enrols with all four NULL; an acquisition by an owner
-- already resolved owes only resources. An entry written before this migration
-- owed only resources, so its other parts are marked settled here.
-- `execution::resolution_cleanups` is the only writer of all four.
ALTER TABLE resolution_cleanups ADD COLUMN resources_settled_at_ms INTEGER;
ALTER TABLE resolution_cleanups ADD COLUMN tail_settled_at_ms INTEGER;
ALTER TABLE resolution_cleanups ADD COLUMN teardown_settled_at_ms INTEGER;
ALTER TABLE resolution_cleanups ADD COLUMN scratch_settled_at_ms INTEGER;
UPDATE resolution_cleanups
   SET tail_settled_at_ms = unixepoch() * 1000,
       teardown_settled_at_ms = unixepoch() * 1000,
       scratch_settled_at_ms = unixepoch() * 1000
 WHERE kind = 'issue';
