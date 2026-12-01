-- lineage: shared
-- cairn/7862: an owed resolution cleanup that a pass cannot finish (a check
-- request whose driver never settles, a process whose exit is never
-- confirmed) was retried on every terminal-lifecycle tick, about ten times a
-- minute, with nothing in the logs naming it. An entry now carries its retry
-- schedule and why the last pass left it owed.
--
--   attempts        passes that left the entry owed since it was last
--                   written; reset by every write of an `issue` entry
--                   (resolution, acquisition, reopen-then-resolve).
--   retry_at_ms     when the entry is next due (unix ms); NULL is due now.
--   pending_reason  the last pass's pending settlement steps, joined.
--
-- `execution::resolution_cleanups` is the only writer of all three.
ALTER TABLE resolution_cleanups ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE resolution_cleanups ADD COLUMN retry_at_ms INTEGER;
ALTER TABLE resolution_cleanups ADD COLUMN pending_reason TEXT;
