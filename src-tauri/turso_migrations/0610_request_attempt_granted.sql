-- lineage: private
-- cairn/8632 (tenet 1512): an accepted request that never reached a machine
-- keeps its acceptance across a runner restart.
--
-- `granted_at` (unix milliseconds) is written, by compare-and-swap on the claim, immediately before
-- the fleet sends a `fenced_command` attempt's grant, and cleared again when
-- that send fails. So `granted_at IS NULL` proves no machine was ever sent the
-- act: the precondition for carrying its acceptance into a new boot. It is a
-- state column, outside the inputs `request_attempt_inputs_immutable` freezes.
--
-- `request_attempt_carries` records each carry: one row per parent attempt,
-- so an acceptance is carried at most once at each link, and every link of a
-- chain names the same root operator acceptance.
ALTER TABLE request_attempts ADD COLUMN granted_at INTEGER;
-- A runner before this migration never wrote the record, so an attempt it
-- claimed and left unsettled may have been sent: mark it possibly sent (0, a
-- value no real record takes), so it keeps today's adoption path and is never
-- carried. An attempt still unclaimed was never sent and stays unmarked.
UPDATE request_attempts SET granted_at=0
 WHERE claim_id IS NOT NULL AND (state='acting' OR (state='failed' AND settled=0));
CREATE TABLE request_attempt_carries (
 parent_attempt_id TEXT PRIMARY KEY REFERENCES request_attempts(id),
 child_attempt_id TEXT NOT NULL UNIQUE REFERENCES request_attempts(id),
 root_event_id TEXT NOT NULL REFERENCES authorization_events(id),
 created_at INTEGER NOT NULL
);
-- Every carry of one root acceptance, for the two-week measure and the
-- parent journal's foreign key.
CREATE INDEX request_attempt_carries_root ON request_attempt_carries(root_event_id);
