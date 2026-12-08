-- lineage: private
-- cairn/8600: an operator request's outcome is delivered to the run that
-- filed it, not to its owning thread.
--
-- `wake_destination` keeps its one meaning, where a contribution's outcome
-- wakes, and new filings write the filing run's own home there (its node,
-- task, or thread). `owner_uri` is the owning thread, or the issue when it has
-- none: it gets the passive notices at filing and settlement, the thread
-- sidebar's open-request count, and the wake when the filer is gone. Every
-- existing row was filed when `wake_destination` named that owner, so the
-- backfill copies it.
--
-- `answered_by_call` is 1 when the filer's call holds for the outcome (a
-- waiting filing); such a contribution is answered through that call and gets
-- no separate wake. Existing rows predate it and keep their wake.
ALTER TABLE request_requesters ADD COLUMN owner_uri TEXT NOT NULL DEFAULT '';
ALTER TABLE request_requesters ADD COLUMN answered_by_call INTEGER NOT NULL DEFAULT 0;
UPDATE request_requesters SET owner_uri = wake_destination;
