-- lineage: private
-- cairn/9122 (tenet 1533): paced admission above the run queue's seats.
--
-- run_queue.paced_grant  the live paced grant of an unseated entry, as JSON
--                        (`execution::pacing::Grant`): when it was granted,
--                        and once bound, the account, the weekly reading and
--                        the reset it was judged on. NULL for every entry
--                        that holds a seat or runs on none.
-- run_queue.paced_note   why the last paced decision about this entry was a
-- run_queue.paced_note_at refusal, and when: what the operator and the
--                        measure read, and the cool-down before an unbound
--                        grant is tried again.
ALTER TABLE run_queue ADD COLUMN paced_grant TEXT;
ALTER TABLE run_queue ADD COLUMN paced_note TEXT;
ALTER TABLE run_queue ADD COLUMN paced_note_at INTEGER;

-- When paced work on an account last drained, and in which weekly window. A
-- new grant on the same account and week needs a usage reading taken after
-- it, so two paced starts never spend against one old reading.
CREATE TABLE paced_account_drains (
    account_id TEXT PRIMARY KEY NOT NULL,
    resets_at INTEGER,
    drained_at INTEGER NOT NULL
);

-- The paced grant instance a turn was delivered under (`pacing::Grant.id`),
-- set once when the turn's provider work is admitted on a grant and never
-- cleared. Whatever the queue later says about the execution, the work and
-- effects of this turn (its write checks, any publication it attempts)
-- answer to it, and a task proves its lineage by its parent's.
ALTER TABLE turns ADD COLUMN paced_grant_id TEXT;
-- A grant counts until the turns it admitted drain; the queue asks per grant.
CREATE INDEX idx_turns_paced_grant ON turns(paced_grant_id)
    WHERE paced_grant_id IS NOT NULL;

-- Filed by a run serving a paced turn (`pacing::run_paced_origin`), decided
-- once at filing, while the filer's run is in hand, and never re-read: a
-- restart re-drive has only the row, and the requester may later win a seat.
-- Such a request never takes a seat above deferred. Rows filed before this
-- column, and every request no paced run filed, are 0.
ALTER TABLE check_requests ADD COLUMN paced_origin INTEGER NOT NULL DEFAULT 0;
