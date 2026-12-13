-- lineage: private
-- cairn/9100: a write outcome address (`.../writes/{id}`) names the call by
-- its callback id, which identifies one MCP call. The ledger's
-- `(run_id, callback_id)` index is replaced by a unique `(callback_id)` under
-- its name, so the address is one fetch and the table keeps its index count.
-- A call with no callback id holds NULL, which a unique index never treats
-- as equal; its address is its tool-use id, probed per run of the job by the
-- ledger's primary key.
--
-- Repair before build: a later row repeating a callback id gives it up (it
-- stays addressable by its tool-use id); the earliest keeps it. Duplicates
-- found by
--   SELECT callback_id FROM write_replay_ledger WHERE callback_id IS NOT NULL
--    GROUP BY callback_id HAVING count(*) > 1
-- were none on the 12-11 live store (about 3k rows carry one).

UPDATE write_replay_ledger
   SET callback_id = NULL
 WHERE callback_id IS NOT NULL
   AND EXISTS (SELECT 1 FROM write_replay_ledger o
                WHERE o.callback_id = write_replay_ledger.callback_id
                  AND o.rowid < write_replay_ledger.rowid);

DROP INDEX idx_write_replay_ledger_callback;
CREATE UNIQUE INDEX idx_write_replay_ledger_callback ON write_replay_ledger(callback_id);
