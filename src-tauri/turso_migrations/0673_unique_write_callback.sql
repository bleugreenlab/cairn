-- lineage: private
-- cairn/9100: a write outcome address (`.../writes/{id}`) names the call by
-- its callback id, which identifies one MCP call. The ledger's
-- `(run_id, callback_id)` index is replaced by a unique `(callback_id)` under
-- its name, so the address is one fetch and the table keeps its index count.
-- A call with no callback id holds NULL, which a unique index never treats
-- as equal; its address is its tool-use id, probed per run of the job by the
-- ledger's primary key.
--
-- Rank non-NULL callbacks in one covering-index scan, without reading the
-- wide reports or scanning earlier ledger rows for each callback. Keep the
-- lowest rowid per callback; later rows remain addressable by tool-use id.

UPDATE write_replay_ledger
   SET callback_id = NULL
 WHERE rowid IN (
   SELECT duplicate_rowid
     FROM (
       SELECT rowid AS duplicate_rowid,
              ROW_NUMBER() OVER (PARTITION BY callback_id ORDER BY rowid) AS callback_rank
         FROM write_replay_ledger INDEXED BY idx_write_replay_ledger_callback
        WHERE callback_id IS NOT NULL
     ) AS ranked
    WHERE callback_rank > 1
 );

DROP INDEX idx_write_replay_ledger_callback;
CREATE UNIQUE INDEX idx_write_replay_ledger_callback ON write_replay_ledger(callback_id);
