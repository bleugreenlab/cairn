-- lineage: private
-- cairn/9389: what became of a detached batch's result notice when its job had
-- ended before any turn could take it.
--
-- `notice_undeliverable_ms`: when the notice was retired from its job's queue
-- because the job can take no more turns. Null while a notice is queued, once a
-- turn has taken it, and on every row written before this migration.
-- `notice_undeliverable_reason`: why the job could take no turn.
--
-- The batch's verdict, output, commit and late report stay on the row.
ALTER TABLE run_batch_detached ADD COLUMN notice_undeliverable_ms INTEGER;
ALTER TABLE run_batch_detached ADD COLUMN notice_undeliverable_reason TEXT;
