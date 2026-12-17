-- lineage: private
-- The last progress each item of a run batch wrote to `$CAIRN_BATCH_PROGRESS`
-- (cairn_common::batch_progress), as `cairn_core::runs::batches::progress`
-- writes it: a JSON array of `{item, live, receivedAtMs, snapshot}`. NULL when
-- no item ever reported progress.
ALTER TABLE run_batch_requests ADD COLUMN progress_json TEXT;
