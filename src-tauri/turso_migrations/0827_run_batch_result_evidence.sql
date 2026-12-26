-- lineage: private
ALTER TABLE run_batch_requests ADD COLUMN result_outcome TEXT;
ALTER TABLE run_batch_requests ADD COLUMN ran_commit TEXT;
ALTER TABLE run_batch_requests ADD COLUMN result_ms INTEGER;
