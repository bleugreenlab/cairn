-- lineage: private
ALTER TABLE job_terminals ADD COLUMN unfenced_executor_id TEXT;
ALTER TABLE job_repls ADD COLUMN unfenced_executor_id TEXT;
ALTER TABLE workflow_run ADD COLUMN unfenced_executor_id TEXT;
CREATE INDEX idx_job_terminals_unfenced ON job_terminals(unfenced_executor_id);
CREATE INDEX idx_job_repls_unfenced ON job_repls(unfenced_executor_id);
