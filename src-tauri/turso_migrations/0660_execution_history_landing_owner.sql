-- lineage: private
ALTER TABLE execution_history ADD COLUMN landing_job_id TEXT;
ALTER TABLE execution_history ADD COLUMN landing_target TEXT;
ALTER TABLE execution_history ADD COLUMN landing_source_tip TEXT;
