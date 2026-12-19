-- lineage: private

ALTER TABLE executions ADD COLUMN requested TEXT;
ALTER TABLE executions ADD COLUMN resolved TEXT;
ALTER TABLE jobs ADD COLUMN review_anchor_artifact_id TEXT;
ALTER TABLE artifacts ADD COLUMN reviewed_artifact_id TEXT;
