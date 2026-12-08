-- lineage: private
ALTER TABLE run_queue ADD COLUMN support TEXT NOT NULL DEFAULT '';
ALTER TABLE run_queue ADD COLUMN endorsed_by TEXT NOT NULL DEFAULT '';
