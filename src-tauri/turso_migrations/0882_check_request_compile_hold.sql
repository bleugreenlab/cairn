-- lineage: private
-- check request compile hold

ALTER TABLE check_requests ADD COLUMN compile_hold_json TEXT;
