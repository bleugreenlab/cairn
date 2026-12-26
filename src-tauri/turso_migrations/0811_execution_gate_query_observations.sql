-- lineage: private

ALTER TABLE execution_gates ADD COLUMN last_reading REAL;
ALTER TABLE execution_gates ADD COLUMN last_reading_at INTEGER;
ALTER TABLE execution_gates ADD COLUMN query_error TEXT;
ALTER TABLE execution_gates ADD COLUMN query_checked_at INTEGER;
ALTER TABLE execution_gates ADD COLUMN query_error_since INTEGER;
