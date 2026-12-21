-- lineage: private
ALTER TABLE request_attempts ADD COLUMN recovery_deadline INTEGER;
ALTER TABLE request_attempts ADD COLUMN recovery_live_until_ms INTEGER;
