-- lineage: private

ALTER TABLE check_requests ADD COLUMN seat TEXT;
ALTER TABLE check_requests ADD COLUMN seat_reason TEXT;
