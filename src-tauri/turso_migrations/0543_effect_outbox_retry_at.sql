-- lineage: private
-- NULL distinguishes ordinary pending work (including parked reservations) from
-- a failed effect chain scheduled for retry. Retry deadlines are Unix seconds.
ALTER TABLE effect_outbox ADD COLUMN retry_at INTEGER;