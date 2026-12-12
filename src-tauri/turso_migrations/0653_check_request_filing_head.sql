-- lineage: private
-- The filed-at coordinate is independent of the commit captured for execution.
ALTER TABLE check_requests ADD COLUMN filing_sha TEXT;
-- A candidate is not cancelled until the fleet grants the withdrawal.
ALTER TABLE check_requests ADD COLUMN replacement_candidate_for TEXT;
ALTER TABLE check_requests ADD COLUMN queued_replacement_reason TEXT;
