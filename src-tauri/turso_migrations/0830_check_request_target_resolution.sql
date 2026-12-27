-- lineage: private
ALTER TABLE check_requests ADD COLUMN target_resolution TEXT;
CREATE INDEX idx_check_lane_waiters_requested_ref
    ON check_lane_adoption_waiters(consumer_ref) WHERE consumer='requested';
