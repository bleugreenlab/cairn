-- lineage: private
CREATE INDEX idx_check_requests_merge_queue_lane
    ON check_requests (project_id, merge_queue_lane, state_since_ms DESC)
    WHERE merge_queue_lane IS NOT NULL;
