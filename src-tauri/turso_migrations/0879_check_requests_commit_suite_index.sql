-- lineage: private
CREATE INDEX idx_check_requests_commit_suite
    ON check_requests (commit_sha, suite, accepted_at_ms);
