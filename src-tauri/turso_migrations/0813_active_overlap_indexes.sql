-- lineage: private
CREATE INDEX idx_executions_active_issue ON executions(issue_id)
    WHERE status IN ('running','paused','held');
