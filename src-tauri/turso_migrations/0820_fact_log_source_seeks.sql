-- lineage: private
CREATE INDEX idx_fact_log_source_id ON fact_log(source, id DESC);
CREATE INDEX idx_fact_log_project_source_id ON fact_log(project_id, source, id DESC);
CREATE INDEX idx_fact_log_source_expiry ON fact_log(source, minted_at);
