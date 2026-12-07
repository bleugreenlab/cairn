-- lineage: shared
-- Startup premise catch-up only reads recent merged pull requests.
CREATE INDEX idx_mr_merged_at ON merge_requests(merged_at) WHERE status='merged';
