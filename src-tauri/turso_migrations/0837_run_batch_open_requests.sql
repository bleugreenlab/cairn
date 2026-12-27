-- lineage: private
CREATE INDEX idx_run_batch_requests_open
    ON run_batch_requests(received_ms) WHERE "end" IS NULL;
