-- lineage: private

-- Sparse original commands[] indices, mapped to canonical output addresses.
-- A binding belongs to one transcript invocation even if callbacks race.
ALTER TABLE run_batch_requests ADD COLUMN output_uris_json TEXT
    CHECK (output_uris_json IS NULL OR
           (turn_id IS NOT NULL AND tool_use_id IS NOT NULL AND
            json_valid(output_uris_json) AND json_type(output_uris_json) = 'object'));

CREATE UNIQUE INDEX idx_run_batch_requests_bound_invocation
    ON run_batch_requests(run_id, turn_id, tool_use_id)
    WHERE output_uris_json IS NOT NULL;

-- Once per eligible transcript call, not per attempt or process item.
-- NULL dispatch time excludes requests that never reached process dispatch.
ALTER TABLE run_batch_requests ADD COLUMN first_process_dispatch_ms INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN output_binding_complete INTEGER
    CHECK (output_binding_complete IN (0, 1));

CREATE INDEX idx_run_batch_requests_output_binding_measure
    ON run_batch_requests(project_id, first_process_dispatch_ms, output_binding_complete)
    WHERE output_binding_complete IS NOT NULL;
