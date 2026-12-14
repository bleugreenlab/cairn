-- lineage: private
-- Reopening clears the current resolution, not a request's obligation to
-- reconcile a committed edge in the owning store.
ALTER TABLE issues ADD COLUMN run_request_resolution_edges TEXT NOT NULL DEFAULT '[]';

UPDATE issues
   SET run_request_resolution_edges = json_array(json_object(
       'generation', resolution_generation,
       'resolution', status,
       'at', COALESCE(completed_at, updated_at)
   ))
 WHERE status IN ('merged', 'done', 'closed');

ALTER TABLE requests ADD COLUMN filing_issue_generation INTEGER;
ALTER TABLE requests ADD COLUMN run_request_retained_edge INTEGER;
ALTER TABLE requests ADD COLUMN run_request_filing_resolved INTEGER NOT NULL DEFAULT 0;
ALTER TABLE request_attempts ADD COLUMN held_run_inputs TEXT;

-- A held scratch is addressable by ID after its node is retired, but is
-- never the writable scratch of a reopened node.
ALTER TABLE node_scratches ADD COLUMN retired_at INTEGER;
DROP INDEX idx_node_scratches_open_owner;
CREATE UNIQUE INDEX idx_node_scratches_open_owner
    ON node_scratches(owner_uri) WHERE closed_at IS NULL AND retired_at IS NULL;
ALTER TABLE node_scratches ADD COLUMN owner_generation INTEGER;
