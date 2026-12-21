-- lineage: private

CREATE TABLE pr_resolution_attributions_new (
    id TEXT PRIMARY KEY NOT NULL,
    merge_request_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('merge', 'close')),
    actor_kind TEXT NOT NULL CHECK (actor_kind IN ('operator-ui', 'operator-cli', 'operator-remote', 'agent', 'internal', 'unjournaled')),
    actor_identity TEXT,
    surface TEXT NOT NULL,
    lane_snapshot TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (merge_request_id) REFERENCES merge_requests(id) ON DELETE CASCADE
);

INSERT INTO pr_resolution_attributions_new
SELECT id, merge_request_id, action, actor_kind, actor_identity, surface, lane_snapshot, created_at
FROM pr_resolution_attributions;
DROP TABLE pr_resolution_attributions;
ALTER TABLE pr_resolution_attributions_new RENAME TO pr_resolution_attributions;

CREATE INDEX idx_pr_resolution_attributions_mr_created
    ON pr_resolution_attributions(merge_request_id, created_at DESC);
