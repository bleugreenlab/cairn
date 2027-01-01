-- lineage: private
ALTER TABLE projects ADD COLUMN base_merge_authority TEXT NOT NULL DEFAULT 'agents'
  CHECK (base_merge_authority IN ('agents', 'operator'));

CREATE TABLE base_merge_authority_events (
    event_id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL,
    prior_authority TEXT NOT NULL,
    authority TEXT NOT NULL,
    actor_principal_json TEXT NOT NULL,
    appearance_snapshot_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE
);

CREATE INDEX idx_base_merge_authority_events_project
ON base_merge_authority_events(project_id, created_at DESC);

CREATE TRIGGER base_merge_authority_events_immutable
BEFORE UPDATE ON base_merge_authority_events
BEGIN
    SELECT RAISE(ABORT, 'base merge authority events are immutable');
END;
