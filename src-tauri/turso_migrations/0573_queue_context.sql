-- lineage: shared
-- Direction-version sweeps select tenet identities without reading prose.
CREATE INDEX idx_tenets_queue_thread ON tenets(project_id, status, proposing_thread_id, answered_at DESC, id);
CREATE INDEX idx_tenets_queue_project ON tenets(project_id, status, answered_at DESC, id);
