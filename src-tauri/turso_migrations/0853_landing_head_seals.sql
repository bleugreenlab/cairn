-- lineage: private
-- A landing sends GitHub a head that carries its bound identifiers, while the
-- store's bookmark keeps the unbound head it was sealed from. Each row ties the
-- two together, written before the sealed head is pushed.
CREATE TABLE landing_head_seals (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    branch TEXT NOT NULL,
    sealed_head TEXT NOT NULL,
    source_head TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    tree TEXT NOT NULL,
    sealed_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, branch, sealed_head)
);
