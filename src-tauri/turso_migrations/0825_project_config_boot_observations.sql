-- lineage: private

CREATE TABLE project_config_boot_observations (
    project_id TEXT PRIMARY KEY NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    build_id TEXT NOT NULL,
    config_digest TEXT NOT NULL,
    diagnostics TEXT NOT NULL
);
