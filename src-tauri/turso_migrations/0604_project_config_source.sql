-- lineage: private
-- cairn/8582: where a project's configuration lives. `in_tree` is the
-- checkout's `.cairn/` (every project before this migration, unchanged);
-- `workspace` is the orchestrator's append-only store at
-- `<cairn-home>/project-config/<project-id>/`. No content is migrated: an
-- existing row keeps reading its checkout. Readers resolve this column before
-- any revision and treat a value outside this set as an error, never as
-- `in_tree`.
ALTER TABLE projects ADD COLUMN config_source TEXT NOT NULL DEFAULT 'in_tree'
  CHECK (config_source IN ('in_tree', 'workspace'));
