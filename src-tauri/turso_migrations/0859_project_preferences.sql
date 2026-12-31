-- lineage: private
ALTER TABLE projects ADD COLUMN preferences TEXT NOT NULL DEFAULT ''
  CHECK (length(CAST(preferences AS BLOB)) <= 4096);
ALTER TABLE projects ADD COLUMN preferences_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE projects ADD COLUMN preferences_updated_at INTEGER;
