-- lineage: private
ALTER TABLE upstream_sync_episodes ADD COLUMN resolution_seals_json TEXT NOT NULL DEFAULT '[]';
