-- lineage: private
ALTER TABLE suppressed_wakes ADD COLUMN replay_pending INTEGER NOT NULL DEFAULT 0;
