-- lineage: private
ALTER TABLE tenets ADD COLUMN answer_appearance_json TEXT;
ALTER TABLE tenet_revisions ADD COLUMN answer_appearance_json TEXT;
ALTER TABLE headline_read_cursors ADD COLUMN seen_appearance_json TEXT;
