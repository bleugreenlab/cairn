-- lineage: private
CREATE INDEX idx_file_changes_path_recency ON file_changes(file_path, created_at DESC, id DESC);
DROP INDEX idx_file_changes_path;
