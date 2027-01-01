-- lineage: private
ALTER TABLE projects ADD COLUMN preferred_operator_transport TEXT
  CHECK (preferred_operator_transport IN ('imessage', 'telegram'));
