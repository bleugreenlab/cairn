-- Keep ordinary rows readable without rewriting them on upgrade.
ALTER TABLE search_documents ADD COLUMN authored_uri_tail TEXT;
