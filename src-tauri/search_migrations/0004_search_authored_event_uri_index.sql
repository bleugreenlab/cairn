-- Only replacement generations resolve authored links.
CREATE INDEX search_documents_authored_uri
  ON search_documents(project_id, uri_base, authored_uri_tail, created_at)
  WHERE authored_uri_tail IS NOT NULL;
