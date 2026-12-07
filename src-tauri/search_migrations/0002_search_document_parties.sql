-- The threads and issues a document is filed under besides its own: a
-- message's sender's and recipients' (cairn/8484). A scoped `sql=` read
-- matches a document whose own thread or issue is in scope, or one of these.
-- Like `search_documents`, it holds ids and issue numbers, never a name.
CREATE TABLE search_document_parties (
  key TEXT NOT NULL,
  thread_id TEXT,
  issue INTEGER,
  project_id TEXT NOT NULL
);
CREATE INDEX search_document_parties_key ON search_document_parties(key);
CREATE INDEX search_document_parties_thread ON search_document_parties(thread_id);
CREATE INDEX search_document_parties_issue ON search_document_parties(project_id, issue);

-- Every stored version of one artifact shares its URI; a ranked read finds
-- the newest version's time by its project and stored URI (a thread-relative
-- URI also by its thread, filtered on the seek).
CREATE INDEX search_documents_uri ON search_documents(project_id, uri_base, uri_tail, created_at);
