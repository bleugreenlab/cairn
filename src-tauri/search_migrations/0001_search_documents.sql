-- The search metadata file (`<index>.db`, beside the Tantivy index), owned by
-- `cairn_db::storage::SearchIndex`. One row per indexed document, keyed by the
-- index's source key. It holds no body text and no renameable name: a URI is
-- stored as a base (`project`, `thread` or `absolute`) plus the tail after the
-- name-bearing prefix, and readers join the live project key or thread name.
CREATE TABLE search_documents (
  key TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  project_id TEXT NOT NULL,
  issue INTEGER,
  thread_id TEXT,
  job_id TEXT,
  node TEXT,
  turn INTEGER,
  role TEXT NOT NULL DEFAULT '',
  title TEXT NOT NULL DEFAULT '',
  uri_base TEXT NOT NULL CHECK (uri_base IN ('project', 'thread', 'absolute')),
  uri_tail TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX search_documents_project ON search_documents(project_id, created_at);
CREATE INDEX search_documents_issue ON search_documents(project_id, issue, created_at);
CREATE INDEX search_documents_thread ON search_documents(thread_id, created_at);
CREATE INDEX search_documents_job ON search_documents(job_id);

-- `schema_version`: the metadata shape the rows were written for, or
-- `rebuilding` while a rebuild rewrites them.
CREATE TABLE search_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
