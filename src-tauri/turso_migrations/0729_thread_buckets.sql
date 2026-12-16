-- lineage: private
-- Thread-owned durable buckets (tenet 1551). A bucket is a named, quota'd set
-- of paths owned by one thread; each path is a chain of attributed rows whose
-- head is the current binding (or a tombstone). Bytes live in the dedicated
-- `buckets/` namespace of the install's blob backend, never in this database,
-- in blob-cache, or in the archive drain.
CREATE TABLE buckets (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id),
  thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
  name TEXT NOT NULL,
  max_bytes INTEGER NOT NULL CHECK(max_bytes > 0),
  retention_policy_json TEXT NOT NULL,
  sensitivity TEXT NOT NULL,
  lineage TEXT,
  created_by_principal_json TEXT NOT NULL,
  created_by_appearance_json TEXT NOT NULL,
  approved_request_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  deleted_at INTEGER,
  deleted_by_principal_json TEXT,
  deleted_by_appearance_json TEXT,
  CHECK((deleted_at IS NULL) = (deleted_by_principal_json IS NULL))
);
CREATE UNIQUE INDEX idx_buckets_live_name ON buckets(thread_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_buckets_project ON buckets(project_id);
CREATE INDEX idx_buckets_thread ON buckets(thread_id);

-- One row per act on a path. `superseded_by` names the next row of the path's
-- chain; it is not a foreign key because the head's UPDATE must precede the
-- INSERT of its successor under the one-head index.
CREATE TABLE bucket_objects (
  id TEXT PRIMARY KEY,
  bucket_id TEXT NOT NULL REFERENCES buckets(id) ON DELETE RESTRICT,
  path TEXT NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('binding','tombstone')),
  sha256 TEXT,
  size_bytes INTEGER NOT NULL,
  content_type TEXT,
  creator_principal_json TEXT NOT NULL,
  creator_appearance_json TEXT NOT NULL,
  run_id TEXT,
  job_id TEXT,
  issue_uri TEXT,
  commit_sha TEXT,
  upload_id TEXT,
  created_at INTEGER NOT NULL,
  superseded_by TEXT,
  superseded_at INTEGER,
  CHECK((kind = 'tombstone') = (sha256 IS NULL))
);
CREATE UNIQUE INDEX idx_bucket_objects_head ON bucket_objects(bucket_id, path) WHERE superseded_by IS NULL;
CREATE INDEX idx_bucket_objects_sha ON bucket_objects(sha256);
CREATE INDEX idx_bucket_objects_bucket_path ON bucket_objects(bucket_id, path);

-- Physical inventory of the `buckets/blobs/` namespace, install-scoped and
-- shared by every bucket. `collecting` is GC's claim on a blob it is deleting.
CREATE TABLE bucket_blobs (
  sha256 TEXT PRIMARY KEY,
  size_bytes INTEGER NOT NULL,
  verified_at INTEGER NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('present','collecting')),
  collecting_since INTEGER
);

-- In-flight upload leases. A lease predates its PUT and shields its sha from
-- collection while open and for a grace after it ends.
CREATE TABLE bucket_uploads (
  id TEXT PRIMARY KEY,
  bucket_id TEXT NOT NULL REFERENCES buckets(id) ON DELETE RESTRICT,
  path TEXT NOT NULL,
  mutation TEXT NOT NULL CHECK(mutation IN ('create','update')),
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  content_type TEXT,
  principal_json TEXT NOT NULL,
  job_id TEXT,
  created_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  upload_mode TEXT NOT NULL CHECK(upload_mode IN ('staged','already_present')),
  state TEXT NOT NULL CHECK(state IN ('open','committed','refused','expired'))
);
CREATE INDEX idx_bucket_uploads_sha ON bucket_uploads(sha256, expires_at);
CREATE INDEX idx_bucket_uploads_bucket ON bucket_uploads(bucket_id);
