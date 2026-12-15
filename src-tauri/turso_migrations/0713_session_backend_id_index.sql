-- lineage: private
-- Claude transcript retention looks up the sessions that name each record on
-- disk by conversation id.
CREATE INDEX IF NOT EXISTS idx_sessions_backend_id ON sessions(backend_id);
