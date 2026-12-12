-- lineage: private
-- What an open request was told about a verdict recorded elsewhere for its
-- suite (requests/answered.rs), and when: a checks wait armed before the note
-- resumes on it, one armed after does not.
ALTER TABLE check_requests ADD COLUMN reuse_note TEXT;
ALTER TABLE check_requests ADD COLUMN reuse_note_ms INTEGER;
-- The verdict environment hash the request's own plan reuses under, written at
-- resolution, so a verdict landing while it queues is admitted by the same
-- reuse lookup its execution would make. NULL admits nothing.
ALTER TABLE check_requests ADD COLUMN reuse_environment_hash TEXT;
-- Whether a request naming an explicit revision named its filer's own head at
-- filing: a verdict the filer's later head records is news to it then, and
-- not to a request about an older commit.
ALTER TABLE check_requests ADD COLUMN filed_at_own_head INTEGER NOT NULL DEFAULT 0;
