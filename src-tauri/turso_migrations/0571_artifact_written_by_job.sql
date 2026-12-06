-- lineage: shared
-- The agent job whose authenticated run wrote each artifact version, or NULL
-- when no agent run did (the desktop operator, the CLI, or Cairn itself).
-- The review push reads it off the reviewable chain head so the job that made
-- an edit is not woken with "ready for review" about its own edit, while every
-- other watcher still is. No backfill: the writer of an existing version was
-- never recorded.
ALTER TABLE artifacts ADD COLUMN written_by_job_id TEXT;
