-- lineage: private
-- cairn/9100: a thread coordinate (`cairn://p/{project}/0/0/{thread}/...`)
-- names the thread's session job, which the read found by sorting the
-- thread's session-shaped jobs newest first. A thread may finish one session
-- job and start another, so `(thread_id)` alone is not a key; the thread
-- instead records which job is its session (`threads.session_job_id`), which
-- the insert of a session-shaped job stamps in the same transaction, whoever
-- inserts it. The address reads it by the thread's primary key, with no new
-- index.
--
-- Backfill: each thread's newest session-shaped job, what the sort picked.
-- On the 12-11 live store every one of 103 threads had exactly one.

ALTER TABLE threads ADD COLUMN session_job_id TEXT;
UPDATE threads
   SET session_job_id = (SELECT j.id FROM jobs j
                          WHERE j.thread_id = threads.id
                            AND j.parent_job_id IS NULL AND j.uri_segment = 'thread'
                          ORDER BY j.created_at DESC, j.rowid DESC LIMIT 1)
 WHERE EXISTS (SELECT 1 FROM jobs j
                WHERE j.thread_id = threads.id
                  AND j.parent_job_id IS NULL AND j.uri_segment = 'thread');

CREATE TRIGGER jobs_thread_session_pointer AFTER INSERT ON jobs
WHEN NEW.thread_id IS NOT NULL AND NEW.parent_job_id IS NULL AND NEW.uri_segment = 'thread'
BEGIN
    UPDATE threads SET session_job_id = NEW.id WHERE id = NEW.thread_id;
END;
