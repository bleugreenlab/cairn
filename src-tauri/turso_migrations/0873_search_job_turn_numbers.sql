-- lineage: private
-- Search stores each chat turn's job-wide number, which counts the turns of every
-- earlier session of its job. A session that gains or loses a turn after a later one
-- began moves every later number, so these triggers queue that job for renumbering. The
-- backfill queues every job with more than one session once, for documents indexed when
-- only a job's first session was numbered (`storage::search_index::backfill`).

CREATE TRIGGER turns_renumber_search_on_insert AFTER INSERT ON turns
WHEN NEW.job_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM runs later
     WHERE later.job_id = NEW.job_id
       AND later.session_id IS NOT NULL
       AND later.session_id <> NEW.session_id
       AND later.run_seq > (SELECT MIN(own.run_seq) FROM runs own
                             WHERE own.session_id = NEW.session_id
                               AND own.job_id = NEW.job_id))
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'job_turns', NEW.job_id, 'event', 'resync', 'pending', unixepoch());
END;

CREATE TRIGGER turns_renumber_search_on_move AFTER UPDATE OF session_id ON turns
WHEN NEW.job_id IS NOT NULL AND OLD.session_id <> NEW.session_id AND EXISTS (
    SELECT 1 FROM runs later
     WHERE later.job_id = NEW.job_id
       AND later.session_id IS NOT NULL
       AND later.session_id <> OLD.session_id
       AND later.run_seq > (SELECT MIN(own.run_seq) FROM runs own
                             WHERE own.session_id = OLD.session_id
                               AND own.job_id = NEW.job_id))
BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'job_turns', NEW.job_id, 'event', 'resync', 'pending', unixepoch());
END;

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'job-turn-numbers-v1', 'jobs', COALESCE(MAX(rowid), 0) FROM jobs;
