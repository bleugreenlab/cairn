-- lineage: private
-- cairn/9100: a chat event address (`.../chat/{run_seq}/{event_seq}`) names a
-- job's run by its ordinal. The ordinal was an OFFSET over the job's runs by
-- creation time, so an inserted run shifted every later address. It is now
-- stored in `runs.run_seq`, unique per job.
--
-- Allocation is the address numbers' (0527): an insert with no run_seq bumps
-- the job's `address_counters` row (kind `run`) in the insert's own
-- transaction. Two concurrent run creations for one job both write that row,
-- a write-write conflict, and the loser's transaction re-runs, so no two runs
-- of a job take one number and neither launch fails.
--
-- The backfill orders each job's runs once (`created_at`, then `rowid`, the
-- order the OFFSET read) into a scratch table, then sets each run by its
-- primary key: no per-row correlated count over a 16,762-run job.
--
-- `idx_runs_job_id (job_id)` becomes UNIQUE `(job_id, run_seq)` under its
-- name, so a job-only lookup still seeks its prefix and the table keeps its
-- index count. A run with no job holds NULL, which a unique index never
-- treats as equal.

ALTER TABLE runs ADD COLUMN run_seq INTEGER;

CREATE TABLE run_seq_backfill (id TEXT PRIMARY KEY, run_seq INTEGER NOT NULL);
INSERT INTO run_seq_backfill (id, run_seq)
    SELECT id, ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY created_at, rowid)
      FROM runs
     WHERE job_id IS NOT NULL;
UPDATE runs
   SET run_seq = (SELECT b.run_seq FROM run_seq_backfill b WHERE b.id = runs.id)
 WHERE job_id IS NOT NULL;
DROP TABLE run_seq_backfill;

INSERT INTO address_counters (kind, scope, last)
    SELECT 'run', job_id, MAX(run_seq)
      FROM runs
     WHERE job_id IS NOT NULL
     GROUP BY job_id;

DROP INDEX idx_runs_job_id;
CREATE UNIQUE INDEX idx_runs_job_id ON runs(job_id, run_seq);

CREATE TRIGGER runs_run_seq AFTER INSERT ON runs
WHEN NEW.run_seq IS NULL AND NEW.job_id IS NOT NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'run', NEW.job_id, 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'run' AND scope = NEW.job_id);
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'run' AND scope = NEW.job_id;
    UPDATE runs
       SET run_seq = (SELECT last FROM address_counters
                       WHERE kind = 'run' AND scope = NEW.job_id)
     WHERE id = NEW.id;
END;

-- A run created before its job and attached by an update takes its number
-- when the job is set, by the same counter.
CREATE TRIGGER runs_run_seq_on_attach AFTER UPDATE OF job_id ON runs
WHEN NEW.run_seq IS NULL AND NEW.job_id IS NOT NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'run', NEW.job_id, 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'run' AND scope = NEW.job_id);
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'run' AND scope = NEW.job_id;
    UPDATE runs
       SET run_seq = (SELECT last FROM address_counters
                       WHERE kind = 'run' AND scope = NEW.job_id)
     WHERE id = NEW.id;
END;
