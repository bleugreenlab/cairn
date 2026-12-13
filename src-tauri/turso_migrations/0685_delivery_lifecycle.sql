-- lineage: private
-- cairn/9193: a delivery producer is an agent wired to its PR node by the
-- `publish` port. Its PR opens mid-session and its job rests Idle between
-- turns, completing only when its issue resolves. These columns measure
-- whether that holds: a turn that starts on such a job after it once
-- completed is the regression the lifecycle exists to remove.
--
-- `jobs.delivery_lifecycle` is stamped when the job is materialized from its
-- execution snapshot (1 = delivery producer). `jobs.first_completed_at` is
-- the job's first transition to `complete`, written once by trigger and never
-- reset, unlike `completed_at`, which later transitions clear. Each turn's
-- `started_after_job_complete` is stamped as it starts, in the start's own
-- transaction, by trigger, so every start path is covered: 1 or 0 on a
-- delivery job, NULL on any other job and on history before this migration.

ALTER TABLE jobs ADD COLUMN delivery_lifecycle INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN first_completed_at INTEGER;
ALTER TABLE turns ADD COLUMN started_after_job_complete INTEGER;

CREATE TRIGGER jobs_delivery_first_completed AFTER UPDATE OF status ON jobs
WHEN NEW.delivery_lifecycle = 1
 AND NEW.status = 'complete'
 AND NEW.first_completed_at IS NULL
BEGIN
    UPDATE jobs
       SET first_completed_at = COALESCE(NEW.completed_at, NEW.updated_at)
     WHERE id = NEW.id;
END;

CREATE TRIGGER turns_started_after_job_complete AFTER UPDATE OF started_at ON turns
WHEN OLD.started_at IS NULL AND NEW.started_at IS NOT NULL AND NEW.job_id IS NOT NULL
BEGIN
    UPDATE turns
       SET started_after_job_complete = (
           SELECT j.first_completed_at IS NOT NULL FROM jobs j
            WHERE j.id = NEW.job_id AND j.delivery_lifecycle = 1)
     WHERE id = NEW.id;
END;

CREATE TRIGGER turns_started_after_job_complete_on_insert AFTER INSERT ON turns
WHEN NEW.started_at IS NOT NULL AND NEW.job_id IS NOT NULL
BEGIN
    UPDATE turns
       SET started_after_job_complete = (
           SELECT j.first_completed_at IS NOT NULL FROM jobs j
            WHERE j.id = NEW.job_id AND j.delivery_lifecycle = 1)
     WHERE id = NEW.id;
END;
