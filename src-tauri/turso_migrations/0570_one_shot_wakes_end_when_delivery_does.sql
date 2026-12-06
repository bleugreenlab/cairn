-- lineage: shared
-- A one-shot wake subscription is consumed when it fires. A job that can never
-- be delivered to again can never fire one, so its one-shots are ended by the
-- same write that makes delivery impossible, whichever writer that is. The
-- wake router (`recipient_screen`) drops a delivery for good in exactly two
-- cases, and these triggers key on the same two facts:
--
-- * the job's issue resolved (merged, closed or done), for a job that is not
--   a thread's: tenet 1465, a resolved issue is never reopened;
-- * the job's execution was fenced (superseded or withdrawn).
--
-- Job status is deliberately not a cue: a builder that has handed off reads
-- `complete` between turns for as long as its PR is in review and is resumed
-- on a wake; `failed` resumes on a reply or retry; a lifted cancel passes back
-- through `pending`. A closed thread may reopen, so its session keeps its own.
--
-- The one-time sweep removes the rows these triggers would have removed
-- (cairn/8350 measured 168, 159 of them checks-settled, the oldest from 08-06).
DELETE FROM wake_subscriptions
 WHERE one_shot = 1
   AND job_id IN (
       SELECT j.id FROM jobs j
         JOIN issues i ON i.id = j.issue_id
        WHERE j.thread_id IS NULL AND i.status IN ('merged', 'closed', 'done')
       UNION
       SELECT j.id FROM jobs j
         JOIN executions e ON e.id = j.execution_id
        WHERE e.lifecycle IN ('superseded', 'withdrawn'));

CREATE TRIGGER wake_subscriptions_one_shots_end_with_resolution
AFTER UPDATE OF status ON issues
WHEN NEW.status IN ('merged', 'closed', 'done')
  AND OLD.status NOT IN ('merged', 'closed', 'done')
BEGIN
    DELETE FROM wake_subscriptions
     WHERE one_shot = 1
       AND job_id IN (SELECT id FROM jobs WHERE issue_id = NEW.id AND thread_id IS NULL);
END;

CREATE TRIGGER wake_subscriptions_one_shots_end_with_fence
AFTER UPDATE OF lifecycle ON executions
WHEN NEW.lifecycle IN ('superseded', 'withdrawn')
  AND OLD.lifecycle NOT IN ('superseded', 'withdrawn')
BEGIN
    DELETE FROM wake_subscriptions
     WHERE one_shot = 1
       AND job_id IN (SELECT id FROM jobs WHERE execution_id = NEW.id);
END;
