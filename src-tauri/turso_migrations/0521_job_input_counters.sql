-- lineage: shared
-- cairn/7687: what a job is waiting on the operator for, counted where it
-- changes. `open_questions` counts the job's unanswered, unwithdrawn prompts on
-- its current turn (the sidebar's awaiting-input rule); `open_permissions` its
-- pending permission requests, joined through the request's job or its run's.
-- Both move only through `cairn_db::stored_status::notifications`, by exactly
-- the delta of the notification-row transition that changed them, so each
-- always equals the count of its rows.
ALTER TABLE jobs ADD COLUMN open_questions INTEGER NOT NULL DEFAULT 0
    CHECK (open_questions >= 0);
ALTER TABLE jobs ADD COLUMN open_permissions INTEGER NOT NULL DEFAULT 0
    CHECK (open_permissions >= 0);

-- Backfill once from the rule the sidebar derived at read time, driven from
-- the small side (open prompts, pending requests).
UPDATE jobs SET open_questions = (
    SELECT COUNT(*) FROM prompts p
     WHERE p.turn_id = jobs.current_turn_id
       AND p.response IS NULL AND p.withdrawn_at IS NULL)
 WHERE current_turn_id IN (
    SELECT turn_id FROM prompts
     WHERE response IS NULL AND withdrawn_at IS NULL AND turn_id IS NOT NULL);

UPDATE jobs SET open_permissions = (
    SELECT COUNT(*) FROM permission_requests pr
      JOIN runs r ON r.id = pr.run_id
     WHERE COALESCE(pr.job_id, r.job_id) = jobs.id AND pr.status = 'pending')
 WHERE id IN (
    SELECT COALESCE(pr.job_id, r.job_id) FROM permission_requests pr
      JOIN runs r ON r.id = pr.run_id
     WHERE pr.status = 'pending');

-- A thread's attention now reads these counters for its first two arms
-- (`stored_status::threads::write_thread_attention`). Rewrite it once, so a
-- thread held at `needs_input` by a prompt a cancelled or superseded turn left
-- behind clears now rather than at its next write. `needs_approval` (a blocked
-- job) is unchanged.
UPDATE threads SET attention = (
    SELECT CASE
        WHEN COALESCE(SUM(j.open_questions), 0) > 0 THEN 'needs_input'
        WHEN COALESCE(SUM(j.open_permissions), 0) > 0 THEN 'needs_authorization'
        WHEN COALESCE(SUM(CASE WHEN j.status = 'blocked' THEN 1 ELSE 0 END), 0) > 0
            THEN 'needs_approval'
        ELSE 'none' END
      FROM jobs j WHERE j.thread_id = threads.id)
 WHERE attention IN ('needs_input', 'needs_authorization');
