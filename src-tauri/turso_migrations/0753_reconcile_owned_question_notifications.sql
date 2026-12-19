-- lineage: private
CREATE TABLE owned_question_projection_repair AS
WITH RECURSIVE lineage(prompt_id, job_id, issue_id, parent_job_id, depth) AS (
    SELECT n.source_id, j.id, j.issue_id, j.parent_job_id, 1
      FROM operator_notifications n
      JOIN jobs j ON j.id = n.job_id
     WHERE n.kind = 'question'
       AND NOT EXISTS (
           SELECT 1 FROM parent_wakes w
            WHERE w.kind = 'question' AND w.source_id = n.source_id AND w.state = 'fell_back')
    UNION ALL
    SELECT l.prompt_id, j.id, j.issue_id, j.parent_job_id, l.depth + 1
      FROM lineage l JOIN jobs j ON j.id = l.parent_job_id
     WHERE l.issue_id IS NULL AND l.depth < 64
)
SELECT l.prompt_id, i.id AS issue_id, i.parent_thread_id, i.parent_issue_id, i.parent_job_id
  FROM lineage l JOIN issues i ON i.id = l.issue_id
 WHERE i.parent_thread_id IS NOT NULL OR i.parent_issue_id IS NOT NULL OR i.parent_job_id IS NOT NULL;

INSERT INTO parent_wakes (
    kind, source_id, project_id, job_id, turn_id, parent_thread_id, parent_issue_id,
    parent_job_id, at, background, state, due_at, next_attempt_at)
SELECT n.kind, n.source_id, n.project_id, n.job_id, n.turn_id, r.parent_thread_id,
       r.parent_issue_id, r.parent_job_id, n.at, n.background, 'owed', unixepoch(), unixepoch()
  FROM owned_question_projection_repair r
  JOIN operator_notifications n ON n.kind = 'question' AND n.source_id = r.prompt_id
  JOIN prompts p ON p.id = r.prompt_id
  JOIN issues i ON i.id = r.issue_id
 WHERE i.status NOT IN ('merged', 'closed', 'done', 'failed')
   AND n.cause_open = 1 AND n.job_live = 1 AND n.issue_resolved_at IS NULL
   AND (n.background = 1 OR (n.on_current_turn = 1 AND n.turn_cancelled = 0))
   AND p.response IS NULL AND p.withdrawn_at IS NULL
ON CONFLICT(kind, source_id) DO NOTHING;

DELETE FROM operator_notifications
 WHERE kind = 'question' AND source_id IN (SELECT prompt_id FROM owned_question_projection_repair);

UPDATE jobs
   SET open_questions = (
       SELECT COUNT(*) FROM prompts p WHERE p.turn_id = jobs.current_turn_id
         AND p.response IS NULL AND p.withdrawn_at IS NULL)
 WHERE open_questions <> 0 OR current_turn_id IN (
       SELECT turn_id FROM prompts
        WHERE response IS NULL AND withdrawn_at IS NULL AND turn_id IS NOT NULL);

UPDATE threads SET attention = 'needs_input'
 WHERE attention <> 'needs_input' AND id IN (SELECT thread_id FROM jobs WHERE open_questions > 0);

DROP TABLE owned_question_projection_repair;
