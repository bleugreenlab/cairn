-- lineage: shared
-- cairn/7687: what an issue's sidebar row shows about its current execution,
-- stored on the execution where it changes instead of derived on every read.
-- An issue's current execution is its canonical lineage (`lifecycle =
-- 'canonical'`, one per issue by idx_executions_one_canonical_per_issue), not
-- its highest seq; a new canonical execution starts with neither fact, so a
-- lineage change needs no write here.
--
-- current_pr_id: the pull request the row shows, the merge request most
--   recently opened (or reopened) by one of the execution's jobs or by a PR
--   action run under one.
-- awaiting_artifacts: how many of the execution's jobs' artifact chains
--   (job, output name) end in an unconfirmed version other than a create-pr.
--
-- `cairn_db::stored_status::executions` is the only writer of both: an
-- artifact version's insert, its confirmation and its job's artifacts'
-- removal move the count by exactly what they changed; a merge request
-- opening moves the pointer.
ALTER TABLE executions ADD COLUMN current_pr_id TEXT;
ALTER TABLE executions ADD COLUMN awaiting_artifacts INTEGER NOT NULL DEFAULT 0
    CHECK (awaiting_artifacts >= 0);

-- The sidebar reads a project's live issues by status.
CREATE INDEX idx_issues_project_status ON issues(project_id, status);

-- Backfill once with the rule the sidebar derived at read time: an open
-- merge request first, then the most recently updated, over both ownership
-- shapes. Driven from the merge requests.
UPDATE executions SET current_pr_id = (
    SELECT owned.id FROM (
        SELECT m.id, m.status, m.updated_at FROM merge_requests m
          JOIN jobs j ON j.id = m.job_id
         WHERE j.execution_id = executions.id
        UNION ALL
        SELECT m.id, m.status, m.updated_at FROM merge_requests m
          JOIN action_runs ar ON ar.id = m.job_id
          JOIN jobs j ON j.id = ar.parent_job_id
         WHERE j.execution_id = executions.id
    ) owned
     ORDER BY CASE owned.status WHEN 'open' THEN 0 ELSE 1 END, owned.updated_at DESC
     LIMIT 1)
 WHERE id IN (
    SELECT j.execution_id FROM merge_requests m JOIN jobs j ON j.id = m.job_id
    UNION
    SELECT j.execution_id FROM merge_requests m
      JOIN action_runs ar ON ar.id = m.job_id
      JOIN jobs j ON j.id = ar.parent_job_id);

-- Driven from the unconfirmed artifacts.
UPDATE executions SET awaiting_artifacts = (
    SELECT COUNT(*) FROM jobs j JOIN artifacts a ON a.job_id = j.id
     WHERE j.execution_id = executions.id
       AND a.artifact_type <> 'create-pr' AND a.confirmed = 0
       AND NOT EXISTS (
           SELECT 1 FROM artifacts newer
            WHERE newer.job_id = a.job_id
              AND newer.output_name IS a.output_name
              AND newer.version > a.version))
 WHERE id IN (
    SELECT j.execution_id FROM artifacts a JOIN jobs j ON j.id = a.job_id
     WHERE a.confirmed = 0 AND a.artifact_type <> 'create-pr'
       AND j.execution_id IS NOT NULL);
