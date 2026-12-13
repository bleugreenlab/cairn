-- lineage: private
-- cairn/9100: a node address resolves its job by `(execution_id, uri_segment)`
-- among the jobs an address names as a node: top-level jobs, and workflows
-- (child jobs for the delegation tree, addressable by their own segment). The
-- old key, `(issue_id, execution_id, uri_segment) WHERE parent_job_id IS NULL`,
-- left workflows out, so the lookup walked every job of the issue. It is
-- replaced, so the jobs table keeps its index count.
--
-- The partial predicate is the lookup's own text
-- (`address_lookup::NODE_JOB_BY_SEGMENT`), which is what lets the planner use
-- it. Repair before build: a later holder of a repeated segment takes
-- `<segment>-<rowid>`; the earliest keeps it. Duplicates found by
--   SELECT execution_id, uri_segment FROM jobs
--    WHERE (parent_job_id IS NULL OR agent_config_id = 'workflow')
--    GROUP BY execution_id, uri_segment HAVING count(*) > 1
-- were none on the 12-11 live store.

UPDATE jobs
   SET uri_segment = uri_segment || '-' || rowid
 WHERE execution_id IS NOT NULL AND uri_segment IS NOT NULL
   AND (parent_job_id IS NULL OR agent_config_id = 'workflow')
   AND EXISTS (SELECT 1 FROM jobs o
                WHERE o.execution_id = jobs.execution_id
                  AND o.uri_segment = jobs.uri_segment
                  AND (o.parent_job_id IS NULL OR o.agent_config_id = 'workflow')
                  AND o.rowid < jobs.rowid);

DROP INDEX idx_jobs_issue_execution_uri_segment;
CREATE UNIQUE INDEX idx_jobs_execution_uri_segment ON jobs(execution_id, uri_segment)
    WHERE (parent_job_id IS NULL OR agent_config_id = 'workflow');
