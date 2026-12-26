-- lineage: private
UPDATE jobs
   SET selection = NULL
 WHERE selection IS NOT NULL
   AND CASE WHEN json_valid(jobs.selection) THEN
    json_type(jobs.selection, '$.chosen.model') = 'text'
    AND (
        json_extract(jobs.selection, '$.chosen.model') <> jobs.model
        OR (
            json_extract(jobs.selection, '$.chosen.model') = jobs.model
            AND jobs.thread_id IS NOT NULL
            AND jobs.parent_job_id IS NULL
            AND json_type(jobs.selection, '$.chosen.backend') = 'text'
            AND EXISTS (
                SELECT 1
                  FROM executions e
                  CROSS JOIN json_each(
                      CASE WHEN json_valid(e.snapshot) THEN e.snapshot ELSE '{}' END,
                      '$.agents'
                  ) a ON a.key = jobs.agent_config_id
                 WHERE e.id = jobs.execution_id
                   AND CASE WHEN a.type = 'object' THEN
                       json_extract(a.value, '$.selection.model') = jobs.model
                       AND json_type(a.value, '$.selection.backend') = 'text'
                       AND json_extract(a.value, '$.selection.backend')
                           <> json_extract(jobs.selection, '$.chosen.backend')
                   END
            )
        )
    )
END;
