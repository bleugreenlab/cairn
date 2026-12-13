-- lineage: private
-- cairn/9058: a filing is told about earlier issues by its filing receipt
-- (`docs/search.md`, "The filing receipt"), and the filing-time overlap check
-- is retired. Its jobs that had not finished are cancelled, terminal like any
-- finished job, so no build works or reports one and retention ages them out
-- with the rest. The notes it left on owners' queue summaries are dropped from
-- the stored note array and its cached rendering. Merge-premise jobs and their notes, and every
-- comparison row, stay as they are.
UPDATE queue_placement_jobs
   SET state = 'cancelled',
       completed_at = CAST(strftime('%s', 'now') AS INTEGER),
       updated_at = CAST(strftime('%s', 'now') AS INTEGER),
       lease_owner = NULL,
       lease_expires_at = NULL
 WHERE kind = 'overlap' AND state NOT IN ('completed', 'cancelled');


-- Carriers store both the note array and a rendered copy. Keep the ranking
-- line (if present) and rebuild the rest from surviving notes.
UPDATE queue_placement_jobs
   SET payload = json_set(
       payload,
       '$.queue_notes', json((
           SELECT json_group_array(value)
             FROM json_each(queue_placement_jobs.payload, '$.queue_notes')
            WHERE value NOT LIKE '%: possibly the same work as cairn://p/%'
              AND value NOT LIKE '%: possibly overlaps cairn://p/%')),
       '$.queue_summary.text', COALESCE((
           SELECT group_concat(line, char(10))
             FROM (
                 SELECT COALESCE(json_extract(queue_placement_jobs.payload, '$.queue_summary.ranking_text'),
                     CASE WHEN COALESCE(json_extract(queue_placement_jobs.payload, '$.queue_summary.items'), '{}') <> '{}'
                          THEN substr(json_extract(queue_placement_jobs.payload, '$.queue_summary.text'), 1,
                               instr(json_extract(queue_placement_jobs.payload, '$.queue_summary.text') || char(10), char(10)) - 1)
                     END, '') AS line
                 UNION ALL
                 SELECT value FROM json_each(queue_placement_jobs.payload, '$.queue_notes')
                  WHERE value NOT LIKE '%: possibly the same work as cairn://p/%'
                    AND value NOT LIKE '%: possibly overlaps cairn://p/%'
             )
            WHERE line <> ''
       ), ''))
 WHERE kind = 'rescore' AND EXISTS (
     SELECT 1 FROM json_each(queue_placement_jobs.payload, '$.queue_notes')
      WHERE value LIKE '%: possibly the same work as cairn://p/%'
         OR value LIKE '%: possibly overlaps cairn://p/%');
