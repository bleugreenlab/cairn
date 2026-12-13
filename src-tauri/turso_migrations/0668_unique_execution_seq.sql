-- lineage: private
-- cairn/9100: `executions (issue_id, seq)` becomes the unique key an address's
-- execution step fetches through (`.../{number}/{exec_seq}/...`). The index
-- keeps its name, which `INDEXED BY` and plan pins name.
--
-- Repair before build, so a store with a duplicate nobody has seen still
-- boots: an execution with an issue but no seq takes the next seq of its
-- issue, and a later holder of a repeated (issue_id, seq) is renumbered past
-- its issue's highest. The earliest row keeps the number. Duplicates found by
--   SELECT issue_id, seq FROM executions WHERE issue_id IS NOT NULL
--    GROUP BY issue_id, seq HAVING count(*) > 1
-- were none on the 12-11 live store; 4 rows had an issue and a NULL seq.

UPDATE executions
   SET seq = (SELECT COALESCE(MAX(e.seq), 0) FROM executions e WHERE e.issue_id = executions.issue_id)
             + (SELECT COUNT(*) FROM executions n
                 WHERE n.issue_id = executions.issue_id AND n.seq IS NULL
                   AND n.rowid <= executions.rowid)
 WHERE issue_id IS NOT NULL AND seq IS NULL;

UPDATE executions
   SET seq = (SELECT MAX(e.seq) FROM executions e WHERE e.issue_id = executions.issue_id)
             + (SELECT COUNT(*) FROM executions d
                 WHERE d.issue_id = executions.issue_id AND d.seq = executions.seq
                   AND d.rowid < executions.rowid)
 WHERE issue_id IS NOT NULL
   AND EXISTS (SELECT 1 FROM executions o
                WHERE o.issue_id = executions.issue_id AND o.seq = executions.seq
                  AND o.rowid < executions.rowid);

DROP INDEX idx_executions_issue_seq;
CREATE UNIQUE INDEX idx_executions_issue_seq ON executions(issue_id, seq);
