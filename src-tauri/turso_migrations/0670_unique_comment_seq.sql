-- lineage: private
-- cairn/9100: `.../{number}/comments/{seq}` resolves by `comments (issue_id, seq)`.
-- The issue-only index is replaced by the unique key under the same name. A
-- lookup by issue alone still seeks it as a prefix, so the table keeps its
-- index count. Comments with no issue (thread comments) hold NULL issue_id,
-- which a unique index never treats as equal.
--
-- Repair before build: a later holder of a repeated (issue_id, seq) is
-- renumbered past its issue's highest; the earliest keeps the number.
-- Duplicates found by
--   SELECT issue_id, seq FROM comments WHERE issue_id IS NOT NULL
--    GROUP BY issue_id, seq HAVING count(*) > 1
-- were none on the 12-11 live store (13 comments have no issue_id).

UPDATE comments
   SET seq = (SELECT MAX(c.seq) FROM comments c WHERE c.issue_id = comments.issue_id)
             + (SELECT COUNT(*) FROM comments d
                 WHERE d.issue_id = comments.issue_id AND d.seq = comments.seq
                   AND d.rowid < comments.rowid)
 WHERE issue_id IS NOT NULL
   AND EXISTS (SELECT 1 FROM comments o
                WHERE o.issue_id = comments.issue_id AND o.seq = comments.seq
                  AND o.rowid < comments.rowid);

DROP INDEX idx_comments_issue;
CREATE UNIQUE INDEX idx_comments_issue ON comments(issue_id, seq);
