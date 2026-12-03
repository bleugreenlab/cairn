-- lineage: shared
-- The search index tags every document with the thread it belongs to, derived
-- from the issue parent edge (`storage::search_index::ThreadOwners`).
--
-- Backfill: a top-level issue filed by an agent acting for a thread hangs from
-- that thread. Issues filed before the filing path adopted them were left with
-- no parent, so they get the edge now. The thread is resolved by id through the
-- filing run (runs -> jobs -> threads), never from the principal's node name,
-- which a rename breaks. An issue whose run no longer resolves keeps NULL. An
-- issue with a parent issue is left alone: the two columns are one edge, and a
-- sub-issue's attention routes to its parent issue (the index derives its
-- thread from the nearest ancestor instead). On the 12-02 workspace this wrote
-- 6 issues, all resolved, with 0 unresolved runs; 52 thread-filed sub-issues
-- were left to derivation. `issues_revoke_filing_parent` fires for each, which
-- only revokes a filing authority no resolved issue exercises.
UPDATE issues
   SET parent_thread_id = (
       SELECT j.thread_id FROM runs r
         JOIN jobs j ON j.id = r.job_id
         JOIN threads t ON t.id = j.thread_id AND t.project_id = issues.project_id
        WHERE r.id = json_extract(issues.author_principal_json, '$.run_id'))
 WHERE parent_thread_id IS NULL
   AND parent_issue_id IS NULL
   AND json_extract(author_principal_json, '$.kind') = 'agent'
   AND EXISTS (
       SELECT 1 FROM runs r
         JOIN jobs j ON j.id = r.job_id
         JOIN threads t ON t.id = j.thread_id AND t.project_id = issues.project_id
        WHERE r.id = json_extract(issues.author_principal_json, '$.run_id'));

-- A parent edge change moves the thread of the issue's documents and of every
-- descendant's; the drain re-tags them (`ISSUE_THREAD_OUTBOX_TABLE`).
CREATE TRIGGER search_issues_thread_edge
AFTER UPDATE OF parent_issue_id, parent_thread_id ON issues
WHEN OLD.parent_issue_id IS NOT NEW.parent_issue_id
  OR OLD.parent_thread_id IS NOT NEW.parent_thread_id
BEGIN
    INSERT INTO search_outbox (id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'issue_thread', NEW.id, 'issue', 'upsert', 'pending', NEW.updated_at);
END;
