-- lineage: private
-- rebuild-fk-off: none
-- cairn/8804 (tenet 1510): who an ordinary question was asked of, and the
-- child's question a parent's question forwards.
--
-- prompts.asked_recipient_kind  'thread' when the asking job's reporting line
--                               was a parent thread at the moment it asked (a
--                               child thread's session or a task beneath it),
--                               'operator' otherwise. Stamped once at the ask
--                               and never moved, so a count of what the
--                               operator was asked survives any later change to
--                               the thread tree. Rows from before this column
--                               default to 'operator'; those a child asked are
--                               set below.
-- prompts.source_prompt_id      on a parent's question, the child's question it
--                               forwards upward (`source:` on the ask). An
--                               answer the operator gives the child's question
--                               directly closes the forward as moot in the same
--                               transaction; an answer to the forward reaches
--                               the parent and leaves the child's open.
--
-- At most one open forward per source is enforced by the asking transaction,
-- which writes the source row and so conflicts with any other forward or
-- answer of it.
ALTER TABLE prompts ADD COLUMN asked_recipient_kind TEXT NOT NULL DEFAULT 'operator'
    CHECK (asked_recipient_kind IN ('operator', 'thread'));
ALTER TABLE prompts ADD COLUMN source_prompt_id TEXT;

-- The answer transaction's lookup of a question's open forwards.
CREATE INDEX idx_prompts_source ON prompts(source_prompt_id)
    WHERE source_prompt_id IS NOT NULL;

-- Questions already routed to a parent (0618 records each one it owed).
UPDATE prompts SET asked_recipient_kind = 'thread'
 WHERE id IN (SELECT source_id FROM parent_wakes WHERE kind = 'question');

-- And those a child's session or its direct task asked before 0618, when the
-- route was read one task level deep.
UPDATE prompts SET asked_recipient_kind = 'thread'
 WHERE id IN (
    SELECT p.id
      FROM prompts p
      JOIN runs r ON r.id = p.run_id
      JOIN jobs j ON j.id = COALESCE(p.job_id, r.job_id)
      LEFT JOIN jobs pj ON pj.id = j.parent_job_id
      JOIN threads t ON t.id = COALESCE(j.thread_id, j.service_thread_id, pj.thread_id)
     WHERE t.parent_thread_id IS NOT NULL
       AND j.issue_id IS NULL
       AND pj.issue_id IS NULL
);
