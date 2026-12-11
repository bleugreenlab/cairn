-- lineage: private
-- cairn/8866: `check_test_results` held about 25.9 million rows on 12-09, about
-- 20 million of them plain passes written before cairn/7717 moved new ones into
-- `check_observation_passes`. The retention rule that folds them restarted its
-- walk at rowid 0 every pass and reached one page a turn, so the backlog never
-- drained. The walk now keeps its place here (`cairn-db`
-- `storage::check_passes::fold_backlog_page`), and a startup task runs it to
-- the end in short paced writes.
--
--   check_pass_backlog_state  the one-time walk over `check_test_results`: its
--                             rowid cursor, the plain passes it folded, the
--                             pages it took, and when it reached the end,
--                             after which every page is one read. Beside them
--                             the page-size control both callers share: the
--                             next page's size, the longest write a page held,
--                             how many held over 250 ms and over 1 s, and the
--                             time a stalled walk resumes. Runner-transient,
--                             like `skill_prompt_sharing_state`.
CREATE TABLE check_pass_backlog_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cursor_rowid INTEGER NOT NULL DEFAULT 0,
    folded INTEGER NOT NULL DEFAULT 0,
    pages INTEGER NOT NULL DEFAULT 0,
    completed_at INTEGER,
    page_rows INTEGER NOT NULL DEFAULT 100,
    max_hold_ms INTEGER NOT NULL DEFAULT 0,
    pages_over_250ms INTEGER NOT NULL DEFAULT 0,
    pages_over_1s INTEGER NOT NULL DEFAULT 0,
    resume_at INTEGER
);

INSERT INTO check_pass_backlog_state (id) VALUES (1);
