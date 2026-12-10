-- lineage: private
-- rebuild-fk-off: none
-- cairn/8804 (tenet 1510): how far a child thread's parent has read the
-- child's headlines.
--
-- A top-level thread's headlines are read by the operator, whose cursor is
-- `headline_read_cursors` (0433). A child thread's are read by its parent, and
-- this is that reader's cursor, kept apart so neither reader ever moves the
-- other's: the operator opening a child moves only his own row there, and the
-- parent's `{seen:{through:N}}` on the child's headlines moves only this one.
--
-- Keyed by the pair, not by the child alone: the cursor is the reader's, so a
-- child that comes to report to another parent starts unread for it. Writes
-- only move `seen_through_id` forward (MAX of old and new), clamped by the
-- writer to the child store's newest id, as the operator's cursor is.
--
-- Either thread's delete takes the row with it, and each key has an index of
-- exactly its own column, because the engine seeks a deleted parent's
-- referencing rows only through such an index (the primary key leading with
-- the child does not count) and would otherwise scan this table on every
-- thread delete.
CREATE TABLE parent_headline_cursors (
    child_thread_id  TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    parent_thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    seen_through_id  INTEGER NOT NULL,
    seen_at          INTEGER NOT NULL,
    PRIMARY KEY (child_thread_id, parent_thread_id)
);

CREATE INDEX idx_parent_headline_cursors_child
    ON parent_headline_cursors(child_thread_id);

-- The parent's whole section reads every child's cursor at once.
CREATE INDEX idx_parent_headline_cursors_parent
    ON parent_headline_cursors(parent_thread_id);
