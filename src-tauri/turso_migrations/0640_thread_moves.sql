-- lineage: private
-- rebuild-fk-off: none
-- cairn/8965 (tenet 1510): the journal of thread moves.
--
-- A move puts a top-level thread under a parent, promotes a child to the top
-- level, or moves a child to another parent, in one transaction that also
-- hands its reader's headline cursor and its open questions to the new reader.
-- That transaction writes one row here.
--
-- thread_moves.from_parent_id / to_parent_id   the reader before and after:
--                          NULL is the operator. Plain ids, not references,
--                          so a former parent's later deletion leaves the
--                          history readable.
-- thread_moves.old_home / new_home             the address before and after,
--                          as `name` or `parent/name`.
-- thread_moves.actor       who moved it: 'operator', or 'thread:<id>' for a
--                          parent moving its own child.
-- thread_moves.handover_json   what the notices say: the questions handed
--                          over (and whether the old reader had been told of
--                          each), the forwards closed as moot, and the cursor.
--                          Written in the move's transaction, so the notices
--                          can be delivered after a restart.
-- thread_moves.notices_delivered_at   set once the notices are sent; a row
--                          with it NULL is delivered by the gate sweep pass.
--
-- Tenet 1484 attributes a headline to the reader it had at publication by
-- reading this table: the latest move at or before the headline's ts names it
-- (to_parent_id), else the first later move's from_parent_id, else the
-- thread's current parent.
CREATE TABLE thread_moves (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(id),
    project_id TEXT NOT NULL,
    from_parent_id TEXT,
    to_parent_id TEXT,
    old_home TEXT NOT NULL,
    new_home TEXT NOT NULL,
    actor TEXT NOT NULL,
    at INTEGER NOT NULL,
    handover_json TEXT NOT NULL DEFAULT '{}',
    notices_delivered_at INTEGER
);
-- Exactly the foreign key's column, so deleting a thread seeks its moves.
CREATE INDEX idx_thread_moves_thread ON thread_moves(thread_id);
CREATE INDEX idx_thread_moves_undelivered ON thread_moves(at)
    WHERE notices_delivered_at IS NULL;
