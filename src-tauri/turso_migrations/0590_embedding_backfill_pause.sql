-- lineage: private
-- cairn/8535: the operator can pause the history backfill without switching
-- the model (which deletes every vector) or stopping the server (which breaks
-- search). While `backfill_paused` is 1 the turn sweep's backward walk and
-- deferred retry and the resource sweep take no step; the forward walk (turns
-- that just ended), producers' writes, filings and queries still embed. The
-- walks keep their cursors, so resuming continues where they stopped. It is a
-- column rather than memory so a pause holds across a restart, and a switch
-- of space leaves it as it is: it is the operator's, not the space's.

ALTER TABLE embedding_state ADD COLUMN backfill_paused INTEGER NOT NULL DEFAULT 0;
