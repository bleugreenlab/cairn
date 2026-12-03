-- lineage: shared
-- rebuild-fk-off: Reshaped(search_outbox)
-- Search indexes tenets and thread-database rows (cairn/8026).
--
-- The outbox `op` gains `resync`: a raw-SQL write to a thread's database cannot
-- name the rows it touched, so it queues one resync of each table it names (or
-- of the whole thread, for DDL), which the drain diffs against what is indexed.
-- The table is rebuilt to widen the CHECK. Only pending rows are carried:
-- applied rows are finished history nothing reads, and on a long-lived
-- workspace they are millions. Each row keeps its rowid, which history eviction
-- and the drain order the queue by.
--
-- The table is recreated under its own name rather than renamed into place:
-- other tables' triggers insert into `search_outbox` by name, and a rename
-- re-parses them while that name is missing, which fails.
CREATE TABLE search_outbox_pending (
    queued INTEGER NOT NULL,
    id TEXT NOT NULL,
    source_table TEXT NOT NULL,
    source_id TEXT NOT NULL,
    content_type TEXT NOT NULL,
    op TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
INSERT INTO search_outbox_pending (queued, id, source_table, source_id, content_type, op, created_at)
SELECT rowid, id, source_table, source_id, content_type, op, created_at
  FROM search_outbox
 WHERE status = 'pending';
DROP TABLE search_outbox;
CREATE TABLE search_outbox (
    id TEXT PRIMARY KEY NOT NULL,
    source_table TEXT NOT NULL,
    source_id TEXT NOT NULL,
    content_type TEXT NOT NULL,
    op TEXT NOT NULL CHECK (op IN ('upsert', 'delete', 'resync')),
    status TEXT NOT NULL CHECK (status IN ('pending', 'applied')),
    created_at INTEGER NOT NULL
);
INSERT INTO search_outbox (rowid, id, source_table, source_id, content_type, op, status, created_at)
SELECT queued, id, source_table, source_id, content_type, op, 'pending', created_at
  FROM search_outbox_pending
 ORDER BY queued;
DROP TABLE search_outbox_pending;
CREATE INDEX idx_search_outbox_status_created
    ON search_outbox(status, created_at);

CREATE TRIGGER search_tenets_insert AFTER INSERT ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', NEW.id, 'tenet', 'upsert', 'pending', NEW.created_at);
END;
CREATE TRIGGER search_tenets_update AFTER UPDATE OF statement, rationale, status ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', NEW.id, 'tenet', 'upsert', 'pending', NEW.updated_at);
END;
CREATE TRIGGER search_tenets_delete AFTER DELETE ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', OLD.id, 'tenet', 'delete', 'pending', unixepoch());
END;
