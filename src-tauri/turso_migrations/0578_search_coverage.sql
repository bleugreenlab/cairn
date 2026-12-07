-- lineage: shared
-- cairn/8484: search covers what it claimed to.
--
-- 1. Assistant turns. The event triggers listed `text`, `tool_result` and
--    `user` but not `assistant`, the type every current backend writes, so
--    assistant text reached the index only when it was rebuilt. The list now
--    matches `INDEXED_EVENT_TYPES` in `storage::search_index`.
-- 2. Issue labels. An issue's document body carries a `labels:` line, so a
--    label change re-queues the issue, and a label rename re-queues every issue
--    that carries it (seeking `idx_issue_labels_label_id`).
-- 3. Tenets. The verdict and the verdict comment are part of the document.
-- 4. Backfills. Documents whose shape changed (messages, artifacts, issues with
--    labels, answered tenets, thread rows) and assistant events the triggers
--    missed are re-queued in the background, a window of source rowids at a
--    time, whenever the outbox is otherwise empty
--    (`storage::search_index::backfill`). Each row's cursor is the last source
--    rowid queued, written in the same transaction as the queued rows, so a
--    crash resumes where it stopped. `upper_rowid` is the source's last rowid
--    when this migration ran: later rows are queued by their own triggers.

DROP TRIGGER IF EXISTS search_events_insert;
DROP TRIGGER IF EXISTS search_events_update;

CREATE TRIGGER search_events_insert AFTER INSERT ON events
WHEN NEW.event_type IN ('assistant', 'text', 'tool_result', 'user')
 AND json_extract(NEW.data, '$.content') IS NOT NULL BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'events', NEW.id, 'event', 'upsert', 'pending', NEW.created_at);
END;

CREATE TRIGGER search_events_update AFTER UPDATE ON events
WHEN NEW.event_type IN ('assistant', 'text', 'tool_result', 'user')
 AND OLD.data != NEW.data AND json_extract(NEW.data, '$.content') IS NOT NULL BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'events', NEW.id, 'event', 'upsert', 'pending', NEW.created_at);
END;

CREATE TRIGGER search_issue_labels_insert AFTER INSERT ON issue_labels BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'issues', NEW.issue_id, 'issue', 'upsert', 'pending', NEW.created_at);
END;

CREATE TRIGGER search_issue_labels_delete AFTER DELETE ON issue_labels BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'issues', OLD.issue_id, 'issue', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_labels_rename AFTER UPDATE OF name ON labels
WHEN OLD.name != NEW.name BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    SELECT lower(hex(randomblob(16))), 'issues', issue_id, 'issue', 'upsert', 'pending', unixepoch()
      FROM issue_labels WHERE label_id = NEW.id;
END;

DROP TRIGGER IF EXISTS search_tenets_update;
CREATE TRIGGER search_tenets_update
AFTER UPDATE OF statement, rationale, status, verdict, comment ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', NEW.id, 'tenet', 'upsert', 'pending', NEW.updated_at);
END;

CREATE TABLE search_backfills (
    name TEXT PRIMARY KEY NOT NULL,
    source_table TEXT NOT NULL,
    cursor_rowid INTEGER NOT NULL DEFAULT 0,
    upper_rowid INTEGER NOT NULL,
    enqueued INTEGER NOT NULL DEFAULT 0,
    started_at INTEGER,
    completed_at INTEGER
);

-- Small backfills first, so their documents land within seconds.
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'issues-labels-v1', 'issue_labels', COALESCE(MAX(rowid), 0) FROM issue_labels;
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'tenets-v2', 'tenets', COALESCE(MAX(rowid), 0) FROM tenets;
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'thread-rows-seconds-v1', 'threads', COALESCE(MAX(rowid), 0) FROM threads;
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'messages-v1', 'messages', COALESCE(MAX(rowid), 0) FROM messages;
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'artifacts-v2', 'artifacts', COALESCE(MAX(rowid), 0) FROM artifacts;
INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'assistant-events-v1', 'events', COALESCE(MAX(rowid), 0) FROM events;
