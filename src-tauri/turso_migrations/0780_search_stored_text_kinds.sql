-- lineage: private

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'tenet-rationales-v1', 'tenets', COALESCE(MAX(rowid), 0) FROM tenets;

CREATE TRIGGER search_threads_insert AFTER INSERT ON threads BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'threads', NEW.id, 'thread', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_threads_update AFTER UPDATE OF name, jurisdiction, definition ON threads BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'threads', NEW.id, 'thread', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_threads_delete AFTER DELETE ON threads BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'threads', OLD.id, 'thread', 'delete', 'pending', unixepoch());
END;

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'threads-v1', 'threads', COALESCE(MAX(rowid), 0) FROM threads;

CREATE TRIGGER search_prompts_insert AFTER INSERT ON prompts
WHEN NEW.uri_segment IS NOT NULL AND (NEW.response IS NOT NULL OR NEW.withdrawn_at IS NOT NULL) BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'prompts', NEW.id, 'question', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_prompts_update AFTER UPDATE OF questions, response, withdrawn_at, uri_segment ON prompts
WHEN (NEW.uri_segment IS NOT NULL AND (NEW.response IS NOT NULL OR NEW.withdrawn_at IS NOT NULL)) OR (OLD.uri_segment IS NOT NULL AND (OLD.response IS NOT NULL OR OLD.withdrawn_at IS NOT NULL)) BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'prompts', NEW.id, 'question', CASE WHEN NEW.uri_segment IS NOT NULL AND (NEW.response IS NOT NULL OR NEW.withdrawn_at IS NOT NULL) THEN 'upsert' ELSE 'delete' END, 'pending', unixepoch());
END;

CREATE TRIGGER search_prompts_delete AFTER DELETE ON prompts
WHEN OLD.uri_segment IS NOT NULL AND (OLD.response IS NOT NULL OR OLD.withdrawn_at IS NOT NULL) BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'prompts', OLD.id, 'question', 'delete', 'pending', unixepoch());
END;

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'questions-v1', 'prompts', COALESCE(MAX(rowid), 0) FROM prompts;

CREATE TRIGGER search_requests_insert AFTER INSERT ON requests BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.id, 'request', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_requests_update AFTER UPDATE OF target, kind, number ON requests BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.id, 'request', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_request_requesters_insert AFTER INSERT ON request_requesters BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.request_id, 'request', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_request_requesters_update AFTER UPDATE OF rationale ON request_requesters BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.request_id, 'request', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_request_requesters_delete AFTER DELETE ON request_requesters BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', OLD.request_id, 'request', 'upsert', 'pending', unixepoch());
END;

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'requests-v1', 'requests', COALESCE(MAX(rowid), 0) FROM requests;

CREATE TRIGGER search_resource_notices_insert AFTER INSERT ON resource_notices BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'resource_notices', NEW.id, 'notice', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_resource_notices_update AFTER UPDATE OF text, resource_uri, project_id, expires ON resource_notices BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'resource_notices', NEW.id, 'notice', 'upsert', 'pending', unixepoch());
END;

CREATE TRIGGER search_resource_notices_delete AFTER DELETE ON resource_notices BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'resource_notices', OLD.id, 'notice', 'delete', 'pending', unixepoch());
END;

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'notices-v1', 'resource_notices', COALESCE(MAX(rowid), 0) FROM resource_notices;
