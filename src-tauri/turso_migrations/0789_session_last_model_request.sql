-- lineage: private
-- When a session last asked its model for something: the newest top-level event
-- carrying token usage. The process lifetime sweep reads it for every warm
-- session, so it lives on the session row and costs the same at any history.
--
-- Maintained by trigger so every event insert path keeps it current. It only
-- advances: removing or archiving an event does not undo the request it records.
--
-- Only open sessions are backfilled, through the session's event index. A closed
-- session is retired without consulting this time, and reading the whole events
-- table here would exceed the boot budget.
ALTER TABLE sessions ADD COLUMN last_model_request_at INTEGER;

CREATE TRIGGER session_model_request_after_event_insert AFTER INSERT ON events
WHEN NEW.session_id IS NOT NULL AND NEW.parent_tool_use_id IS NULL
 AND (NEW.input_tokens IS NOT NULL OR NEW.output_tokens IS NOT NULL
   OR NEW.cache_read_tokens IS NOT NULL OR NEW.cache_create_tokens IS NOT NULL)
BEGIN
  UPDATE sessions SET last_model_request_at = NEW.created_at
   WHERE id = NEW.session_id
     AND (last_model_request_at IS NULL OR last_model_request_at < NEW.created_at);
END;

UPDATE sessions SET last_model_request_at = (
    SELECT MAX(e.created_at) FROM events e
     WHERE e.session_id = sessions.id
       AND e.parent_tool_use_id IS NULL
       AND (e.input_tokens IS NOT NULL OR e.output_tokens IS NOT NULL
         OR e.cache_read_tokens IS NOT NULL OR e.cache_create_tokens IS NOT NULL))
 WHERE status = 'open';
