-- lineage: private
-- When the text a dated status quotes last changed. NULL means no edit was
-- recorded, never that the text is new: rows imported from thread files can have
-- been edited before this column existed. The column stays out of the thread
-- namespace, so a thread's own SQL and rows do not show it.
ALTER TABLE thread_intent ADD COLUMN text_written_at TEXT;
ALTER TABLE thread_journal ADD COLUMN text_written_at TEXT;
ALTER TABLE thread_headlines ADD COLUMN text_written_at TEXT;

-- Named columns, so stamping text_written_at does not fire it and replace an
-- updated_at the writer set in the same statement.
DROP TRIGGER _cairn_intent_touch;
CREATE TRIGGER _cairn_intent_touch AFTER UPDATE OF current_intent, working ON thread_intent
  WHEN NEW.updated_at IS OLD.updated_at
  BEGIN UPDATE thread_intent SET updated_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;

CREATE TRIGGER _cairn_intent_text_written AFTER UPDATE OF current_intent ON thread_intent
  WHEN NEW.current_intent IS NOT OLD.current_intent
  BEGIN UPDATE thread_intent SET text_written_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;
CREATE TRIGGER _cairn_journal_text_written AFTER UPDATE OF note, kind ON thread_journal
  WHEN NEW.note IS NOT OLD.note OR NEW.kind IS NOT OLD.kind
  BEGIN UPDATE thread_journal SET text_written_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;
CREATE TRIGGER _cairn_headlines_text_written AFTER UPDATE OF line ON thread_headlines
  WHEN NEW.line IS NOT OLD.line
  BEGIN UPDATE thread_headlines SET text_written_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;
