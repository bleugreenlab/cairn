-- lineage: private
-- Starter tables share the app database; this migration does not import rows.
CREATE TABLE thread_intent (
  thread_id      TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
  id             INTEGER NOT NULL CHECK (id = 1),
  current_intent TEXT NOT NULL DEFAULT '',
  working        TEXT NOT NULL DEFAULT '',
  updated_at     TEXT,
  PRIMARY KEY (thread_id, id)
);
CREATE TRIGGER _cairn_intent_touch AFTER UPDATE ON thread_intent
  WHEN NEW.updated_at IS OLD.updated_at
  BEGIN UPDATE thread_intent SET updated_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;
-- The parent is already gone when its foreign-key cascade deletes this row.
CREATE TRIGGER _cairn_intent_singleton BEFORE DELETE ON thread_intent
  WHEN EXISTS (SELECT 1 FROM threads WHERE id = OLD.thread_id)
  BEGIN SELECT RAISE(ABORT, 'intent is one row: patch cairn:~/db/intent/1 instead'); END;

CREATE TABLE thread_journal (
  thread_id   TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
  id          INTEGER NOT NULL CHECK (typeof(id) = 'integer'),
  ts          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
  kind        TEXT NOT NULL CHECK (kind IN
                ('event','decision','lesson','practice','reference','watch','question','queue')),
  note        TEXT NOT NULL CHECK (length(trim(note)) > 0),
  refs        TEXT NOT NULL DEFAULT '[]'
                CHECK (json_valid(refs) AND json_type(refs) = 'array'),
  -- Only the open kinds (watch, question, queue) resolve.
  resolution  TEXT CHECK (resolution IS NULL OR kind IN ('watch','question','queue')),
  resolved_at TEXT CHECK (resolved_at IS NULL OR kind IN ('watch','question','queue')),
  PRIMARY KEY (thread_id, id)
);
CREATE INDEX _cairn_journal_ts ON thread_journal(thread_id, ts);
CREATE INDEX _cairn_journal_open ON thread_journal(thread_id, kind) WHERE resolved_at IS NULL;
-- Retiring an open row is one patch, `{resolution:"…"}`; this stamps the time.
CREATE TRIGGER _cairn_journal_resolve AFTER UPDATE OF resolution ON thread_journal
  WHEN NEW.resolution IS NOT NULL AND NEW.resolved_at IS NULL
  BEGIN UPDATE thread_journal SET resolved_at = strftime('%Y-%m-%dT%H:%M:%SZ','now') WHERE thread_id = NEW.thread_id AND id = NEW.id; END;

CREATE TABLE thread_headlines (
  thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
  id    INTEGER NOT NULL CHECK (typeof(id) = 'integer'),
  ts    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')),
  line  TEXT NOT NULL CHECK (length(trim(line)) BETWEEN 1 AND 250),
  ref   TEXT NOT NULL CHECK (ref LIKE 'cairn://%' OR ref LIKE 'https://%'),
  until TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now','+3 days'))
         -- Not strict: retiring a line in the second it was written sets
         -- until to its ts, which is no longer live.
         CHECK (until >= ts),
  PRIMARY KEY (thread_id, id)
);
CREATE INDEX _cairn_headlines_live ON thread_headlines(thread_id, until);
-- A screen long: at most 10 live lines per thread.
CREATE TRIGGER _cairn_headlines_cap BEFORE INSERT ON thread_headlines
  WHEN (SELECT count(*) FROM thread_headlines WHERE thread_id = NEW.thread_id AND until > strftime('%Y-%m-%dT%H:%M:%SZ','now')) >= 10
  BEGIN SELECT RAISE(ABORT, '10 headlines are live: retire one with patch cairn:~/db/headlines/<id> {retire:true} before adding, or append to cairn:~/db/headlines, which retires the oldest line the operator has read'); END;
-- The CHECKs above hold the shape; these name the fix where a writer's likely
-- mistake would otherwise read as a bare constraint failure. A relative
-- address means nothing to a reader in another thread, and `until` is compared
-- as text against the second-precision UTC stamp, so any other shape would
-- make a line live or retired at the wrong time.
CREATE TRIGGER _cairn_headlines_ref_insert BEFORE INSERT ON thread_headlines
  WHEN NOT (NEW.ref LIKE 'cairn://%' OR NEW.ref LIKE 'https://%')
  BEGIN SELECT RAISE(ABORT, 'a headline ref is one canonical link, cairn://p/<project>/... or https://...: cairn:~/ and cairn:@/ are relative to the writer, so write the cairn://p/ address they resolve to'); END;
CREATE TRIGGER _cairn_headlines_ref_update BEFORE UPDATE OF ref ON thread_headlines
  WHEN NOT (NEW.ref LIKE 'cairn://%' OR NEW.ref LIKE 'https://%')
  BEGIN SELECT RAISE(ABORT, 'a headline ref is one canonical link, cairn://p/<project>/... or https://...: cairn:~/ and cairn:@/ are relative to the writer, so write the cairn://p/ address they resolve to'); END;
CREATE TRIGGER _cairn_headlines_until_insert BEFORE INSERT ON thread_headlines
  WHEN NEW.until NOT GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]Z'
  BEGIN SELECT RAISE(ABORT, 'a headline until is UTC to the second, YYYY-MM-DDTHH:MM:SSZ (e.g. 2026-11-14T17:00:00Z)'); END;
CREATE TRIGGER _cairn_headlines_until_update BEFORE UPDATE OF until ON thread_headlines
  WHEN NEW.until NOT GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]Z'
  BEGIN SELECT RAISE(ABORT, 'a headline until is UTC to the second, YYYY-MM-DDTHH:MM:SSZ (e.g. 2026-11-14T17:00:00Z)'); END;

CREATE TABLE thread_grant_writes (
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
    id INTEGER NOT NULL CHECK (typeof(id) = 'integer'),
    ts TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    grant_id TEXT NOT NULL,
    issue TEXT NOT NULL,
    node TEXT NOT NULL,
    run_id TEXT,
    table_name TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('insert','upsert','update','delete')),
    row_key TEXT,
    changed INTEGER NOT NULL,
    PRIMARY KEY (thread_id, id)
);
CREATE INDEX _cairn_grant_writes_grant ON thread_grant_writes(thread_id, grant_id, id);

-- Committed physical numbers are never reused: stored schema SQL can name them.
-- For an attached index or trigger, of_table is its owning object's physical
-- number. The registry and sqlite_schema change in the same DDL transaction.
CREATE TABLE thread_objects (
    n INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL REFERENCES threads(id) ON DELETE RESTRICT,
    kind TEXT NOT NULL CHECK (kind IN ('table', 'index', 'trigger', 'view')),
    name TEXT NOT NULL COLLATE NOCASE,
    of_table INTEGER,
    UNIQUE (thread_id, name)
);

-- Same project key and parent path as the thread URI formatter.
CREATE VIEW thread_db_roots(thread_id, project, db_root) AS
SELECT t.id, lower(p.key),
       'cairn://p/' || lower(p.key) || '/' ||
       COALESCE(parent.name || '/', '') || t.name || '/db'
  FROM threads t
  JOIN projects p ON p.id = t.project_id
  LEFT JOIN threads parent ON parent.id = t.parent_thread_id;
