-- lineage: private
-- rebuild-fk-off: Conserved(tenets), Conserved(tenet_revisions), Conserved(tenet_evidence), Conserved(tenet_supersessions), Conserved(tenet_governs), Conserved(tenet_boundaries)
-- An approved tenet can be retired without a successor.
--
-- `status` gains `retired`: the operator approved ending the tenet, and nothing
-- replaces it. A retired tenet keeps the verdict that once approved it, so the
-- verdict CHECK holds unchanged. The CHECK on `status` cannot be widened in
-- place, so the table is rebuilt with every current column.
--
-- Rowids are carried because `search_backfills` cursors count tenets by rowid.
-- The search triggers go with the old table and are recreated after the copy,
-- so the copy queues no search work.
CREATE TABLE tenets_new (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  number INTEGER NOT NULL,
  proposing_thread_id TEXT NOT NULL REFERENCES threads(id),
  slug TEXT,
  statement TEXT NOT NULL CHECK (length(trim(statement)) > 0),
  status TEXT NOT NULL
    CHECK (status IN ('proposed','approved','declined','withdrawn','superseded','retired')),
  verdict TEXT CHECK (verdict IN ('yes','no','your_call')),
  comment TEXT,
  answered_by_json TEXT,
  answer_source TEXT CHECK (answer_source IN ('principal','device','migrated')),
  answered_at INTEGER,
  origin TEXT NOT NULL CHECK (origin IN ('filing-gate','standing','migrated-ruling')),
  legacy_json TEXT,
  contradiction_alerted_at INTEGER,
  proposer_principal_json TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  rationale TEXT,
  revision INTEGER NOT NULL DEFAULT 1,
  answered_revision INTEGER,
  answer_appearance_json TEXT,
  parent_tenet_id TEXT REFERENCES tenets(id),
  is_root INTEGER NOT NULL DEFAULT 0 CHECK (is_root IN (0, 1)),
  placed_at INTEGER,
  placed_by_thread_id TEXT REFERENCES threads(id),
  needs_subtree_review_at INTEGER,
  subtree_review_cause_tenet_id TEXT REFERENCES tenets(id),
  UNIQUE (project_id, number),
  UNIQUE (project_id, slug),
  CHECK ((verdict IS NULL) = (status IN ('proposed','withdrawn')))
);
INSERT INTO tenets_new (
  rowid, id, project_id, number, proposing_thread_id, slug, statement, status, verdict,
  comment, answered_by_json, answer_source, answered_at, origin, legacy_json,
  contradiction_alerted_at, proposer_principal_json, created_at, updated_at, rationale,
  revision, answered_revision, answer_appearance_json, parent_tenet_id, is_root, placed_at,
  placed_by_thread_id, needs_subtree_review_at, subtree_review_cause_tenet_id)
SELECT
  rowid, id, project_id, number, proposing_thread_id, slug, statement, status, verdict,
  comment, answered_by_json, answer_source, answered_at, origin, legacy_json,
  contradiction_alerted_at, proposer_principal_json, created_at, updated_at, rationale,
  revision, answered_revision, answer_appearance_json, parent_tenet_id, is_root, placed_at,
  placed_by_thread_id, needs_subtree_review_at, subtree_review_cause_tenet_id
  FROM tenets;
DROP TABLE tenets;
ALTER TABLE tenets_new RENAME TO tenets;

CREATE INDEX tenets_thread ON tenets(proposing_thread_id, status);
CREATE INDEX tenets_status ON tenets(project_id, status, answered_at);
CREATE INDEX idx_tenets_queue_thread ON tenets(project_id, status, proposing_thread_id, answered_at DESC, id);
CREATE INDEX idx_tenets_queue_project ON tenets(project_id, status, answered_at DESC, id);
CREATE INDEX tenets_parent ON tenets(parent_tenet_id);
CREATE INDEX tenets_review_cause ON tenets(subtree_review_cause_tenet_id);
CREATE INDEX tenets_placed_by ON tenets(placed_by_thread_id);
CREATE INDEX tenets_roots ON tenets(project_id) WHERE is_root = 1;

CREATE TRIGGER search_tenets_insert AFTER INSERT ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', NEW.id, 'tenet', 'upsert', 'pending', NEW.created_at);
END;
CREATE TRIGGER search_tenets_update
AFTER UPDATE OF statement, rationale, status, verdict, comment ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', NEW.id, 'tenet', 'upsert', 'pending', NEW.updated_at);
END;
CREATE TRIGGER search_tenets_delete AFTER DELETE ON tenets BEGIN
    INSERT INTO search_outbox(id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'tenets', OLD.id, 'tenet', 'delete', 'pending', unixepoch());
END;

-- 1 on a revision that asks the operator to retire the tenet. Its statement is
-- the one in force, and once approved it holds the retirement's reason, answer
-- and time.
ALTER TABLE tenet_revisions ADD COLUMN proposed_retire INTEGER NOT NULL DEFAULT 0
  CHECK (proposed_retire IN (0, 1));
