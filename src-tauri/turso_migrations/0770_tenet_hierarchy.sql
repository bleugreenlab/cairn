-- lineage: private
-- Tenets form a strict parent tree under explicit Roots (tenet 1564).
--
-- A tenet sits under one approved parent in its own project, or is a Root, or
-- is unfiled (no parent and not a Root). Every tenet that existed before this
-- migration is unfiled. Same-project placement and acyclicity are checked by
-- `cairn-core/src/tenets/structure.rs` inside the write that places a tenet.
--
-- `placed_at` and `placed_by_thread_id` record the last authored placement, so
-- a parent assigned by a cascade is told apart from one a thread chose.
-- `needs_subtree_review_at` and its cause mark an approved tenet whose parent
-- was superseded or reworded, until a thread reviews, amends, re-files or
-- supersedes it.
ALTER TABLE tenets ADD COLUMN parent_tenet_id TEXT REFERENCES tenets(id);
ALTER TABLE tenets ADD COLUMN is_root INTEGER NOT NULL DEFAULT 0 CHECK (is_root IN (0, 1));
ALTER TABLE tenets ADD COLUMN placed_at INTEGER;
ALTER TABLE tenets ADD COLUMN placed_by_thread_id TEXT REFERENCES threads(id);
ALTER TABLE tenets ADD COLUMN needs_subtree_review_at INTEGER;
ALTER TABLE tenets ADD COLUMN subtree_review_cause_tenet_id TEXT REFERENCES tenets(id);
CREATE INDEX tenets_parent ON tenets(parent_tenet_id);
CREATE INDEX tenets_review_cause ON tenets(subtree_review_cause_tenet_id);
CREATE INDEX tenets_placed_by ON tenets(placed_by_thread_id);
CREATE INDEX tenets_roots ON tenets(project_id) WHERE is_root = 1;

-- A Root promotion (1) or demotion (0) awaiting the operator rides the awaiting
-- revision, beside or instead of a reworded statement. NULL changes nothing.
ALTER TABLE tenet_revisions ADD COLUMN proposed_root INTEGER CHECK (proposed_root IN (0, 1));

-- What a tenet governs, for display and blast-radius queries only.
CREATE TABLE tenet_governs (
  tenet_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  kind TEXT NOT NULL CHECK (kind IN ('uri', 'path', 'crate', 'symbol')),
  target TEXT NOT NULL CHECK (length(trim(target)) > 0),
  position INTEGER NOT NULL,
  PRIMARY KEY (tenet_id, kind, target)
);
CREATE INDEX tenet_governs_target ON tenet_governs(project_id, target);

-- Two tenets that balance each other: one row per unordered pair, so either
-- side's list replaces the pair.
CREATE TABLE tenet_boundaries (
  tenet_a_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  tenet_b_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  note TEXT,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (tenet_a_id, tenet_b_id),
  CHECK (tenet_a_id < tenet_b_id)
);
CREATE INDEX tenet_boundaries_b ON tenet_boundaries(tenet_b_id);
CREATE INDEX tenet_boundaries_project ON tenet_boundaries(project_id);
