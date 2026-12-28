-- lineage: private
-- Project roadmaps (tenet 1591): a goal, its slices and the order between them.
--
-- A slice's state is derived from its issues and its upstream slices on every
-- read and is never stored. The `*_at` and `ready_since` columns record only
-- when the current ready episode began and which wakes it has sent; they are
-- cleared together when the slice leaves ready or its roadmap stops being active.
--
-- Acyclicity and same-project threads and issues are checked by
-- `cairn-core/src/roadmaps/write.rs` inside the write. Every write also updates
-- the `roadmaps` row, so two concurrent edits of one roadmap conflict.
CREATE TABLE roadmaps (
  id TEXT PRIMARY KEY NOT NULL,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  slug TEXT NOT NULL,
  title TEXT NOT NULL,
  goal TEXT NOT NULL,
  lead_thread_id TEXT NOT NULL REFERENCES threads(id),
  status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused', 'done', 'closed')),
  idle_after_seconds INTEGER NOT NULL DEFAULT 86400 CHECK (idle_after_seconds > 0),
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  ended_at INTEGER,
  -- When the lead was told the roadmap is done; NULL on a done roadmap is a
  -- notice still owed, held while the lead is closed.
  completion_notified_at INTEGER,
  UNIQUE (project_id, slug)
);
CREATE INDEX roadmaps_completion_owed ON roadmaps(id)
  WHERE status = 'done' AND completion_notified_at IS NULL;
CREATE INDEX roadmaps_lead ON roadmaps(lead_thread_id);
CREATE INDEX roadmaps_status ON roadmaps(status);

CREATE TABLE roadmap_slices (
  id TEXT PRIMARY KEY NOT NULL,
  roadmap_id TEXT NOT NULL REFERENCES roadmaps(id) ON DELETE CASCADE,
  slug TEXT NOT NULL,
  title TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  owner_thread_id TEXT NOT NULL REFERENCES threads(id),
  seq INTEGER NOT NULL,
  dropped INTEGER NOT NULL DEFAULT 0 CHECK (dropped IN (0, 1)),
  dropped_reason TEXT,
  ready_since INTEGER,
  ready_notified_at INTEGER,
  owner_stalled_at INTEGER,
  lead_escalated_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (roadmap_id, slug)
);
CREATE INDEX roadmap_slices_owner ON roadmap_slices(owner_thread_id);

CREATE TABLE roadmap_slice_dependencies (
  slice_id TEXT NOT NULL REFERENCES roadmap_slices(id) ON DELETE CASCADE,
  depends_on_slice_id TEXT NOT NULL REFERENCES roadmap_slices(id) ON DELETE CASCADE,
  PRIMARY KEY (slice_id, depends_on_slice_id),
  CHECK (slice_id <> depends_on_slice_id)
);
CREATE INDEX roadmap_slice_dependencies_upstream
  ON roadmap_slice_dependencies(depends_on_slice_id);

CREATE TABLE roadmap_slice_issues (
  slice_id TEXT NOT NULL REFERENCES roadmap_slices(id) ON DELETE CASCADE,
  issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
  attached_at INTEGER NOT NULL,
  PRIMARY KEY (slice_id, issue_id)
);
CREATE INDEX roadmap_slice_issues_issue ON roadmap_slice_issues(issue_id);
