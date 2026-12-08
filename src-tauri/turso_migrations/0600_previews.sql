-- lineage: private
-- cairn/8544: branch previews (docs/previews.md). One row per project and
-- branch: the live state of that branch's preview, which main's preview
-- service owns and every hook (status, teardown, base advance, the startup
-- sweep) settles. A stopped preview keeps its row, so the next ensure reuses
-- its routes and the resource can say when and why it stopped.
CREATE TABLE previews (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 issue_id TEXT,
 -- The node whose resource ensured it last: cairn:~/preview resolves here.
 job_id TEXT,
 -- The branch head Vite serves.
 commit_id TEXT,
 runner_kind TEXT NOT NULL CHECK(runner_kind IN ('shared','branch')),
 -- The commit the runner binary was built from, and its backend tree key.
 runner_commit TEXT,
 backend_key TEXT,
 state TEXT NOT NULL CHECK(state IN ('building','starting','ready','failed','stopped')),
 failure_attribution TEXT CHECK(failure_attribution IN ('branch','cairn')),
 failure TEXT,
 -- JSON [{path,label}], at least one once ensured.
 routes TEXT NOT NULL DEFAULT '[]',
 vite_port INTEGER,
 runner_port INTEGER,
 url TEXT,
 seed_built_at INTEGER,
 started_at INTEGER NOT NULL,
 ready_at INTEGER,
 stopped_at INTEGER,
 stop_reason TEXT,
 -- Last read, write or open; the idle stop counts from here.
 touched_at INTEGER NOT NULL,
 UNIQUE(project_id, branch)
);
CREATE INDEX idx_previews_state ON previews(state);
