-- lineage: private
-- Existing contributions seed a baseline on their first successful activity poll.
ALTER TABLE upstream_contributions ADD COLUMN activity_since_ms INTEGER;
-- A failed final activity read does not delay settlement or lose closing comments.
ALTER TABLE upstream_contributions ADD COLUMN final_activity_due_at_ms INTEGER;

CREATE TABLE upstream_contribution_activity (
    contribution_id TEXT NOT NULL REFERENCES upstream_contributions(id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK(kind IN ('review', 'review_comment', 'issue_comment')),
    github_id INTEGER NOT NULL,
    author TEXT NOT NULL,
    author_association TEXT,
    review_state TEXT,
    url TEXT NOT NULL,
    created_at TEXT NOT NULL,
    excerpt TEXT NOT NULL CHECK(length(excerpt) <= 2000),
    baseline INTEGER NOT NULL DEFAULT 0,
    batch_key TEXT,
    delivered_at_ms INTEGER,
    recipient TEXT,
    observed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (contribution_id, kind, github_id)
);
CREATE INDEX upstream_contribution_activity_owed ON upstream_contribution_activity(batch_key)
    WHERE delivered_at_ms IS NULL AND batch_key IS NOT NULL;

CREATE TABLE upstream_contribution_sources (
    contribution_id TEXT NOT NULL REFERENCES upstream_contributions(id) ON DELETE CASCADE,
    fork_commit TEXT NOT NULL,
    issue_id TEXT,
    referenced_state TEXT CHECK(referenced_state IN ('merged', 'closed')),
    PRIMARY KEY (contribution_id, fork_commit)
);

-- A cleared manual mark remains as history, without excluding the landing from cuts.
CREATE TABLE fork_landing_upstreams (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    fork_commit TEXT NOT NULL,
    issue_id TEXT,
    contribution_id TEXT,
    upstream_full_name TEXT NOT NULL,
    upstream_sha TEXT NOT NULL,
    method TEXT NOT NULL CHECK(method IN ('record', 'patch_id', 'combined_patch_id', 'manual')),
    evidence TEXT NOT NULL,
    marked_by TEXT NOT NULL,
    marked_at_ms INTEGER NOT NULL,
    cleared_at_ms INTEGER,
    cleared_by TEXT,
    cleared_reason TEXT,
    CHECK(cleared_at_ms IS NULL OR (method = 'manual' AND cleared_reason IS NOT NULL))
);
CREATE UNIQUE INDEX fork_landing_upstreams_live ON fork_landing_upstreams(project_id, fork_commit)
    WHERE cleared_at_ms IS NULL;
CREATE INDEX fork_landing_upstreams_project ON fork_landing_upstreams(project_id, marked_at_ms);

-- Sync never advances this comparison boundary.
CREATE TABLE upstream_ledger_cursors (
    project_id TEXT PRIMARY KEY REFERENCES projects(id) ON DELETE CASCADE,
    upstream_branch TEXT NOT NULL,
    scanned_through TEXT NOT NULL,
    scanned_at_ms INTEGER NOT NULL
);
-- What was compared through the cursor: a fork landing commit, or a combined
-- contribution range `base..head`. Anything absent gets the full first-scan range.
CREATE TABLE upstream_ledger_coverage (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    compared TEXT NOT NULL,
    PRIMARY KEY (project_id, compared)
);
