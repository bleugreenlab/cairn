-- lineage: private
-- Whether Cairn syncs a fork's default branch with its upstream on its own
-- (cairn/8587). Meaningful only while `upstream_tracking` is 1, and cleared
-- whenever tracking is turned off, so turning tracking back on never resumes
-- merging. While it is 1, each upstream advance that merges cleanly is merged
-- into the fork's default branch (a fast-forward when the fork is only behind)
-- and pushed to origin, and a conflicting one opens a single Sync with
-- upstream issue. Being 1 is the operator's consent to Cairn writing the fork's
-- published default branch. Only the operator sets it, never an agent.
ALTER TABLE projects ADD COLUMN upstream_auto_sync INTEGER NOT NULL DEFAULT 0 CHECK (upstream_auto_sync IN (0, 1));

-- A run of upstream syncs that could not land, opened by the first and
-- closed once the fork's default branch contains upstream's tip. At most one
-- per project is open. `state` is why the last attempt stopped; the pair
-- `last_attempt_fork`, `last_attempt_upstream` is the one it attempted, never
-- attempted again. `issue_id` is the Sync with upstream issue a conflict opened;
-- `issue_requested_at` is when Cairn asked for it, written before the issue is
-- filed so a pass that stopped before linking it finds the one it filed (by
-- this installation's immutable authorship and its title) instead of filing
-- another. `posted_at` is when the project's general thread was told, claimed
-- before the post is sent, so an episode is never told twice.
CREATE TABLE upstream_sync_episodes (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    opened_at INTEGER NOT NULL,
    closed_at INTEGER,
    state TEXT NOT NULL CHECK (state IN ('conflicted', 'unrelated', 'policy', 'failed')),
    reason TEXT NOT NULL,
    upstream_tip TEXT NOT NULL,
    fork_tip TEXT NOT NULL,
    paths_json TEXT NOT NULL DEFAULT '[]',
    issue_id TEXT,
    issue_requested_at INTEGER,
    posted_at INTEGER,
    last_attempt_fork TEXT NOT NULL,
    last_attempt_upstream TEXT NOT NULL
);
CREATE INDEX upstream_sync_episode_project ON upstream_sync_episodes(project_id);
CREATE UNIQUE INDEX upstream_sync_episode_open ON upstream_sync_episodes(project_id) WHERE closed_at IS NULL;
