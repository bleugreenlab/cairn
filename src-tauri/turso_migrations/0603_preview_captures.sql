-- lineage: private
-- cairn/8458: route screenshots of branch previews (docs/previews.md,
-- "Screenshots"). One row per named route of one capture pass, taken when a
-- preview reached ready at a head whose UI-tree hash had not been captured.
-- The images are issue images; these rows say which UI-tree hash and commit
-- each was taken at, which the merge hold compares with the head's. Recording
-- a pass replaces the branch's earlier passes, so a branch holds one pass.
CREATE TABLE preview_captures (
 id TEXT PRIMARY KEY,
 -- The pass: every route captured together at one hash.
 run_id TEXT NOT NULL,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 issue_id TEXT,
 commit_id TEXT,
 -- previews::select::ui_tree_hash at commit_id.
 ui_tree_hash TEXT NOT NULL,
 -- The route's position in the preview's routes.
 route_index INTEGER NOT NULL,
 route_path TEXT NOT NULL,
 route_label TEXT NOT NULL,
 -- cairn://p/P/<issue>/images/N, or the project's when the preview has no issue.
 image_uri TEXT NOT NULL,
 captured_at INTEGER NOT NULL
);
CREATE INDEX idx_preview_captures_branch ON preview_captures(project_id, branch, captured_at);
