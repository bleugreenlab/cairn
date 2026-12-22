-- lineage: private
-- Tenet 1565: preview_captures holds a branch's published PR Preview
-- Screenshots (docs/previews.md, "Preview screenshots"), written through
-- cairn:~/preview rather than by a live preview's capture pass. Each row is one
-- labelled capture of a component scene; the image is an issue image, and the
-- row records the branch head it was published at, stamped by the server.
-- A route capture carries over as a screenshot labelled with its route.
CREATE TABLE preview_captures_new (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 issue_id TEXT,
 label TEXT NOT NULL,
 scene TEXT,
 state TEXT,
 theme TEXT CHECK (theme IN ('light', 'dark')),
 viewport_width INTEGER,
 viewport_height INTEGER,
 -- cairn://p/P/<issue>/images/N, or the project's when the branch has no issue.
 image_uri TEXT NOT NULL,
 commit_id TEXT,
 captured_at INTEGER NOT NULL,
 -- Publish position within the branch's gallery.
 sort_order INTEGER NOT NULL,
 CHECK ((viewport_width IS NULL) = (viewport_height IS NULL))
);
INSERT INTO preview_captures_new (id, project_id, branch, issue_id, label, scene,
  image_uri, commit_id, captured_at, sort_order)
SELECT id, project_id, branch, issue_id, route_label, route_path, image_uri,
  commit_id, captured_at, route_index
FROM preview_captures;
DROP TABLE preview_captures;
ALTER TABLE preview_captures_new RENAME TO preview_captures;
CREATE INDEX idx_preview_captures_branch ON preview_captures(project_id, branch, sort_order);
