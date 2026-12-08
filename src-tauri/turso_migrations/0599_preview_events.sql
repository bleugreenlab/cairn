-- lineage: private
-- cairn/8544: the branch-preview instrument (docs/previews.md, "Instrument").
-- One row per thing that happened to a preview, written from the day previews
-- land so devops can read adoption, time to ready, Cairn's own failure rate
-- and waivers through cairn://db for the month after.
CREATE TABLE preview_events (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 issue_id TEXT,
 branch TEXT NOT NULL,
 commit_id TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('started','ready','opened','stopped','failed_branch','cairn_unavailable','waived')),
 actor TEXT,
 source TEXT NOT NULL CHECK(source IN ('pr_card','agent','resource')),
 -- Non-secret particulars: runner kind, timings with build width, a stop reason.
 detail TEXT,
 at INTEGER NOT NULL
);
CREATE INDEX idx_preview_events_branch ON preview_events(project_id, branch, at);
CREATE INDEX idx_preview_events_kind ON preview_events(kind, at);
