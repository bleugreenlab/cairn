-- lineage: private
-- The run queue's head-of-line fact tier (docs/execution-lifecycle-map.md):
-- owning-fix links stamped onto a main incident's issue, the index that finds
-- an incident by its issue, and the reason each run queue entry leads.
-- Each stamp is its own history row: a link cleared and stamped again keeps
-- both, and only the active pair is unique.
CREATE TABLE main_incident_fixes (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    incident_issue_id TEXT NOT NULL,
    fix_issue_id TEXT NOT NULL,
    stamped_by_json TEXT NOT NULL,
    stamped_at INTEGER NOT NULL,
    cleared_at INTEGER,
    cleared_by_json TEXT
);
CREATE UNIQUE INDEX idx_main_incident_fixes_active
    ON main_incident_fixes(incident_issue_id, fix_issue_id)
    WHERE cleared_at IS NULL;
CREATE INDEX idx_main_incident_fixes_fix
    ON main_incident_fixes(fix_issue_id)
    WHERE cleared_at IS NULL;
-- Unfiltered, so a project delete seeks its fix links.
CREATE INDEX idx_main_incident_fixes_project ON main_incident_fixes(project_id);
CREATE TRIGGER main_incident_fixes_immutable
BEFORE UPDATE OF id, project_id, incident_issue_id, fix_issue_id, stamped_by_json, stamped_at
ON main_incident_fixes
BEGIN
    SELECT RAISE(ABORT, 'a fix link''s stamp is immutable; clear it and stamp anew');
END;
CREATE INDEX idx_main_incidents_issue ON main_incidents(issue_id);
-- A queue-fix repair is read by its issue's latest merge-queue entry.
CREATE INDEX idx_merge_queue_entries_issue
    ON merge_queue_entries(issue_id, checked_in_at_ms);
ALTER TABLE run_queue ADD COLUMN head_of_line TEXT NOT NULL DEFAULT '';
