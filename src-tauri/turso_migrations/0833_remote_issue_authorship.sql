-- lineage: private

ALTER TABLE comments ADD COLUMN appearance_snapshot_json TEXT
    CHECK (appearance_snapshot_json IS NULL OR json_valid(appearance_snapshot_json));
ALTER TABLE issue_edit_provenance ADD COLUMN status TEXT
    CHECK (status IS NULL OR status IN ('merged', 'closed', 'done', 'backlog'));
ALTER TABLE executions ADD COLUMN report_resolution_appearance_json TEXT
    CHECK (report_resolution_appearance_json IS NULL OR json_valid(report_resolution_appearance_json));
