-- lineage: private
-- cairn/9089: progress of the one-time fill of `merge_requests.changed_files`
-- for pull requests merged before refresh recorded GitHub's count. The walk goes
-- by rowid a page at a time and records how far it got, so a restart resumes
-- rather than rescans; `completed_at` is set once it reaches the end, after
-- which boots skip it. Runner-transient, like
-- `delegated_packet_backfill_state`.
CREATE TABLE merge_request_changed_files_backfill_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cursor_rowid INTEGER NOT NULL DEFAULT 0,
    filled INTEGER NOT NULL DEFAULT 0,
    completed_at INTEGER
);

INSERT INTO merge_request_changed_files_backfill_state (id, cursor_rowid, filled, completed_at)
VALUES (1, 0, 0, NULL);
