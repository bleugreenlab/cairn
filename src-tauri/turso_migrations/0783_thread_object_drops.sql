-- lineage: private
-- Thread objects whose project deletion committed and whose DROP is still owed.
-- n is the retired thread_objects number, which is never reused.
CREATE TABLE thread_object_drops (
    n INTEGER PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('table', 'index', 'trigger', 'view')),
    requested_at INTEGER NOT NULL
);
