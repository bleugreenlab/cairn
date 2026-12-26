-- lineage: private

CREATE TABLE merge_intents (
    merge_request_id TEXT PRIMARY KEY NOT NULL REFERENCES merge_requests(id) ON DELETE CASCADE,
    intent_id TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_identity TEXT,
    surface TEXT NOT NULL,
    notification_destination TEXT NOT NULL,
    method TEXT NOT NULL,
    precondition TEXT,
    state TEXT NOT NULL DEFAULT 'armed' CHECK (state IN ('armed', 'landing', 'settled')),
    outcome TEXT,
    settled_at INTEGER,
    notified INTEGER NOT NULL DEFAULT 0 CHECK (notified IN (0, 1)),
    CHECK ((state = 'settled') = (outcome IS NOT NULL)),
    CHECK ((state = 'settled') = (settled_at IS NOT NULL)),
    CHECK (notified = 0 OR state = 'settled')
);

CREATE INDEX idx_merge_intents_pending ON merge_intents(merge_request_id)
    WHERE notified = 0;
