-- lineage: private
-- cairn/9882: `used` rows journal a decision's use of an adapter bundle
-- under a bucket prefix, one per call, warm or cold. Widening the `kind`
-- CHECK needs a rebuild; nothing references this table and it has no
-- triggers.
CREATE TABLE object_grant_events_new (
 id INTEGER PRIMARY KEY,
 grant_id TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('issued','served','refused','fallback','proof_key_registered','report_dropped','used')),
 asserted_by_json TEXT NOT NULL,
 observed TEXT NOT NULL CHECK(observed IN ('first_hand','reported')),
 principal_json TEXT,
 audience_json TEXT,
 scope_json TEXT,
 request_id TEXT,
 attempt_id TEXT,
 expires_at INTEGER,
 reason TEXT,
 bytes INTEGER,
 build TEXT CHECK(build IS NULL OR build IN ('built','coalesced','cached')),
 build_ms INTEGER,
 occurred_at INTEGER NOT NULL
);
INSERT INTO object_grant_events_new
 (id, grant_id, kind, asserted_by_json, observed, principal_json, audience_json, scope_json,
  request_id, attempt_id, expires_at, reason, bytes, build, build_ms, occurred_at)
SELECT id, grant_id, kind, asserted_by_json, observed, principal_json, audience_json, scope_json,
  request_id, attempt_id, expires_at, reason, bytes, build, build_ms, occurred_at
 FROM object_grant_events;
DROP TABLE object_grant_events;
ALTER TABLE object_grant_events_new RENAME TO object_grant_events;
CREATE INDEX idx_object_grant_events_grant ON object_grant_events(grant_id);
CREATE INDEX idx_object_grant_events_occurred ON object_grant_events(occurred_at);
