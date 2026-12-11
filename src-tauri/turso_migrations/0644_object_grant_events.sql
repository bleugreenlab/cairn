-- lineage: private
-- cairn/8794: the object-plane grant journal. One row per thing that happened
-- to an object-fetch grant: the orchestrator issued it, a mirror served or
-- refused it, an executor fell back to the orchestrator naming it, or an
-- executor's proof key was registered. `report_dropped` is the gap row the
-- writer leaves when mirror reports were dropped on a full queue, so a missing
-- outcome reads as a dropped report rather than as never served.
--
-- `observed` says whose word a row is: `first_hand` rows record the
-- orchestrator's own acts and are asserted by the orchestrator's principal;
-- `reported` rows are a mirror's serve reports, asserted by that mirror's
-- Machine principal and accepted only over its own link.
--
-- Install-local authorization evidence: never exported, never swept with a
-- project, and evicted after 14 days through `idx_object_grant_events_occurred`
-- (`Eviction::ObjectGrantEvents`). Nothing references this table.
CREATE TABLE object_grant_events (
 id INTEGER PRIMARY KEY,
 -- NULL only for `proof_key_registered` and `report_dropped`.
 grant_id TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('issued','served','refused','fallback','proof_key_registered','report_dropped')),
 asserted_by_json TEXT NOT NULL,
 observed TEXT NOT NULL CHECK(observed IN ('first_hand','reported')),
 -- The grantee (or the executor whose key or fallback this is).
 principal_json TEXT,
 -- The mirror the grant is for.
 audience_json TEXT,
 scope_json TEXT,
 request_id TEXT,
 attempt_id TEXT,
 -- The grant's expiry, unix seconds (as its claims carry it).
 expires_at INTEGER,
 -- A refusal or fallback code; a registered key's RFC 7638 thumbprint; the
 -- per-kind counts a `report_dropped` row stands for, as JSON.
 reason TEXT,
 bytes INTEGER,
 build TEXT CHECK(build IS NULL OR build IN ('built','coalesced','cached')),
 build_ms INTEGER,
 -- Unix milliseconds.
 occurred_at INTEGER NOT NULL
);
CREATE INDEX idx_object_grant_events_grant ON object_grant_events(grant_id);
CREATE INDEX idx_object_grant_events_occurred ON object_grant_events(occurred_at);
