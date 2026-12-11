-- lineage: private
-- rebuild-fk-off: Conserved(request_chains)
-- cairn/8846: a declared act's `then` is a list, and an element may start a
-- project publication instead of filing a request.
--
-- One row per element of the parent's `then`, keyed (parent_attempt_id,
-- ordinal); every 0510 row is its parent's only element, ordinal 0. The kind
-- CHECK adds `publication`, whose chain files no request: it starts the
-- publication itself and records its address in `child_uri`, settling
-- `satisfied`. UNIQUE(kind, commit_id) still holds, so a second `Done` on a
-- commit that already chained writes no row of that kind.
CREATE TABLE request_chains_rebuilt (
 parent_attempt_id TEXT NOT NULL REFERENCES request_attempts(id),
 ordinal INTEGER NOT NULL DEFAULT 0,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','publication')),
 commit_id TEXT NOT NULL,
 deadline_unix_ms INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending','accepted','satisfied','refused')),
 child_request_id TEXT REFERENCES requests(id),
 child_attempt_id TEXT,
 child_uri TEXT,
 refusal TEXT,
 wake_destinations_json TEXT NOT NULL,
 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
 PRIMARY KEY(parent_attempt_id, ordinal),
 UNIQUE(kind, commit_id),
 CHECK(state != 'accepted' OR (child_request_id IS NOT NULL AND child_attempt_id IS NOT NULL)),
 CHECK(state != 'refused' OR refusal IS NOT NULL),
 CHECK(kind != 'publication' OR (child_request_id IS NULL AND state != 'accepted')),
 CHECK(kind != 'publication' OR state != 'satisfied' OR child_uri IS NOT NULL)
);
INSERT INTO request_chains_rebuilt (parent_attempt_id,ordinal,kind,commit_id,deadline_unix_ms,state,
 child_request_id,child_attempt_id,child_uri,refusal,wake_destinations_json,created_at,updated_at)
SELECT parent_attempt_id,0,kind,commit_id,deadline_unix_ms,state,
 child_request_id,child_attempt_id,NULL,refusal,wake_destinations_json,created_at,updated_at FROM request_chains;
DROP TABLE request_chains;
ALTER TABLE request_chains_rebuilt RENAME TO request_chains;
CREATE INDEX request_chains_pending ON request_chains(kind) WHERE state='pending';
CREATE INDEX request_chains_child ON request_chains(child_request_id);
-- The composite PRIMARY KEY does not let a request_attempts delete seek its
-- chains on the Turso pin; only an index of exactly the key column does.
CREATE INDEX request_chains_parent ON request_chains(parent_attempt_id);
