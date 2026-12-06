-- lineage: private
-- rebuild-fk-off: Conserved(request_cohorts), Conserved(requests)
-- cairn/8337: `secret_slot` joins the closed operator-request kinds, and the
-- slots it fills get their non-secret metadata table.
--
-- The kind CHECK on request_cohorts and requests cannot be widened in place,
-- so both are rebuilt as 0511 left them, every column and row carried across.
-- Children keep their REFERENCES by name, which resolve to the rebuilt tables.
-- The triggers on requests are dropped first, so the drop can never be read as
-- a deletion of retained request identities, and recreated exactly as 0511
-- wrote them, with the indexes. request_chains keeps its narrower CHECK: a
-- secret_slot request never chains.
--
-- secret_slots holds only what the sealed secret store does not: the slot's
-- reference (the store mints it at the first supply and keeps it across
-- rotation), the card's field spec, the grant that binds it (consumer,
-- audience and generation live only in that grant, in authority_grants), the
-- request and run it came from, and whether it was typed or read from a file.
-- Its label, generation and provenance live in the store, and it never holds
-- a value. One row per (workspace, scope, name).
CREATE TABLE request_cohorts_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, coalescing_key TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot')),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
INSERT INTO request_cohorts_rebuilt (id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at)
SELECT id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts;

CREATE TABLE requests_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot')),
 target TEXT, target_identity TEXT NOT NULL, coalescing_key TEXT,
 cohort_id TEXT NOT NULL REFERENCES request_cohorts(id),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
 current_attempt TEXT, fulfilled_by_attempt TEXT, report_json TEXT, number INTEGER
);
INSERT INTO requests_rebuilt (id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,
 state,revision,created_at,updated_at,current_attempt,fulfilled_by_attempt,report_json,number)
SELECT id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,
 state,revision,created_at,updated_at,current_attempt,fulfilled_by_attempt,report_json,number FROM requests;

DROP TRIGGER request_decline_immutable;
DROP TRIGGER request_identity_no_delete;
DROP TRIGGER requests_number;
DROP TABLE requests;
DROP TABLE request_cohorts;
ALTER TABLE request_cohorts_rebuilt RENAME TO request_cohorts;
ALTER TABLE requests_rebuilt RENAME TO requests;

CREATE UNIQUE INDEX request_one_open_cohort ON request_cohorts(workspace_id,coalescing_key)
 WHERE state='open' AND coalescing_key IS NOT NULL;
CREATE INDEX requests_workspace ON requests(workspace_id,updated_at DESC);
CREATE INDEX requests_cohort ON requests(cohort_id);
CREATE UNIQUE INDEX idx_requests_number ON requests(number);
CREATE TRIGGER request_decline_immutable BEFORE UPDATE ON requests
 WHEN OLD.state='declined' AND OLD.number IS NOT NULL
 BEGIN SELECT RAISE(ABORT,'decline decision is immutable'); END;
CREATE TRIGGER requests_number AFTER INSERT ON requests
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last) VALUES ('operator_request', '', 1)
        ON CONFLICT (kind, scope) DO UPDATE SET last = last + 1;
    UPDATE requests
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'operator_request' AND scope = '')
     WHERE id = NEW.id;
END;
CREATE TRIGGER request_identity_no_delete BEFORE DELETE ON requests
 BEGIN SELECT RAISE(ABORT,'request identities are retained'); END;

CREATE TABLE secret_slots (
 slot_ref TEXT PRIMARY KEY,
 workspace_id TEXT NOT NULL,
 scope TEXT NOT NULL,
 name TEXT NOT NULL,
 description TEXT,
 fields_json TEXT NOT NULL,
 grant_id TEXT NOT NULL,
 requester_run_id TEXT NOT NULL,
 source TEXT NOT NULL CHECK(source IN ('typed','file')),
 source_path TEXT,
 request_id TEXT NOT NULL REFERENCES requests(id),
 created_at INTEGER NOT NULL,
 CHECK(source = 'file' OR source_path IS NULL)
);
CREATE UNIQUE INDEX secret_slots_name ON secret_slots(workspace_id, scope, name);
CREATE INDEX secret_slots_request ON secret_slots(request_id);
