-- lineage: private
-- rebuild-fk-off: Conserved(request_cohorts), Conserved(requests), Conserved(request_outbox)
-- cairn/9028 (tenet 1527): `create_thread` joins the closed operator-request
-- kinds. An agent asking for a thread files one; the thread exists only once
-- the operator accepts it.
--
-- The kind CHECK on request_cohorts and requests cannot be widened in place,
-- so both are rebuilt as 0575 left them, every column and row carried across.
-- Children keep their REFERENCES by name, which resolve to the rebuilt tables.
-- The triggers on requests are dropped first, so the drop can never be read as
-- a deletion of retained request identities, and recreated exactly as 0575
-- wrote them, with the indexes. request_chains keeps its narrower CHECK: a
-- create_thread request never chains.
--
-- request_one_active_thread_name holds one live request per proposed thread
-- address. A create_thread request's target_identity is the address's stable
-- key (project id, parent thread id or top level, name), so a second request
-- for that address while one is open, accepted or acting fails here inside
-- the filing transaction, whatever a read before it saw. A decline, a
-- withdrawal or a settled outcome releases it.
--
-- request_outbox gains the `thread_birth` intent: the work an accepted
-- birth leaves for after its commit (the channel surface, the insert
-- announcement, the opening message), queued in the birth's own
-- transaction. Its kind CHECK is rebuilt as 0510 left it, every row kept.
CREATE TABLE request_cohorts_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, coalescing_key TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','create_thread')),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
INSERT INTO request_cohorts_rebuilt (id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at)
SELECT id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts;

CREATE TABLE requests_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','create_thread')),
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
CREATE UNIQUE INDEX request_one_active_thread_name ON requests(workspace_id,target_identity)
 WHERE kind='create_thread' AND state IN ('open','accepted','acting');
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

CREATE TABLE request_outbox_rebuilt (
 id TEXT PRIMARY KEY, request_id TEXT NOT NULL REFERENCES requests(id),
 kind TEXT NOT NULL CHECK(kind IN ('changed','wake','reference','dispatch','chain','thread_birth')),
 destination TEXT, payload_json TEXT NOT NULL, created_at INTEGER NOT NULL, delivered_at INTEGER,
 last_attempt_at INTEGER, last_error TEXT
);
INSERT INTO request_outbox_rebuilt (id,request_id,kind,destination,payload_json,created_at,delivered_at,last_attempt_at,last_error)
SELECT id,request_id,kind,destination,payload_json,created_at,delivered_at,last_attempt_at,last_error FROM request_outbox;
DROP TABLE request_outbox;
ALTER TABLE request_outbox_rebuilt RENAME TO request_outbox;
CREATE INDEX request_outbox_pending ON request_outbox(created_at) WHERE delivered_at IS NULL;
CREATE INDEX request_outbox_request ON request_outbox(request_id);
