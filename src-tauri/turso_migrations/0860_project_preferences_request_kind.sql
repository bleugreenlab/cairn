-- lineage: private
-- rebuild-fk-off: Conserved(request_cohorts), Conserved(requests)
CREATE TABLE request_cohorts_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, coalescing_key TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread','search_upgrade','grant','create_bucket','settings_change','project_preferences')),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
INSERT INTO request_cohorts_rebuilt (id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at)
SELECT id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts;

CREATE TABLE requests_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread','search_upgrade','grant','create_bucket','settings_change','project_preferences')),
 target TEXT, target_identity TEXT NOT NULL, coalescing_key TEXT,
 cohort_id TEXT NOT NULL REFERENCES request_cohorts(id),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
 current_attempt TEXT, fulfilled_by_attempt TEXT, report_json TEXT, number INTEGER,
 filing_issue_generation INTEGER, run_request_retained_edge INTEGER,
 run_request_filing_resolved INTEGER NOT NULL DEFAULT 0
);
INSERT INTO requests_rebuilt (id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,
 state,revision,created_at,updated_at,current_attempt,fulfilled_by_attempt,report_json,number,
 filing_issue_generation,run_request_retained_edge,run_request_filing_resolved)
SELECT id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,
 state,revision,created_at,updated_at,current_attempt,fulfilled_by_attempt,report_json,number,
 filing_issue_generation,run_request_retained_edge,run_request_filing_resolved FROM requests;

DROP TRIGGER request_decline_immutable;
DROP TRIGGER request_identity_no_delete;
DROP TRIGGER requests_number;
DROP TRIGGER search_requests_insert;
DROP TRIGGER search_requests_update;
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
CREATE UNIQUE INDEX request_one_active_bucket_name ON requests(workspace_id,target_identity)
 WHERE kind='create_bucket' AND state IN ('open','accepted','acting');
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
CREATE TRIGGER search_requests_insert AFTER INSERT ON requests
BEGIN
    INSERT INTO search_outbox (id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.id, 'request', 'upsert', 'pending', unixepoch());
END;
CREATE TRIGGER search_requests_update AFTER UPDATE OF target, kind, number ON requests
BEGIN
    INSERT INTO search_outbox (id, source_table, source_id, content_type, op, status, created_at)
    VALUES (lower(hex(randomblob(16))), 'requests', NEW.id, 'request', 'upsert', 'pending', unixepoch());
END;
