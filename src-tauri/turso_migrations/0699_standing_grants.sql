-- lineage: private
-- rebuild-fk-off: Conserved(request_cohorts), Conserved(requests)
-- Standing grants of reach (tenet 1531). A `grant` request's acceptance mints
-- labelled `authority_grants` rows its holder's runs cite by label, and every
-- cited run is logged in `grant_uses`.
--
-- `label` is the operator-facing name (`sgpd-rig`), unique among live rows of
-- one holder (`holder_key`); it is not part of the scope. `widening_json` is
-- the frozen widening the row's `Widening` constraint fingerprints, stored
-- beside it so a citing run widens by exactly what was signed.
ALTER TABLE authority_grants ADD COLUMN label TEXT;
ALTER TABLE authority_grants ADD COLUMN holder_key TEXT;
ALTER TABLE authority_grants ADD COLUMN widening_json TEXT;
CREATE INDEX idx_authority_grants_label
  ON authority_grants(workspace_id, holder_key, label) WHERE label IS NOT NULL;

-- One row per cited batch item, terminal or REPL: evidence of use, never an
-- approval. `observed_account` holds only what Cairn observed at dispatch (the
-- tool login the executor asserted); NULL means the far side was not observed,
-- as for an ssh host. Install-local, like the grants it cites.
CREATE TABLE grant_uses (
  id               TEXT PRIMARY KEY,
  workspace_id     TEXT NOT NULL,
  project_id       TEXT NOT NULL,
  label            TEXT NOT NULL,
  grant_ids_json   TEXT NOT NULL,
  run_id           TEXT,
  job_id           TEXT,
  node_uri         TEXT,
  agent_principal_json TEXT,
  executor_id      TEXT NOT NULL,
  surface          TEXT NOT NULL CHECK(surface IN ('batch','terminal','repl')),
  command          TEXT NOT NULL,
  observed_account TEXT,
  started_at       INTEGER NOT NULL,
  ended_at         INTEGER,
  exit_code        INTEGER
);
CREATE INDEX idx_grant_uses_label ON grant_uses(project_id, label, started_at DESC);

-- `grant` joins the closed operator-request kinds. The kind CHECK on
-- request_cohorts and requests cannot be widened in place, so both are rebuilt
-- as 0691 left them, every column and row carried across, with the triggers
-- and indexes recreated exactly.
CREATE TABLE request_cohorts_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, coalescing_key TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread','search_upgrade','grant')),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
INSERT INTO request_cohorts_rebuilt (id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at)
SELECT id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts;

CREATE TABLE requests_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread','search_upgrade','grant')),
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
