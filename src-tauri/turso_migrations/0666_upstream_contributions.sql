-- lineage: private
-- rebuild-fk-off: Conserved(request_cohorts), Conserved(requests)
-- cairn/9036: `upstream_contribution` joins the closed operator-request kinds,
-- and the pull requests a fork project contributes upstream get their record.
--
-- The kind CHECK on request_cohorts and requests cannot be widened in place,
-- so both are rebuilt as 0657 left them, every column and row carried across,
-- with the triggers and indexes recreated exactly. request_chains keeps its
-- narrower CHECK: an upstream_contribution act never chains.
--
-- upstream_contributions is the one record of a pull request on a project's
-- upstream repository: identity (upstream repository, number, head repository
-- and branch), base, provenance and last observed state. An `imported` row is
-- an upstream PR that existed before Cairn stewarded it; its head as observed
-- at import is recorded, and no fork-commit provenance is claimed for it. An
-- `opened` row's PR was opened by an operator-accepted act. `pr_number` is
-- NULL only until an open act succeeds.
--
-- upstream_contribution_acts holds one row per act request: what it moved
-- the head from and to, its outcome, and the GitHub actor GitHub later
-- reported, if any. The act is the operator's, through the acceptance.
--
-- filing_issue_id is the PR's steward. A filing reserves the PR first
-- (claim_issue_id, claim_execution_id naming the execution it is about to
-- start, claimed_at_ms), and a held reservation refuses every other filing.
-- The transaction that inserts that execution moves the steward to the
-- claimant and records that execution as steward_execution_id, the steward's
-- round, and refuses the insert when the reservation is no longer the
-- execution's. An `unconfirmed` outcome is an `update` origin took that
-- GitHub had not shown as the PR's head; a later read of the PR showing it
-- settles it `done`.
--
-- upstream_contribution_settlements holds one row per round whose PR
-- upstream merged or closed: Cairn's resolution of that round's steward
-- through the system's own resolution, with GitHub's observation as its
-- evidence (state, merged_sha, settled_at: GitHub's merged_at or closed_at
-- as GitHub reports it, observed_at_ms: when Cairn saw it). A row is written
-- as an intent only while the contribution still names its round as the
-- steward's and is settled, with holder naming the resolution attempt. The
-- write that resolves the issue sets applied_at_ms while that attempt is
-- live, so an intent is applied exactly when Cairn's own resolution
-- happened; one left pending is completed or dropped by the next refresh,
-- and a filing refuses to reserve the PR while one is pending. `unresolved`
-- records a steward that was failed when the PR settled: Cairn left it and
-- told its filer. filer_told_at_ms is set once the filer has been told. A
-- later round never writes an earlier round's row, so a reopened PR's next
-- settlement is a new row and an earlier filer is still told.
CREATE TABLE request_cohorts_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, coalescing_key TEXT,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread')),
 state TEXT NOT NULL CHECK(state IN ('open','accepted','acting','done','failed','declined','withdrawn')),
 revision INTEGER NOT NULL DEFAULT 1, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
);
INSERT INTO request_cohorts_rebuilt (id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at)
SELECT id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts;

CREATE TABLE requests_rebuilt (
 id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('rebuild','lift_drain','fenced_command','secret_slot','upstream_contribution','create_thread')),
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

CREATE TABLE upstream_contributions (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 upstream_full_name TEXT NOT NULL,
 pr_number INTEGER,
 head_repository TEXT NOT NULL,
 head_ref TEXT NOT NULL,
 base_ref TEXT NOT NULL,
 base_sha_at_open TEXT,
 provenance TEXT NOT NULL CHECK(provenance IN ('imported','opened')),
 opened_by_request_id TEXT,
 opened_acceptance_id TEXT,
 imported_head_sha TEXT,
 imported_verified_at_ms INTEGER,
 filing_issue_id TEXT,
 steward_execution_id TEXT,
 claim_issue_id TEXT,
 claim_execution_id TEXT,
 claimed_at_ms INTEGER,
 state TEXT NOT NULL CHECK(state IN ('draft','open','merged','closed')),
 state_observed_at_ms INTEGER NOT NULL,
 merged_sha TEXT,
 last_known_head_sha TEXT,
 last_update_request_id TEXT,
 settled_at TEXT,
 created_at_ms INTEGER NOT NULL,
 CHECK(provenance = 'opened' OR imported_head_sha IS NOT NULL),
 CHECK(pr_number IS NOT NULL OR provenance = 'opened')
);
CREATE UNIQUE INDEX upstream_contributions_pr
 ON upstream_contributions(project_id, upstream_full_name, pr_number)
 WHERE pr_number IS NOT NULL;
CREATE INDEX upstream_contributions_project ON upstream_contributions(project_id);
CREATE INDEX upstream_contributions_issue ON upstream_contributions(filing_issue_id);

CREATE TABLE upstream_contribution_settlements (
 id TEXT PRIMARY KEY,
 contribution_id TEXT NOT NULL REFERENCES upstream_contributions(id) ON DELETE CASCADE,
 round_execution_id TEXT NOT NULL,
 issue_id TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('done','closed','unresolved')),
 state TEXT NOT NULL CHECK(state IN ('merged','closed')),
 merged_sha TEXT,
 settled_at TEXT,
 observed_at_ms INTEGER NOT NULL,
 holder TEXT,
 applied_at_ms INTEGER,
 filer_told_at_ms INTEGER,
 created_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX upstream_contribution_settlements_round
 ON upstream_contribution_settlements(contribution_id, round_execution_id);
CREATE INDEX upstream_contribution_settlements_held
 ON upstream_contribution_settlements(issue_id) WHERE holder IS NOT NULL;

CREATE TABLE upstream_contribution_acts (
 id TEXT PRIMARY KEY,
 contribution_id TEXT NOT NULL REFERENCES upstream_contributions(id) ON DELETE CASCADE,
 request_id TEXT NOT NULL,
 acceptance_id TEXT,
 execution_id TEXT,
 act TEXT NOT NULL CHECK(act IN ('adopt','update','open','comment')),
 old_head TEXT,
 new_head TEXT,
 title_sha256 TEXT,
 body_sha256 TEXT,
 in_reply_to TEXT,
 outcome TEXT CHECK(outcome IS NULL OR outcome IN ('done','unconfirmed','failed','inconclusive')),
 credential TEXT,
 observed_github_actor TEXT,
 at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX upstream_contribution_acts_request ON upstream_contribution_acts(request_id);
CREATE INDEX upstream_contribution_acts_contribution
 ON upstream_contribution_acts(contribution_id, at_ms);
CREATE INDEX upstream_contribution_acts_execution
 ON upstream_contribution_acts(execution_id) WHERE execution_id IS NOT NULL;
