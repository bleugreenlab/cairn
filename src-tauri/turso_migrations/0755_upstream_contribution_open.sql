-- lineage: private
-- cairn/8590: the `open` act of an `upstream_contribution` request, which
-- pushes a cut branch to the fork and opens its pull request upstream.
--
-- upstream_contribution_drafts holds the agent-written title and body of an
-- `open` card, one row per requester contribution, scrubbed at filing. The
-- card renders the newest active requester's draft.
--
-- upstream_contribution_field_supplies holds each operator supply of the
-- card's operator-written fields: who supplied them, through what appearance
-- and verification, at which request revision, and each field's name,
-- sha256 and text. A supply is an event and never changes: the triggers
-- refuse every update and delete. The newest supply of a field is its value,
-- and an acceptance names that supply's id as the field's author.
--
-- upstream_contribution_fork_pushes records what an `open` request put on
-- the fork: the branch and commit, written before the push and stamped
-- pushed_at_ms once git acknowledged it (or once the branch was found
-- already at the head). create_attempt_id names the acceptance that ran
-- `gh pr create` from it, written before the create: only a pull request an
-- attempt tried to create is ever credited to that attempt. While a row for an execution is
-- unreleased the cut branch is published and is never replayed; a request
-- that ends without a pull request releases its rows, and the branch it left
-- on the fork stays there.
CREATE TABLE upstream_contribution_drafts (
 id TEXT PRIMARY KEY,
 request_id TEXT NOT NULL,
 contribution_id TEXT NOT NULL,
 title TEXT NOT NULL,
 body TEXT NOT NULL,
 created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX upstream_contribution_drafts_contribution
 ON upstream_contribution_drafts(contribution_id);
CREATE INDEX upstream_contribution_drafts_request
 ON upstream_contribution_drafts(request_id, created_at);

CREATE TABLE upstream_contribution_field_supplies (
 id TEXT PRIMARY KEY,
 request_id TEXT NOT NULL,
 produced_revision INTEGER NOT NULL,
 operator_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 verification_json TEXT NOT NULL,
 fields_json TEXT NOT NULL,
 created_at INTEGER NOT NULL
);
CREATE INDEX upstream_contribution_field_supplies_request
 ON upstream_contribution_field_supplies(request_id, created_at);
CREATE TRIGGER upstream_contribution_field_supplies_immutable
 BEFORE UPDATE ON upstream_contribution_field_supplies
 BEGIN SELECT RAISE(ABORT,'a field supply is immutable'); END;
CREATE TRIGGER upstream_contribution_field_supplies_retained
 BEFORE DELETE ON upstream_contribution_field_supplies
 BEGIN SELECT RAISE(ABORT,'a field supply is retained'); END;

CREATE TABLE upstream_contribution_fork_pushes (
 request_id TEXT NOT NULL,
 execution_id TEXT NOT NULL,
 origin_repository TEXT NOT NULL,
 head_branch TEXT NOT NULL,
 commit_sha TEXT NOT NULL,
 intended_at_ms INTEGER NOT NULL,
 pushed_at_ms INTEGER,
 released_at_ms INTEGER,
 create_attempt_id TEXT,
 PRIMARY KEY (request_id, commit_sha)
);
CREATE INDEX upstream_contribution_fork_pushes_execution
 ON upstream_contribution_fork_pushes(execution_id) WHERE released_at_ms IS NULL;
