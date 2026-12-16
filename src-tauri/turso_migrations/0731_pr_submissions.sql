-- lineage: private
-- cairn/9288: a submission is one exact head of a PR that Cairn observed
-- published for review. `cairn_db::storage::pr_submissions` is its only
-- writer. The filer's ready notice, handoff check filing, the missing-handoff
-- follow-up and merge readiness read the current submission of a job whose
-- `jobs.submission_gate` is 1; every other job keeps the artifact-triggered
-- contract it was launched under.
--
-- Rows are immutable once written, except that `superseded_at_ms` and
-- `superseded_by` are each set once, when the next generation is recorded in
-- the same transaction. At most one row per merge request is current.
-- `carried_from` names the submission Cairn carried onto a new base; it and
-- `superseded_by` name rows of this table without a foreign key.

CREATE TABLE pr_submissions (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL,
    issue_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    merge_request_id TEXT NOT NULL REFERENCES merge_requests(id) ON DELETE CASCADE,
    pr_number INTEGER,
    branch TEXT NOT NULL,
    head_oid TEXT NOT NULL,
    base_oid TEXT,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    artifact_id TEXT NOT NULL,
    artifact_version INTEGER NOT NULL,
    publish_attempt_id TEXT,
    carried_from TEXT,
    submitted_at_ms INTEGER NOT NULL,
    superseded_at_ms INTEGER,
    superseded_by TEXT,
    CHECK ((superseded_at_ms IS NULL) = (superseded_by IS NULL)),
    UNIQUE (merge_request_id, generation)
);
CREATE UNIQUE INDEX idx_pr_submissions_one_current
    ON pr_submissions(merge_request_id)
    WHERE superseded_at_ms IS NULL;
CREATE INDEX idx_pr_submissions_issue ON pr_submissions(issue_id);
CREATE INDEX idx_pr_submissions_job ON pr_submissions(job_id);

CREATE TRIGGER pr_submissions_identity_immutable
BEFORE UPDATE OF id, project_id, issue_id, execution_id, job_id, node_id,
    merge_request_id, pr_number, branch, head_oid, base_oid, generation,
    artifact_id, artifact_version, publish_attempt_id, carried_from,
    submitted_at_ms
ON pr_submissions
BEGIN
    SELECT RAISE(ABORT, 'a PR submission is immutable');
END;

CREATE TRIGGER pr_submissions_supersede_once
BEFORE UPDATE OF superseded_at_ms, superseded_by ON pr_submissions
WHEN OLD.superseded_at_ms IS NOT NULL OR OLD.superseded_by IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'a PR submission is superseded once');
END;

-- Stamped when a delivery job is materialized; 0 for every job before this
-- migration and every job that is not a delivery producer.
ALTER TABLE jobs ADD COLUMN submission_gate INTEGER NOT NULL DEFAULT 0;
