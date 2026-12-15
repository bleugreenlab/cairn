-- lineage: private
-- Whole-machine executor leases (docs/executor.md, "Machine leases").
-- `cairn_db::storage::executor_leases` is the only writer.
--
-- A lease holds one executor for one holder job. `state` is quiescing, active
-- or released, and `release_cause` is holder_release, operator_revoke,
-- holder_ended, expired or restart_orphan; both are TEXT validated by the
-- store, not CHECK constraints, so the vocabulary can grow without a rebuild.
-- `executor_id` is the machine's stable id and `executor_name` a snapshot of
-- its public name at acquire. The holder columns are facts derived from the
-- acquiring job, never asserted by a payload. `holder_job_id` names a job
-- without a foreign key, so a lease outlives nothing it should not and a
-- project's deletion sweeps this table in one statement.
CREATE TABLE executor_leases (
    id TEXT PRIMARY KEY NOT NULL,
    executor_id TEXT NOT NULL,
    executor_name TEXT NOT NULL,
    holder_job_id TEXT NOT NULL,
    holder_node_uri TEXT NOT NULL,
    holder_project_id TEXT NOT NULL REFERENCES projects(id),
    holder_issue_number INTEGER,
    holder_thread_id TEXT,
    reason TEXT NOT NULL,
    state TEXT NOT NULL,
    authorized_by_grant_id TEXT,
    acquired_by_principal TEXT NOT NULL,
    acquired_at_ms INTEGER NOT NULL,
    quiesced_at_ms INTEGER,
    renewed_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    released_at_ms INTEGER,
    release_cause TEXT,
    released_by_principal TEXT,
    CHECK ((released_at_ms IS NULL) = (release_cause IS NULL))
);
-- At most one unreleased lease per machine: a racing acquire conflicts here.
CREATE UNIQUE INDEX idx_executor_leases_one_active
    ON executor_leases(executor_id)
    WHERE released_at_ms IS NULL;
CREATE INDEX idx_executor_leases_project_acquired
    ON executor_leases(holder_project_id, acquired_at_ms);
