-- lineage: private
-- A version of a resume gate (a `context-self` artifact under confirmPolicy
-- `user`): stored unconfirmed while its producer's `write` call is parked on
-- the gate owner's answer. Such a version is pending only while that parked
-- wait stands; a terminal chain's unconfirmed newest version is pending
-- outright. The pending-approval census tells the two apart index-only, so the
-- partial index over unconfirmed versions carries the flag.
ALTER TABLE artifacts ADD COLUMN resumes_producer INTEGER NOT NULL DEFAULT 0
    CHECK (resumes_producer IN (0, 1));

DROP INDEX IF EXISTS idx_artifacts_awaiting_confirmation;
CREATE INDEX idx_artifacts_awaiting_confirmation
    ON artifacts(job_id, output_name, version, created_at, id, resumes_producer)
    WHERE confirmed = 0;
