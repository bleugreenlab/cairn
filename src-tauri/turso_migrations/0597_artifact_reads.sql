-- lineage: private
-- The version of an artifact chain each agent job last read, so a confirmation
-- applies to the version its confirmer read rather than whatever is current
-- when it lands (`execution::artifact_reads`). One row per reader, artifact job
-- and chain (`output_name`, '' for an unnamed artifact), overwritten by every
-- later read. Kept apart from `job_artifact_inputs`, whose rows make a job a
-- consumer that later revisions are delivered to. The row lives with the
-- artifact's job; the reader's job may live in another store, so it carries
-- no foreign key.
CREATE TABLE artifact_reads (
    reader_job_id TEXT NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    output_name TEXT NOT NULL,
    version INTEGER NOT NULL,
    read_at INTEGER NOT NULL,
    -- Led by job_id, so the cascade from a deleted job seeks its rows.
    PRIMARY KEY (job_id, output_name, reader_job_id)
);
