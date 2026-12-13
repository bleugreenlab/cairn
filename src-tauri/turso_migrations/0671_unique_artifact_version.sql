-- lineage: private
-- cairn/9100: a named artifact address (`.../{node}/{name}`) reads the head of
-- the `(output_name, job_id, version)` chain, and that key becomes unique. The
-- index keeps its name, which `INDEXED BY` and plan pins name.
--
-- The one live duplicate (job 841cc2ad, `board`, v315 twice, same second, same
-- parent) came from two concurrent writers each reading v314 as the head:
-- under BEGIN CONCURRENT two inserts of different rows never conflict. The
-- writer now claims a per-chain `address_counters` row first, so two writers
-- of one chain conflict and the loser re-runs against the new head.
--
-- Repair before build: a later holder of a repeated version takes the next
-- version past its chain's highest; the earliest keeps it. Duplicates found by
--   SELECT output_name, job_id, version FROM artifacts
--    GROUP BY output_name, job_id, version HAVING count(*) > 1
-- were one group on the 12-11 live store.
--
-- `idx_artifacts_job_id (job_id)` becomes `(job_id, created_at)` under its
-- name: the generic `/{node}/artifact` alias resolves the newest artifact of
-- a job to its named address without a sort, and a job-only lookup still
-- seeks its prefix.

UPDATE artifacts
   SET version = (SELECT MAX(a.version) FROM artifacts a
                   WHERE a.job_id = artifacts.job_id AND a.output_name = artifacts.output_name)
               + (SELECT COUNT(*) FROM artifacts d
                   WHERE d.job_id = artifacts.job_id AND d.output_name = artifacts.output_name
                     AND d.version = artifacts.version AND d.rowid < artifacts.rowid)
 WHERE output_name IS NOT NULL AND job_id IS NOT NULL
   AND EXISTS (SELECT 1 FROM artifacts o
                WHERE o.job_id = artifacts.job_id AND o.output_name = artifacts.output_name
                  AND o.version = artifacts.version AND o.rowid < artifacts.rowid);

DROP INDEX idx_artifacts_output_job_version;
CREATE UNIQUE INDEX idx_artifacts_output_job_version ON artifacts(output_name, job_id, version);

DROP INDEX idx_artifacts_job_id;
CREATE INDEX idx_artifacts_job_id ON artifacts(job_id, created_at);
