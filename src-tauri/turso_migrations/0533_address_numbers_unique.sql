-- lineage: private
-- cairn/7866: a short address number names one row in its scope, and the
-- private store now enforces that with a UNIQUE index, so a writer that would
-- repeat a number fails loudly instead of aliasing two rows under one address.
-- Only cairn/7793's `INSERT OR IGNORE` defect ever repeated one here: the
-- triggers bump one counter row per scope, and Turso MVCC refuses a second
-- writer of that row (a write-write conflict) rather than losing its update.
--
-- A team replica keeps the non-unique indexes of the shared migration that
-- created them: two runners writing one replica before a pull can mint the
-- same number, and a duplicate must never fail a sync replay. There a lookup
-- refuses an ambiguous number, naming each row's storage id.
--
-- Any row that still repeats a number is renumbered first, exactly as 0527
-- did: the earliest row keeps the number, so every address already printed
-- keeps opening what it opened, and each later holder takes a number past its
-- scope's highest, in the order it was written. 0527 repaired run batches and
-- messages; check requests and observations are repaired here too, so no
-- install can fail to create an index.

CREATE TABLE address_number_repair (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    number INTEGER NOT NULL
);

-- Check requests, per project.
INSERT INTO address_number_repair (id, scope, number)
SELECT r.id, r.project_id,
       ROW_NUMBER() OVER (PARTITION BY r.project_id ORDER BY r.accepted_at_ms, r.rowid)
  FROM check_requests r
 WHERE EXISTS (SELECT 1 FROM check_requests e
                WHERE e.project_id = r.project_id AND e.number = r.number AND e.rowid < r.rowid);
UPDATE address_number_repair
   SET number = number + MAX(
       COALESCE((SELECT c.last FROM address_counters c
                  WHERE c.kind = 'check_request' AND c.scope = address_number_repair.scope), 0),
       COALESCE((SELECT MAX(r.number) FROM check_requests r
                  WHERE r.project_id = address_number_repair.scope), 0));
UPDATE check_requests
   SET number = (SELECT b.number FROM address_number_repair b WHERE b.id = check_requests.id)
 WHERE id IN (SELECT id FROM address_number_repair);
INSERT INTO address_counters (kind, scope, last)
SELECT 'check_request', b.scope, 0 FROM address_number_repair b
 WHERE NOT EXISTS (SELECT 1 FROM address_counters c
                    WHERE c.kind = 'check_request' AND c.scope = b.scope)
 GROUP BY b.scope;
UPDATE address_counters
   SET last = (SELECT MAX(b.number) FROM address_number_repair b
                WHERE b.scope = address_counters.scope)
 WHERE kind = 'check_request' AND scope IN (SELECT scope FROM address_number_repair);
DELETE FROM address_number_repair;

-- Check observations, per project. An observation is immutable once
-- numbered, so its guard steps aside for the renumbering alone.
DROP TRIGGER check_result_observations_immutable;
INSERT INTO address_number_repair (id, scope, number)
SELECT r.id, r.project_id,
       ROW_NUMBER() OVER (PARTITION BY r.project_id ORDER BY r.ran_at, r.rowid)
  FROM check_result_observations r
 WHERE EXISTS (SELECT 1 FROM check_result_observations e
                WHERE e.project_id = r.project_id AND e.number = r.number AND e.rowid < r.rowid);
UPDATE address_number_repair
   SET number = number + MAX(
       COALESCE((SELECT c.last FROM address_counters c
                  WHERE c.kind = 'check_observation' AND c.scope = address_number_repair.scope), 0),
       COALESCE((SELECT MAX(r.number) FROM check_result_observations r
                  WHERE r.project_id = address_number_repair.scope), 0));
UPDATE check_result_observations
   SET number = (SELECT b.number FROM address_number_repair b
                  WHERE b.id = check_result_observations.id)
 WHERE id IN (SELECT id FROM address_number_repair);
INSERT INTO address_counters (kind, scope, last)
SELECT 'check_observation', b.scope, 0 FROM address_number_repair b
 WHERE NOT EXISTS (SELECT 1 FROM address_counters c
                    WHERE c.kind = 'check_observation' AND c.scope = b.scope)
 GROUP BY b.scope;
UPDATE address_counters
   SET last = (SELECT MAX(b.number) FROM address_number_repair b
                WHERE b.scope = address_counters.scope)
 WHERE kind = 'check_observation' AND scope IN (SELECT scope FROM address_number_repair);
DELETE FROM address_number_repair;
CREATE TRIGGER check_result_observations_immutable
BEFORE UPDATE ON check_result_observations
WHEN OLD.number IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'check result observations are immutable'); END;

-- Run batches, per job.
INSERT INTO address_number_repair (id, scope, number)
SELECT r.request_id, r.job_id,
       ROW_NUMBER() OVER (PARTITION BY r.job_id ORDER BY r.received_ms, r.rowid)
  FROM run_batch_requests r
 WHERE EXISTS (SELECT 1 FROM run_batch_requests e
                WHERE e.job_id = r.job_id AND e.number = r.number AND e.rowid < r.rowid);
UPDATE address_number_repair
   SET number = number + MAX(
       COALESCE((SELECT c.last FROM address_counters c
                  WHERE c.kind = 'run_batch' AND c.scope = address_number_repair.scope), 0),
       COALESCE((SELECT MAX(r.number) FROM run_batch_requests r
                  WHERE r.job_id = address_number_repair.scope), 0));
UPDATE run_batch_requests
   SET number = (SELECT b.number FROM address_number_repair b
                  WHERE b.id = run_batch_requests.request_id)
 WHERE request_id IN (SELECT id FROM address_number_repair);
INSERT INTO address_counters (kind, scope, last)
SELECT 'run_batch', b.scope, 0 FROM address_number_repair b
 WHERE NOT EXISTS (SELECT 1 FROM address_counters c
                    WHERE c.kind = 'run_batch' AND c.scope = b.scope)
 GROUP BY b.scope;
UPDATE address_counters
   SET last = (SELECT MAX(b.number) FROM address_number_repair b
                WHERE b.scope = address_counters.scope)
 WHERE kind = 'run_batch' AND scope IN (SELECT scope FROM address_number_repair);
DELETE FROM address_number_repair;

-- Messages, one count per database.
INSERT INTO address_number_repair (id, scope, number)
SELECT m.id, '', ROW_NUMBER() OVER (ORDER BY m.created_at, m.rowid)
  FROM messages m
 WHERE EXISTS (SELECT 1 FROM messages e WHERE e.number = m.number AND e.rowid < m.rowid);
UPDATE address_number_repair
   SET number = number + MAX(
       COALESCE((SELECT c.last FROM address_counters c
                  WHERE c.kind = 'message' AND c.scope = ''), 0),
       COALESCE((SELECT MAX(m.number) FROM messages m), 0));
UPDATE messages
   SET number = (SELECT b.number FROM address_number_repair b WHERE b.id = messages.id)
 WHERE id IN (SELECT id FROM address_number_repair);
INSERT INTO address_counters (kind, scope, last)
SELECT 'message', '', 0
 WHERE EXISTS (SELECT 1 FROM address_number_repair)
   AND NOT EXISTS (SELECT 1 FROM address_counters WHERE kind = 'message' AND scope = '');
UPDATE address_counters
   SET last = (SELECT MAX(number) FROM address_number_repair)
 WHERE kind = 'message' AND scope = ''
   AND EXISTS (SELECT 1 FROM address_number_repair);
DROP TABLE address_number_repair;

DROP INDEX idx_check_requests_number;
CREATE UNIQUE INDEX idx_check_requests_number ON check_requests(project_id, number);
DROP INDEX idx_check_result_observations_number;
CREATE UNIQUE INDEX idx_check_result_observations_number ON check_result_observations(project_id, number);
DROP INDEX idx_messages_number;
CREATE UNIQUE INDEX idx_messages_number ON messages(number);
DROP INDEX idx_run_batch_requests_number;
CREATE UNIQUE INDEX idx_run_batch_requests_number ON run_batch_requests(job_id, number);
