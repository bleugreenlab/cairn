-- lineage: shared
-- cairn/7793: the address-number triggers bumped their counter with
-- `INSERT ... ON CONFLICT DO UPDATE`. An outer statement's conflict policy
-- overrides every conflict clause inside the triggers it fires, so a writer
-- inserting with `INSERT OR IGNORE` (the run-batch ledger, and an operator
-- request's attention message) had the bump ignored: its row took the
-- counter's unmoved value, the number of the row before it. Each batch after a
-- job's first shared one number, so `batches/{n}` opened one batch while the
-- collection listed another under that number.
--
-- Each trigger now creates its counter only when it is absent and bumps it
-- with a plain UPDATE: neither statement can conflict, so no outer policy can
-- change what they do.
--
-- Rows that already share a number are renumbered past their scope's highest
-- number, in the order they were written. The earliest row keeps the number,
-- because a lookup by number took the earliest row, so every address already
-- printed keeps opening what it opened. Only run batches and messages had a
-- writer whose policy broke numbering; check requests and observations are
-- written without one, and observations are immutable once numbered.

DROP TRIGGER check_requests_number;
CREATE TRIGGER check_requests_number AFTER INSERT ON check_requests
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'check_request', NEW.project_id, 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'check_request' AND scope = NEW.project_id);
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'check_request' AND scope = NEW.project_id;
    UPDATE check_requests
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'check_request' AND scope = NEW.project_id)
     WHERE id = NEW.id;
END;

DROP TRIGGER check_result_observations_number;
CREATE TRIGGER check_result_observations_number AFTER INSERT ON check_result_observations
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'check_observation', NEW.project_id, 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'check_observation' AND scope = NEW.project_id);
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'check_observation' AND scope = NEW.project_id;
    UPDATE check_result_observations
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'check_observation' AND scope = NEW.project_id)
     WHERE id = NEW.id;
END;

DROP TRIGGER messages_number;
CREATE TRIGGER messages_number AFTER INSERT ON messages
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'message', '', 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'message' AND scope = '');
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'message' AND scope = '';
    UPDATE messages
       SET number = (SELECT last FROM address_counters WHERE kind = 'message' AND scope = '')
     WHERE id = NEW.id;
END;

DROP TRIGGER run_batch_requests_number;
CREATE TRIGGER run_batch_requests_number AFTER INSERT ON run_batch_requests
WHEN NEW.number IS NULL
BEGIN
    INSERT INTO address_counters (kind, scope, last)
    SELECT 'run_batch', NEW.job_id, 0
     WHERE NOT EXISTS (SELECT 1 FROM address_counters
                        WHERE kind = 'run_batch' AND scope = NEW.job_id);
    UPDATE address_counters SET last = last + 1
     WHERE kind = 'run_batch' AND scope = NEW.job_id;
    UPDATE run_batch_requests
       SET number = (SELECT last FROM address_counters
                      WHERE kind = 'run_batch' AND scope = NEW.job_id)
     WHERE request_id = NEW.request_id;
END;

CREATE TABLE address_number_repair (
    id TEXT PRIMARY KEY,
    scope TEXT NOT NULL,
    number INTEGER NOT NULL
);

-- Run batches: within each job, every row whose number an earlier row took.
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

-- Messages: one count per database.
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
