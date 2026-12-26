-- lineage: private
-- A run batch is addressed by the call that started it (`calls/{n}`), so the
-- batch row keeps that call's number. It outlives the call row, which expires,
-- and is how a `batches/{n}` address written before this finds its call.
-- `number` is the batch's own number under the old address. No new batch takes
-- one, so the trigger that assigned it goes and the numbers already given stay.
--
-- `caller` says who started a recorded call: the model itself, a JavaScript
-- cell, or a script, the CLI or another client of the job. `parent_number` is
-- the call it was started from, when there was one.
--
-- A run's call row lives as long as its batch's payload, 14 days from receipt.
ALTER TABLE run_batch_requests ADD COLUMN call_number INTEGER;
ALTER TABLE tool_calls ADD COLUMN caller TEXT NOT NULL DEFAULT 'model'
    CHECK (caller IN ('model', 'cell', 'script'));
ALTER TABLE tool_calls ADD COLUMN parent_number INTEGER;

UPDATE run_batch_requests
   SET call_number = (SELECT c.number FROM tool_calls c
                       WHERE c.batch_request_id = run_batch_requests.request_id
                         AND c.batch_request_id IS NOT NULL
                         AND c.job_id = run_batch_requests.job_id
                       LIMIT 1)
 WHERE request_id IN (SELECT batch_request_id FROM tool_calls
                       WHERE batch_request_id IS NOT NULL);
CREATE UNIQUE INDEX idx_run_batch_requests_call_number
    ON run_batch_requests(job_id, call_number);

UPDATE tool_calls SET expires_ms = received_ms + 1209600000
 WHERE batch_request_id IS NOT NULL;

DROP TRIGGER run_batch_requests_number;
