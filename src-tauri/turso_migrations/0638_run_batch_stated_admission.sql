-- lineage: private
-- cairn/8945: what a run batch's caller stated about its admission
-- (cairn/8888), what it was admitted at, and how long a stated-exclusive
-- batch held its machine, so the execution thread's daily metrics
-- (docs/metrics.md) can read them. Distinct columns, so each ratio says what
-- it measures:
--
--   stated_class, stated_floor_bytes, stated_exclusive
--       The batch's statement as one (`StatedAdmission::of_batch`), written
--       when its items resolve, before placement, so a batch no machine could
--       hold still counts as having stated it. NULL for a key nobody stated;
--       stated_exclusive is 1 or NULL.
--   reserved_memory_bytes
--       The effective memory charge the claiming machine admitted it at
--       (`memory_charge_bytes`, after any stated floor), written at the claim.
--       The measured peak beside it is peak_resident_bytes.
--   alone_waited_ms
--       The executor's pre-spawn wait for its machine to be alone.
--   hold_claimed_ms, hold_released_ms
--       A stated-exclusive batch's hold: the runner's receipt of the
--       machine's claim, and of its result (sent after the command's
--       occupancy is released). NULL release: no result reached the runner.
ALTER TABLE run_batch_requests ADD COLUMN stated_class TEXT;
ALTER TABLE run_batch_requests ADD COLUMN stated_floor_bytes INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN stated_exclusive INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN reserved_memory_bytes INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN alone_waited_ms INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN hold_claimed_ms INTEGER;
ALTER TABLE run_batch_requests ADD COLUMN hold_released_ms INTEGER;

-- The daily metrics window a project's batches by receipt, and its holds by
-- release, as range seeks rather than scans of the whole ledger.
CREATE INDEX idx_run_batch_requests_project_received ON run_batch_requests(project_id, received_ms);
CREATE INDEX idx_run_batch_requests_project_hold ON run_batch_requests(project_id, hold_released_ms) WHERE hold_released_ms IS NOT NULL;
