-- lineage: private
-- Where a run batch was pinned and why, for the warm-pin wait metric
-- (tenet 1395, docs/execution-fabric.md "A home pin is warmth unless
-- something binds it"). `cairn_core::runs::batches::ledger` writes them per
-- attempt.
--
-- `pinned_executor_id` and `pin_basis` are the last attempt's pin: `bound`
-- when a live process beside a committing batch or a selector naming the
-- machine holds it there, `warmth` when the machine was only where the work
-- was warm. `released_from` is the executor id a release first moved the batch
-- off, and `released_shortfall` why: `ceiling` (the machine can never hold its
-- measured memory) or `unavailable` (it could not take it on that pass).
ALTER TABLE run_batch_requests ADD COLUMN pinned_executor_id TEXT;
ALTER TABLE run_batch_requests ADD COLUMN pin_basis TEXT
    CHECK (pin_basis IS NULL OR pin_basis IN ('bound', 'warmth'));
ALTER TABLE run_batch_requests ADD COLUMN released_from TEXT;
ALTER TABLE run_batch_requests ADD COLUMN released_shortfall TEXT
    CHECK (released_shortfall IS NULL OR released_shortfall IN ('ceiling', 'unavailable'));
