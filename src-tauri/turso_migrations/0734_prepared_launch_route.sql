-- lineage: private
-- Where each ordinary launch runs, written from its backend's placement when
-- it is admitted and rewritten if its start runs elsewhere
-- (`cairn_db::storage::record_launch_route`). `route` is `pooled` (a thread on
-- a shared Codex app-server) or `dedicated` (a process of its own);
-- `pool_ineligible_reason` names why a launch that could not pool runs alone
-- and is NULL for one that pools. Both stay NULL for a backend with no shared
-- server.
ALTER TABLE prepared_ordinary_launches ADD COLUMN route TEXT;
ALTER TABLE prepared_ordinary_launches ADD COLUMN pool_ineligible_reason TEXT;
