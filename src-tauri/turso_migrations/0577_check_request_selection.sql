-- lineage: shared
-- cairn/8468 (tenet 1498): how much of its suite a check request asked for.
-- NULL is the default: on a branch revision, the change's related selection,
-- planned as the branch's review lane plans it; on a revision its integration
-- target already contains, the whole suite. `full` names the whole suite.
ALTER TABLE check_requests ADD COLUMN selection TEXT;
