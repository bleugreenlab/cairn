-- lineage: private
-- Tenet 1563: a placement default declares a platform (`os`, optionally
-- `requiredToolchains`), never a machine name, because a name default queued
-- every later batch of its home behind that one host. Defaults that name a
-- machine are cleared once, through the existing cleared-default path: the
-- overview keeps the cleared line, and `clear_noticed = 0` makes the owner's
-- next run result carry the note. With no name default left, nothing resolves
-- a default to a machine identity, so `executor_id` and its index go.
UPDATE placement_defaults
   SET cleared_reason = 'placement defaults no longer name a machine; omit executor, or set {os:"..."} when the work needs a platform',
       cleared_at = CAST(strftime('%s', 'now') AS INTEGER),
       clear_noticed = 0
 WHERE cleared_at IS NULL
   AND (executor_id IS NOT NULL OR json_extract(selector, '$.name') IS NOT NULL);

DROP INDEX IF EXISTS idx_placement_defaults_executor;

ALTER TABLE placement_defaults DROP COLUMN executor_id;
