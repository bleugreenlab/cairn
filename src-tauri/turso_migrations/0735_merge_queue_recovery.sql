-- lineage: private
-- What the merge queue's recovery persists beside 0728 (docs/checks.md,
-- "Merge queue", "Recovery"). `cairn_db::storage::merge_queue` is the only
-- writer.
--
-- An incident keeps its tentative attribution, `suspects_json` (the entries a
-- red was matched to and the failure identities that matched them), which
-- recovery rewrites as evidence arrives, and `window_started_ms`, when the
-- breaker's current window of fix rounds began; a round outside
-- `mergeQueue.breaker.window` starts a new window at one. Neither is identity,
-- so 0728's identity trigger does not cover them.
ALTER TABLE merge_queue_incidents ADD COLUMN suspects_json TEXT;
ALTER TABLE merge_queue_incidents ADD COLUMN window_started_ms INTEGER;

-- `incident_ref` is the incident an entry was ejected under, which its fix
-- re-entry inherits, so the breaker counts the re-entry's rounds against it.
-- `wait_base_sha` is the base a `base_red` wait holds the entry off: it
-- stays out of planning while that base is the default tip. Every wait change
-- writes it and any state change clears it.
ALTER TABLE merge_queue_entries ADD COLUMN incident_ref TEXT;
ALTER TABLE merge_queue_entries ADD COLUMN wait_base_sha TEXT;
