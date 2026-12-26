-- lineage: private
ALTER TABLE suite_memory_evidence ADD COLUMN slot_trees_json TEXT NOT NULL DEFAULT '{}';
UPDATE suite_memory_evidence
SET slot_trees_json = json_object(CAST(slot_jobs AS TEXT), slot_tree_peak_bytes)
WHERE slot_jobs > 0 AND slot_tree_peak_bytes > 0;
ALTER TABLE suite_memory_evidence DROP COLUMN slot_jobs;
ALTER TABLE suite_memory_evidence DROP COLUMN slot_tree_peak_bytes;
ALTER TABLE suite_memory_evidence ADD COLUMN solo_oom_cleared_at_unix_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE suite_memory_evidence ADD COLUMN latest_non_oom_process_json TEXT;
ALTER TABLE memory_kill_events ADD COLUMN solo_oom_json TEXT;
ALTER TABLE executor_repairs ADD COLUMN memory_kills_cleared_at_unix_ms INTEGER NOT NULL DEFAULT 0;
