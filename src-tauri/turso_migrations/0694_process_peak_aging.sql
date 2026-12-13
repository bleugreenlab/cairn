-- lineage: private
-- cairn/9271: a platform's largest single process can also fall by age. A
-- figure nothing re-reached for a week falls to the largest reading of that
-- week once at least `resource_profiles::PEAK_AGED_AFTER_COMPILES` whole
-- compiles on newer source, one of them built from nothing, reported less.
-- Unlike the built-from-nothing streak, this rule also applies to a class
-- suite.
--
-- Like the streak's columns (0471), these are spread over a platform's rows
-- and read across them: the count is the sum of lower_compiled, and the age
-- runs from the oldest lower_since_unix_ms, the completion time of the first
-- smaller reading since the figure last rose. A raise, a kill or a
-- supersession clears both. No backfill: every row starts at zero, so no
-- figure can age sooner than a week after this lands.
ALTER TABLE suite_memory_evidence ADD COLUMN lower_compiled INTEGER NOT NULL DEFAULT 0;
ALTER TABLE suite_memory_evidence ADD COLUMN lower_since_unix_ms INTEGER;
ALTER TABLE command_resource_profiles ADD COLUMN lower_compiled INTEGER NOT NULL DEFAULT 0;
ALTER TABLE command_resource_profiles ADD COLUMN lower_since_unix_ms INTEGER;

-- When a suite row last sampled a process, as distinct from when it last saw
-- any completion: a class prior's freshness window reads this, so a run that
-- sampled nothing (a warm no-op that only taught a test phase) cannot make a
-- small row the newest and push a larger one out of the window. Backfilled
-- from updated_at_unix_ms for rows that hold a process peak.
ALTER TABLE suite_memory_evidence ADD COLUMN process_peak_at_unix_ms INTEGER;
UPDATE suite_memory_evidence SET process_peak_at_unix_ms = updated_at_unix_ms
  WHERE upper_process_peak_bytes IS NOT NULL;
