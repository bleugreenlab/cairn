-- lineage: private
-- A review wave whose preparation conflicted with its base records the conflict
-- it met, as JSON: the branch head, the exact base, and the conflicting paths.
-- The handoff edge keys a reviewer's notice on them. `sealed_commit` stays the
-- commit a wave checked, which a wave that could not be prepared never has.
ALTER TABLE turn_end_check_attempts ADD COLUMN conflict_json TEXT;
