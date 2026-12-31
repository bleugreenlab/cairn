-- lineage: private
-- A merge whose answer was lost is ruled out by replacing the head it was pinned
-- to. `retires_head` names that head on the seal that replaced it, and
-- `retire_error` holds the refusal while GitHub will not take the replacement.
ALTER TABLE landing_head_seals ADD COLUMN retires_head TEXT;
ALTER TABLE landing_head_seals ADD COLUMN retire_error TEXT;
