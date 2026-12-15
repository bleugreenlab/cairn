-- lineage: private
-- cairn/9130: the handoff follow-up for a recipe node is no longer one steer
-- and then a mark. A turn that ended without its handoff but moved the node's
-- branch, or was cut off mid-work, is steered again, up to a cap, before the
-- parent is told; only a turn that did neither marks the node at once.
--
-- `handoff_followup_head` is the node's branch head when the latest steer went
-- out, so the next turn end can tell whether the node committed since. NULL
-- when the head could not be read, which counts as no progress.
-- `handoff_followup_nudges` counts the steers sent in the episode, the first
-- included; a row steered before this column existed reads 0 with
-- `handoff_followup_turn_id` set, and means 1. `handoff_unwritten_reason` is
-- why the node was marked idle without handoff, set with
-- `handoff_unwritten_at`: `quiet` (no commits, nothing awaited), `cut` (cut off
-- past the cap) or `progress_cap` (committing past the cap).
ALTER TABLE jobs ADD COLUMN handoff_followup_head TEXT;
ALTER TABLE jobs ADD COLUMN handoff_followup_nudges INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN handoff_unwritten_reason TEXT;
