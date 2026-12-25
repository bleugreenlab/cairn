-- lineage: private
-- `handoff_followup_episode` counts the times a parent or operator resumed the
-- node after it was marked idle without handoff. It is part of a steer's
-- idempotency key above 0, so a new episode's first reminder is not taken for
-- the last episode's. `handoff_followup_restarted_at` is when the latest of
-- those restarts committed (epoch seconds); the dead-air sweep leaves the node
-- alone briefly after it so the turn it wakes can start.
ALTER TABLE jobs ADD COLUMN handoff_followup_episode INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN handoff_followup_restarted_at INTEGER;
