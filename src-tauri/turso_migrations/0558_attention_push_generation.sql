-- lineage: shared
-- A push superseded in place keeps its row id, so the id alone cannot tell a
-- delivery whether the row still holds what it rendered. `generation` is 1 on
-- insert and is incremented by every in-place supersession; the delivery stamp
-- is guarded on the generation the drainer read, so a supersession landing
-- between render and stamp leaves the newer content pending instead of sealing
-- it as delivered with text the agent never saw. Every existing row is at its
-- first generation.
ALTER TABLE attention_pushes ADD COLUMN generation INTEGER NOT NULL DEFAULT 1;
