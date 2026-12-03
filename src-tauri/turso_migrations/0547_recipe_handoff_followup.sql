-- lineage: shared
-- cairn/8038: a recipe agent node owes its declared terminal artifact
-- (`create-pr`, `plan`, ...). When a work turn ends without it and nothing the
-- node is waiting on will wake it, Cairn sends the node one steer naming the
-- artifact and the call that writes it. When a later work turn that saw that
-- steer also ends without it, the node is marked idle without handoff and its
-- parent is told; nothing resumes it automatically again.
--
-- `handoff_followup_turn_id` is the work turn whose end sent the steer. It is
-- written once, so it records that the steer went out and lets a replay of
-- that same turn end recognize itself. `handoff_unwritten_at` is when the node
-- was marked idle without handoff. Unlike `return_abandoned_at`, the job-status
-- derivation does not read it: the node stays Blocked and resumable, so the
-- artifact arriving later still completes it. Both are NULL for every job that
-- has never ended a turn owing its handoff.
ALTER TABLE jobs ADD COLUMN handoff_followup_turn_id TEXT;
ALTER TABLE jobs ADD COLUMN handoff_unwritten_at INTEGER;
