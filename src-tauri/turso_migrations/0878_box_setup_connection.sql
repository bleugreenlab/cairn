-- lineage: private

-- An approval counts only if its act names box_challenge, the challenge the box
-- sent on the current connection, and is of the kind box_challenge_for names. A
-- new connection clears both. connected_at_ms records when that connection began
-- and decides nothing.
--
-- approval_accepted is the box's own report that it verified a join approval. A
-- join is ticketed only after it, and an approval the box accepted outlives a
-- reconnection.
--
-- removal_asked_boot_ms is the host's time since boot when stick removal was
-- asked for, so setting the clock back cannot lengthen the wait for it.
ALTER TABLE box_setups ADD COLUMN box_challenge TEXT CHECK(box_challenge IS NULL
 OR (length(box_challenge) = 64 AND ltrim(box_challenge, '0123456789abcdef') = ''));
ALTER TABLE box_setups ADD COLUMN box_challenge_for TEXT CHECK(
 (box_challenge_for IS NULL) = (box_challenge IS NULL)
 AND (box_challenge_for IS NULL OR box_challenge_for IN ('install','join')));
ALTER TABLE box_setups ADD COLUMN removal_asked_boot_ms INTEGER;
ALTER TABLE box_setups ADD COLUMN approval_accepted INTEGER NOT NULL DEFAULT 0
 CHECK(approval_accepted IN (0, 1));
