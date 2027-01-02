-- lineage: private

-- approval_keys_digest is the digest of the approval keys written to the setup
-- stick. It never changes: a key added or removed later needs a new stick. No row
-- predates this column, because box setup has never been available.
--
-- closed_from is the step a setup had reached when it closed, so a reader can
-- tell whether erasing may have started.
ALTER TABLE box_setups ADD COLUMN approval_keys_digest TEXT CHECK(approval_keys_digest IS NULL
 OR (length(approval_keys_digest) = 64 AND ltrim(approval_keys_digest, '0123456789abcdef') = ''));
ALTER TABLE box_setups ADD COLUMN closed_from TEXT CHECK(closed_from IS NULL OR closed_from IN
 ('waiting','paired','approved','proceeding','installed','ticketed'));
