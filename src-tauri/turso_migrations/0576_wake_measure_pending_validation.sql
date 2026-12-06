-- lineage: private
-- A measurement whose query names a table or column a merged-but-undeployed
-- issue adds is accepted with its validation pending: the first runner boot
-- whose build contains that issue's merge prepares it, recording `validated`,
-- or `failed` with the error and a one-time wake to the filing thread. Every
-- existing row was prepared when it was filed.
ALTER TABLE wake_measures ADD COLUMN validation TEXT NOT NULL DEFAULT 'validated'
    CHECK (validation IN ('validated', 'pending', 'failed'));
ALTER TABLE wake_measures ADD COLUMN validation_error TEXT;
