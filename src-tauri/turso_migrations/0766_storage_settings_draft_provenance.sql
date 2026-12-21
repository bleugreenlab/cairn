-- lineage: private

ALTER TABLE storage_settings_events ADD COLUMN proposer_principal_json TEXT;
ALTER TABLE storage_settings_events ADD COLUMN edited_by_operator INTEGER NOT NULL DEFAULT 0
    CHECK (edited_by_operator IN (0, 1) AND (edited_by_operator = 0 OR proposer_principal_json IS NOT NULL));

DROP TRIGGER storage_settings_events_settle_once;

CREATE TRIGGER storage_settings_events_settle_once
BEFORE UPDATE ON storage_settings_events
-- Nullable columns compare with explicit NULL tests rather than `IS NOT`
-- between two values, which Turso has mis-evaluated against NULL.
WHEN OLD.outcome IS NOT NULL
    OR NEW.outcome IS NULL
    OR NEW.id <> OLD.id
    OR NEW.section <> OLD.section
    OR (NEW.destination_id IS NULL) <> (OLD.destination_id IS NULL)
    OR NEW.destination_id <> OLD.destination_id
    OR (NEW.act_type IS NULL) <> (OLD.act_type IS NULL)
    OR NEW.act_type <> OLD.act_type
    OR NEW.raised <> OLD.raised
    OR NEW.from_descriptor <> OLD.from_descriptor
    OR NEW.to_descriptor <> OLD.to_descriptor
    OR NEW.verification_level <> OLD.verification_level
    OR (NEW.verification_method IS NULL) <> (OLD.verification_method IS NULL)
    OR NEW.verification_method <> OLD.verification_method
    OR NEW.actor_principal_json <> OLD.actor_principal_json
    OR NEW.appearance_snapshot_json <> OLD.appearance_snapshot_json
    OR NEW.installation_id <> OLD.installation_id
    OR (NEW.proposer_principal_json IS NULL) <> (OLD.proposer_principal_json IS NULL)
    OR NEW.proposer_principal_json <> OLD.proposer_principal_json
    OR NEW.edited_by_operator <> OLD.edited_by_operator
    OR NEW.created_at <> OLD.created_at
BEGIN
    SELECT RAISE(ABORT, 'storage settings events are immutable once settled');
END;
