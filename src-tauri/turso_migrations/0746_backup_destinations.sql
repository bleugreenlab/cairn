-- lineage: private
-- rebuild-fk-off: none
-- Backup destinations (cairn/9873). Every pass names the destination it
-- wrote to; rows from before destinations existed were all passes to the
-- storage bucket, which is the `default` destination.
--
-- The storage settings journal also records destination saves: the section
-- widens to 'destination' and each such row names its destination id. The
-- table is rebuilt to widen the CHECK, keeping every row and its id, and both
-- immutability triggers are recreated with `destination_id` among the columns
-- a settle may not change.
ALTER TABLE backup_runs ADD COLUMN destination TEXT NOT NULL DEFAULT 'default';

DROP INDEX idx_backup_runs_stream_subject_started;

CREATE INDEX idx_backup_runs_destination_stream_subject_started
    ON backup_runs (destination, stream, subject, started_at);

DROP TRIGGER storage_settings_events_settle_once;

DROP TRIGGER storage_settings_events_no_delete;

CREATE TABLE storage_settings_events_new (
    id INTEGER PRIMARY KEY,
    section TEXT NOT NULL CHECK (section IN ('backend', 'backup', 'destination')),
    destination_id TEXT,
    act_type TEXT,
    raised INTEGER NOT NULL CHECK (raised IN (0, 1)),
    from_descriptor TEXT NOT NULL,
    to_descriptor TEXT NOT NULL,
    verification_level TEXT NOT NULL,
    verification_method TEXT,
    actor_principal_json TEXT NOT NULL,
    appearance_snapshot_json TEXT NOT NULL,
    installation_id TEXT NOT NULL,
    outcome TEXT CHECK (outcome IN ('applied', 'aborted')),
    created_at INTEGER NOT NULL,
    CHECK ((section = 'destination') = (destination_id IS NOT NULL))
);

INSERT INTO storage_settings_events_new (
    id, section, destination_id, act_type, raised, from_descriptor, to_descriptor,
    verification_level, verification_method, actor_principal_json,
    appearance_snapshot_json, installation_id, outcome, created_at
)
SELECT
    id, section, NULL, act_type, raised, from_descriptor, to_descriptor,
    verification_level, verification_method, actor_principal_json,
    appearance_snapshot_json, installation_id, outcome, created_at
FROM storage_settings_events;

DROP TABLE storage_settings_events;

ALTER TABLE storage_settings_events_new RENAME TO storage_settings_events;

CREATE TRIGGER storage_settings_events_settle_once
BEFORE UPDATE ON storage_settings_events
-- Nullable columns compare with explicit NULL tests rather than `IS NOT`
-- between two values, which Turso has mis-evaluated against NULL (cairn/9646).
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
    OR NEW.created_at <> OLD.created_at
BEGIN
    SELECT RAISE(ABORT, 'storage settings events are immutable once settled');
END;

CREATE TRIGGER storage_settings_events_no_delete
BEFORE DELETE ON storage_settings_events
BEGIN
    SELECT RAISE(ABORT, 'storage settings events are immutable');
END;
