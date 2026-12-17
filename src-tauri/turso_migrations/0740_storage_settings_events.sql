-- lineage: private
-- cairn/9675: the storage settings journal. One row per desktop save of
-- `storage.backend` or `storage.backup`, written before the settings file is
-- touched, so a change is never unrecorded; the file and the database cannot
-- share a transaction. `outcome` is null while the write is in flight and is
-- set once, to `applied` or `aborted`; nothing else ever changes and no row is
-- deleted. A save that raised its floor carries the verified operator act's
-- type, method and appearance; a credential-level save carries the desktop
-- operator's appearance with no act type. `from_descriptor` and
-- `to_descriptor` are the descriptors the operator approved
-- (docs/security/operator-act-encoding.md). The integer key keeps journal order
-- across any future rebuild.

CREATE TABLE storage_settings_events (
    id INTEGER PRIMARY KEY,
    section TEXT NOT NULL CHECK (section IN ('backend', 'backup')),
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
    created_at INTEGER NOT NULL
);

CREATE TRIGGER storage_settings_events_settle_once
BEFORE UPDATE ON storage_settings_events
-- Nullable columns compare with explicit NULL tests rather than `IS NOT`
-- between two values, which Turso has mis-evaluated against NULL (cairn/9646).
WHEN OLD.outcome IS NOT NULL
    OR NEW.outcome IS NULL
    OR NEW.id <> OLD.id
    OR NEW.section <> OLD.section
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
