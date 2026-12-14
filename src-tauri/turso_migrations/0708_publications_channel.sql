-- lineage: private
-- A desktop release publishes on a channel (cairn/9253): `stable`, the public
-- latest release at plain X.Y.Z, or `dev`, an accepted dev release of main at
-- X.Y.(Z+1)-dev.N to the rolling `desktop-dev` prerelease. Every earlier row is
-- stable. The channel joins a publication's identity, only a desktop release
-- has a dev channel, and a stable desktop row never carries a prerelease.
ALTER TABLE publications ADD COLUMN channel TEXT NOT NULL DEFAULT 'stable' CHECK (channel IN ('stable', 'dev'));

DROP TRIGGER publications_identity_immutable;
CREATE TRIGGER publications_identity_immutable
BEFORE UPDATE OF id, project_id, kind, trigger, requested_by, force_targets_json, tool, mode, live_targets_json, act_id, version, start_key, channel, created_at
ON publications
BEGIN
    SELECT RAISE(ABORT, 'a publication''s identity is immutable');
END;

CREATE TRIGGER publications_dev_channel_desktop_only
BEFORE INSERT ON publications
WHEN NEW.channel = 'dev' AND NEW.kind <> 'desktopRelease'
BEGIN
    SELECT RAISE(ABORT, 'only a desktop release publishes on the dev channel');
END;
CREATE TRIGGER publications_stable_desktop_version
BEFORE INSERT ON publications
WHEN NEW.kind = 'desktopRelease' AND NEW.channel = 'stable' AND instr(NEW.version, '-') > 0
BEGIN
    SELECT RAISE(ABORT, 'a stable desktop release is plain X.Y.Z');
END;
