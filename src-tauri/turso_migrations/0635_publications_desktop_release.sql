-- lineage: private
-- rebuild-fk-off: Conserved(publications), Conserved(publication_legs)
-- Desktop releases publish from the fleet (cairn/8846): `desktopRelease` is a
-- third publication kind, started only by the operator's accepted bump or
-- release (trigger `accepted`), bound to the accepting act and the release
-- version, and laying out `tag` and `mirror` legs beside the existing ones.
-- The kind, trigger and leg CHECKs cannot be widened in place, so both tables
-- are rebuilt with every column they have gained (0455's leg mode and live
-- targets), the recent index, and every trigger as 0455 and 0513 last stated
-- it. The identity trigger now also covers act_id and version.
CREATE TABLE publications_rebuilt (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('executor', 'toolPin', 'desktopRelease')),
    -- The commit the publication builds; resolved when the publication starts.
    "commit" TEXT,
    protocol INTEGER,
    trigger TEXT NOT NULL CHECK (trigger IN ('merge', 'heartbeat', 'manual', 'accepted')),
    requested_by TEXT,
    force_targets_json TEXT NOT NULL DEFAULT '[]',
    tool TEXT,
    -- The pure plan's output, verbatim.
    plan_json TEXT,
    mode TEXT NOT NULL CHECK (mode IN ('shadow', 'live')),
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'settled')),
    summary TEXT,
    created_at INTEGER NOT NULL,
    ended_at INTEGER,
    -- The project's publish.liveTargets as the publication's commit declared
    -- them when it started.
    live_targets_json TEXT NOT NULL DEFAULT '[]',
    -- A desktop release's accepting operator request attempt, and the X.Y.Z
    -- version it publishes.
    act_id TEXT,
    version TEXT,
    -- The accepted effect that started it (a request attempt's chain slot or
    -- declared action), unique, so replaying that effect finds this row rather
    -- than starting another. A runner re-queue's row has none.
    start_key TEXT,
    CHECK ((state = 'settled') = (ended_at IS NOT NULL)),
    CHECK (kind <> 'toolPin' OR tool IS NOT NULL),
    CHECK (kind <> 'desktopRelease' OR (act_id IS NOT NULL AND version IS NOT NULL AND trigger = 'accepted'))
);
INSERT INTO publications_rebuilt
    (id, project_id, kind, "commit", protocol, trigger, requested_by, force_targets_json, tool,
     plan_json, mode, state, summary, created_at, ended_at, live_targets_json)
SELECT id, project_id, kind, "commit", protocol, trigger, requested_by, force_targets_json, tool,
       plan_json, mode, state, summary, created_at, ended_at, live_targets_json
  FROM publications;

CREATE TABLE publication_legs_rebuilt (
    publication_id TEXT NOT NULL REFERENCES publications(id),
    target TEXT NOT NULL,
    leg TEXT NOT NULL CHECK (leg IN ('plan', 'tag', 'build', 'sign', 'publish', 'mirror', 'combine', 'verify')),
    seq INTEGER NOT NULL,
    -- A placement target's public name, once placement answered.
    builder TEXT,
    builder_kind TEXT NOT NULL CHECK (builder_kind IN ('fleet', 'hosted')),
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'deferred', 'refused')),
    reason TEXT,
    started_at INTEGER,
    ended_at INTEGER,
    assets_json TEXT NOT NULL DEFAULT '[]',
    -- A release URL or S3 URI; always NULL for a shadow leg.
    artifact_location TEXT,
    signer_json TEXT,
    verifier_json TEXT,
    build_jobs_json TEXT,
    log_ref TEXT,
    request_id TEXT,
    mode TEXT NOT NULL DEFAULT 'shadow' CHECK (mode IN ('shadow', 'live')),
    PRIMARY KEY (publication_id, target, leg),
    CHECK (state NOT IN ('deferred', 'refused', 'failed') OR reason IS NOT NULL),
    CHECK ((state IN ('succeeded', 'failed', 'deferred', 'refused')) = (ended_at IS NOT NULL))
);
INSERT INTO publication_legs_rebuilt
    (publication_id, target, leg, seq, builder, builder_kind, state, reason, started_at, ended_at,
     assets_json, artifact_location, signer_json, verifier_json, build_jobs_json, log_ref,
     request_id, mode)
SELECT publication_id, target, leg, seq, builder, builder_kind, state, reason, started_at, ended_at,
       assets_json, artifact_location, signer_json, verifier_json, build_jobs_json, log_ref,
       request_id, mode
  FROM publication_legs;

DROP TRIGGER publication_legs_terminal_immutable;
DROP TRIGGER publication_legs_mode_immutable;
DROP TRIGGER publication_legs_shadow_never_uploads_insert;
DROP TRIGGER publication_legs_shadow_never_uploads_update;
DROP TRIGGER publications_settled_immutable;
DROP TRIGGER publications_identity_immutable;
DROP TABLE publication_legs;
DROP TABLE publications;
ALTER TABLE publications_rebuilt RENAME TO publications;
ALTER TABLE publication_legs_rebuilt RENAME TO publication_legs;

CREATE INDEX idx_publications_recent ON publications(project_id, created_at DESC, id DESC);
CREATE UNIQUE INDEX idx_publications_start_key ON publications(start_key) WHERE start_key IS NOT NULL;

-- A terminal row is a record, not a state: it never moves again.
CREATE TRIGGER publication_legs_terminal_immutable
BEFORE UPDATE ON publication_legs
WHEN OLD.state IN ('succeeded', 'failed', 'deferred', 'refused')
BEGIN
    SELECT RAISE(ABORT, 'a settled publication leg is immutable');
END;
CREATE TRIGGER publication_legs_mode_immutable
BEFORE UPDATE OF mode ON publication_legs
WHEN NEW.mode <> OLD.mode
BEGIN
    SELECT RAISE(ABORT, 'a publication leg''s mode is immutable');
END;
-- A shadow leg uploads nothing, even inside a live publication.
CREATE TRIGGER publication_legs_shadow_never_uploads_insert
BEFORE INSERT ON publication_legs
WHEN NEW.artifact_location IS NOT NULL AND NEW.mode = 'shadow'
BEGIN
    SELECT RAISE(ABORT, 'a shadow leg never uploads');
END;
CREATE TRIGGER publication_legs_shadow_never_uploads_update
BEFORE UPDATE OF artifact_location ON publication_legs
WHEN NEW.artifact_location IS NOT NULL AND NEW.mode = 'shadow'
BEGIN
    SELECT RAISE(ABORT, 'a shadow leg never uploads');
END;
CREATE TRIGGER publications_settled_immutable
BEFORE UPDATE ON publications
WHEN OLD.state = 'settled'
BEGIN
    SELECT RAISE(ABORT, 'a settled publication is immutable');
END;
CREATE TRIGGER publications_identity_immutable
BEFORE UPDATE OF id, project_id, kind, trigger, requested_by, force_targets_json, tool, mode, live_targets_json, act_id, version, start_key, created_at
ON publications
BEGIN
    SELECT RAISE(ABORT, 'a publication''s identity is immutable');
END;
