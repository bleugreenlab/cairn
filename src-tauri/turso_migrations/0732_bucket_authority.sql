-- lineage: private
-- rebuild-fk-off: Conserved(authorization_events)
-- cairn/9600: bucket authority.
--
-- A grant a thread delegates names the thread that delegated it, so closing
-- the thread ends it; `holder_key` (0699) is now filled for every holder-bound
-- grant, so resolving an issue ends the grants its runs hold. A grant ended
-- because what it depended on ended is lapsed rather than revoked, and either
-- ending records why and, when a person or agent ended it, who.
ALTER TABLE authority_grants ADD COLUMN issuer_thread_id TEXT;
ALTER TABLE authority_grants ADD COLUMN lapsed_at INTEGER;
ALTER TABLE authority_grants ADD COLUMN ended_reason TEXT;
ALTER TABLE authority_grants ADD COLUMN ended_by_principal_json TEXT;
ALTER TABLE authority_grants ADD COLUMN ended_by_appearance_json TEXT;
CREATE INDEX idx_authority_grants_issuer_thread
  ON authority_grants(issuer_thread_id) WHERE issuer_thread_id IS NOT NULL;
CREATE INDEX idx_authority_grants_holder
  ON authority_grants(workspace_id, holder_key) WHERE holder_key IS NOT NULL;
-- One live delegation per thread, holder and scope: two delegations that
-- commit concurrently cannot both leave a live set.
CREATE UNIQUE INDEX idx_authority_grants_one_live_delegation
  ON authority_grants(holder_key, issuer_thread_id, scope_key)
  WHERE issuer_thread_id IS NOT NULL AND revoked_at IS NULL
    AND lapsed_at IS NULL AND consumed_at IS NULL;

-- The journal's mutation becomes optional (a read states none), and a grant's
-- delegation, revocation and lapse become journal outcomes. Neither CHECK can
-- change in place, so the journal is rebuilt as 0395 and 0688 left it: every
-- column and row carried across with its rowid, in rowid order, since the
-- listings break `decided_at` ties by rowid. Its indexes are recreated, the
-- append-only triggers last, and `request_attempts` and
-- `request_attempt_edges` still reference it by id.
CREATE TABLE authorization_events_rebuilt (
 id TEXT PRIMARY KEY, scope_key TEXT NOT NULL, place_kind TEXT NOT NULL,
 action TEXT NOT NULL, scope_json TEXT NOT NULL,
 mutation TEXT CHECK(mutation IS NULL OR mutation IN ('create','update','delete')),
 summary TEXT NOT NULL,
 outcome TEXT NOT NULL CHECK(outcome IN ('allowed_by_grant','approval_required','forbidden','direct','request_accepted','grant_delegated','grant_revoked','grant_lapsed')),
 reason TEXT NOT NULL, principal_json TEXT NOT NULL, audience_json TEXT NOT NULL,
 workspace_id TEXT NOT NULL, run_id TEXT, request_uri TEXT, grant_id TEXT,
 decided_at INTEGER NOT NULL, actor_principal_json TEXT, appearance_snapshot_json TEXT,
 request_acceptance_json TEXT, slot_use_json TEXT,
 CHECK(outcome != 'request_accepted' OR (request_acceptance_json IS NOT NULL
 AND actor_principal_json IS NOT NULL AND appearance_snapshot_json IS NOT NULL AND grant_id IS NULL))
);
INSERT INTO authorization_events_rebuilt
 (rowid,id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,
 principal_json,audience_json,workspace_id,run_id,request_uri,grant_id,decided_at,
 actor_principal_json,appearance_snapshot_json,request_acceptance_json,slot_use_json)
SELECT rowid,id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,
 principal_json,audience_json,workspace_id,run_id,request_uri,grant_id,decided_at,
 actor_principal_json,appearance_snapshot_json,request_acceptance_json,slot_use_json
 FROM authorization_events ORDER BY rowid;
DROP TABLE authorization_events;
ALTER TABLE authorization_events_rebuilt RENAME TO authorization_events;
CREATE INDEX idx_authorization_events_scope ON authorization_events(workspace_id,scope_key,decided_at DESC);
CREATE INDEX idx_authorization_events_grant ON authorization_events(grant_id);
CREATE INDEX idx_authorization_events_actor ON authorization_events(workspace_id,actor_principal_json,decided_at DESC);
CREATE TRIGGER authorization_events_no_update BEFORE UPDATE ON authorization_events
 BEGIN SELECT RAISE(ABORT,'authorization journal is append-only'); END;
CREATE TRIGGER authorization_events_no_delete BEFORE DELETE ON authorization_events
 BEGIN SELECT RAISE(ABORT,'authorization journal is append-only'); END;

-- An answered permission names the response turn its answer minted or
-- joined. Boot recovers an authority card's answer only into that turn, so an
-- earlier card the same turn answered inline (which minted none) never drives
-- the successor a later call's answer minted.
ALTER TABLE permission_requests ADD COLUMN successor_turn_id TEXT;
