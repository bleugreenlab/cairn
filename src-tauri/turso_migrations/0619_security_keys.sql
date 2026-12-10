-- lineage: private
-- cairn/8594: the protected local registry of security keys enrolled for
-- operator approvals, and the journal of their enrollment and revocation.
--
-- Scoped to this desktop installation and its operator credential, never to a
-- project or synced settings. credential_id is the authenticator's raw
-- credential id, which for a nonresident key can wrap private-key material;
-- public_key_cose is the canonical COSE key the shared decoder writes. Neither
-- leaves storage through a generic surface: both tables are refused to every
-- ad hoc and row-engine read (storage::PROTECTED_TABLES), never indexed for
-- search, and never copied into a preview seed. Attestation is captured, not
-- verified. A key moves pending -> active -> revoked only; a revoked row is a
-- tombstone that never changes and is never deleted, so old acceptances stay
-- explicable and its credential can never be enrolled again in its scope.
CREATE TABLE security_keys (
 id TEXT PRIMARY KEY CHECK(length(id) = 48 AND substr(id, 1, 16) = 'security-key:sk_'
  AND ltrim(substr(id, 17), '0123456789abcdef') = ''),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 label TEXT NOT NULL CHECK(length(label) BETWEEN 1 AND 64),
 credential_id BLOB NOT NULL CHECK(typeof(credential_id) = 'blob'
  AND length(credential_id) BETWEEN 1 AND 1023),
 public_key_cose BLOB NOT NULL CHECK(typeof(public_key_cose) = 'blob'
  AND length(public_key_cose) BETWEEN 1 AND 128),
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519')),
 rp_id TEXT NOT NULL CHECK(length(rp_id) BETWEEN 1 AND 253),
 -- The highest nonzero signature counter seen; 0 until a key reports one.
 sign_count INTEGER NOT NULL CHECK(sign_count BETWEEN 0 AND 4294967295),
 attestation_format TEXT NOT NULL CHECK(length(attestation_format) BETWEEN 1 AND 32),
 aaguid BLOB NOT NULL CHECK(typeof(aaguid) = 'blob' AND length(aaguid) = 16),
 attestation_chain_sha256 BLOB CHECK(attestation_chain_sha256 IS NULL
  OR (typeof(attestation_chain_sha256) = 'blob' AND length(attestation_chain_sha256) = 32)),
 state TEXT NOT NULL CHECK(state IN ('pending','active','revoked')),
 created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
 activated_at_ms INTEGER,
 revoked_at_ms INTEGER,
 last_used_at_ms INTEGER,
 CHECK((state = 'pending') = (activated_at_ms IS NULL)),
 CHECK((state = 'revoked') = (revoked_at_ms IS NOT NULL))
);
-- One enrollment per raw credential in a scope, across every state.
CREATE UNIQUE INDEX security_keys_credential
 ON security_keys(installation_id, credential_scope, credential_id);
CREATE INDEX security_keys_scope
 ON security_keys(installation_id, credential_scope, created_at_ms);
CREATE TRIGGER security_keys_material_immutable BEFORE UPDATE ON security_keys
 WHEN NEW.id IS NOT OLD.id OR NEW.installation_id IS NOT OLD.installation_id
 OR NEW.credential_scope IS NOT OLD.credential_scope OR NEW.credential_id IS NOT OLD.credential_id
 OR NEW.public_key_cose IS NOT OLD.public_key_cose OR NEW.algorithm IS NOT OLD.algorithm
 OR NEW.rp_id IS NOT OLD.rp_id OR NEW.attestation_format IS NOT OLD.attestation_format
 OR NEW.aaguid IS NOT OLD.aaguid OR NEW.attestation_chain_sha256 IS NOT OLD.attestation_chain_sha256
 OR NEW.created_at_ms IS NOT OLD.created_at_ms
 BEGIN SELECT RAISE(ABORT,'a security key''s identity and material are immutable'); END;
CREATE TRIGGER security_keys_state_forward BEFORE UPDATE ON security_keys
 WHEN OLD.state = 'revoked'
 OR (NEW.state IS NOT OLD.state AND NOT ((OLD.state = 'pending' AND NEW.state = 'active')
  OR (OLD.state = 'active' AND NEW.state = 'revoked')))
 OR (OLD.activated_at_ms IS NOT NULL AND NEW.activated_at_ms IS NOT OLD.activated_at_ms)
 BEGIN SELECT RAISE(ABORT,'a security key moves only from pending to active to revoked, and a revoked key never changes'); END;
CREATE TRIGGER security_keys_counter_monotonic BEFORE UPDATE ON security_keys
 WHEN NEW.sign_count < OLD.sign_count
 BEGIN SELECT RAISE(ABORT,'a security key''s signature counter never decreases'); END;
CREATE TRIGGER security_keys_tombstones_kept BEFORE DELETE ON security_keys
 WHEN OLD.state <> 'pending'
 BEGIN SELECT RAISE(ABORT,'an enrolled security key is kept as a tombstone'); END;

-- Who enrolled or revoked each key, written in the same transaction as the
-- state change. principal_json and appearance_json are the typed attribution
-- its storage module validates on write and on read; no key material.
CREATE TABLE security_key_events (
 id TEXT PRIMARY KEY,
 key_id TEXT NOT NULL REFERENCES security_keys(id),
 act TEXT NOT NULL CHECK(act IN ('enrolled','revoked')),
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 at_ms INTEGER NOT NULL CHECK(at_ms >= 0)
);
CREATE UNIQUE INDEX security_key_events_once ON security_key_events(key_id, act);
CREATE TRIGGER security_key_events_no_update BEFORE UPDATE ON security_key_events
 BEGIN SELECT RAISE(ABORT,'the security key journal is append-only'); END;
CREATE TRIGGER security_key_events_no_delete BEFORE DELETE ON security_key_events
 BEGIN SELECT RAISE(ABORT,'the security key journal is append-only'); END;
