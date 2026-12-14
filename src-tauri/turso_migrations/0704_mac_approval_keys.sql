-- lineage: private
-- rebuild-fk-off: Conserved(security_keys), Conserved(security_key_events), Conserved(security_key_ceremonies), Conserved(security_key_proofs), Conserved(security_key_effect_claims)

-- cairn/9056: the Mac Secure Enclave approval key joins the protected
-- security-key registry as a second kind, a third signer into the same
-- ceremonies, and a 72-hour forced-removal cooldown for a lost key.
--
-- A 'mac_enclave' key is a P-256 and ML-DSA-65 pair generated together in the
-- Mac's Secure Enclave: public_key_cose holds the P-256 half as the shared COSE
-- decoder writes it, public_key_mldsa65 the 1952-byte ML-DSA-65 half, and
-- credential_id a random 16-byte handle (the Enclave has no credential id). It
-- keeps no counter. At most one is active per installation and operator
-- credential. Every table stays refused to generic reads (PROTECTED_TABLES).

CREATE TABLE security_keys_new (
 id TEXT PRIMARY KEY,
 kind TEXT NOT NULL CHECK(kind IN ('fido2','mac_enclave')),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 label TEXT NOT NULL CHECK(length(label) BETWEEN 1 AND 64),
 credential_id BLOB NOT NULL CHECK(typeof(credential_id) = 'blob'
  AND length(credential_id) BETWEEN 1 AND 1023),
 public_key_cose BLOB NOT NULL CHECK(typeof(public_key_cose) = 'blob'
  AND length(public_key_cose) BETWEEN 1 AND 128),
 public_key_mldsa65 BLOB,
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519','p256_mldsa65')),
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
 CHECK((state = 'revoked') = (revoked_at_ms IS NOT NULL)),
 CHECK((kind = 'fido2' AND length(id) = 48 AND substr(id, 1, 16) = 'security-key:sk_'
   AND ltrim(substr(id, 17), '0123456789abcdef') = ''
   AND algorithm IN ('es256','ed25519') AND public_key_mldsa65 IS NULL)
  OR (kind = 'mac_enclave' AND length(id) = 43 AND substr(id, 1, 11) = 'mac-key:mk_'
   AND ltrim(substr(id, 12), '0123456789abcdef') = ''
   AND algorithm = 'p256_mldsa65' AND typeof(public_key_mldsa65) = 'blob'
   AND length(public_key_mldsa65) = 1952 AND length(credential_id) = 16
   AND sign_count = 0 AND state <> 'pending'))
);
INSERT INTO security_keys_new (id, kind, installation_id, credential_scope, label, credential_id,
 public_key_cose, public_key_mldsa65, algorithm, rp_id, sign_count, attestation_format, aaguid,
 attestation_chain_sha256, state, created_at_ms, activated_at_ms, revoked_at_ms, last_used_at_ms)
 SELECT id, 'fido2', installation_id, credential_scope, label, credential_id, public_key_cose,
 NULL, algorithm, rp_id, sign_count, attestation_format, aaguid, attestation_chain_sha256, state,
 created_at_ms, activated_at_ms, revoked_at_ms, last_used_at_ms FROM security_keys;

-- Enrollment, revocation, and a Mac key's forced-removal lifecycle. A key is
-- enrolled once ('enrolled', or 'mac_key_enrolled_unvouched' for a first Mac
-- key admitted on a device-owner check alone), revoked once, and may have its
-- forced removal requested and cancelled more than once.
CREATE TABLE security_key_events_new (
 id TEXT PRIMARY KEY,
 key_id TEXT NOT NULL REFERENCES security_keys(id),
 act TEXT NOT NULL CHECK(act IN ('enrolled','revoked','mac_key_enrolled_unvouched',
  'forced_removal_requested','forced_removal_cancelled','forced_removal_completed')),
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 at_ms INTEGER NOT NULL CHECK(at_ms >= 0)
);
INSERT INTO security_key_events_new (id, key_id, act, principal_json, appearance_json, at_ms)
 SELECT id, key_id, act, principal_json, appearance_json, at_ms FROM security_key_events;

-- signer names which kind of key must answer the ceremony; key_id binds a Mac
-- key ceremony to the one key it was issued for (for an enrollment, the id
-- minted for the key about to be created).
CREATE TABLE security_key_ceremonies_new (
 id TEXT PRIMARY KEY CHECK(length(id) = 36 AND substr(id, 1, 4) = 'skc_'
  AND ltrim(substr(id, 5), '0123456789abcdef') = ''),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 purpose TEXT NOT NULL CHECK(purpose IN
  ('operator_request','enrollment_registration','enrollment_possession',
   'secret_slot_supply','secret_store','operator_act','mac_key_enrollment')),
 signer TEXT NOT NULL CHECK(signer IN ('security_key','mac_key')),
 key_id TEXT CHECK(key_id IS NULL OR length(key_id) BETWEEN 1 AND 200),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 context_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN
  ('open','consumed','cancelled','failed','changed','expired','superseded')),
 created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
 expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms > created_at_ms
  AND expires_at_ms - created_at_ms <= 120000),
 settled_at_ms INTEGER,
 CHECK((state = 'open') = (settled_at_ms IS NULL)),
 CHECK((signer = 'mac_key') = (key_id IS NOT NULL)),
 CHECK(purpose NOT IN ('enrollment_registration','enrollment_possession') OR signer = 'security_key'),
 CHECK(purpose <> 'mac_key_enrollment' OR signer = 'mac_key')
);
INSERT INTO security_key_ceremonies_new (id, installation_id, credential_scope, purpose, signer,
 key_id, client_data_hash, context_json, state, created_at_ms, expires_at_ms, settled_at_ms)
 SELECT id, installation_id, credential_scope, purpose, 'security_key', NULL, client_data_hash,
 context_json, state, created_at_ms, expires_at_ms, settled_at_ms FROM security_key_ceremonies;

-- A Mac key proof records protocol 'mac_enclave', algorithm 'p256_mldsa65',
-- no authenticator data, the DER P-256 signature in signature and the ML-DSA-65
-- signature in pq_signature. user_verified is 1: macOS `.userPresence` is
-- Touch ID or the password, and does not say which.
CREATE TABLE security_key_proofs_new (
 ceremony_id TEXT PRIMARY KEY REFERENCES security_key_ceremonies(id),
 attempt_id TEXT NOT NULL UNIQUE,
 authorization_event_id TEXT NOT NULL UNIQUE,
 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 200),
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519','p256_mldsa65')),
 protocol TEXT NOT NULL CHECK(protocol IN ('ctap2','mac_enclave')),
 user_verified INTEGER NOT NULL CHECK(user_verified IN (0, 1)),
 sign_count INTEGER NOT NULL CHECK(sign_count BETWEEN 0 AND 4294967295),
 coverage_json TEXT NOT NULL CHECK(length(coverage_json) BETWEEN 2 AND 200),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 authenticator_data BLOB NOT NULL CHECK(typeof(authenticator_data) = 'blob'),
 signature BLOB NOT NULL CHECK(typeof(signature) = 'blob'
  AND length(signature) BETWEEN 1 AND 128),
 pq_signature BLOB,
 verified_at_ms INTEGER NOT NULL CHECK(verified_at_ms >= 0),
 CHECK((protocol = 'ctap2' AND algorithm IN ('es256','ed25519')
   AND length(authenticator_data) = 37 AND pq_signature IS NULL)
  OR (protocol = 'mac_enclave' AND algorithm = 'p256_mldsa65' AND length(authenticator_data) = 0
   AND typeof(pq_signature) = 'blob' AND length(pq_signature) = 3309
   AND sign_count = 0 AND user_verified = 1))
);
INSERT INTO security_key_proofs_new (ceremony_id, attempt_id, authorization_event_id, key_id,
 algorithm, protocol, user_verified, sign_count, coverage_json, client_data_hash,
 authenticator_data, signature, pq_signature, verified_at_ms)
 SELECT ceremony_id, attempt_id, authorization_event_id, key_id, algorithm, protocol,
 user_verified, sign_count, coverage_json, client_data_hash, authenticator_data, signature, NULL,
 verified_at_ms FROM security_key_proofs;

CREATE TABLE security_key_effect_claims_new (
 ceremony_id TEXT PRIMARY KEY REFERENCES security_key_ceremonies(id),
 act TEXT NOT NULL CHECK(act IN
  ('secret_slot_supply','issue_recovery_code','reset','restore')),
 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 200),
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519','p256_mldsa65')),
 protocol TEXT NOT NULL CHECK(protocol IN ('ctap2','mac_enclave')),
 user_verified INTEGER NOT NULL CHECK(user_verified IN (0, 1)),
 sign_count INTEGER NOT NULL CHECK(sign_count BETWEEN 0 AND 4294967295),
 coverage_json TEXT NOT NULL CHECK(json_valid(coverage_json)),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 authenticator_data BLOB NOT NULL CHECK(typeof(authenticator_data) = 'blob'),
 signature BLOB NOT NULL CHECK(typeof(signature) = 'blob'
  AND length(signature) BETWEEN 1 AND 128),
 pq_signature BLOB,
 claimed_at_ms INTEGER NOT NULL CHECK(claimed_at_ms >= 0),
 outcome TEXT NOT NULL CHECK(outcome IN ('claimed','done','refused')),
 settled_at_ms INTEGER,
 CHECK((outcome = 'claimed') = (settled_at_ms IS NULL)),
 CHECK((protocol = 'ctap2' AND algorithm IN ('es256','ed25519')
   AND length(authenticator_data) = 37 AND pq_signature IS NULL)
  OR (protocol = 'mac_enclave' AND algorithm = 'p256_mldsa65' AND length(authenticator_data) = 0
   AND typeof(pq_signature) = 'blob' AND length(pq_signature) = 3309
   AND sign_count = 0 AND user_verified = 1))
);
INSERT INTO security_key_effect_claims_new (ceremony_id, act, key_id, algorithm, protocol,
 user_verified, sign_count, coverage_json, client_data_hash, authenticator_data, signature,
 pq_signature, claimed_at_ms, outcome, settled_at_ms)
 SELECT ceremony_id, act, key_id, algorithm, protocol, user_verified, sign_count, coverage_json,
 client_data_hash, authenticator_data, signature, NULL, claimed_at_ms, outcome, settled_at_ms
 FROM security_key_effect_claims;

DROP TABLE security_key_effect_claims;
DROP TABLE security_key_proofs;
DROP TABLE security_key_ceremonies;
DROP TABLE security_key_events;
DROP TABLE security_keys;
ALTER TABLE security_keys_new RENAME TO security_keys;
ALTER TABLE security_key_events_new RENAME TO security_key_events;
ALTER TABLE security_key_ceremonies_new RENAME TO security_key_ceremonies;
ALTER TABLE security_key_proofs_new RENAME TO security_key_proofs;
ALTER TABLE security_key_effect_claims_new RENAME TO security_key_effect_claims;

CREATE UNIQUE INDEX security_keys_credential
 ON security_keys(installation_id, credential_scope, credential_id);
CREATE INDEX security_keys_scope
 ON security_keys(installation_id, credential_scope, created_at_ms);
CREATE UNIQUE INDEX security_keys_one_active_mac_key
 ON security_keys(installation_id, credential_scope) WHERE kind = 'mac_enclave' AND state = 'active';
CREATE TRIGGER security_keys_material_immutable BEFORE UPDATE ON security_keys
 WHEN NEW.id IS NOT OLD.id OR NEW.kind IS NOT OLD.kind OR NEW.installation_id IS NOT OLD.installation_id
 OR NEW.credential_scope IS NOT OLD.credential_scope OR NEW.credential_id IS NOT OLD.credential_id
 OR NEW.public_key_cose IS NOT OLD.public_key_cose OR NEW.public_key_mldsa65 IS NOT OLD.public_key_mldsa65
 OR NEW.algorithm IS NOT OLD.algorithm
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

CREATE UNIQUE INDEX security_key_events_enrolled_once ON security_key_events(key_id)
 WHERE act IN ('enrolled','mac_key_enrolled_unvouched');
CREATE UNIQUE INDEX security_key_events_once ON security_key_events(key_id, act)
 WHERE act IN ('revoked','forced_removal_completed');
CREATE TRIGGER security_key_events_no_update BEFORE UPDATE ON security_key_events
 BEGIN SELECT RAISE(ABORT,'the security key journal is append-only'); END;
CREATE TRIGGER security_key_events_no_delete BEFORE DELETE ON security_key_events
 BEGIN SELECT RAISE(ABORT,'the security key journal is append-only'); END;

CREATE UNIQUE INDEX security_key_ceremonies_one_open
 ON security_key_ceremonies(installation_id, credential_scope) WHERE state = 'open';
CREATE TRIGGER security_key_ceremonies_settle_once BEFORE UPDATE ON security_key_ceremonies
 WHEN OLD.state <> 'open' OR NEW.id IS NOT OLD.id
 OR NEW.installation_id IS NOT OLD.installation_id
 OR NEW.credential_scope IS NOT OLD.credential_scope OR NEW.purpose IS NOT OLD.purpose
 OR NEW.signer IS NOT OLD.signer OR NEW.key_id IS NOT OLD.key_id
 OR NEW.client_data_hash IS NOT OLD.client_data_hash OR NEW.context_json IS NOT OLD.context_json
 OR NEW.created_at_ms IS NOT OLD.created_at_ms OR NEW.expires_at_ms IS NOT OLD.expires_at_ms
 BEGIN SELECT RAISE(ABORT,'a security-key ceremony leaves open exactly once and its challenge never changes'); END;
CREATE TRIGGER security_key_ceremonies_consumed_in_time BEFORE UPDATE ON security_key_ceremonies
 WHEN NEW.state = 'consumed' AND NEW.settled_at_ms >= OLD.expires_at_ms
 BEGIN SELECT RAISE(ABORT,'an expired security-key ceremony cannot be consumed'); END;

-- A proof or claim settles only its consumed ceremony's issued challenge, and
-- only with the kind of key the ceremony named.
CREATE TRIGGER security_key_proofs_settle_consumed BEFORE INSERT ON security_key_proofs
 WHEN (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('operator_request','secret_slot_supply')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 OR (SELECT signer FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT (CASE NEW.protocol WHEN 'mac_enclave' THEN 'mac_key' ELSE 'security_key' END)
 BEGIN SELECT RAISE(ABORT,'a security-key proof settles only its consumed request ceremony''s issued challenge'); END;
CREATE TRIGGER security_key_proofs_no_update BEFORE UPDATE ON security_key_proofs
 BEGIN SELECT RAISE(ABORT,'a security-key proof is append-only'); END;
CREATE TRIGGER security_key_proofs_kept BEFORE DELETE ON security_key_proofs
 BEGIN SELECT RAISE(ABORT,'a security-key proof is kept to explain its acceptance'); END;

CREATE TRIGGER security_key_effect_claims_claim_consumed BEFORE INSERT ON security_key_effect_claims
 WHEN NEW.outcome IS NOT 'claimed'
 OR (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('secret_slot_supply','secret_store')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 OR (SELECT signer FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT (CASE NEW.protocol WHEN 'mac_enclave' THEN 'mac_key' ELSE 'security_key' END)
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim is written only for its consumed ceremony''s issued challenge'); END;
CREATE TRIGGER security_key_effect_claims_settle_once BEFORE UPDATE ON security_key_effect_claims
 WHEN OLD.outcome IS NOT 'claimed' OR NEW.outcome NOT IN ('done','refused')
 OR NEW.ceremony_id IS NOT OLD.ceremony_id OR NEW.act IS NOT OLD.act
 OR NEW.key_id IS NOT OLD.key_id OR NEW.algorithm IS NOT OLD.algorithm
 OR NEW.protocol IS NOT OLD.protocol OR NEW.user_verified IS NOT OLD.user_verified
 OR NEW.sign_count IS NOT OLD.sign_count OR NEW.coverage_json IS NOT OLD.coverage_json
 OR NEW.client_data_hash IS NOT OLD.client_data_hash
 OR NEW.authenticator_data IS NOT OLD.authenticator_data
 OR NEW.signature IS NOT OLD.signature OR NEW.pq_signature IS NOT OLD.pq_signature
 OR NEW.claimed_at_ms IS NOT OLD.claimed_at_ms
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim settles its outcome once and its evidence never changes'); END;
CREATE TRIGGER security_key_effect_claims_kept BEFORE DELETE ON security_key_effect_claims
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim is kept to explain the effect it authorized'); END;

-- A forced removal of a Mac key whose holder can no longer sign: requested on
-- a device-owner check alone, it takes effect only 72 hours later on the
-- runner's clock, and any signature from the key or an enrolled security key
-- cancels it first. The interval is fixed by the schema; no caller supplies it.
CREATE TABLE mac_key_forced_removals (
 id TEXT PRIMARY KEY CHECK(length(id) = 36 AND substr(id, 1, 4) = 'mfr_'
  AND ltrim(substr(id, 5), '0123456789abcdef') = ''),
 key_id TEXT NOT NULL REFERENCES security_keys(id),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 requested_at_ms INTEGER NOT NULL CHECK(requested_at_ms >= 0),
 effective_at_ms INTEGER NOT NULL CHECK(effective_at_ms - requested_at_ms = 259200000),
 state TEXT NOT NULL CHECK(state IN ('pending','cancelled','completed')),
 settled_at_ms INTEGER,
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 CHECK((state = 'pending') = (settled_at_ms IS NULL))
);
CREATE UNIQUE INDEX mac_key_forced_removals_one_pending
 ON mac_key_forced_removals(key_id) WHERE state = 'pending';
CREATE TRIGGER mac_key_forced_removals_settle_once BEFORE UPDATE ON mac_key_forced_removals
 WHEN OLD.state <> 'pending' OR NEW.id IS NOT OLD.id OR NEW.key_id IS NOT OLD.key_id
 OR NEW.installation_id IS NOT OLD.installation_id
 OR NEW.credential_scope IS NOT OLD.credential_scope
 OR NEW.requested_at_ms IS NOT OLD.requested_at_ms OR NEW.effective_at_ms IS NOT OLD.effective_at_ms
 OR NEW.principal_json IS NOT OLD.principal_json OR NEW.appearance_json IS NOT OLD.appearance_json
 OR (NEW.state = 'completed' AND NEW.settled_at_ms < OLD.effective_at_ms)
 BEGIN SELECT RAISE(ABORT,'a forced removal settles once, completes only when due, and its request never changes'); END;
CREATE TRIGGER mac_key_forced_removals_kept BEFORE DELETE ON mac_key_forced_removals
 BEGIN SELECT RAISE(ABORT,'a forced removal is kept to explain the revocation it caused'); END;
