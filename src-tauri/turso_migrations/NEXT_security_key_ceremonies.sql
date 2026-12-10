-- lineage: private
-- cairn/8594: single-use security-key ceremonies, and the protected proof each
-- consumed operator-request ceremony settles with.
--
-- A ceremony is one physical key tap the runner issued a challenge for. Its id
-- is the random challenge id the signed material projection covers, and
-- client_data_hash is the runner-issued hash the key signs, salted by that id.
-- context_json holds only non-secret operation identity (the request the card
-- showed, or the enrollment stage): never a secret, a raw credential id or an
-- unsalted commitment. At most one ceremony is open per installation and
-- desktop operator credential, across every purpose; it lives at most 120 s and
-- leaves 'open' exactly once. No foreign key reaches the registry, so this file
-- and NEXT_security_keys apply in either order; key_id is the registry's
-- opaque reference. Both tables are refused to every generic read alongside the
-- registry.
CREATE TABLE security_key_ceremonies (
 id TEXT PRIMARY KEY CHECK(length(id) = 36 AND substr(id, 1, 4) = 'skc_'
  AND ltrim(substr(id, 5), '0123456789abcdef') = ''),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 purpose TEXT NOT NULL CHECK(purpose IN
  ('operator_request','enrollment_registration','enrollment_possession',
   'secret_slot_supply','secret_store')),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 context_json TEXT NOT NULL,
 state TEXT NOT NULL CHECK(state IN
  ('open','consumed','cancelled','failed','changed','expired','superseded')),
 created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
 expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms > created_at_ms
  AND expires_at_ms - created_at_ms <= 120000),
 settled_at_ms INTEGER,
 CHECK((state = 'open') = (settled_at_ms IS NULL))
);
CREATE UNIQUE INDEX security_key_ceremonies_one_open
 ON security_key_ceremonies(installation_id, credential_scope) WHERE state = 'open';
CREATE TRIGGER security_key_ceremonies_settle_once BEFORE UPDATE ON security_key_ceremonies
 WHEN OLD.state <> 'open' OR NEW.id IS NOT OLD.id
 OR NEW.installation_id IS NOT OLD.installation_id
 OR NEW.credential_scope IS NOT OLD.credential_scope OR NEW.purpose IS NOT OLD.purpose
 OR NEW.client_data_hash IS NOT OLD.client_data_hash OR NEW.context_json IS NOT OLD.context_json
 OR NEW.created_at_ms IS NOT OLD.created_at_ms OR NEW.expires_at_ms IS NOT OLD.expires_at_ms
 BEGIN SELECT RAISE(ABORT,'a security-key ceremony leaves open exactly once and its challenge never changes'); END;
CREATE TRIGGER security_key_ceremonies_consumed_in_time BEFORE UPDATE ON security_key_ceremonies
 WHEN NEW.state = 'consumed' AND NEW.settled_at_ms >= OLD.expires_at_ms
 BEGIN SELECT RAISE(ABORT,'an expired security-key ceremony cannot be consumed'); END;

-- What the runner checked for one consumed operator-request or secret-slot
-- supply ceremony: the key,
-- its algorithm, the counter applied, the issued hash and projection version,
-- and the authenticator data and signature it verified. No raw credential id.
-- Written in the transaction that consumes the ceremony and inserts the
-- acceptance, and never changed or deleted. A chained child acceptance has no
-- row of its own: its authority is its parent's proof.
CREATE TABLE security_key_proofs (
 ceremony_id TEXT PRIMARY KEY REFERENCES security_key_ceremonies(id),
 attempt_id TEXT NOT NULL UNIQUE,
 authorization_event_id TEXT NOT NULL UNIQUE,
 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 200),
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519')),
 protocol TEXT NOT NULL CHECK(protocol = 'ctap2'),
 user_verified INTEGER NOT NULL CHECK(user_verified IN (0, 1)),
 sign_count INTEGER NOT NULL CHECK(sign_count BETWEEN 0 AND 4294967295),
 -- The named encoding the signature covered (identity's SignedCoverage, as
 -- its tagged JSON): a material projection or a secret act, and its version.
 coverage_json TEXT NOT NULL CHECK(length(coverage_json) BETWEEN 2 AND 200),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 authenticator_data BLOB NOT NULL CHECK(typeof(authenticator_data) = 'blob'
  AND length(authenticator_data) = 37),
 signature BLOB NOT NULL CHECK(typeof(signature) = 'blob'
  AND length(signature) BETWEEN 1 AND 128),
 verified_at_ms INTEGER NOT NULL CHECK(verified_at_ms >= 0)
);
CREATE TRIGGER security_key_proofs_settle_consumed BEFORE INSERT ON security_key_proofs
 WHEN (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('operator_request','secret_slot_supply')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 BEGIN SELECT RAISE(ABORT,'a security-key proof settles only its consumed request ceremony''s issued challenge'); END;
CREATE TRIGGER security_key_proofs_no_update BEFORE UPDATE ON security_key_proofs
 BEGIN SELECT RAISE(ABORT,'a security-key proof is append-only'); END;
CREATE TRIGGER security_key_proofs_kept BEFORE DELETE ON security_key_proofs
 BEGIN SELECT RAISE(ABORT,'a security-key proof is kept to explain its acceptance'); END;

-- A sealed-store effect a key tap authorized: a secret_slot supply, or a
-- secret-store act (recovery-code issuance, reset, restore). The sealed store
-- is a file, not this database, so the effect is claimed here first: the
-- ceremony is consumed, the key's counter applied and this row inserted in one
-- transaction before the file is touched. A retry of the same ceremony finds
-- it consumed and never repeats the effect. outcome stays 'claimed' until the
-- runner learns how the effect ended (a slot supply settles it in the
-- transaction that binds the slot); a row left 'claimed' means the effect's
-- outcome is unknown, never that nothing happened. coverage_json names the
-- signed act (SignedCoverage). No secret, recovery code, backup digest or raw
-- credential id is stored.
CREATE TABLE security_key_effect_claims (
 ceremony_id TEXT PRIMARY KEY REFERENCES security_key_ceremonies(id),
 act TEXT NOT NULL CHECK(act IN
  ('secret_slot_supply','issue_recovery_code','reset','restore')),
 key_id TEXT NOT NULL CHECK(length(key_id) BETWEEN 1 AND 200),
 algorithm TEXT NOT NULL CHECK(algorithm IN ('es256','ed25519')),
 protocol TEXT NOT NULL CHECK(protocol = 'ctap2'),
 user_verified INTEGER NOT NULL CHECK(user_verified IN (0, 1)),
 sign_count INTEGER NOT NULL CHECK(sign_count BETWEEN 0 AND 4294967295),
 coverage_json TEXT NOT NULL CHECK(json_valid(coverage_json)),
 client_data_hash BLOB NOT NULL CHECK(typeof(client_data_hash) = 'blob'
  AND length(client_data_hash) = 32),
 authenticator_data BLOB NOT NULL CHECK(typeof(authenticator_data) = 'blob'
  AND length(authenticator_data) = 37),
 signature BLOB NOT NULL CHECK(typeof(signature) = 'blob'
  AND length(signature) BETWEEN 1 AND 128),
 claimed_at_ms INTEGER NOT NULL CHECK(claimed_at_ms >= 0),
 outcome TEXT NOT NULL CHECK(outcome IN ('claimed','done','refused')),
 settled_at_ms INTEGER,
 CHECK((outcome = 'claimed') = (settled_at_ms IS NULL))
);
CREATE TRIGGER security_key_effect_claims_claim_consumed BEFORE INSERT ON security_key_effect_claims
 WHEN NEW.outcome IS NOT 'claimed'
 OR (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('secret_slot_supply','secret_store')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim is written only for its consumed ceremony''s issued challenge'); END;
CREATE TRIGGER security_key_effect_claims_settle_once BEFORE UPDATE ON security_key_effect_claims
 WHEN OLD.outcome IS NOT 'claimed' OR NEW.outcome NOT IN ('done','refused')
 OR NEW.ceremony_id IS NOT OLD.ceremony_id OR NEW.act IS NOT OLD.act
 OR NEW.key_id IS NOT OLD.key_id OR NEW.algorithm IS NOT OLD.algorithm
 OR NEW.protocol IS NOT OLD.protocol OR NEW.user_verified IS NOT OLD.user_verified
 OR NEW.sign_count IS NOT OLD.sign_count OR NEW.coverage_json IS NOT OLD.coverage_json
 OR NEW.client_data_hash IS NOT OLD.client_data_hash
 OR NEW.authenticator_data IS NOT OLD.authenticator_data
 OR NEW.signature IS NOT OLD.signature OR NEW.claimed_at_ms IS NOT OLD.claimed_at_ms
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim settles its outcome once and its evidence never changes'); END;
CREATE TRIGGER security_key_effect_claims_kept BEFORE DELETE ON security_key_effect_claims
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim is kept to explain the effect it authorized'); END;
