-- lineage: private
-- rebuild-fk-off: Conserved(security_key_ceremonies)

-- Preserve existing ceremonies and the dependent proofs and claims.
DROP TRIGGER security_key_proofs_settle_consumed;
DROP TRIGGER security_key_effect_claims_claim_consumed;

CREATE TABLE security_key_ceremonies_new (
 id TEXT PRIMARY KEY CHECK(length(id) = 36 AND substr(id, 1, 4) = 'skc_'
  AND ltrim(substr(id, 5), '0123456789abcdef') = ''),
 installation_id TEXT NOT NULL CHECK(length(installation_id) BETWEEN 1 AND 200),
 credential_scope TEXT NOT NULL CHECK(length(credential_scope) BETWEEN 1 AND 200),
 purpose TEXT NOT NULL CHECK(purpose IN
  ('operator_request','enrollment_registration','enrollment_possession',
   'secret_slot_supply','secret_store','operator_act')),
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
INSERT INTO security_key_ceremonies_new (id, installation_id, credential_scope, purpose, client_data_hash, context_json, state, created_at_ms, expires_at_ms, settled_at_ms)
 SELECT id, installation_id, credential_scope, purpose, client_data_hash, context_json, state, created_at_ms, expires_at_ms, settled_at_ms FROM security_key_ceremonies;
DROP TABLE security_key_ceremonies;
ALTER TABLE security_key_ceremonies_new RENAME TO security_key_ceremonies;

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

CREATE TRIGGER security_key_proofs_settle_consumed BEFORE INSERT ON security_key_proofs
 WHEN (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('operator_request','secret_slot_supply')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 BEGIN SELECT RAISE(ABORT,'a security-key proof settles only its consumed request ceremony''s issued challenge'); END;
CREATE TRIGGER security_key_effect_claims_claim_consumed BEFORE INSERT ON security_key_effect_claims
 WHEN NEW.outcome IS NOT 'claimed'
 OR (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('secret_slot_supply','secret_store')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 BEGIN SELECT RAISE(ABORT,'a sealed-effect claim is written only for its consumed ceremony''s issued challenge'); END;
