-- lineage: private

-- An operator act may keep its proof, so a later step on another machine can
-- check the signature again instead of trusting a file. Moving this
-- installation does. client_data_hash is the act's hash; a remote client's
-- signature covers the envelope rebuilt from the ceremony's own remote columns.
DROP TRIGGER security_key_proofs_settle_consumed;
CREATE TRIGGER security_key_proofs_settle_consumed BEFORE INSERT ON security_key_proofs
 WHEN (SELECT state FROM security_key_ceremonies WHERE id = NEW.ceremony_id) IS NOT 'consumed'
 OR (SELECT purpose FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  NOT IN ('operator_request','secret_slot_supply','operator_act')
 OR (SELECT client_data_hash FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT NEW.client_data_hash
 OR (SELECT signer FROM security_key_ceremonies WHERE id = NEW.ceremony_id)
  IS NOT (CASE NEW.protocol WHEN 'mac_enclave' THEN 'mac_key' ELSE 'security_key' END)
 BEGIN SELECT RAISE(ABORT,'a security-key proof settles only its consumed ceremony''s issued challenge'); END;
