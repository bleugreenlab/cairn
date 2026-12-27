-- lineage: private

-- A ceremony issued to an enrolled remote client names that enrollment, and
-- only that client can answer it. remote_text is the exact text the client
-- shows: the key then signs the envelope in cairn_common::remote_approval over
-- client_data_hash and this text, instead of client_data_hash itself. A key
-- enrollment's own ceremonies carry no text, because the operator act that
-- opened them already did.
ALTER TABLE security_key_ceremonies ADD COLUMN remote_enrollment_id TEXT
 CHECK(remote_enrollment_id IS NULL OR length(remote_enrollment_id) BETWEEN 1 AND 200);
ALTER TABLE security_key_ceremonies ADD COLUMN remote_text TEXT
 CHECK(remote_text IS NULL OR length(remote_text) BETWEEN 1 AND 16384);

CREATE TRIGGER security_key_ceremonies_remote_whole BEFORE INSERT ON security_key_ceremonies
 WHEN (NEW.remote_text IS NOT NULL AND NEW.remote_enrollment_id IS NULL)
 OR (NEW.remote_enrollment_id IS NOT NULL AND NEW.remote_text IS NULL
  AND NEW.purpose IN ('operator_request','secret_slot_supply','secret_store','operator_act'))
 BEGIN SELECT RAISE(ABORT,'a remote approval names its enrollment and the text shown'); END;
CREATE TRIGGER security_key_ceremonies_remote_immutable BEFORE UPDATE ON security_key_ceremonies
 WHEN NEW.remote_enrollment_id IS NOT OLD.remote_enrollment_id
 OR NEW.remote_text IS NOT OLD.remote_text
 BEGIN SELECT RAISE(ABORT,'a security-key ceremony''s remote client and text never change'); END;
