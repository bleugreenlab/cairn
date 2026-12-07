-- lineage: private
-- cairn/8347: the journal of the secret store's escrow and restore acts. Who
-- issued a recovery code, set up or verified OpenBao escrow, configured the
-- store's backup, restored it (or was refused, and why), or reset it after a
-- lost key. Operator acts on the desktop only; each row carries the principal
-- and the appearance the act was attributed to, as typed JSON its storage
-- module validates on write and on read. detail_json is non-secret: a code's
-- short id, an OpenBao address and key name, epochs. Never a code, a token or
-- a value. Append-only.
CREATE TABLE secret_store_escrow_events (
 id TEXT PRIMARY KEY,
 act TEXT NOT NULL CHECK(act IN ('recovery_code_issued','openbao_configured','openbao_verified',
  'backup_configured','restored','restore_refused','reset')),
 outcome TEXT NOT NULL CHECK(outcome IN ('done','refused')),
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 at INTEGER NOT NULL,
 CHECK((act = 'restore_refused') = (outcome = 'refused'))
);
CREATE INDEX secret_store_escrow_events_at ON secret_store_escrow_events(at DESC);
CREATE TRIGGER secret_store_escrow_events_no_update BEFORE UPDATE ON secret_store_escrow_events
 BEGIN SELECT RAISE(ABORT,'the secret store escrow journal is append-only'); END;
CREATE TRIGGER secret_store_escrow_events_no_delete BEFORE DELETE ON secret_store_escrow_events
 BEGIN SELECT RAISE(ABORT,'the secret store escrow journal is append-only'); END;
