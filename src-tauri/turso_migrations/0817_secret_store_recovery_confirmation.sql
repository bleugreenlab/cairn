-- lineage: private
CREATE TABLE secret_store_escrow_events_rebuilt (
 id TEXT PRIMARY KEY,
 act TEXT NOT NULL CHECK(act IN ('recovery_code_issued','recovery_code_confirmed',
  'openbao_configured','openbao_verified','backup_configured','restored','restore_refused','reset')),
 outcome TEXT NOT NULL CHECK(outcome IN ('done','refused')),
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 at INTEGER NOT NULL,
 CHECK((act = 'restore_refused') = (outcome = 'refused'))
);

INSERT INTO secret_store_escrow_events_rebuilt
 (rowid,id,act,outcome,principal_json,appearance_json,detail_json,at)
 SELECT rowid,id,act,outcome,principal_json,appearance_json,detail_json,at
 FROM secret_store_escrow_events;

DROP TRIGGER secret_store_escrow_events_no_update;
DROP TRIGGER secret_store_escrow_events_no_delete;
DROP TABLE secret_store_escrow_events;
ALTER TABLE secret_store_escrow_events_rebuilt RENAME TO secret_store_escrow_events;

CREATE INDEX secret_store_escrow_events_at ON secret_store_escrow_events(at DESC);
CREATE INDEX secret_store_escrow_events_code
 ON secret_store_escrow_events(act,
  CASE WHEN json_valid(detail_json) THEN json_extract(detail_json, '$.codeId') END, at DESC);

CREATE TRIGGER secret_store_escrow_events_no_update BEFORE UPDATE ON secret_store_escrow_events
 BEGIN SELECT RAISE(ABORT,'the secret store escrow journal is append-only'); END;
CREATE TRIGGER secret_store_escrow_events_no_delete BEFORE DELETE ON secret_store_escrow_events
 BEGIN SELECT RAISE(ABORT,'the secret store escrow journal is append-only'); END;
