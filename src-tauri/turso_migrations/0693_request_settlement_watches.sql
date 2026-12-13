-- lineage: private
-- rebuild-fk-off: Conserved(request_outbox)

-- A watch pins the first settlement it is owed before any delivery runs.
ALTER TABLE wake_subscriptions ADD COLUMN request_settlement_key TEXT;
CREATE INDEX idx_request_settlement_watches ON wake_subscriptions(source_kind, source_ref, fact_kinds_json);
CREATE INDEX idx_request_settlement_key ON wake_subscriptions(request_settlement_key)
    WHERE request_settlement_key IS NOT NULL;

CREATE TABLE request_outbox_rebuilt (
 id TEXT PRIMARY KEY, request_id TEXT NOT NULL REFERENCES requests(id),
 kind TEXT NOT NULL CHECK(kind IN ('changed','wake','reference','dispatch','chain','thread_birth','request_settled')),
 destination TEXT, payload_json TEXT NOT NULL, created_at INTEGER NOT NULL, delivered_at INTEGER,
 last_attempt_at INTEGER, last_error TEXT
);
INSERT INTO request_outbox_rebuilt (id,request_id,kind,destination,payload_json,created_at,delivered_at,last_attempt_at,last_error)
SELECT id,request_id,kind,destination,payload_json,created_at,delivered_at,last_attempt_at,last_error FROM request_outbox;
DROP TABLE request_outbox;
ALTER TABLE request_outbox_rebuilt RENAME TO request_outbox;
CREATE INDEX request_outbox_pending ON request_outbox(created_at) WHERE delivered_at IS NULL;
CREATE INDEX request_outbox_request ON request_outbox(request_id);
