-- lineage: private

CREATE TABLE channel_inbound_rebuilt (
  id TEXT PRIMARY KEY,
  channel TEXT NOT NULL,
  provider_guid TEXT,
  sender TEXT NOT NULL,
  text TEXT NOT NULL,
  received_at INTEGER NOT NULL,
  acknowledged_at INTEGER,
  rejection_reason TEXT
    CHECK (rejection_reason IN (
      'allowlist', 'policy', 'unmatched', 'unbound_conversation', 'no_default_thread', 'sender_unreachable',
      'unknown_target', 'empty_addressed_message', 'target_unreachable'
    )),
  conversation TEXT,
  target_uri TEXT,
  binding_kind TEXT CHECK (binding_kind IN ('structural', 'ambient', 'none')),
  addressed_by TEXT,
  message_guid TEXT,
  UNIQUE (channel, provider_guid)
);

INSERT INTO channel_inbound_rebuilt (
  rowid, id, channel, provider_guid, sender, text, received_at, acknowledged_at,
  rejection_reason, conversation, target_uri, binding_kind, addressed_by, message_guid
)
SELECT rowid, id, channel, provider_guid, sender, text, received_at, acknowledged_at,
  rejection_reason, conversation, target_uri, binding_kind, addressed_by, message_guid
FROM channel_inbound;

DROP TABLE channel_inbound;
ALTER TABLE channel_inbound_rebuilt RENAME TO channel_inbound;
CREATE INDEX idx_channel_inbound_received ON channel_inbound(channel, received_at DESC);
CREATE INDEX idx_channel_inbound_target ON channel_inbound(target_uri);
CREATE INDEX idx_channel_inbound_conversation ON channel_inbound(conversation, received_at);
