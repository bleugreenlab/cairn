-- lineage: shared
-- cairn/8011: an enrolled outside agent (a served-API client key admitted at
-- /mcp and /api/mcp) posts messages and is replied to.
--
-- A message a client sent keeps how it appeared: `sender_appearance_json` is
-- the frozen AppearanceSnapshot (its External principal, verified by its
-- client key), and `sender_label` the client's name at send, display text
-- only. Who sent a message is decided from the appearance, never from the
-- name, so a client named "operator" is still a client. `sender_name` holds
-- the client's address, `cairn://models/clients/<id>`, and `sender_run_id`
-- is NULL. Both columns are NULL for every other sender.
--
-- A reply to a client is a direct message whose recipient row names the
-- client (`recipient_client_id`) instead of a job: it wakes nothing, because
-- the client reads its inbox, `cairn://models/clients/<id>/messages`.
--
-- Columns are added, not rebuilt into, because sync triggers sit on
-- `messages`.
ALTER TABLE messages ADD COLUMN sender_appearance_json TEXT;
ALTER TABLE messages ADD COLUMN sender_label TEXT;
ALTER TABLE message_recipients ADD COLUMN recipient_client_id TEXT;
CREATE INDEX idx_message_recipients_client
    ON message_recipients (recipient_client_id, created_at, message_id);
