-- lineage: private
-- cairn/10437: a message's search role comes from who sent it, not its display
-- label. A message an agent run sent is `agent`; one with a stored appearance is
-- `operator` when that appearance's principal is a human or a machine; only a
-- message with neither keeps the legacy sender-name match. Documents indexed
-- before this carry the label-matched role, so the background drain re-queues
-- every message whose role can change (`storage::search_index::backfill`);
-- later messages are queued by their own triggers.

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'messages-sender-identity-v1', 'messages', COALESCE(MAX(rowid), 0) FROM messages;
