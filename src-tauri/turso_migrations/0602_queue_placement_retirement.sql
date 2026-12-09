-- lineage: private
-- rebuild-fk-off: Conserved(attention_pushes)
-- Placement obligations end when their entries leave the waiting queue.
CREATE TABLE attention_pushes_next (
    id TEXT PRIMARY KEY,
    recipient TEXT NOT NULL,
    content_ref TEXT NOT NULL,
    wake TEXT NOT NULL CHECK(wake IN ('passive', 'wake', 'interrupt')),
    boundary TEXT NOT NULL CHECK(boundary IN ('event', 'turn')),
    "key" TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    delivered_event_id TEXT,
    fingerprint TEXT,
    retired_at INTEGER,
    retirement_reason TEXT CHECK(
        (retired_at IS NULL) = (retirement_reason IS NULL)
        AND (retirement_reason IS NULL OR retirement_reason IN (
            'review_resolved', 'question_resolved', 'permission_resolved',
            'queue_placement_settled'
        ))
    ),
    generation INTEGER NOT NULL DEFAULT 1,
    FOREIGN KEY (recipient) REFERENCES jobs(id) ON DELETE CASCADE
);
INSERT INTO attention_pushes_next
    SELECT id, recipient, content_ref, wake, boundary, "key", created_at,
           delivered_event_id, fingerprint, retired_at, retirement_reason, generation
    FROM attention_pushes;
DROP TABLE attention_pushes;
ALTER TABLE attention_pushes_next RENAME TO attention_pushes;
CREATE UNIQUE INDEX idx_attention_pushes_supersede
    ON attention_pushes(recipient, "key")
    WHERE delivered_event_id IS NULL AND retired_at IS NULL;
CREATE INDEX idx_attention_pushes_delivered_event ON attention_pushes(delivered_event_id);
CREATE INDEX idx_attention_pushes_key ON attention_pushes("key");
CREATE INDEX idx_attention_pushes_recipient ON attention_pushes(recipient);

-- Legacy bundles have no per-entry identity at the destination and cannot be
-- safely drained before publication reconciles them with live queue authority.
-- Preserve delivered receipts for novelty attribution. Release the fingerprint
-- on retired pending bundles so their still-current facts can be republished.
UPDATE attention_pushes
SET retired_at=unixepoch(), retirement_reason='queue_placement_settled',
    fingerprint=NULL
WHERE "key" LIKE 'queue-placement:%'
  AND delivered_event_id IS NULL AND retired_at IS NULL
  AND json_valid(content_ref)
  AND json_type(content_ref, '$.placements') IS NULL;

-- A table rebuild drops its delivery-consumption trigger as well as indexes.
CREATE TRIGGER branch_conflict_episode_consumed AFTER UPDATE OF delivered_event_id ON attention_pushes
WHEN NEW.delivered_event_id IS NOT OLD.delivered_event_id AND NEW.key LIKE 'direct:reconcile:conflict-episode:%'
BEGIN
 UPDATE branch_conflict_episodes
 SET delivery = CASE WHEN NEW.delivered_event_id IS NULL THEN 'queued' ELSE 'delivered' END,
     reason = CASE WHEN NEW.delivered_event_id IS NULL THEN 'The launch did not reach a process; delivery will be retried' ELSE NULL END
 WHERE message_key = substr(NEW.key, length('direct:reconcile:') + 1);
END;
