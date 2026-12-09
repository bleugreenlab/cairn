-- lineage: private
-- Capture only new operator sources. NULL on existing queue rows deliberately
-- prevents historical delivery inference from role, timestamps, or body text.
ALTER TABLE queued_messages ADD COLUMN operator_source_payload TEXT;
ALTER TABLE queued_messages ADD COLUMN operator_author_provenance TEXT;

CREATE TABLE operator_deliveries (
    id TEXT PRIMARY KEY NOT NULL,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_queue_id TEXT,
    source_payload TEXT NOT NULL,
    author_provenance TEXT NOT NULL,
    event_id TEXT NOT NULL,
    item_ordinal INTEGER NOT NULL CHECK (item_ordinal >= 0),
    run_id TEXT NOT NULL,
    session_id TEXT,
    turn_id TEXT,
    delivery_order INTEGER NOT NULL CHECK (delivery_order > 0),
    current_revision INTEGER NOT NULL DEFAULT 0 CHECK (current_revision >= 0),
    provider_checkpoint TEXT,
    created_at INTEGER NOT NULL,
    UNIQUE (job_id, delivery_order),
    UNIQUE (event_id, item_ordinal),
    UNIQUE (source_queue_id)
);
-- Queue and event identifiers intentionally have no FK: their rows can be evicted.

-- Thread input travels through attention pushes, not the job composer queue.
ALTER TABLE messages ADD COLUMN operator_job_id TEXT;
ALTER TABLE messages ADD COLUMN operator_source_payload TEXT;
ALTER TABLE messages ADD COLUMN operator_author_provenance TEXT;

-- Revision/provider metadata can advance, but authorship and original input
-- never become the corrected draft or a regenerated display representation.
CREATE TRIGGER operator_deliveries_immutable_source
BEFORE UPDATE OF id, job_id, source_queue_id, source_payload, author_provenance
ON operator_deliveries
WHEN NEW.id IS NOT OLD.id OR NEW.job_id IS NOT OLD.job_id
  OR NEW.source_queue_id IS NOT OLD.source_queue_id
  OR NEW.source_payload IS NOT OLD.source_payload
  OR NEW.author_provenance IS NOT OLD.author_provenance
BEGIN
    SELECT RAISE(ABORT, 'operator delivery source is immutable');
END;
