-- lineage: private
-- Filing overlap is independent of queue membership, including after:-gated work.
CREATE UNIQUE INDEX idx_queue_jobs_overlap ON queue_placement_jobs(execution_id) WHERE kind='overlap';
-- Completed findings still owe passive delivery when foreground capture timed out.
CREATE INDEX idx_queue_jobs_overlap_notes ON queue_placement_jobs(created_at,id)
WHERE kind='overlap' AND json_extract(payload,'$.notes_pending')=1;
