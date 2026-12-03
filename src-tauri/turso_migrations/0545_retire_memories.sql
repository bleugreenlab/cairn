-- lineage: private
-- Retire memories and memory triage. Agents now edit the doc or project skill
-- that covers what they learned on their own branch, so the capture table, its
-- triage join and the per-job review state have no reader. Their rows are
-- dropped, not exported.
DROP TABLE IF EXISTS memory_triage_issue_memories;
DROP TABLE IF EXISTS memories;

ALTER TABLE jobs DROP COLUMN memory_review_state;
ALTER TABLE jobs DROP COLUMN memory_review_requested_turn;

-- Historic review turns become ordinary follow-ups, so no query has to know
-- the retired start reason.
UPDATE turns SET start_reason = 'follow_up' WHERE start_reason = 'memory_review';

-- Embeddings of the dropped memory resources.
DELETE FROM resource_embeddings WHERE uri LIKE 'cairn://p/%/memories/%';
