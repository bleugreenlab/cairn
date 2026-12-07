-- lineage: private
-- Replace stale document vectors in place; NULL identifies pre-hash vectors.
ALTER TABLE resource_embeddings ADD COLUMN text_hash TEXT;
