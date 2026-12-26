-- lineage: private

ALTER TABLE cas_cache ADD COLUMN managed INTEGER NOT NULL DEFAULT 0 CHECK (managed IN (0, 1));

CREATE INDEX idx_image_refs_content_hash ON image_refs(content_hash);
CREATE INDEX idx_cas_cache_fetched_hash ON cas_cache(fetched_at, hash) WHERE managed = 1;
