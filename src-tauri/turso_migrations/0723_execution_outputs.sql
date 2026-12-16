-- lineage: private

-- Preserve legacy locators until the runner has moved their files.
ALTER TABLE terminal_outputs RENAME TO execution_outputs;
ALTER TABLE execution_outputs RENAME COLUMN terminal_uri TO owner_uri;
UPDATE execution_outputs SET owner_uri = owner_uri || '/output';
ALTER TABLE execution_outputs ADD COLUMN generation INTEGER NOT NULL DEFAULT 0;

-- Preserve the existing latest-by-creation order, including slug reuse in the
-- same second, and give each owner a uniquely indexed generation chain.
CREATE TABLE execution_output_generations (id TEXT PRIMARY KEY, generation INTEGER NOT NULL);
INSERT INTO execution_output_generations (id, generation)
    SELECT id, ROW_NUMBER() OVER (PARTITION BY owner_uri ORDER BY created_at, rowid)
      FROM execution_outputs;
UPDATE execution_outputs
   SET generation = (SELECT g.generation FROM execution_output_generations g WHERE g.id = execution_outputs.id);
DROP TABLE execution_output_generations;
DROP INDEX idx_terminal_outputs_uri;
CREATE UNIQUE INDEX execution_outputs_owner_generation
    ON execution_outputs(owner_uri, generation);

ALTER TABLE execution_outputs ADD COLUMN storage_root TEXT NOT NULL DEFAULT 'legacy_home'
    CHECK (storage_root IN ('legacy_home', 'home', 'build'));
ALTER TABLE execution_outputs ADD COLUMN root_identity TEXT;
ALTER TABLE execution_outputs ADD COLUMN relative_path TEXT;
ALTER TABLE execution_outputs ADD COLUMN writer_attempt TEXT;
ALTER TABLE execution_outputs ADD COLUMN request_id TEXT;
ALTER TABLE execution_outputs ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0
    CHECK (pinned IN (0, 1));
ALTER TABLE execution_outputs ADD COLUMN evicted_at INTEGER;
ALTER TABLE execution_outputs ADD COLUMN delete_requested_at INTEGER;

CREATE INDEX execution_outputs_batch
    ON execution_outputs(request_id) WHERE request_id IS NOT NULL;
DROP INDEX idx_terminal_outputs_expires;
CREATE INDEX execution_outputs_age
    ON execution_outputs(expires_at, id)
    WHERE expires_at IS NOT NULL AND evicted_at IS NULL;
CREATE INDEX execution_outputs_live_batch
    ON execution_outputs(request_id, writer_attempt)
    WHERE request_id IS NOT NULL AND capture = 'capturing' AND pinned = 0;
CREATE INDEX execution_outputs_fifo
    ON execution_outputs(storage_root, root_identity, created_at, id)
    WHERE capture <> 'capturing' AND pinned = 0 AND evicted_at IS NULL;
CREATE INDEX execution_outputs_delete
    ON execution_outputs(delete_requested_at, id)
    WHERE delete_requested_at IS NOT NULL;
CREATE INDEX execution_outputs_legacy
    ON execution_outputs(id)
    WHERE storage_root = 'legacy_home' AND capture <> 'capturing'
      AND pinned = 0 AND evicted_at IS NULL;
CREATE INDEX execution_outputs_deleted_files
    ON execution_outputs(evicted_at, id)
    WHERE evicted_at IS NOT NULL;
