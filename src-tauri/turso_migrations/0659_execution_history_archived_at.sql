-- lineage: private
-- Unix seconds at the first local archive write. Existing history has no
-- known archive time and must not enter a new-archive measurement window.
ALTER TABLE execution_history ADD COLUMN archived_at INTEGER;

CREATE INDEX idx_execution_history_archived_at
    ON execution_history(archived_at)
    WHERE archived_at IS NOT NULL;
