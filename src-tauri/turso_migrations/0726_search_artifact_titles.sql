-- lineage: private
-- cairn/9548: an artifact's search document is titled with the artifact's own
-- `title` (a plan's, a PR's), falling back to its type. Documents indexed
-- before this carry the type, so the background drain re-queues every
-- artifact that existed when this ran (`storage::search_index::backfill`);
-- later artifacts are queued by their own triggers.

INSERT INTO search_backfills (name, source_table, upper_rowid)
SELECT 'artifacts-title-v1', 'artifacts', COALESCE(MAX(rowid), 0) FROM artifacts;
