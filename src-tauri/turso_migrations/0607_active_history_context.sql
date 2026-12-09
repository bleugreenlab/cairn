-- lineage: private
-- Cached thread context records which active-history revision it was composed
-- from. A revision is the count of installed message replacements for the job
-- (`message_replacements.installed_revision`); 0 means none had been installed.
--
-- Eras and the newest table of contents are block-indexed summaries of the
-- transcript. A replacement changes history from its cut onward, so material
-- composed under an older revision may describe superseded turns or name block
-- positions that have moved. Seed composition reuses such material only where
-- it ends before every later replacement's first changed block, and refolds the
-- rest from active source. Rows are never rewritten or deleted: they remain the
-- audit record of what was composed.
ALTER TABLE thread_eras ADD COLUMN history_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE thread_compactions ADD COLUMN history_revision INTEGER NOT NULL DEFAULT 0;
