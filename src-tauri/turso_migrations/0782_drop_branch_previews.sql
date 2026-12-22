-- lineage: private
-- Tenet 1565: a branch's UI is shown by published screenshots
-- (preview_captures), and no live preview runs, so its state and event tables
-- have no writer or reader.
DROP TABLE preview_events;
DROP TABLE previews;
