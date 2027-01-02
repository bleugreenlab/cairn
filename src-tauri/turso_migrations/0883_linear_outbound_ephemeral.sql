-- lineage: private

-- 1 for an activity Linear shows only until the next one arrives. A row that is
-- also progress is an automatic preview of an attached issue's current work, and
-- a session keeps at most one of those.
ALTER TABLE linear_outbound ADD COLUMN ephemeral INTEGER NOT NULL DEFAULT 0 CHECK (ephemeral IN (0, 1));

-- When Linear last answered a request carrying one of those previews. It is kept
-- here because a new preview replaces the row of the one before it.
ALTER TABLE linear_sessions ADD COLUMN preview_sent_at INTEGER;
