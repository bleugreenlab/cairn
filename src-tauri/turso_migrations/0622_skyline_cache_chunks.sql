-- lineage: private
-- cairn/8824: store a session's skyline bars in fixed 128-bar chunks, so a
-- refresh writes the header and the chunks whose bytes changed rather than the
-- whole session's bars.
--
-- One `bars_json` row per session was rewritten whole on every refresh: under
-- MVCC an UPDATE logs the entire new row, so a multi-megabyte session watched by
-- an open pane logged megabytes per landed event or vibe (53.5% of the logical
-- log in the 2026-12-10 census). The header keeps the watermarks, the served
-- positions, the bar total and a generation the store compares-and-sets on;
-- each chunk row holds bars [chunk * 128, chunk * 128 + 128) and the generation
-- that last wrote it.
--
-- The cache is purely derived (0051, 0052, 0064, 0161, 0229 and 0475 all clear
-- it), so the old table is dropped rather than reshaped and every watched
-- session rebuilds on its next read.
DROP TABLE session_skyline_cache;

CREATE TABLE session_skyline_cache (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    event_count INTEGER NOT NULL,
    event_revision INTEGER NOT NULL,
    event_reset_revision INTEGER NOT NULL DEFAULT 0,
    vibe_count INTEGER NOT NULL DEFAULT 0,
    vibe_revision INTEGER NOT NULL DEFAULT 0,
    event_positions TEXT,
    bar_count INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX idx_session_skyline_cache_updated_at ON session_skyline_cache(updated_at);

CREATE TABLE session_skyline_cache_chunks (
    session_id TEXT NOT NULL REFERENCES session_skyline_cache(session_id) ON DELETE CASCADE,
    -- Non-negative: the store trims chunks past the end, so a negative chunk
    -- would never be cleared and the load would miss on every read.
    chunk INTEGER NOT NULL CHECK (chunk >= 0),
    generation INTEGER NOT NULL,
    bars_json TEXT NOT NULL,
    PRIMARY KEY (session_id, chunk)
);
