-- lineage: private
-- cairn/9031: one row per ranked read of a search resource (`?q=`), saying
-- where its time went, so blended search's latency is measured by phase from
-- live reads. A phase the read never reached is NULL: a lexical read has no
-- embed, and a blended read the text lane answered alone may stop anywhere.
--
-- No project and no query text: the row records how long a search took, never
-- what was searched for. Install-local telemetry, never exported, and evicted
-- after 30 days through `idx_search_reads_created` (`Eviction::SearchReads`).
-- Nothing references this table.
CREATE TABLE search_reads (
 id INTEGER PRIMARY KEY,
 -- Unix milliseconds.
 created_at INTEGER NOT NULL,
 scope_kind TEXT NOT NULL CHECK(scope_kind IN ('workspace','project','thread','issue')),
 mode TEXT NOT NULL CHECK(mode IN ('blended','lexical')),
 lexical_ms INTEGER,
 -- From the read's start until the query was handed to the embedder.
 embed_wait_ms INTEGER,
 embed_ms INTEGER,
 vector_load_ms INTEGER,
 scan_ms INTEGER,
 -- Resolving the semantic hits' coordinates and excerpts.
 resolve_ms INTEGER,
 fuse_ms INTEGER,
 total_ms INTEGER NOT NULL,
 -- The resident vectors had to load (or the read waited on a load).
 cold INTEGER NOT NULL CHECK(cold IN (0,1)),
 -- A background embedding request was in flight when the query was sent.
 background_in_flight INTEGER NOT NULL CHECK(background_in_flight IN (0,1)),
 -- Why the semantic lane gave nothing, when it could tell: unconfigured,
 -- paused, slow, no_vectors, no_match, failed, or filtered (the read's filters
 -- exclude the lane). NULL when the lane answered, was not asked, or stood
 -- down because the text lane found nothing.
 decline TEXT,
 -- The places ranked, before paging.
 hits INTEGER NOT NULL,
 -- An opaque handle on the reading run (the first 16 hex digits of its id's
 -- SHA-256), so one caller's reads can be told apart without naming the run;
 -- NULL for a read with no run.
 caller TEXT
);
CREATE INDEX idx_search_reads_created ON search_reads(created_at);
