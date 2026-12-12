-- lineage: private
-- cairn/9051 (tenet 1528): a ranked search is kept as a dated, addressed
-- record, `cairn://searches/<id>`. `search_reads` stays the one row per
-- search, now also saying who searched, in which scope, for what, and how many
-- results were kept; `search_results` holds that search's ranked result
-- addresses in order. No result text is kept: a stored page fetches each
-- address's current title and date from the search metadata when it is read.
-- A web search (`cairn://websearch`) is kept the same way, as each result's
-- URL only: no provider title or snippet is stored.
--
-- The rebuild widens the CHECKs for web rows (scope_kind and mode 'web').
-- Nothing references `search_reads`, so it rebuilds with foreign keys on.
--
-- Install-local telemetry: never exported, never indexed for search, and
-- evicted after 30 days through `idx_search_reads_created`
-- (`Eviction::SearchReads`), which pages each old search's results out by
-- primary-key prefix before the search row itself.
CREATE TABLE search_reads_new (
 id INTEGER PRIMARY KEY,
 -- Unix milliseconds.
 created_at INTEGER NOT NULL,
 scope_kind TEXT NOT NULL CHECK(scope_kind IN ('workspace','project','thread','issue','web')),
 mode TEXT NOT NULL CHECK(mode IN ('blended','lexical','web')),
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
 -- SHA-256), which a bench filters its own rows by; NULL for a read with no
 -- run.
 caller TEXT,
 -- The reading run and its job; NULL for a run-less read (the operator).
 run_id TEXT,
 job_id TEXT,
 -- The scope's project; NULL for the workspace and the web.
 project_id TEXT,
 -- The search address with no q, offset or limit
 -- (`cairn://p/cairn/search`, `cairn://websearch`).
 scope_uri TEXT,
 -- The query as searched, with registered secrets scrubbed.
 query TEXT,
 -- The query lowercased with its whitespace collapsed: exact repeats share it.
 query_key TEXT,
 -- The filters as a canonical query string (`kind=post&semantic`).
 filters TEXT,
 -- The results kept in `search_results`.
 stored INTEGER,
 -- Reads of the stored address, and the last one's time (Unix ms).
 rereads INTEGER NOT NULL DEFAULT 0,
 last_reread_at INTEGER,
 -- A blended search's query embedding (little-endian f32) and its model.
 query_vector BLOB,
 vector_model TEXT,
 vector_dims INTEGER
);
INSERT INTO search_reads_new (id, created_at, scope_kind, mode, lexical_ms, embed_wait_ms,
 embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, cold, background_in_flight,
 decline, hits, caller)
 SELECT id, created_at, scope_kind, mode, lexical_ms, embed_wait_ms, embed_ms, vector_load_ms,
 scan_ms, resolve_ms, fuse_ms, total_ms, cold, background_in_flight, decline, hits, caller
 FROM search_reads;
DROP TABLE search_reads;
ALTER TABLE search_reads_new RENAME TO search_reads;
CREATE INDEX idx_search_reads_created ON search_reads(created_at);
CREATE INDEX idx_search_reads_job ON search_reads(job_id, created_at);
CREATE INDEX idx_search_reads_project ON search_reads(project_id, created_at);

-- The highest search id ever reserved. Ids are minted in memory before a
-- reply names them and reserved here in blocks first, so an address once
-- published is never minted again: not after a restart, a failed write, or
-- retention emptying `search_reads`. One row, kept for the install's life.
CREATE TABLE search_id_watermark (
 id INTEGER PRIMARY KEY CHECK (id = 1),
 high INTEGER NOT NULL
);
INSERT INTO search_id_watermark (id, high) SELECT 1, COALESCE(MAX(id), 0) FROM search_reads;

-- One row per kept result, in rank order. Its address is its only identity
-- and the only thing kept about it besides its kind.
-- `opened_at` (Unix ms) is when the searching run first read the result.
-- Retention deletes these rows explicitly, before their search row.
CREATE TABLE search_results (
 search_id INTEGER NOT NULL,
 rank INTEGER NOT NULL,
 uri TEXT NOT NULL,
 kind TEXT NOT NULL,
 opened_at INTEGER,
 PRIMARY KEY (search_id, rank)
);
