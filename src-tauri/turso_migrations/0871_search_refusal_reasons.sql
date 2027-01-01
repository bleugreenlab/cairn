-- lineage: private
-- rebuild-fk-off: Conserved(search_reads), Conserved(outbound_calls)
-- A web search refused because the project config could not be read is recorded.
-- The rebuild widens one CHECK: web_refusal takes 'project_config_unavailable'.
-- 'length' is no longer written, and stays so that rows holding it still copy.
-- `outbound_calls.search_read_id` references this table with ON DELETE SET
-- NULL, so the rebuild runs with foreign keys off to keep those links.
CREATE TABLE search_reads_new (
 id INTEGER PRIMARY KEY,
 created_at INTEGER NOT NULL,
 scope_kind TEXT NOT NULL CHECK(scope_kind IN ('workspace','project','thread','issue','web','files')),
 mode TEXT NOT NULL CHECK(mode IN ('blended','lexical','web','pattern','structure','names')),
 lexical_ms INTEGER,
 embed_wait_ms INTEGER,
 embed_ms INTEGER,
 vector_load_ms INTEGER,
 scan_ms INTEGER,
 resolve_ms INTEGER,
 fuse_ms INTEGER,
 total_ms INTEGER NOT NULL,
 cold INTEGER NOT NULL CHECK(cold IN (0,1)),
 background_in_flight INTEGER NOT NULL CHECK(background_in_flight IN (0,1)),
 decline TEXT,
 hits INTEGER NOT NULL,
 caller TEXT,
 run_id TEXT,
 job_id TEXT,
 project_id TEXT,
 scope_uri TEXT,
 query TEXT,
 query_key TEXT,
 filters TEXT,
 stored INTEGER,
 rereads INTEGER NOT NULL DEFAULT 0,
 last_reread_at INTEGER,
 query_vector BLOB,
 vector_model TEXT,
 vector_dims INTEGER,
 web TEXT CHECK(web IN ('asked','auto','refused','timeout','failed','unconfigured')),
 web_refusal TEXT CHECK(web_refusal IN (
  'principal','setting','project_config_unavailable','scope','filter','local_flag',
  'scrubber','address','path','id','hash','issue_ref','email','identifier','length'
 )),
 web_hits INTEGER,
 web_ms INTEGER,
 redirected_from TEXT,
 -- The verb that carried the search; NULL before the search verb existed.
 carrier TEXT CHECK(carrier IN ('search','read')),
 -- How many items the call held.
 batch_size INTEGER,
 -- An exhaustive search's commit and the files its matches fall in.
 revision TEXT,
 matched_files INTEGER,
 scope_ms INTEGER,
 section_ms INTEGER
);
INSERT INTO search_reads_new (id, created_at, scope_kind, mode, lexical_ms, embed_wait_ms,
 embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, cold, background_in_flight,
 decline, hits, caller, run_id, job_id, project_id, scope_uri, query, query_key, filters, stored,
 rereads, last_reread_at, query_vector, vector_model, vector_dims, web, web_refusal, web_hits,
 web_ms, redirected_from, carrier, batch_size, revision, matched_files, scope_ms, section_ms)
 SELECT id, created_at, scope_kind, mode, lexical_ms, embed_wait_ms, embed_ms, vector_load_ms,
 scan_ms, resolve_ms, fuse_ms, total_ms, cold, background_in_flight, decline, hits, caller,
 run_id, job_id, project_id, scope_uri, query, query_key, filters, stored, rereads,
 last_reread_at, query_vector, vector_model, vector_dims, web, web_refusal, web_hits, web_ms,
 redirected_from, carrier, batch_size, revision, matched_files, scope_ms, section_ms
 FROM search_reads;
DROP TABLE search_reads;
ALTER TABLE search_reads_new RENAME TO search_reads;
CREATE INDEX idx_search_reads_created ON search_reads(created_at);
CREATE INDEX idx_search_reads_job ON search_reads(job_id, created_at);
CREATE INDEX idx_search_reads_project ON search_reads(project_id, created_at);
