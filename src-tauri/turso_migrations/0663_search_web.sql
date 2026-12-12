-- lineage: private
-- Extend the stored search without copying its results or query into the audit.
ALTER TABLE search_reads ADD COLUMN web TEXT CHECK(web IN ('asked','auto','refused','timeout','failed','unconfigured'));
ALTER TABLE search_reads ADD COLUMN web_refusal TEXT CHECK(web_refusal IN (
  'principal','setting','scope','filter','local_flag','scrubber','address',
  'path','id','hash','issue_ref','email','identifier','length'
));
ALTER TABLE search_reads ADD COLUMN web_hits INTEGER;
ALTER TABLE search_reads ADD COLUMN web_ms INTEGER;
ALTER TABLE search_reads ADD COLUMN redirected_from TEXT;

CREATE TABLE outbound_calls (
 id INTEGER PRIMARY KEY,
 created_at INTEGER NOT NULL,
 principal TEXT NOT NULL,
 run_id TEXT,
 initiation TEXT NOT NULL CHECK(initiation IN ('automatic','explicit')),
 slot TEXT NOT NULL,
 provider TEXT NOT NULL,
 credential_ref TEXT NOT NULL,
 outcome TEXT NOT NULL CHECK(outcome IN ('ok','http_error','timeout','host_refused','failed')),
 result_count INTEGER,
 duration_ms INTEGER NOT NULL,
 search_read_id INTEGER REFERENCES search_reads(id) ON DELETE SET NULL
);
CREATE INDEX idx_outbound_calls_created ON outbound_calls(created_at);
CREATE UNIQUE INDEX idx_outbound_calls_search_read ON outbound_calls(search_read_id);
