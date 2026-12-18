-- lineage: private
-- An effectful sink journals its firing as `delivering` before the effect and
-- settles it after, so a delivery can never land without a journal row holding
-- the decision it acted on. A firing still `delivering` when the runner stops,
-- or when its dispatch times out, settles as `interrupted`: the effect may or
-- may not have landed, and it is never re-fired.
CREATE TABLE route_firings_new (
  id              TEXT PRIMARY KEY,
  route_id        TEXT NOT NULL,
  scope_key       TEXT NOT NULL,
  seq             INTEGER NOT NULL,
  project_id      TEXT,
  trigger_source  TEXT NOT NULL,
  fact_identity   TEXT NOT NULL,
  status          TEXT NOT NULL CHECK(status IN ('delivering','fired','dropped','failed','interrupted')),
  drop_reason     TEXT,
  transforms_json TEXT,
  sink_kind       TEXT NOT NULL,
  sink_ref        TEXT,
  error           TEXT,
  created_at      INTEGER NOT NULL,
  fact_summary    TEXT,
  payload_text    TEXT,
  fact_log_id     INTEGER,
  UNIQUE(scope_key, route_id, seq)
);
INSERT INTO route_firings_new (
  id, route_id, scope_key, seq, project_id, trigger_source, fact_identity, status,
  drop_reason, transforms_json, sink_kind, sink_ref, error, created_at,
  fact_summary, payload_text, fact_log_id
)
SELECT id, route_id, scope_key, seq, project_id, trigger_source, fact_identity, status,
       drop_reason, transforms_json, sink_kind, sink_ref, error, created_at,
       fact_summary, payload_text, fact_log_id
  FROM route_firings;
DROP TABLE route_firings;
ALTER TABLE route_firings_new RENAME TO route_firings;
CREATE INDEX idx_route_firings_lookup
  ON route_firings(scope_key, route_id, seq DESC);
CREATE INDEX idx_route_firings_identity
  ON route_firings(scope_key, route_id, fact_identity, created_at DESC);
CREATE INDEX idx_route_firings_fact_log ON route_firings(fact_log_id);
CREATE INDEX idx_route_firings_fact_identity ON route_firings(fact_identity);
