-- lineage: private
-- cairn/9100: two event addresses become one keyed fetch each.
--
-- An endpoint address (`.../events/endpoints/{name}`) names the project's live
-- endpoint of that name. `(project_id, name)` was not unique, since a revoked
-- endpoint keeps its name, and the read sorted the candidates. The index is
-- replaced by a unique key over live endpoints under its name. A name with no
-- live endpoint falls back to the newest revoked one.
--
-- A delivery address (`.../deliveries/{id}`) showed the fact the delivery
-- minted by seeking `fact_log` on `source` alone and scanning every ingress
-- fact for `record_id`. The fact's id is now stored on the delivery when it is
-- minted (`ingress_events.fact_id`), a primary-key fetch with no new index.
-- The backfill seeks each delivery's fact by its identity
-- (`ingress:{endpoint_id}:{delivery_key}`, `idx_fact_log_identity`) and
-- writes only deliveries that have one: none on the 12-11 live store (43,790
-- deliveries, no ingress facts).
--
-- Repair before build: a later live endpoint repeating a live name is
-- revoked; the earliest keeps it. Duplicates found by
--   SELECT project_id, name FROM ingress_endpoints WHERE status = 'active'
--    GROUP BY project_id, name HAVING count(*) > 1
-- were none on the 12-11 live store (1 endpoint).

UPDATE ingress_endpoints
   SET status = 'revoked', revoked_at = COALESCE(revoked_at, unixepoch())
 WHERE status = 'active'
   AND EXISTS (SELECT 1 FROM ingress_endpoints o
                WHERE o.status = 'active' AND o.project_id IS ingress_endpoints.project_id
                  AND o.name = ingress_endpoints.name AND o.rowid < ingress_endpoints.rowid);

DROP INDEX idx_ingress_endpoints_project;
CREATE UNIQUE INDEX idx_ingress_endpoints_project ON ingress_endpoints(project_id, name)
    WHERE status = 'active';

ALTER TABLE ingress_events ADD COLUMN fact_id INTEGER;
UPDATE ingress_events
   SET fact_id = (SELECT MIN(f.id) FROM fact_log f
                   WHERE f.source = 'ingress'
                     AND f.identity = 'ingress:' || ingress_events.endpoint_id || ':' || ingress_events.delivery_key)
 WHERE EXISTS (SELECT 1 FROM fact_log f
                WHERE f.source = 'ingress'
                  AND f.identity = 'ingress:' || ingress_events.endpoint_id || ':' || ingress_events.delivery_key);
