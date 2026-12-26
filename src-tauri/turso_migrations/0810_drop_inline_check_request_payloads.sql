-- lineage: private
INSERT OR IGNORE INTO check_request_payloads (request_id, slot, payload_json)
SELECT id, 'outcome', outcome_json FROM check_requests WHERE outcome_json IS NOT NULL;

-- WHY: Turso may evaluate one AND term before another, so CASE is what keeps
-- json_type away from text that is not JSON.
INSERT OR IGNORE INTO check_request_payloads (request_id, slot, payload_json)
SELECT r.id, field.key,
       CASE field.type WHEN 'true' THEN 'true' WHEN 'false' THEN 'false'
            WHEN 'object' THEN field.value WHEN 'array' THEN field.value
            ELSE json_quote(field.value) END
  FROM check_requests r
  JOIN json_each(CASE WHEN json_valid(r.context_json) THEN r.context_json ELSE '{}' END) field
 WHERE r.context_json IS NOT NULL
   AND field.key IN ('returned', 'recorded', 'local_observation', 'fold',
                     'final_recording', 'terminal', 'delivery_refused')
   AND field.type <> 'null'
   AND CASE WHEN json_valid(r.context_json)
            THEN json_type(r.context_json, '$.write_lane') END IS NOT NULL;

-- WHY: a settled request never launches again, and its inline launch transport
-- can be megabytes, so it is left behind instead of copied into the log.
INSERT OR IGNORE INTO check_request_payloads (request_id, slot, payload_json)
SELECT id, 'context',
       CASE WHEN NOT json_valid(context_json) THEN context_json
            WHEN json_type(context_json, '$.write_lane') IS NULL THEN context_json
            WHEN state IN ('recorded', 'failed', 'cancelled', 'lost') THEN
                json_remove(context_json, '$.returned', '$.recorded', '$.local_observation', '$.fold',
                            '$.final_recording', '$.terminal', '$.delivery_refused',
                            '$.write_lane.transport')
            ELSE json_remove(context_json, '$.returned', '$.recorded', '$.local_observation', '$.fold',
                             '$.final_recording', '$.terminal', '$.delivery_refused') END
  FROM check_requests WHERE context_json IS NOT NULL;

ALTER TABLE check_requests DROP COLUMN context_json;
ALTER TABLE check_requests DROP COLUMN outcome_json;
