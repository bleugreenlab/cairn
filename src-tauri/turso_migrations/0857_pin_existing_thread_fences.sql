-- lineage: private
-- The bundled Thread agent no longer declares `fence: allow`. A thread's
-- snapshot follows its definition for every key outside `editedKeys`, so each
-- thread already running under `allow` records `fence` as edited and keeps it.
-- A snapshot without `editedKeys` has the set derived when it is read, and only
-- while the key is absent, so its derived keys are written here with `fence`.
CREATE TABLE thread_fence_pins (
    execution_id TEXT NOT NULL,
    agent_path TEXT NOT NULL,
    key TEXT NOT NULL,
    PRIMARY KEY (execution_id, key)
);

INSERT OR IGNORE INTO thread_fence_pins (execution_id, agent_path, key)
SELECT e.id, '$.agents."' || j.agent_config_id || '"', 'fence'
  FROM jobs j
  JOIN executions e ON e.id = j.execution_id
 WHERE j.thread_id IS NOT NULL
   AND j.parent_job_id IS NULL
   AND j.uri_segment = 'thread'
   AND j.agent_config_id IS NOT NULL
   AND CASE WHEN json_valid(e.snapshot)
            THEN json_extract(e.snapshot, '$.agents."' || j.agent_config_id || '".fence')
       END = 'allow';

INSERT OR IGNORE INTO thread_fence_pins (execution_id, agent_path, key)
SELECT p.execution_id, p.agent_path, edited.value
  FROM thread_fence_pins p
  JOIN executions e ON e.id = p.execution_id
  JOIN json_each(e.snapshot, p.agent_path || '.editedKeys') edited
 WHERE p.key = 'fence'
   AND edited.type = 'text';

INSERT OR IGNORE INTO thread_fence_pins (execution_id, agent_path, key)
SELECT p.execution_id, p.agent_path, picker.key
  FROM thread_fence_pins p
  JOIN executions e ON e.id = p.execution_id
  JOIN (SELECT 'selection' AS key
        UNION ALL SELECT 'providerAccount'
        UNION ALL SELECT 'extras') picker
 WHERE p.key = 'fence'
   AND json_type(e.snapshot, p.agent_path || '.editedKeys') IS NULL
   AND (json_extract(e.snapshot, p.agent_path || '.editedAt') IS NOT NULL
        OR json_type(e.snapshot, p.agent_path || '.' || picker.key) IS NOT NULL);

INSERT OR IGNORE INTO thread_fence_pins (execution_id, agent_path, key)
SELECT p.execution_id, p.agent_path, changed.value
  FROM thread_fence_pins p
  JOIN executions e ON e.id = p.execution_id
  JOIN execution_agent_edits x
    ON x.execution_id = p.execution_id
   AND p.agent_path = '$.agents."' || x.agent_id || '"'
  JOIN json_each(CASE WHEN json_valid(x.changed) THEN x.changed ELSE '[]' END) changed
 WHERE p.key = 'fence'
   AND changed.type = 'text'
   AND json_type(e.snapshot, p.agent_path || '.editedKeys') IS NULL;

UPDATE executions
   SET snapshot = json_set(
           snapshot,
           (SELECT p.agent_path || '.editedKeys'
              FROM thread_fence_pins p
             WHERE p.execution_id = executions.id AND p.key = 'fence'),
           json((SELECT json_group_array(ordered.key)
                   FROM (SELECT p.key AS key
                           FROM thread_fence_pins p
                          WHERE p.execution_id = executions.id
                          ORDER BY p.key) ordered)))
 WHERE id IN (SELECT execution_id FROM thread_fence_pins);

DROP TABLE thread_fence_pins;
