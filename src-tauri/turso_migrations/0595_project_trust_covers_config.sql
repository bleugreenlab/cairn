-- lineage: private
-- cairn/8581: trust in a project now covers its whole in-repo `.cairn/`. The
-- commands its `config.yaml` and `services/` declare (setup commands, checks,
-- terminal shortcuts, approved commands, MCP servers, regeneration rules,
-- services) run only for a trusted project, as its library definitions
-- already resolved only for one. `project_library_trust` stays the one record
-- of that trust.
--
-- Until now those commands ran for every project, so every project this
-- install already has a checkout for is recorded as trusted, attributed to
-- this install's machine (the principal the desktop operator's acts carry).
-- Nothing that ran before this migration stops running, and a project whose
-- library the operator had not trusted has its definitions in force from now
-- on, because it is one trust. A project added after this is trusted at
-- creation only when its checkout held no `.cairn/`; one that arrives with
-- its own waits for the operator.
INSERT INTO project_library_trust
    (project_id, project_key, project_path, trusted_by_json, trusted_at_ms)
SELECT p.id,
       p.key,
       p.repo_path,
       '{"kind":"machine","device_id":"'
           || COALESCE((SELECT device_id FROM anon_device LIMIT 1), 'this-install')
           || '"}',
       unixepoch() * 1000
  FROM projects p
 WHERE p.repo_path IS NOT NULL
   AND p.repo_path <> ''
   AND NOT EXISTS (
       SELECT 1 FROM project_library_trust t WHERE t.project_id = p.id
   );
