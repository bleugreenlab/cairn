-- lineage: private
-- A thread's address is cairn://p/{project}/t/{name}. These columns are looked up by
-- exact text or name where something is delivered, so a flat address in them is
-- rewritten. Attributed, signed and authored text keeps its bytes and is compared by
-- identity instead.

CREATE TABLE _names_never_flat_threads (name TEXT PRIMARY KEY);
INSERT INTO _names_never_flat_threads (name) VALUES
  ('actions'), ('addons'), ('agents'), ('all'), ('attachments'), ('browser'), ('camps'),
  ('chat'), ('check-observations'), ('check-requests'), ('check-results'), ('codemap'),
  ('comments'), ('events'), ('headlines'), ('notices'), ('images'), ('impact'),
  ('issues'), ('map'), ('messages'), ('metrics'), ('pages'), ('posts'), ('previews'),
  ('publish'), ('pull-requests'), ('queue'), ('recipes'), ('references'), ('repl'),
  ('requests'), ('home'), ('responses'), ('roadmaps'), ('routes'), ('search'),
  ('services'), ('settings'), ('merge-queue'), ('skills'), ('symbols'), ('t'),
  ('tenets'), ('terminal'), ('threads'), ('vcs'), ('wakes'), ('workflows');

CREATE TABLE _flat_thread_addresses (
  old TEXT PRIMARY KEY,
  start INTEGER,
  project TEXT,
  path TEXT,
  name TEXT,
  new TEXT
);

INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT owner_uri FROM execution_outputs WHERE instr(owner_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT owner_uri FROM node_scratches WHERE instr(owner_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT page_uri FROM page_calls WHERE instr(page_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT target_uri FROM channel_conversation_binding WHERE instr(target_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT target_uri FROM channel_inbound WHERE instr(target_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT binding_ref FROM channel_outbound WHERE instr(binding_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT sender_home FROM operator_messages WHERE instr(sender_home, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT action_ref FROM channel_ask_action WHERE instr(action_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT binding_ref FROM channel_ask_resolution WHERE instr(binding_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT action_ref FROM channel_ask_resolution WHERE instr(action_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT "key" FROM attention_pushes WHERE instr("key", 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT content_ref FROM attention_pushes WHERE delivered_event_id IS NULL AND retired_at IS NULL AND instr(content_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT source_ref FROM wake_subscriptions WHERE instr(source_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT mute_until_ref FROM wake_subscriptions WHERE instr(mute_until_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT source_ref FROM suppressed_wakes WHERE instr(source_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT latest_detail_uri FROM suppressed_wakes WHERE instr(latest_detail_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT resource_uri FROM resource_notices WHERE instr(resource_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT author FROM resource_notices WHERE instr(author, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT fact_identity FROM route_firings WHERE instr(fact_identity, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT sink_ref FROM route_firings WHERE instr(sink_ref, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT recipient_thread FROM route_decision_feedback WHERE instr(recipient_thread, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT reroute_to FROM route_decision_feedback WHERE instr(reroute_to, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT uri FROM resource_embeddings WHERE instr(uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT source_uri FROM tenet_evidence WHERE instr(source_uri, 'cairn://p/') > 0;
INSERT OR IGNORE INTO _flat_thread_addresses (old) SELECT source_uri FROM tenet_evidence_events WHERE instr(source_uri, 'cairn://p/') > 0;

-- The address starts at the first cairn://p/, which a key may carry behind a prefix.
UPDATE _flat_thread_addresses SET start = instr(old, 'cairn://p/') + 10;
DELETE FROM _flat_thread_addresses WHERE instr(substr(old, start), '/') = 0;
UPDATE _flat_thread_addresses
   SET project = substr(old, start, instr(substr(old, start), '/') - 1),
       path = substr(old, start + instr(substr(old, start), '/'));
UPDATE _flat_thread_addresses
   SET name = substr(path, 1, length(path) - length(ltrim(path, 'abcdefghijklmnopqrstuvwxyz0123456789-')));
DELETE FROM _flat_thread_addresses
 WHERE name = ''
    OR ltrim(name, '0123456789') = ''
    OR substr(name, 1, 1) = '-'
    OR substr(name, length(name), 1) = '-'
    OR substr(path, length(name) + 1, 1) NOT IN ('', '/', '?', '#', ':')
    OR instr(project, '?') > 0
    OR instr(project, '#') > 0
    OR EXISTS (SELECT 1 FROM _names_never_flat_threads never WHERE never.name = _flat_thread_addresses.name);
UPDATE _flat_thread_addresses
   SET new = substr(old, 1, start - 1) || lower(project) || '/t/' || path;

-- OR IGNORE leaves a flat row alone where its /t/ twin already holds a unique key, so
-- the store still opens.
UPDATE OR IGNORE execution_outputs SET owner_uri = (SELECT new FROM _flat_thread_addresses WHERE old = owner_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = owner_uri);
UPDATE OR IGNORE node_scratches SET owner_uri = (SELECT new FROM _flat_thread_addresses WHERE old = owner_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = owner_uri);
UPDATE OR IGNORE page_calls SET page_uri = (SELECT new FROM _flat_thread_addresses WHERE old = page_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = page_uri);
UPDATE OR IGNORE channel_conversation_binding SET target_uri = (SELECT new FROM _flat_thread_addresses WHERE old = target_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = target_uri);
UPDATE OR IGNORE channel_inbound SET target_uri = (SELECT new FROM _flat_thread_addresses WHERE old = target_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = target_uri);
UPDATE OR IGNORE channel_outbound SET binding_ref = (SELECT new FROM _flat_thread_addresses WHERE old = binding_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = binding_ref);
UPDATE OR IGNORE operator_messages SET sender_home = (SELECT new FROM _flat_thread_addresses WHERE old = sender_home) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = sender_home);
UPDATE OR IGNORE channel_ask_action SET action_ref = (SELECT new FROM _flat_thread_addresses WHERE old = action_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = action_ref);
UPDATE OR IGNORE channel_ask_resolution SET binding_ref = (SELECT new FROM _flat_thread_addresses WHERE old = binding_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = binding_ref);
UPDATE OR IGNORE channel_ask_resolution SET action_ref = (SELECT new FROM _flat_thread_addresses WHERE old = action_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = action_ref);
UPDATE OR IGNORE attention_pushes SET "key" = (SELECT new FROM _flat_thread_addresses WHERE old = "key") WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = "key");
UPDATE OR IGNORE attention_pushes SET content_ref = (SELECT new FROM _flat_thread_addresses WHERE old = content_ref) WHERE delivered_event_id IS NULL AND retired_at IS NULL AND EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = content_ref);
UPDATE OR IGNORE wake_subscriptions SET source_ref = (SELECT new FROM _flat_thread_addresses WHERE old = source_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = source_ref);
UPDATE OR IGNORE wake_subscriptions SET mute_until_ref = (SELECT new FROM _flat_thread_addresses WHERE old = mute_until_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = mute_until_ref);
UPDATE OR IGNORE suppressed_wakes SET source_ref = (SELECT new FROM _flat_thread_addresses WHERE old = source_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = source_ref);
UPDATE OR IGNORE suppressed_wakes SET latest_detail_uri = (SELECT new FROM _flat_thread_addresses WHERE old = latest_detail_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = latest_detail_uri);
UPDATE OR IGNORE resource_notices SET resource_uri = (SELECT new FROM _flat_thread_addresses WHERE old = resource_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = resource_uri);
UPDATE OR IGNORE resource_notices SET author = (SELECT new FROM _flat_thread_addresses WHERE old = author) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = author);
UPDATE OR IGNORE route_firings SET fact_identity = (SELECT new FROM _flat_thread_addresses WHERE old = fact_identity) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = fact_identity);
UPDATE OR IGNORE route_firings SET sink_ref = (SELECT new FROM _flat_thread_addresses WHERE old = sink_ref) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = sink_ref);
UPDATE OR IGNORE route_decision_feedback SET recipient_thread = (SELECT new FROM _flat_thread_addresses WHERE old = recipient_thread) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = recipient_thread);
UPDATE OR IGNORE route_decision_feedback SET reroute_to = (SELECT new FROM _flat_thread_addresses WHERE old = reroute_to) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = reroute_to);
UPDATE OR IGNORE resource_embeddings SET uri = (SELECT new FROM _flat_thread_addresses WHERE old = uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = uri);
UPDATE OR IGNORE tenet_evidence SET source_uri = (SELECT new FROM _flat_thread_addresses WHERE old = source_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = source_uri);
UPDATE OR IGNORE tenet_evidence_events SET source_uri = (SELECT new FROM _flat_thread_addresses WHERE old = source_uri) WHERE EXISTS (SELECT 1 FROM _flat_thread_addresses WHERE old = source_uri);

DROP TABLE _flat_thread_addresses;
DROP TABLE _names_never_flat_threads;

DROP VIEW thread_db_roots;
-- Same project key and parent path as the thread URI formatter.
CREATE VIEW thread_db_roots(thread_id, project, db_root) AS
SELECT t.id, lower(p.key),
       'cairn://p/' || lower(p.key) || '/t/' ||
       COALESCE(parent.name || '/', '') || t.name || '/db'
  FROM threads t
  JOIN projects p ON p.id = t.project_id
  LEFT JOIN threads parent ON parent.id = t.parent_thread_id;
