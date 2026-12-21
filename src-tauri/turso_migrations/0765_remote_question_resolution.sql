-- lineage: private

CREATE TABLE prompts_rebuilt (
  id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  questions TEXT NOT NULL,
  response TEXT,
  created_at INTEGER NOT NULL,
  answered_at INTEGER,
  turn_id TEXT,
  uri_segment TEXT,
  job_id TEXT,
  tool_use_id TEXT,
  resolution_id TEXT,
  resolution_surface TEXT CHECK (resolution_surface IN ('resource_patch','channel_reply','remote_intent','non_operator_invoke','local_invoke','authenticated_operator','authenticated_desktop','remote_client','legacy_unknown')),
  resolution_provider TEXT,
  resolution_conversation TEXT,
  resolution_actor TEXT,
  mcp_wait_id TEXT,
  mcp_consumed_at INTEGER,
  withdrawn_at INTEGER,
  withdrawn_cause TEXT,
  resume_error TEXT,
  background INTEGER NOT NULL DEFAULT 0,
  context TEXT,
  asked_recipient_kind TEXT NOT NULL DEFAULT 'operator' CHECK (asked_recipient_kind IN ('operator', 'thread')),
  source_prompt_id TEXT,
  FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE,
  FOREIGN KEY (turn_id) REFERENCES turns(id),
  FOREIGN KEY (mcp_wait_id) REFERENCES agent_waits(id) ON DELETE CASCADE
);

INSERT INTO prompts_rebuilt (
  id, run_id, questions, response, created_at, answered_at, turn_id,
  uri_segment, job_id, tool_use_id, resolution_id, resolution_surface,
  resolution_provider, resolution_conversation, resolution_actor,
  mcp_wait_id, mcp_consumed_at, withdrawn_at, withdrawn_cause, resume_error,
  background, context, asked_recipient_kind, source_prompt_id
)
SELECT
  id, run_id, questions, response, created_at, answered_at, turn_id,
  uri_segment, job_id, tool_use_id, resolution_id, resolution_surface,
  resolution_provider, resolution_conversation, resolution_actor,
  mcp_wait_id, mcp_consumed_at, withdrawn_at, withdrawn_cause, resume_error,
  background, context, asked_recipient_kind, source_prompt_id
FROM prompts;

DROP TABLE prompts;
ALTER TABLE prompts_rebuilt RENAME TO prompts;

CREATE INDEX idx_prompts_run_id ON prompts(run_id);
CREATE INDEX idx_prompts_turn_id ON prompts(turn_id);
CREATE INDEX idx_prompts_uri_segment ON prompts(uri_segment);
CREATE UNIQUE INDEX idx_prompts_job_uri_segment
  ON prompts(job_id, uri_segment)
  WHERE job_id IS NOT NULL AND uri_segment IS NOT NULL;
CREATE INDEX idx_prompts_mcp_wait ON prompts(mcp_wait_id);
CREATE INDEX idx_prompts_source ON prompts(source_prompt_id) WHERE source_prompt_id IS NOT NULL;
CREATE INDEX idx_prompts_open ON prompts(turn_id) WHERE response IS NULL AND withdrawn_at IS NULL;

CREATE TRIGGER validate_prompt_provenance_update BEFORE UPDATE OF resolution_surface,resolution_provider,resolution_conversation,resolution_actor ON prompts
WHEN (NEW.resolution_surface = 'channel_reply' AND (COALESCE(NEW.resolution_provider,'') = '' OR COALESCE(NEW.resolution_conversation,'') = '' OR COALESCE(NEW.resolution_actor,'') = ''))
  OR (NEW.resolution_surface <> 'channel_reply' AND (NEW.resolution_provider IS NOT NULL OR NEW.resolution_conversation IS NOT NULL))
  OR (NEW.resolution_surface = 'resource_patch' AND COALESCE(NEW.resolution_actor,'') = '')
BEGIN SELECT RAISE(ABORT, 'invalid prompt provenance'); END;

CREATE TABLE channel_ask_resolution_rebuilt (
  binding_ref TEXT PRIMARY KEY,
  action_ref TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('question', 'permission')),
  answer TEXT NOT NULL,
  winner_provider TEXT NOT NULL,
  winner_conversation TEXT NOT NULL,
  resolved_at INTEGER NOT NULL,
  domain_resolved_at INTEGER,
  resolution_id TEXT,
  winner_surface TEXT CHECK (winner_surface IN ('resource_patch','channel_reply','remote_intent','non_operator_invoke','local_invoke','authenticated_operator','authenticated_desktop','remote_client','legacy_unknown')),
  winner_actor TEXT
);

INSERT INTO channel_ask_resolution_rebuilt
SELECT binding_ref, action_ref, kind, answer, winner_provider, winner_conversation, resolved_at,
       domain_resolved_at, resolution_id, winner_surface, winner_actor FROM channel_ask_resolution;
DROP TABLE channel_ask_resolution;
ALTER TABLE channel_ask_resolution_rebuilt RENAME TO channel_ask_resolution;

CREATE INDEX idx_channel_ask_resolution_action ON channel_ask_resolution(action_ref, domain_resolved_at);

CREATE UNIQUE INDEX idx_channel_ask_resolution_id ON channel_ask_resolution(resolution_id);

CREATE TRIGGER validate_channel_ask_resolution_provenance_insert BEFORE INSERT ON channel_ask_resolution
WHEN (NEW.winner_surface = 'channel_reply' AND (NEW.winner_provider = '' OR NEW.winner_conversation = '' OR COALESCE(NEW.winner_actor,'') = ''))
  OR (NEW.winner_surface <> 'channel_reply' AND (NEW.winner_provider <> '' OR NEW.winner_conversation <> ''))
  OR (NEW.winner_surface = 'resource_patch' AND COALESCE(NEW.winner_actor,'') = '')
BEGIN SELECT RAISE(ABORT, 'invalid ask resolution provenance'); END;
CREATE TRIGGER validate_channel_ask_resolution_provenance_update BEFORE UPDATE OF winner_surface,winner_provider,winner_conversation,winner_actor ON channel_ask_resolution
WHEN (NEW.winner_surface = 'channel_reply' AND (NEW.winner_provider = '' OR NEW.winner_conversation = '' OR COALESCE(NEW.winner_actor,'') = ''))
  OR (NEW.winner_surface <> 'channel_reply' AND (NEW.winner_provider <> '' OR NEW.winner_conversation <> ''))
  OR (NEW.winner_surface = 'resource_patch' AND COALESCE(NEW.winner_actor,'') = '')
BEGIN SELECT RAISE(ABORT, 'invalid ask resolution provenance'); END;

