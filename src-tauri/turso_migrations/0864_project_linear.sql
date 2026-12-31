-- lineage: private
-- A project's own Linear app connection, the agent sessions it receives, and
-- the durable queues in both directions.
--
-- No column here holds a secret: the client secret, webhook secret and OAuth
-- tokens live in the secret store under the project's scope. Threads are held
-- by id so a rename keeps its sessions; addresses are built when shown.
CREATE TABLE project_linear_connections (
  project_id TEXT PRIMARY KEY NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  status TEXT NOT NULL DEFAULT 'setup'
    CHECK (status IN ('setup', 'connected', 'needs_sign_in', 'disconnected')),
  client_id TEXT,
  endpoint_id TEXT,
  -- 0 while the endpoint still verifies against the placeholder it was minted
  -- with, before Linear has issued the real webhook secret.
  webhook_secret_set INTEGER NOT NULL DEFAULT 0 CHECK (webhook_secret_set IN (0, 1)),
  organization_id TEXT,
  organization_name TEXT,
  organization_url_key TEXT,
  app_user_id TEXT,
  handler_thread_id TEXT REFERENCES threads(id) ON DELETE SET NULL,
  token_expires_at INTEGER,
  last_error TEXT,
  last_error_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  connected_at INTEGER
);
CREATE INDEX project_linear_connections_handler
  ON project_linear_connections(handler_thread_id);

-- `id` is Linear's agent session id; `number` counts the project's sessions in
-- filing order and is the one its address carries. `client_id` and `organization_id` name the
-- installation the session belongs to: only that one may post to it.
CREATE TABLE linear_sessions (
  id TEXT PRIMARY KEY NOT NULL,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  number INTEGER NOT NULL,
  client_id TEXT NOT NULL,
  organization_id TEXT NOT NULL,
  linear_issue_id TEXT,
  linear_issue_identifier TEXT,
  linear_issue_title TEXT,
  linear_issue_url TEXT,
  actor_id TEXT,
  actor_name TEXT,
  thread_id TEXT REFERENCES threads(id) ON DELETE SET NULL,
  issue_id TEXT REFERENCES issues(id) ON DELETE SET NULL,
  attached_at INTEGER,
  stopped_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  UNIQUE (project_id, number)
);
CREATE INDEX linear_sessions_project ON linear_sessions(project_id, updated_at);
CREATE INDEX linear_sessions_thread ON linear_sessions(thread_id);
CREATE INDEX linear_sessions_issue ON linear_sessions(issue_id);

-- `payload_json` is emptied once the delivery is done; the audit copy is in
-- ingress_events under its own retention.
CREATE TABLE linear_inbound (
  seq INTEGER PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  session_id TEXT NOT NULL REFERENCES linear_sessions(id) ON DELETE CASCADE,
  delivery_key TEXT NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('created', 'prompted', 'stop')),
  payload_json TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'failed')),
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  processed_at INTEGER,
  UNIQUE (project_id, delivery_key)
);
CREATE INDEX linear_inbound_session ON linear_inbound(session_id);
CREATE INDEX linear_inbound_pending ON linear_inbound(seq) WHERE state = 'pending';

-- `id` is a UUID handed to Linear as the activity or comment id, so a retry
-- after a lost reply names the same object. `seq` is the order within a session.
CREATE TABLE linear_outbound (
  seq INTEGER PRIMARY KEY,
  id TEXT NOT NULL UNIQUE,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  session_id TEXT NOT NULL REFERENCES linear_sessions(id) ON DELETE CASCADE,
  dedupe_key TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('activity', 'comment')),
  content_json TEXT NOT NULL,
  -- 1 when a permanent rejection falls back to a comment on the Linear issue.
  major INTEGER NOT NULL DEFAULT 0 CHECK (major IN (0, 1)),
  -- 1 for an attached issue's progress, which a stop withdraws while unsent.
  progress INTEGER NOT NULL DEFAULT 0 CHECK (progress IN (0, 1)),
  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'sent', 'failed')),
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  sent_at INTEGER,
  UNIQUE (session_id, dedupe_key)
);
CREATE INDEX linear_outbound_project ON linear_outbound(project_id);
CREATE INDEX linear_outbound_pending ON linear_outbound(session_id, seq) WHERE state = 'pending';
