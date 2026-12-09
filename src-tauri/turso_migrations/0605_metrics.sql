-- lineage: private
-- cairn/8648 (tenet 1509): project metrics. A metric is a named, owned
-- number a project reads on a schedule (SQL) or is told (push), keeping every
-- reading. docs/metrics.md is the design.
--
-- The owner is a thread by stable id. Deleting it must not delete the
-- definition or its history, so the key is SET NULL and `owner_name` keeps
-- what the list shows for an owner that no longer exists.
CREATE TABLE metrics (
 id INTEGER PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 name TEXT NOT NULL,
 owner_thread_id TEXT REFERENCES threads(id) ON DELETE SET NULL,
 owner_name TEXT NOT NULL,
 source_kind TEXT NOT NULL CHECK(source_kind IN ('sql','push')),
 sql TEXT,
 cadence_seconds INTEGER,
 unit TEXT,
 description TEXT,
 -- The merged-but-undeployed issue a pending SQL validation waits on
 -- (cairn/8420's rule, shared with wake measures).
 validation_issue_uri TEXT,
 validation TEXT NOT NULL DEFAULT 'validated' CHECK(validation IN ('validated','pending','failed')),
 validation_error TEXT,
 status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','owner_unavailable','retired')),
 unavailable_since_ms INTEGER,
 -- Bumped by every definition change, transfer and retirement; an attempt
 -- that began under an older generation cannot commit.
 generation INTEGER NOT NULL DEFAULT 1,
 created_by TEXT NOT NULL,
 created_at_ms INTEGER NOT NULL,
 updated_at_ms INTEGER NOT NULL,
 retired_at_ms INTEGER,
 -- When the current occurrence was due (lateness counts from here), when
 -- the scheduler may next start it (a retry or lease expiry moves only
 -- this), and the attempt it holds.
 scheduled_due_at_ms INTEGER,
 next_due_at_ms INTEGER,
 last_started_at_ms INTEGER,
 current_attempt_id INTEGER,
 lease_until_ms INTEGER,
 alert_op TEXT CHECK(alert_op IN ('<','<=','>','>=','=')),
 alert_threshold REAL,
 alert_consecutive INTEGER CHECK(alert_consecutive IS NULL OR alert_consecutive BETWEEN 1 AND 1000),
 -- JSON array of thread ids; NULL tells the current owner.
 alert_recipients TEXT,
 alert_streak INTEGER NOT NULL DEFAULT 0,
 alerting INTEGER NOT NULL DEFAULT 0 CHECK(alerting IN (0,1)),
 -- The observed time of the last reading that counted as evidence; an
 -- older (backfilled) reading is kept but cannot move the alert.
 alert_evidence_at_ms INTEGER,
 CHECK ((source_kind = 'sql') = (sql IS NOT NULL AND cadence_seconds IS NOT NULL)),
 CHECK ((alert_op IS NULL) = (alert_threshold IS NULL) AND (alert_op IS NULL) = (alert_consecutive IS NULL))
);
CREATE UNIQUE INDEX idx_metrics_project_name ON metrics(project_id, name);
CREATE INDEX idx_metrics_project_owner ON metrics(project_id, owner_thread_id, name);
CREATE INDEX idx_metrics_due ON metrics(next_due_at_ms, id) WHERE status = 'active' AND source_kind = 'sql';
CREATE INDEX idx_metrics_project_source ON metrics(project_id, source_kind, id);
-- Deleting a thread sets its metrics' owner to NULL; this keeps that a seek.
CREATE INDEX idx_metrics_owner ON metrics(owner_thread_id);

-- One row per reading or scheduled attempt. A scheduled attempt is inserted
-- `running` before its query runs, so the rows are also the durable start
-- budget and what a restart recovers; it is finalized once, to `ok` or
-- `failed`. A push is inserted `ok`.
CREATE TABLE metric_readings (
 id INTEGER PRIMARY KEY,
 metric_id INTEGER NOT NULL REFERENCES metrics(id) ON DELETE CASCADE,
 generation INTEGER NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('running','ok','failed')),
 -- Observed time: a scheduled read's start, or a push's `at`.
 at_ms INTEGER NOT NULL,
 -- When the row was inserted.
 recorded_at_ms INTEGER NOT NULL,
 started_at_ms INTEGER,
 completed_at_ms INTEGER,
 value REAL,
 n INTEGER CHECK(n IS NULL OR n >= 0),
 revision TEXT,
 error TEXT,
 CHECK (status <> 'running' OR started_at_ms IS NOT NULL),
 CHECK (CASE status
   WHEN 'ok' THEN value IS NOT NULL AND abs(value) <= 1.7976931348623157e308 AND error IS NULL
   WHEN 'failed' THEN error IS NOT NULL AND value IS NULL AND n IS NULL
   ELSE value IS NULL AND n IS NULL AND error IS NULL
 END)
);
CREATE INDEX idx_metric_readings_metric_at ON metric_readings(metric_id, at_ms, id);
CREATE INDEX idx_metric_readings_metric_revision ON metric_readings(metric_id, revision, at_ms, id);
CREATE INDEX idx_metric_readings_metric_recorded ON metric_readings(metric_id, recorded_at_ms, id);
CREATE INDEX idx_metric_readings_at ON metric_readings(at_ms, id);
CREATE INDEX idx_metric_readings_started ON metric_readings(started_at_ms, id) WHERE started_at_ms IS NOT NULL;
CREATE INDEX idx_metric_readings_running ON metric_readings(started_at_ms, id) WHERE status = 'running';

-- The placement queue-wait metric (and any per-project window over batch
-- starts) seeks a project's recent starts instead of scanning the ledger.
CREATE INDEX idx_run_batch_requests_project_started ON run_batch_requests(project_id, started_ms) WHERE started_ms IS NOT NULL;
