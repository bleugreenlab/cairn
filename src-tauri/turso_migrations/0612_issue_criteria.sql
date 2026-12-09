-- lineage: private
-- cairn/8651 (tenet 1509 step 2): an issue's success criteria. A criterion
-- predicts that a project metric will satisfy `comparison threshold` within
-- `within_seconds` of the change going live; it is baselined when filed,
-- frozen when the issue merges, and judged once by the metrics scheduler.
-- docs/metrics.md, "Success criteria", is the design.
--
-- `metric_name` is the key: a metric name is unique in its project and stays
-- reserved after retirement, so it names the metric before it exists.
-- `metric_id` is filled once it does; a metric leaves only with its project,
-- so it carries no foreign key. The baseline and the judged aggregate are
-- stored as numbers, so reading retention can never take the evidence away.
CREATE TABLE issue_criteria (
 id INTEGER PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 issue_id TEXT NOT NULL REFERENCES issues(id) ON DELETE CASCADE,
 metric_name TEXT NOT NULL,
 metric_id INTEGER,
 recipient_thread_id TEXT REFERENCES threads(id) ON DELETE SET NULL,
 created_by TEXT NOT NULL,
 -- The execution that wrote the criterion; NULL for a person.
 filed_recipe TEXT,
 filed_model TEXT,
 filed_effort TEXT,
 created_at_ms INTEGER NOT NULL,
 updated_at_ms INTEGER NOT NULL,
 edit_count INTEGER NOT NULL DEFAULT 0,
 comparison TEXT NOT NULL CHECK(comparison IN ('<','<=','>','>=','=')),
 threshold REAL NOT NULL,
 within_seconds INTEGER NOT NULL CHECK(within_seconds BETWEEN 3600 AND 15552000),
 starts TEXT NOT NULL CHECK(starts IN ('live','merge','revision')),
 min_n INTEGER CHECK(min_n IS NULL OR min_n >= 1),
 confidence REAL CHECK(confidence IS NULL OR confidence BETWEEN 0 AND 1),
 -- As first filed, never updated: a threshold moved toward the observed
 -- value before merge would otherwise read as a good prediction.
 first_comparison TEXT NOT NULL,
 first_threshold REAL NOT NULL,
 first_within_seconds INTEGER NOT NULL,
 state TEXT NOT NULL CHECK(state IN ('pending_baseline','open','awaiting_start','judging','met','missed','insufficient','dropped','withdrawn')),
 -- Why it was dropped, withdrawn or insufficient, or what its start waits on.
 reason TEXT,
 baseline_from_ms INTEGER,
 baseline_to_ms INTEGER,
 baseline_value REAL,
 baseline_readings INTEGER,
 baseline_failed INTEGER,
 baseline_at_ms INTEGER,
 frozen_at_ms INTEGER,
 merge_commit TEXT,
 base_commit TEXT,
 -- The `liveAt` value read at the target before the merge, or why it could
 -- not be read, exactly as found.
 live_at_raw TEXT,
 start_kind TEXT CHECK(start_kind IS NULL OR start_kind IN ('merge','runner_boot','revision')),
 -- The merging execution, copied: a join through executions breaks when a
 -- recipe is edited.
 recipe TEXT,
 model TEXT,
 start_at_ms INTEGER,
 deadline_at_ms INTEGER,
 metric_generation INTEGER,
 judged_value REAL,
 judged_readings INTEGER,
 judged_failed INTEGER,
 verdict_at_ms INTEGER
);
-- The issue read, the upsert by metric, and one live criterion per metric.
CREATE UNIQUE INDEX idx_issue_criteria_issue_metric ON issue_criteria(issue_id, metric_name) WHERE state <> 'withdrawn';
-- Deleting an issue cascades to its criteria, withdrawn ones included; a
-- partial index cannot serve that, so this one is full.
CREATE INDEX idx_issue_criteria_issue ON issue_criteria(issue_id);
-- The scheduler's due selection.
CREATE INDEX idx_issue_criteria_due ON issue_criteria(deadline_at_ms, id) WHERE state IN ('awaiting_start','judging');
-- A landed reading's baseline capture and revision readiness, and the
-- project cascade (full for the same reason).
CREATE INDEX idx_issue_criteria_waiting ON issue_criteria(project_id, metric_name);
-- Deleting a thread sets its criteria's recipient to NULL; this keeps that a seek.
CREATE INDEX idx_issue_criteria_recipient ON issue_criteria(recipient_thread_id);
