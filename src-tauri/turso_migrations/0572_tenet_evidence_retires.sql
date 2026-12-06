-- lineage: shared
-- rebuild-fk-off: Conserved(tenet_evidence)
-- cairn/8249: a merge can retire a tenet.
--
-- A merged issue is judged against its merged diff first, and the judge may
-- answer `retires`: the merge deleted or replaced the mechanism a tenet
-- describes. One such row wakes the proposing thread on its own, so it joins
-- `contradicts` in the wake's unconsumed partial index. `detail` carries, for
-- a `retires` row, the JSON evidence the wake quotes: the merge commit, the PR,
-- and the matched terms, deleted files and removed symbols that tie this
-- tenet to the diff. It is NULL on every other row.
--
-- The sign CHECK cannot be widened in place, so the table is rebuilt, every
-- column in its order and every row carried, then its indexes as they stood.
--
-- `tenet_evidence_events.issue_id` names the issue an issue-resolution event
-- concluded, so the worker can find its merged commit without parsing the
-- dedupe key. NULL on era events and on events written before this.
CREATE TABLE tenet_evidence_retires_rebuild (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  tenet_id TEXT NOT NULL REFERENCES tenets(id) ON DELETE CASCADE,
  event_id TEXT NOT NULL REFERENCES tenet_evidence_events(id) ON DELETE CASCADE,
  source_uri TEXT NOT NULL,
  sign TEXT NOT NULL CHECK (sign IN ('supports','contradicts','retires')),
  confidence REAL NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
  model TEXT NOT NULL,
  owner_device_id TEXT NOT NULL,
  evaluated_at INTEGER NOT NULL,
  consumed_by_wake TEXT,
  consumed_at INTEGER,
  measured_by TEXT CHECK (measured_by IS NULL OR measured_by IN ('native','logprobs')),
  dismissed_at INTEGER,
  dismissed_by_thread_id TEXT REFERENCES threads(id),
  dismissed_reason TEXT,
  detail TEXT,
  UNIQUE (tenet_id, source_uri)
);
INSERT INTO tenet_evidence_retires_rebuild (
  id, project_id, tenet_id, event_id, source_uri, sign, confidence, model,
  owner_device_id, evaluated_at, consumed_by_wake, consumed_at, measured_by,
  dismissed_at, dismissed_by_thread_id, dismissed_reason
)
SELECT id, project_id, tenet_id, event_id, source_uri, sign, confidence, model,
       owner_device_id, evaluated_at, consumed_by_wake, consumed_at, measured_by,
       dismissed_at, dismissed_by_thread_id, dismissed_reason
  FROM tenet_evidence;
DROP TABLE tenet_evidence;
ALTER TABLE tenet_evidence_retires_rebuild RENAME TO tenet_evidence;
CREATE INDEX tenet_evidence_by_tenet ON tenet_evidence(tenet_id, sign, evaluated_at);
CREATE INDEX tenet_evidence_unconsumed ON tenet_evidence(tenet_id)
  WHERE sign IN ('contradicts','retires') AND consumed_by_wake IS NULL AND dismissed_at IS NULL;
CREATE INDEX idx_tenet_evidence_event_id ON tenet_evidence(event_id);
CREATE INDEX idx_tenet_evidence_project_id ON tenet_evidence(project_id);
CREATE INDEX tenet_evidence_by_dismissing_thread ON tenet_evidence(dismissed_by_thread_id);

ALTER TABLE tenet_evidence_events ADD COLUMN issue_id TEXT;
