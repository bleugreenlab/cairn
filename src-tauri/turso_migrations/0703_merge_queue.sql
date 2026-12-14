-- lineage: private
-- The merge queue's durable state (docs/checks.md, "Merge queue").
-- `cairn_db::storage::merge_queue` is the only writer of every table here.
--
-- State, purpose, pool and priority columns are TEXT validated by that module,
-- not CHECK constraints: a CHECK cannot be widened without rebuilding the table,
-- and the queue's operational vocabulary is expected to grow. The hard
-- constraints are identity invariants only: one active entry per PR, and a
-- batch's identity, base and members never change once written.
-- `reentry_of` and `parent_batch_id` name rows of their own table without a
-- foreign key, so a project's deletion can sweep each table in one statement.

-- One approved exact head checked into the queue. `state` is queued, batched,
-- landed, ejected or withdrawn; queued and batched are active. Rebatching keeps
-- the row (and so its check-in time); a fix round re-enters as a new row whose
-- `reentry_of` names the entry it follows, carrying `first_checked_in_at_ms`.
-- `owner_batch_id` is the one batch that holds a batched entry's claim and may
-- settle it; membership rows are provenance and grant nothing. It names a
-- batch without a foreign key, for the same sweep reason.
CREATE TABLE merge_queue_entries (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    issue_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    authorization_ref TEXT NOT NULL,
    priority TEXT NOT NULL,
    risk_tier TEXT NOT NULL,
    risk_reason TEXT,
    scope_json TEXT,
    evaluated_base_sha TEXT,
    quarantine_ref TEXT,
    reentry_of TEXT,
    fix_round INTEGER NOT NULL DEFAULT 0,
    checked_in_at_ms INTEGER NOT NULL,
    first_checked_in_at_ms INTEGER NOT NULL,
    state TEXT NOT NULL,
    state_reason TEXT,
    state_since_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    owner_batch_id TEXT,
    CHECK ((state = 'batched') = (owner_batch_id IS NOT NULL))
);
CREATE INDEX idx_merge_queue_entries_owner
    ON merge_queue_entries(owner_batch_id)
    WHERE owner_batch_id IS NOT NULL;
CREATE UNIQUE INDEX idx_merge_queue_entries_one_active
    ON merge_queue_entries(project_id, issue_id)
    WHERE state IN ('queued', 'batched');
CREATE INDEX idx_merge_queue_entries_project_state
    ON merge_queue_entries(project_id, state);
CREATE INDEX idx_merge_queue_entries_reentry
    ON merge_queue_entries(reentry_of)
    WHERE reentry_of IS NOT NULL;

-- One candidate: ordered members on an exact base. `state` is queued, running,
-- verifying_survivors, landed, ejected or aborted; `wait` names an operational
-- wait inside a live state. `claim_generation` fences every transition: a writer
-- names the generation it read and loses if another writer moved first.
CREATE TABLE merge_queue_batches (
    id TEXT PRIMARY KEY NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    pool TEXT NOT NULL,
    purpose TEXT NOT NULL,
    parent_batch_id TEXT,
    incident_ref TEXT,
    base_sha TEXT NOT NULL,
    candidate_sha TEXT,
    tree_oid TEXT,
    sealed_json TEXT,
    publication_ref TEXT,
    state TEXT NOT NULL,
    wait TEXT,
    state_reason TEXT,
    claim_generation INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    state_since_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    finished_at_ms INTEGER
);
CREATE INDEX idx_merge_queue_batches_project_state
    ON merge_queue_batches(project_id, state);
CREATE INDEX idx_merge_queue_batches_parent
    ON merge_queue_batches(parent_batch_id)
    WHERE parent_batch_id IS NOT NULL;
CREATE TRIGGER merge_queue_batches_identity_immutable
BEFORE UPDATE OF id, project_id, pool, purpose, parent_batch_id, base_sha, created_at_ms
ON merge_queue_batches
BEGIN
    SELECT RAISE(ABORT, 'a merge queue batch''s identity and base are immutable');
END;

-- A batch's members in candidate order.
CREATE TABLE merge_queue_batch_members (
    batch_id TEXT NOT NULL REFERENCES merge_queue_batches(id),
    entry_id TEXT NOT NULL REFERENCES merge_queue_entries(id),
    project_id TEXT NOT NULL REFERENCES projects(id),
    position INTEGER NOT NULL,
    PRIMARY KEY (batch_id, entry_id),
    UNIQUE (batch_id, position)
);
CREATE INDEX idx_merge_queue_batch_members_entry
    ON merge_queue_batch_members(entry_id);
CREATE INDEX idx_merge_queue_batch_members_project
    ON merge_queue_batch_members(project_id);
CREATE TRIGGER merge_queue_batch_members_immutable
BEFORE UPDATE ON merge_queue_batch_members
BEGIN
    SELECT RAISE(ABORT, 'merge queue batch membership is immutable');
END;

-- The check lanes a batch sealed, keyed by a deterministic lane key (suite and,
-- where it matters, platform), with the request that runs each and the
-- observation that settled it. Observation ids carry no FK: check retention
-- must not erase a batch's evidence trail.
CREATE TABLE merge_queue_batch_lanes (
    batch_id TEXT NOT NULL REFERENCES merge_queue_batches(id),
    lane_key TEXT NOT NULL,
    project_id TEXT NOT NULL REFERENCES projects(id),
    check_request_id TEXT,
    observation_id TEXT,
    created_at_ms INTEGER NOT NULL,
    settled_at_ms INTEGER,
    PRIMARY KEY (batch_id, lane_key)
);
CREATE INDEX idx_merge_queue_batch_lanes_project
    ON merge_queue_batch_lanes(project_id);

-- Every entry and batch state change, written in the transaction that makes
-- it. Latency, depth and drain telemetry read this.
CREATE TABLE merge_queue_events (
    id INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id),
    subject_kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    wait TEXT,
    reason TEXT,
    at_ms INTEGER NOT NULL
);
CREATE INDEX idx_merge_queue_events_subject
    ON merge_queue_events(subject_kind, subject_id);
CREATE INDEX idx_merge_queue_events_project_at
    ON merge_queue_events(project_id, at_ms);

-- Follow-up effects (harness outcomes, risk outcome attachment, operator
-- notices) a transition owes, committed with it and delivered after.
CREATE TABLE merge_queue_outbox (
    id INTEGER PRIMARY KEY,
    project_id TEXT NOT NULL REFERENCES projects(id),
    dedupe_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_ms INTEGER NOT NULL,
    last_error TEXT,
    delivered_at_ms INTEGER,
    UNIQUE (project_id, dedupe_key)
);
CREATE INDEX idx_merge_queue_outbox_due
    ON merge_queue_outbox(next_attempt_ms)
    WHERE delivered_at_ms IS NULL;

-- Per-project adaptive state: the ordinary Pool H batch-size cap that
-- additive-increase / multiplicative-decrease moves. Its bounds are runtime
-- policy, not schema.
CREATE TABLE merge_queue_project_state (
    project_id TEXT PRIMARY KEY NOT NULL REFERENCES projects(id),
    batch_cap INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL
);
