-- lineage: private
-- rebuild-fk-off: Conserved(check_requests), Conserved(check_lane_adoptions), Conserved(check_lane_adoption_waiters)

-- Merge-queue batch lanes (tenet 1547) are a check consumer of their own:
-- filed by the merge-queue coordinator, interrupted only by it, and re-driven
-- after a restart with the batch, lane, recovery rank and isolation they were
-- filed with. The consumer CHECK cannot be widened in place, so each table that
-- carries it is rebuilt.

CREATE TABLE check_requests_rebuilt (
    id TEXT PRIMARY KEY,
    project_id TEXT NOT NULL,
    suite TEXT NOT NULL,
    revision_spec TEXT,
    subject_job_id TEXT,
    selector_json TEXT,
    retry INTEGER NOT NULL DEFAULT 0,
    consumer TEXT NOT NULL CHECK(consumer IN ('requested','write','turn_end','main_cadence','merge_queue')),
    requester_ref TEXT NOT NULL,
    requester_job_id TEXT,
    priority TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('accepted','queued','granted','running','recorded','failed','cancelled','lost')),
    commit_sha TEXT,
    open_key TEXT UNIQUE,
    driven_by TEXT,
    tree_hash TEXT,
    input_hash TEXT,
    disposition TEXT,
    context_json TEXT,
    publication_id TEXT,
    request_id TEXT,
    attempt_id TEXT,
    executor TEXT,
    diagnostic TEXT,
    held_by TEXT,
    held_at_ms INTEGER,
    held_count INTEGER NOT NULL DEFAULT 0,
    pinned_executor TEXT,
    waiting_to_learn TEXT,
    observation_id TEXT,
    outcome_json TEXT,
    evidence TEXT,
    cancel_requested_by TEXT,
    accepted_at_ms INTEGER NOT NULL,
    queued_at_ms INTEGER,
    state_since_ms INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    cadence TEXT,
    number INTEGER,
    selection TEXT,
    filing_sha TEXT,
    replacement_candidate_for TEXT,
    queued_replacement_reason TEXT,
    reuse_note TEXT,
    reuse_note_ms INTEGER,
    reuse_environment_hash TEXT,
    filed_at_own_head INTEGER NOT NULL DEFAULT 0,
    seat TEXT,
    seat_reason TEXT,
    paced_origin INTEGER NOT NULL DEFAULT 0,
    merge_queue_batch_id TEXT,
    merge_queue_lane TEXT,
    merge_queue_recovery INTEGER,
    merge_queue_isolation TEXT CHECK(merge_queue_isolation IS NULL OR merge_queue_isolation IN ('shared','batch')),
    FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE,
    FOREIGN KEY (observation_id) REFERENCES check_result_observations(id) ON DELETE CASCADE
);
INSERT INTO check_requests_rebuilt (
    id, project_id, suite, revision_spec, subject_job_id, selector_json, retry, consumer,
    requester_ref, requester_job_id, priority, state, commit_sha, open_key, driven_by,
    tree_hash, input_hash, disposition, context_json, publication_id, request_id, attempt_id,
    executor, diagnostic, held_by, held_at_ms, held_count, pinned_executor, waiting_to_learn,
    observation_id, outcome_json, evidence, cancel_requested_by, accepted_at_ms, queued_at_ms,
    state_since_ms, updated_ms, cadence, number, selection, filing_sha,
    replacement_candidate_for, queued_replacement_reason, reuse_note, reuse_note_ms,
    reuse_environment_hash, filed_at_own_head, seat, seat_reason, paced_origin)
SELECT
    id, project_id, suite, revision_spec, subject_job_id, selector_json, retry, consumer,
    requester_ref, requester_job_id, priority, state, commit_sha, open_key, driven_by,
    tree_hash, input_hash, disposition, context_json, publication_id, request_id, attempt_id,
    executor, diagnostic, held_by, held_at_ms, held_count, pinned_executor, waiting_to_learn,
    observation_id, outcome_json, evidence, cancel_requested_by, accepted_at_ms, queued_at_ms,
    state_since_ms, updated_ms, cadence, number, selection, filing_sha,
    replacement_candidate_for, queued_replacement_reason, reuse_note, reuse_note_ms,
    reuse_environment_hash, filed_at_own_head, seat, seat_reason, paced_origin
FROM check_requests;
DROP TABLE check_requests;
ALTER TABLE check_requests_rebuilt RENAME TO check_requests;
CREATE INDEX idx_check_requests_project_state ON check_requests (project_id, state);
CREATE INDEX idx_check_requests_requester ON check_requests (requester_job_id, state);
CREATE INDEX idx_check_requests_subject ON check_requests (subject_job_id, state);
CREATE INDEX idx_check_requests_fleet_request ON check_requests (request_id);
CREATE INDEX idx_check_requests_pinned ON check_requests (pinned_executor, state);
CREATE INDEX idx_check_requests_observation ON check_requests (observation_id);
CREATE INDEX idx_check_requests_job_cadence ON check_requests (requester_job_id, cadence, suite) WHERE cadence IS NOT NULL;
CREATE UNIQUE INDEX idx_check_requests_number ON check_requests (project_id, number);
CREATE INDEX idx_check_requests_merge_queue_batch ON check_requests (merge_queue_batch_id) WHERE merge_queue_batch_id IS NOT NULL;
CREATE TRIGGER check_requests_number AFTER INSERT ON check_requests WHEN NEW.number IS NULL BEGIN
INSERT INTO address_counters (kind, scope, "last") SELECT 'check_request', NEW.project_id, 0 WHERE NOT EXISTS (SELECT 1 FROM address_counters WHERE kind = 'check_request' AND scope = NEW.project_id);
UPDATE address_counters SET "last" = "last" + 1 WHERE kind = 'check_request' AND scope = NEW.project_id;
UPDATE check_requests SET number = (SELECT "last" FROM address_counters WHERE kind = 'check_request' AND scope = NEW.project_id) WHERE id = NEW.id;
END;

CREATE TABLE check_lane_adoptions_rebuilt (
    request_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    check_names TEXT NOT NULL,
    platform TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    input_hashes TEXT NOT NULL,
    consumer TEXT NOT NULL CHECK(consumer IN ('main_cadence', 'turn_end', 'requested', 'write', 'merge_queue')),
    consumer_ref TEXT NOT NULL,
    executor_id TEXT NOT NULL,
    machine TEXT NOT NULL,
    granted_at_ms INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('running', 'awaiting_adoption', 'joined', 'recorded', 'lost', 'cancelled')),
    stopped_at_ms INTEGER,
    evidence TEXT,
    observation_id TEXT,
    updated_ms INTEGER NOT NULL,
    recording_plans TEXT NOT NULL DEFAULT '[]',
    executor_protocol_version INTEGER,
    PRIMARY KEY (request_id, attempt_id)
);
INSERT INTO check_lane_adoptions_rebuilt (
    request_id, attempt_id, project_id, check_names, platform, commit_sha, input_hashes,
    consumer, consumer_ref, executor_id, machine, granted_at_ms, state, stopped_at_ms,
    evidence, observation_id, updated_ms, recording_plans, executor_protocol_version)
SELECT
    request_id, attempt_id, project_id, check_names, platform, commit_sha, input_hashes,
    consumer, consumer_ref, executor_id, machine, granted_at_ms, state, stopped_at_ms,
    evidence, observation_id, updated_ms, recording_plans, executor_protocol_version
FROM check_lane_adoptions;
DROP TABLE check_lane_adoptions;
ALTER TABLE check_lane_adoptions_rebuilt RENAME TO check_lane_adoptions;
CREATE INDEX idx_check_lane_adoptions_state ON check_lane_adoptions (state);
CREATE INDEX idx_check_lane_adoptions_attempt ON check_lane_adoptions (attempt_id);
CREATE INDEX idx_check_lane_adoptions_observation ON check_lane_adoptions (observation_id);

CREATE TABLE check_lane_adoption_waiters_rebuilt (
    request_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    check_name TEXT NOT NULL,
    item_index INTEGER NOT NULL CHECK (item_index >= 0),
    consumer TEXT NOT NULL CHECK (consumer IN ('main_cadence', 'turn_end', 'requested', 'write', 'merge_queue')),
    consumer_ref TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('running', 'awaiting_adoption', 'joined', 'recorded', 'recorded_undelivered', 'delivered', 'lost', 'cancelled')),
    observation_id TEXT,
    evidence TEXT,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (request_id, attempt_id, check_name, consumer, consumer_ref),
    FOREIGN KEY (request_id, attempt_id) REFERENCES check_lane_adoptions (request_id, attempt_id) ON DELETE CASCADE
);
INSERT INTO check_lane_adoption_waiters_rebuilt (
    request_id, attempt_id, check_name, item_index, consumer, consumer_ref, state,
    observation_id, evidence, updated_ms)
SELECT
    request_id, attempt_id, check_name, item_index, consumer, consumer_ref, state,
    observation_id, evidence, updated_ms
FROM check_lane_adoption_waiters;
DROP TABLE check_lane_adoption_waiters;
ALTER TABLE check_lane_adoption_waiters_rebuilt RENAME TO check_lane_adoption_waiters;
