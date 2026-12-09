-- lineage: private
-- A replacement is not an attempt: the job and its branch remain unchanged.
CREATE TABLE job_history_revisions (
    job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
    send_generation INTEGER NOT NULL DEFAULT 0 CHECK (send_generation >= 0),
    provider_continuation_unsafe INTEGER NOT NULL DEFAULT 0 CHECK (provider_continuation_unsafe IN (0, 1))
);

CREATE TABLE message_replacements (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    request_payload TEXT NOT NULL,
    expected_history_revision INTEGER NOT NULL CHECK (expected_history_revision >= 0),
    send_generation INTEGER NOT NULL CHECK (send_generation >= 0),
    target_delivery_id TEXT NOT NULL,
    target_revision INTEGER NOT NULL CHECK (target_revision >= 0),
    captured_turn_id TEXT NOT NULL,
    captured_run_id TEXT,
    old_session_id TEXT NOT NULL,
    replacement_payload TEXT NOT NULL,
    cut_event_id TEXT NOT NULL,
    cut_item_ordinal INTEGER NOT NULL CHECK (cut_item_ordinal >= 0),
    abandoned_event_ids TEXT NOT NULL DEFAULT '[]',
    effects_notice TEXT,
    -- JSON chosen while reserved: verified native checkpoint or cold safe seed.
    -- The launch of new_turn_id reads it, so boot recovery delivers identically.
    continuation TEXT,
    provider_continuation_unsafe INTEGER NOT NULL DEFAULT 0 CHECK (provider_continuation_unsafe IN (0, 1)),
    stage TEXT NOT NULL CHECK (stage IN ('reserved', 'installed', 'failed')),
    failure_code TEXT,
    new_session_id TEXT,
    new_turn_id TEXT,
    -- The normal `starting` run installation pre-allocates for the corrected
    -- event; the launch funnel adopts it instead of inserting a second run.
    new_run_id TEXT UNIQUE,
    replacement_event_id TEXT,
    installed_revision INTEGER,
    created_at INTEGER NOT NULL,
    -- The operator abandoned a failed operation's draft; it is no longer offered
    -- for recovery. Not an audit fact, so the immutability triggers ignore it.
    -- Where retained context ends, recorded while reserved. NULL means the
    -- logical cut above; a conservative cut can start earlier (an assistant
    -- event open across the edited delivery) without moving the corrected slot.
    context_cut_event_id TEXT,
    context_cut_item_ordinal INTEGER CHECK (context_cut_item_ordinal IS NULL OR context_cut_item_ordinal >= 0),
    draft_dismissed_at INTEGER CHECK (draft_dismissed_at IS NULL OR stage = 'failed'),
    -- The one actual provider start a native continuation allows, claimed by
    -- that start (`<boot>:<run>`). Every later start of the successor turn
    -- finds it taken and starts fresh from the recorded safe prefix. Launch
    -- state, not an audit fact, so the immutability triggers ignore it.
    native_start_token TEXT CHECK (native_start_token IS NULL OR stage = 'installed'),
    UNIQUE(job_id, idempotency_key),
    UNIQUE(new_session_id),
    UNIQUE(job_id, installed_revision),
    CHECK (stage != 'installed' OR
        (new_session_id IS NOT NULL AND new_turn_id IS NOT NULL
         AND replacement_event_id IS NOT NULL AND installed_revision IS NOT NULL
         AND continuation IS NOT NULL AND new_run_id IS NOT NULL)),
    CHECK (stage != 'failed' OR failure_code IS NOT NULL)
);
CREATE UNIQUE INDEX message_replacements_one_reserved
    ON message_replacements(job_id) WHERE stage = 'reserved';
CREATE INDEX message_replacements_history
    ON message_replacements(job_id, installed_revision) WHERE stage = 'installed';

-- Terminal records are audit data. A failed reservation cannot become an edit.
CREATE TRIGGER message_replacements_terminal_stage
BEFORE UPDATE OF stage ON message_replacements
WHEN OLD.stage != 'reserved' AND NEW.stage != OLD.stage
BEGIN
    SELECT RAISE(ABORT, 'replacement stage is terminal');
END;

-- A send is never retained behind an edit gate. It invalidates the reservation
-- in the same transaction that accepts the normal queued operator input.
CREATE TRIGGER queued_operator_invalidates_replacement
AFTER INSERT ON queued_messages WHEN NEW.kind = 'operator'
BEGIN
    INSERT INTO job_history_revisions(job_id, send_generation) VALUES (NEW.job_id, 1)
    ON CONFLICT(job_id) DO UPDATE SET send_generation = send_generation + 1;
    UPDATE message_replacements SET stage = 'failed', failure_code = 'send_conflict'
    WHERE job_id = NEW.job_id AND stage = 'reserved';
END;

-- Reservation identity and authored revisions are immutable audit facts.
CREATE TRIGGER message_replacements_immutable_identity
BEFORE UPDATE ON message_replacements
WHEN NEW.id IS NOT OLD.id
  OR NEW.job_id IS NOT OLD.job_id
  OR NEW.idempotency_key IS NOT OLD.idempotency_key
  OR NEW.request_payload IS NOT OLD.request_payload
  OR NEW.expected_history_revision IS NOT OLD.expected_history_revision
  OR NEW.send_generation IS NOT OLD.send_generation
  OR NEW.target_delivery_id IS NOT OLD.target_delivery_id
  OR NEW.target_revision IS NOT OLD.target_revision
  OR NEW.captured_turn_id IS NOT OLD.captured_turn_id
  OR NEW.captured_run_id IS NOT OLD.captured_run_id
  OR NEW.old_session_id IS NOT OLD.old_session_id
  OR NEW.replacement_payload IS NOT OLD.replacement_payload
  OR NEW.cut_event_id IS NOT OLD.cut_event_id
  OR NEW.cut_item_ordinal IS NOT OLD.cut_item_ordinal
  OR NEW.created_at IS NOT OLD.created_at
BEGIN
    SELECT RAISE(ABORT, 'replacement identity is immutable');
END;

-- Preparation may change only while reserved; installation freezes its cut.
-- Draft dismissal is separate state and does not rewrite these audit facts.
CREATE TRIGGER message_replacements_immutable_terminal_metadata
BEFORE UPDATE ON message_replacements
WHEN OLD.stage != 'reserved' AND (
     NEW.abandoned_event_ids IS NOT OLD.abandoned_event_ids
  OR NEW.effects_notice IS NOT OLD.effects_notice
  OR NEW.continuation IS NOT OLD.continuation
  OR NEW.provider_continuation_unsafe IS NOT OLD.provider_continuation_unsafe
  OR NEW.failure_code IS NOT OLD.failure_code
  OR NEW.new_session_id IS NOT OLD.new_session_id
  OR NEW.new_turn_id IS NOT OLD.new_turn_id
  OR NEW.new_run_id IS NOT OLD.new_run_id
  OR NEW.replacement_event_id IS NOT OLD.replacement_event_id
  OR NEW.installed_revision IS NOT OLD.installed_revision
  OR NEW.context_cut_event_id IS NOT OLD.context_cut_event_id
  OR NEW.context_cut_item_ordinal IS NOT OLD.context_cut_item_ordinal)
BEGIN
    SELECT RAISE(ABORT, 'replacement terminal metadata is immutable');
END;
