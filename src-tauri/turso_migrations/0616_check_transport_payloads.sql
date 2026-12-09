-- lineage: private
-- A write-check lane's launch transport (the wave's changed-file list, the
-- executor's base-content bundle when the wave plans executor-protocol, the
-- lint baseline), stored once per distinct content per project and referred to
-- by digest from check_requests.context_json, write_check_waves.snapshot_json
-- and write_check_waves.rekeys_json (cairn/8783). Before this, every suite's
-- request row carried its own copy, and under MVCC every update of an
-- in-flight row logged the whole bundle again.
--
-- See cairn-db storage::check_transports for the lifecycle.

-- Immutable: inserted once, never updated, deleted only when no owner holds
-- it. `payload_json` is last so the key and size read without walking the
-- payload's overflow chain.
CREATE TABLE check_transport_payloads (
    project_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    byte_len INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    PRIMARY KEY (project_id, digest)
);

-- One small row per payload, rewritten by every attachment and deleted with
-- its payload. An attachment to an existing payload and the collection of that
-- payload otherwise write disjoint rows, and two concurrent transactions that
-- write disjoint rows both commit: the attachment would leave an owner edge
-- naming a deleted payload. Both writing this row makes the engine abort one.
CREATE TABLE check_transport_pins (
    project_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    attached_at_ms INTEGER NOT NULL,
    PRIMARY KEY (project_id, digest),
    FOREIGN KEY (project_id, digest) REFERENCES check_transport_payloads(project_id, digest)
);

-- Which durable owner holds which payload: a write-check request (slot 0), or
-- a write wave (slot 0 for its initial plan, 1 + i for its rekey after fixer
-- fold i). Owners release their edges in the transaction that settles or
-- delivers them.
CREATE TABLE check_transport_owners (
    project_id TEXT NOT NULL,
    owner_kind TEXT NOT NULL CHECK (owner_kind IN ('request', 'wave')),
    owner_id TEXT NOT NULL,
    slot INTEGER NOT NULL CHECK (slot >= 0),
    digest TEXT NOT NULL,
    PRIMARY KEY (project_id, owner_kind, owner_id, slot),
    FOREIGN KEY (project_id, digest) REFERENCES check_transport_payloads(project_id, digest)
);
-- Digest first, so no owner lookup (which leads with project_id) can plan
-- through it instead of the primary key.
CREATE INDEX idx_check_transport_owners_digest ON check_transport_owners(digest, project_id);
