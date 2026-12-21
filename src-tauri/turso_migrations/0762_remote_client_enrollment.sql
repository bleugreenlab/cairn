-- lineage: private
ALTER TABLE executor_enrollment_grants RENAME TO executor_enrollment_grants_before_remote;
CREATE TABLE executor_enrollment_grants (
    token_hash TEXT PRIMARY KEY NOT NULL,
    device_kind TEXT NOT NULL CHECK (device_kind IN ('executor', 'companion', 'remote_client')),
    runner_device_id TEXT NOT NULL,
    expected_enrolled_endpoint_id TEXT,
    expected_device_id TEXT,
    expires_at INTEGER NOT NULL,
    consumed_at INTEGER,
    created_at INTEGER NOT NULL,
    enrolling_principal TEXT,
    remote_enrollment_approval TEXT,
    remote_display_name TEXT,
    remote_key_fingerprint TEXT,
    CHECK (device_kind != 'remote_client' OR
        (enrolling_principal IS NOT NULL AND remote_display_name IS NOT NULL))
);
INSERT INTO executor_enrollment_grants (
    token_hash, device_kind, runner_device_id, expected_enrolled_endpoint_id,
    expected_device_id, expires_at, consumed_at, created_at
)
SELECT token_hash, device_kind, runner_device_id, expected_enrolled_endpoint_id,
    expected_device_id, expires_at, consumed_at, created_at
FROM executor_enrollment_grants_before_remote;
DROP TABLE executor_enrollment_grants_before_remote;

DROP INDEX executor_enrollments_active_name;
ALTER TABLE executor_enrollments RENAME TO executor_enrollments_before_remote;
CREATE TABLE executor_enrollments (
    device_kind TEXT NOT NULL CHECK (device_kind IN ('executor', 'companion', 'remote_client')),
    enrolled_endpoint_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    runner_device_id TEXT NOT NULL,
    credential_hash TEXT NOT NULL UNIQUE,
    enrolled_at INTEGER NOT NULL,
    revoked_at INTEGER,
    updated_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    previous_credential_hash TEXT,
    previous_expires_at INTEGER,
    executor_name TEXT,
    superseded_credential_hash TEXT,
    superseded_at INTEGER,
    enrolling_principal TEXT,
    remote_enrollment_approval TEXT,
    remote_display_name TEXT,
    remote_public_key BLOB,
    remote_asserted_key_backing TEXT,
    credential_generation INTEGER NOT NULL DEFAULT 1 CHECK (credential_generation >= 1),
    remote_pending_credential_hash TEXT,
    remote_pending_expires_at INTEGER,
    PRIMARY KEY (device_kind, enrolled_endpoint_id),
    CHECK (device_kind = 'executor' OR executor_name IS NULL),
    CHECK (device_kind != 'remote_client' OR
        (enrolling_principal IS NOT NULL AND remote_display_name IS NOT NULL
        AND remote_public_key IS NOT NULL AND remote_asserted_key_backing IS NOT NULL))
);
INSERT INTO executor_enrollments (
    device_kind, enrolled_endpoint_id, device_id, runner_device_id,
    credential_hash, enrolled_at, revoked_at, updated_at, expires_at,
    previous_credential_hash, previous_expires_at, executor_name,
    superseded_credential_hash, superseded_at
)
SELECT device_kind, enrolled_endpoint_id, device_id, runner_device_id,
    credential_hash, enrolled_at, revoked_at, updated_at, expires_at,
    previous_credential_hash, previous_expires_at, executor_name,
    superseded_credential_hash, superseded_at
FROM executor_enrollments_before_remote;
DROP TABLE executor_enrollments_before_remote;
CREATE UNIQUE INDEX executor_enrollments_active_name
    ON executor_enrollments (executor_name)
    WHERE device_kind = 'executor' AND executor_name IS NOT NULL AND revoked_at IS NULL;
