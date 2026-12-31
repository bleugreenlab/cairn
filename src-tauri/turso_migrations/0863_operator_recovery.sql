-- lineage: private
-- Recovery run by root on the orchestrator's own machine. A grant it mints may
-- carry a permit: the one approval key, by the SHA-256 of its two public keys,
-- that the enrolling Mac may register without another key's signature. The
-- enrollment that spends the grant inherits the permit, which ends when the
-- grant would have and works once. remote_machine_id is the one machine root
-- confirmed, apart from the host identifiers, where a host name can look like
-- another machine's id.
ALTER TABLE executor_enrollment_grants ADD COLUMN remote_approval_key_fingerprint TEXT;
ALTER TABLE executor_enrollment_grants ADD COLUMN remote_machine_id TEXT;
ALTER TABLE executor_enrollments ADD COLUMN remote_approval_key_fingerprint TEXT;
ALTER TABLE executor_enrollments ADD COLUMN remote_approval_permit_expires_at INTEGER;
ALTER TABLE executor_enrollments ADD COLUMN remote_approval_permit_used_at INTEGER;

-- The journal of those acts. detail_json is non-secret: fingerprints, names,
-- what was revoked, and what the host check said. Append-only.
CREATE TABLE operator_recovery_events (
 id TEXT PRIMARY KEY,
 act TEXT NOT NULL CHECK(act IN ('granted','approval_key_enrolled')),
 principal_json TEXT NOT NULL,
 appearance_json TEXT NOT NULL,
 detail_json TEXT NOT NULL,
 at INTEGER NOT NULL
);
CREATE TRIGGER operator_recovery_events_no_update BEFORE UPDATE ON operator_recovery_events
 BEGIN SELECT RAISE(ABORT,'the operator recovery journal is append-only'); END;
CREATE TRIGGER operator_recovery_events_no_delete BEFORE DELETE ON operator_recovery_events
 BEGIN SELECT RAISE(ABORT,'the operator recovery journal is append-only'); END;
