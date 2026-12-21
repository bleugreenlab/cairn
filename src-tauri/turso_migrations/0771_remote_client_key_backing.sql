-- lineage: private
ALTER TABLE executor_enrollment_grants ADD COLUMN remote_permitted_key_backing TEXT NOT NULL
    DEFAULT 'os_backed' CHECK (remote_permitted_key_backing IN ('os_backed', 'private_file'));
ALTER TABLE executor_enrollment_grants ADD COLUMN remote_host_key_fingerprints TEXT;
ALTER TABLE executor_enrollment_grants ADD COLUMN remote_host_identifiers TEXT;
ALTER TABLE executor_enrollments ADD COLUMN remote_permitted_key_backing TEXT
    CHECK (remote_permitted_key_backing IN ('os_backed', 'private_file'));
ALTER TABLE executor_enrollments ADD COLUMN remote_host_key_fingerprints TEXT;
ALTER TABLE executor_enrollments ADD COLUMN remote_host_identifiers TEXT;
ALTER TABLE executor_enrollments ADD COLUMN remote_revocation_reason TEXT;
UPDATE executor_enrollments SET remote_permitted_key_backing = 'os_backed'
    WHERE device_kind = 'remote_client';
