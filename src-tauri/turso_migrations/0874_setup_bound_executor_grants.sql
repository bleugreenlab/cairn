-- lineage: private

-- A grant for a new cairnos box carries the values its operator approved, so
-- redemption compares them without reading box_setups. All four are set or none.
ALTER TABLE executor_enrollment_grants ADD COLUMN setup_id TEXT;
ALTER TABLE executor_enrollment_grants ADD COLUMN setup_image_digest TEXT;
ALTER TABLE executor_enrollment_grants ADD COLUMN setup_system_disk_serial TEXT;
ALTER TABLE executor_enrollment_grants ADD COLUMN setup_role TEXT
 CHECK (setup_role IS NULL OR setup_role IN ('worker', 'orchestrator-layout'));
CREATE INDEX executor_enrollment_grants_by_setup
 ON executor_enrollment_grants(setup_id) WHERE setup_id IS NOT NULL;
