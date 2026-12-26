-- lineage: private

ALTER TABLE served_api_clients ADD COLUMN enrollment_agent TEXT;
ALTER TABLE served_api_clients ADD COLUMN enrollment_provenance_json TEXT;

CREATE UNIQUE INDEX idx_served_api_clients_live_enrollment
  ON served_api_clients(workspace_id, enrollment_agent)
  WHERE revoked_at IS NULL AND enrollment_agent IS NOT NULL;
