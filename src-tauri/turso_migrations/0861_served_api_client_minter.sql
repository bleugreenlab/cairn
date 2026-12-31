-- lineage: private

ALTER TABLE served_api_clients ADD COLUMN minted_for_thread_id TEXT;
ALTER TABLE served_api_clients ADD COLUMN minted_for_issue_id TEXT;
ALTER TABLE served_api_clients ADD COLUMN minter_principal_json TEXT;
ALTER TABLE served_api_clients ADD COLUMN revoke_requested_by_json TEXT;
