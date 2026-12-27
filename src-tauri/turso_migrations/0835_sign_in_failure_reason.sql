-- lineage: private
ALTER TABLE account_credential_events ADD COLUMN failure_reason TEXT CHECK (
    failure_reason IS NULL OR (kind = 'sign_in_failed' AND length(failure_reason) <= 300)
);
