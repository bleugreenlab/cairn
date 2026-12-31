-- lineage: private
ALTER TABLE prepared_ordinary_launches ADD COLUMN credential_prompt_allowed INTEGER NOT NULL DEFAULT 0
    CHECK (credential_prompt_allowed IN (0, 1));

ALTER TABLE prepared_ordinary_launches ADD COLUMN login_account_id TEXT;

ALTER TABLE provider_limit_holds ADD COLUMN login_account_id TEXT;
