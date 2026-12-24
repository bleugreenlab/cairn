-- lineage: private
ALTER TABLE jj_reconcile_items ADD COLUMN replay_withdrawal_json TEXT;
ALTER TABLE jj_reconcile_items ADD COLUMN integration_refusal_json TEXT;
CREATE INDEX jj_reconcile_integration_refusal_by_tip ON jj_reconcile_items(bookmark, observed_tip, updated_at DESC) WHERE integration_refusal_json IS NOT NULL;
