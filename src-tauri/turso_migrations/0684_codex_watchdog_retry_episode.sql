-- lineage: private
ALTER TABLE codex_watchdog_leases ADD COLUMN retry_category TEXT
    CHECK (retry_category IN ('server_overloaded', 'unknown'));
ALTER TABLE codex_watchdog_leases ADD COLUMN retry_cap_at INTEGER;
ALTER TABLE codex_watchdog_leases ADD COLUMN retry_ingress_sequence INTEGER NOT NULL DEFAULT 0;
ALTER TABLE codex_watchdog_leases ADD COLUMN retry_cairn_turn_id TEXT;
