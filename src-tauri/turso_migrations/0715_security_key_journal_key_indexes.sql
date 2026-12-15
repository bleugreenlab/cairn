-- lineage: private

-- A parent delete on security_keys seeks each child by key_id. The partial
-- indexes 0704 left on these tables do not serve that lookup.
CREATE INDEX security_key_events_key ON security_key_events(key_id);
CREATE INDEX mac_key_forced_removals_key ON mac_key_forced_removals(key_id);
