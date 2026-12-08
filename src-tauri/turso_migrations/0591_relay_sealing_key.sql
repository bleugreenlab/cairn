-- lineage: private
-- cairn/8389: relay sealed-v3. The install's relay channel holds a hybrid
-- X-Wing sealing key beside its X25519 key, and records the boundary after
-- which every row is sealed-v3.
--
-- The seeds are encrypted at rest like the X25519 private key
-- (cairn-relay-key-v1). `sealing_registered_at` is set only once the api has
-- echoed the key's id, so an api that ignores the key never leaves the install
-- refusing the sealed-v2 rows it still writes. `sealing_boundary` is the
-- rotation cursor that registration returned (`received_at|id`), NULL when
-- the channel had no rows. `classical_retired_at` is when the install, having
-- drained past the boundary, had the api delete the channel's sealed-v1/v2
-- rows and discarded its X25519 private key.
--
-- A classical row after the boundary pauses the channel (a downgrade is
-- either a rollback past the api release that writes sealed-v3, or a
-- compromised api). The operator's Repair is the exit: it records the api's
-- rotation cursor as `downgrades_passed_through`, and the next sync records
-- the refused rows at or before it as undeliverable and moves past them.
ALTER TABLE relay_channel ADD COLUMN sealing_public_key TEXT;
ALTER TABLE relay_channel ADD COLUMN sealing_seed_encrypted TEXT;
ALTER TABLE relay_channel ADD COLUMN pending_sealing_public_key TEXT;
ALTER TABLE relay_channel ADD COLUMN pending_sealing_seed_encrypted TEXT;
ALTER TABLE relay_channel ADD COLUMN sealing_registered_at TEXT;
ALTER TABLE relay_channel ADD COLUMN sealing_boundary TEXT;
ALTER TABLE relay_channel ADD COLUMN classical_retired_at TEXT;
ALTER TABLE relay_channel ADD COLUMN downgrades_passed_through TEXT;
