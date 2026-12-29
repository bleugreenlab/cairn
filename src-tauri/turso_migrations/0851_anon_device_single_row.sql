-- lineage: private
-- cairn/11201: `anon_device` holds this installation's identity, so it has one
-- current row. The device id is a generated key, which lets two concurrent first
-- uses each insert a row and commit; a unique marker makes the second collide.
--
-- A database that already holds two rows keeps both. The earliest by created_at,
-- then device_id, is current, which is the row builds before this one read. The
-- others lose the marker.
ALTER TABLE anon_device ADD COLUMN singleton INTEGER DEFAULT 1 CHECK (singleton = 1);
UPDATE anon_device SET singleton = NULL
 WHERE device_id <> (SELECT device_id FROM anon_device ORDER BY created_at, device_id LIMIT 1);
CREATE UNIQUE INDEX anon_device_singleton ON anon_device(singleton);

-- Relay keys live in the secret store, each in a slot named by its public key.
-- `unnamed_keys` is a JSON object of the slots this row does not name, with when
-- that was first seen in epoch seconds, so each is kept for as long as the relay
-- may still hold events sealed to it.
ALTER TABLE relay_channel ADD COLUMN unnamed_keys TEXT;
