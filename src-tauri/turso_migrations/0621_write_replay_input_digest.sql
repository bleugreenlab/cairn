-- lineage: private
-- A carried provider tool-use id is the caller's correlation assertion, not
-- proof that a later delivery under it is the same call. The digest of the
-- call's normalized input is written by the same insert that claims or seals
-- the row, so a carried id replays a stored report only for the input that
-- recorded it. Rows written before this column have no digest (NULL): their
-- input cannot be verified, and a carried id cannot replay them.
ALTER TABLE write_replay_ledger ADD COLUMN input_digest TEXT;
