-- lineage: private
-- cairn/8149: the protocol the grant's link negotiated. An adopted check
-- result can arrive on a later link, after its executor updated to a newer
-- protocol; its observation records the version the work was granted at,
-- which only the grant knows. NULL on grants written before it.
ALTER TABLE check_lane_adoptions ADD COLUMN executor_protocol_version INTEGER;
