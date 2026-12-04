-- lineage: private
-- Two calibration readings on a thread compaction generation.
--
-- `prefix_bytes` is what native resume would have re-sent instead of the seed:
-- the denominator an expiry compaction priced against, recorded so the cold
-- rebuild's ratio and absolute floor can be calibrated from what happened
-- rather than reconstructed from boundary events. NULL for a trigger that did
-- not measure it (capacity, manual, unconfirmed start) and for every row
-- written before this column existed.
--
-- `record_sections_json` is the byte weight of each section of the seed's
-- thread record (intent, journal, headlines, and the four tenet sections),
-- summing to `arc_bytes`. `arc_bytes` alone said a record was heavy, not which
-- section made it so. NULL before this column existed.
ALTER TABLE thread_compactions ADD COLUMN prefix_bytes INTEGER;
ALTER TABLE thread_compactions ADD COLUMN record_sections_json TEXT;
