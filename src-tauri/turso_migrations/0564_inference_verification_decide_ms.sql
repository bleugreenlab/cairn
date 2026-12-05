-- lineage: private
-- A verification of a profile that only decides over System One benchmarks it
-- with decisions rather than chat, and keeps the median time a whole decision
-- took to come back, in milliseconds. NULL for every verification that
-- benchmarked chat or embeddings, and for each one recorded before this.
ALTER TABLE inference_verifications ADD COLUMN decide_ms INTEGER;
