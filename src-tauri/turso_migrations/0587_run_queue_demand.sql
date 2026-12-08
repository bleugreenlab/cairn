-- lineage: private
-- cairn/8507: derived demand. The number of distinct other threads whose held
-- work waits on this entry's issue, written by the queue's settle pass for
-- every known entry (seated and parked included). It is the entry's fact
-- tier: waiting entries are ordered by it, and pairwise placement permutes
-- only within one value of it.
ALTER TABLE run_queue ADD COLUMN demand INTEGER NOT NULL DEFAULT 0;
