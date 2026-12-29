-- lineage: private
-- One row per job whose opening message looked for relevant tenets. `run_id` is
-- null until that message is stored, so a lookup whose job never launched is
-- not counted as shown. Install-local telemetry, never exported, and evicted
-- 180 days after `looked_up_at`, its candidates with it.
CREATE TABLE tenet_launch_lookups (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
 project_id TEXT NOT NULL,
 issue_id TEXT NOT NULL,
 execution_id TEXT NOT NULL,
 run_id TEXT,
 outcome TEXT NOT NULL CHECK (outcome IN
     ('surfaced', 'empty', 'timeout', 'not_ready', 'unavailable', 'error')),
 detail TEXT,
 input_hash TEXT NOT NULL,
 embedding_model TEXT,
 decision_model TEXT,
 candidate_count INTEGER NOT NULL,
 vector_count INTEGER NOT NULL,
 elapsed_ms INTEGER NOT NULL,
 -- Unix seconds.
 looked_up_at INTEGER NOT NULL
);
CREATE INDEX idx_tenet_launch_lookups_looked_up ON tenet_launch_lookups(looked_up_at);
CREATE INDEX idx_tenet_launch_lookups_issue ON tenet_launch_lookups(issue_id);

-- The shortlist in cosine order. `probability_yes` is null when scoring did not
-- finish. A tenet is named without a foreign key: what a launch was shown stays
-- true when the tenet is later deleted.
CREATE TABLE tenet_launch_candidates (
 job_id TEXT NOT NULL REFERENCES tenet_launch_lookups(job_id) ON DELETE CASCADE,
 rank INTEGER NOT NULL CHECK (rank BETWEEN 1 AND 10),
 tenet_id TEXT NOT NULL,
 tenet_number INTEGER NOT NULL,
 cosine REAL NOT NULL,
 probability_yes REAL,
 surfaced INTEGER NOT NULL CHECK (surfaced IN (0, 1)),
 PRIMARY KEY (job_id, rank)
);
