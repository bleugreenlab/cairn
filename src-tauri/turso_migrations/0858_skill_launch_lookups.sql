-- lineage: private
-- One row per job whose opening message looked for relevant skills. `run_id` is
-- null until that message is stored, so a lookup whose job never launched is
-- not counted as shown. `candidate_count` and `shortlist_mode` are null when
-- the lookup stopped before it knew them. Install-local telemetry, never
-- exported, and evicted 180 days after `looked_up_at`, its candidates with it.
CREATE TABLE skill_launch_lookups (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
 project_id TEXT NOT NULL,
 issue_id TEXT NOT NULL,
 execution_id TEXT NOT NULL,
 run_id TEXT,
 outcome TEXT NOT NULL CHECK (outcome IN
 ('surfaced', 'empty', 'timeout', 'not_ready', 'unavailable', 'error', 'skipped_budget')),
 detail TEXT,
 input_hash TEXT NOT NULL,
 embedding_model TEXT,
 decision_model TEXT,
 candidate_count INTEGER,
 shortlist_mode TEXT CHECK (shortlist_mode IN ('all', 'rrf_20')),
 elapsed_ms INTEGER NOT NULL,
 -- Unix seconds.
 looked_up_at INTEGER NOT NULL
);
CREATE INDEX idx_skill_launch_lookups_looked_up ON skill_launch_lookups(looked_up_at);
CREATE INDEX idx_skill_launch_lookups_issue ON skill_launch_lookups(issue_id);

-- The skills put to the decision model, in the order they were asked about.
-- `probability_yes` is null when scoring did not finish.
CREATE TABLE skill_launch_candidates (
 job_id TEXT NOT NULL REFERENCES skill_launch_lookups(job_id) ON DELETE CASCADE,
 rank INTEGER NOT NULL CHECK (rank BETWEEN 1 AND 20),
 skill_id TEXT NOT NULL,
 probability_yes REAL,
 surfaced INTEGER NOT NULL CHECK (surfaced IN (0, 1)),
 PRIMARY KEY (job_id, rank)
);
