-- lineage: private
CREATE TABLE job_skyline_watermarks (
    job_id TEXT PRIMARY KEY NOT NULL,
    event_count INTEGER NOT NULL DEFAULT 0 CHECK (typeof(event_count) = 'integer' AND event_count >= 0),
    event_revision INTEGER NOT NULL DEFAULT 0 CHECK (typeof(event_revision) = 'integer' AND event_revision BETWEEN 0 AND 9007199254740991),
    event_reset_revision INTEGER NOT NULL DEFAULT 0 CHECK (event_reset_revision BETWEEN 0 AND event_revision),
    vibe_revision INTEGER NOT NULL DEFAULT 0 CHECK (typeof(vibe_revision) = 'integer' AND vibe_revision BETWEEN 0 AND 9007199254740991),
    edge_run_seq INTEGER NOT NULL DEFAULT 0,
    edge_sequence INTEGER NOT NULL DEFAULT 0
);

WITH run_events AS (
    SELECT r.job_id, r.run_seq, COUNT(*) AS event_count, MAX(e.sequence) AS edge_sequence
    FROM events e JOIN runs r ON r.id = e.run_id
    WHERE r.job_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM history_tier_runs tr JOIN history_tier h ON h.scope_id = tr.scope_id
        WHERE tr.run_id = r.id AND h.evicted_at IS NOT NULL
    )
    GROUP BY r.job_id, r.run_seq
    UNION ALL
    SELECT r.job_id, r.run_seq, tr.event_rows, 9223372036854775807
    FROM history_tier_runs tr JOIN history_tier h ON h.scope_id = tr.scope_id
    JOIN runs r ON r.id = tr.run_id
    WHERE r.job_id IS NOT NULL AND h.evicted_at IS NOT NULL AND tr.event_rows > 0
), ranked AS (
    SELECT job_id, run_seq, edge_sequence,
           SUM(event_count) OVER (PARTITION BY job_id) AS event_count,
           ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY run_seq DESC) AS rank
    FROM run_events
)
INSERT INTO job_skyline_watermarks
    (job_id, event_count, event_revision, event_reset_revision, edge_run_seq, edge_sequence)
SELECT job_id, event_count, 1, 1, run_seq, edge_sequence FROM ranked WHERE rank = 1;

CREATE TABLE job_skyline_vibe_mutations (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    css_color TEXT,
    PRIMARY KEY (job_id, event_id)
);
CREATE INDEX idx_job_skyline_vibe_revision ON job_skyline_vibe_mutations(job_id, revision);

CREATE TABLE job_skyline_cache (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    event_count INTEGER NOT NULL,
    event_revision INTEGER NOT NULL,
    event_reset_revision INTEGER NOT NULL,
    vibe_count INTEGER NOT NULL,
    vibe_revision INTEGER NOT NULL,
    event_positions TEXT,
    bar_count INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX idx_job_skyline_cache_updated_at ON job_skyline_cache(updated_at);
CREATE TABLE job_skyline_cache_chunks (
    job_id TEXT NOT NULL REFERENCES job_skyline_cache(job_id) ON DELETE CASCADE,
    chunk INTEGER NOT NULL CHECK (chunk >= 0),
    generation INTEGER NOT NULL,
    bars_json TEXT NOT NULL,
    PRIMARY KEY (job_id, chunk)
);
