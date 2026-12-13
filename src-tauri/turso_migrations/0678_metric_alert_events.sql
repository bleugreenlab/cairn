-- lineage: private

-- Existing state is real; its onset cannot be reconstructed from the latest evidence.
ALTER TABLE metrics ADD COLUMN alert_coverage_started_at_ms INTEGER;
UPDATE metrics SET alert_coverage_started_at_ms = unixepoch() * 1000;

CREATE TABLE metric_alert_events (
    id INTEGER PRIMARY KEY,
    metric_id INTEGER NOT NULL REFERENCES metrics(id) ON DELETE CASCADE,
    transition TEXT NOT NULL CHECK (transition IN ('onset', 'recovery')),
    -- Keep the evidence identity even if the reading ages out first.
    reading_id INTEGER NOT NULL,
    reading_at_ms INTEGER NOT NULL,
    recorded_at_ms INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    alert_op TEXT NOT NULL CHECK (alert_op IN ('<', '<=', '>', '>=', '=')),
    alert_threshold REAL NOT NULL,
    alert_consecutive INTEGER NOT NULL,
    alert_recipients TEXT,
    UNIQUE (metric_id, reading_id, recorded_at_ms)
);
CREATE INDEX idx_metric_alert_events_metric_recorded
    ON metric_alert_events(metric_id, recorded_at_ms, id);
CREATE INDEX idx_metric_alert_events_recorded ON metric_alert_events(recorded_at_ms);
