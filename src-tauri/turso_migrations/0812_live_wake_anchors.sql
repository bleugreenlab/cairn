-- lineage: private
ALTER TABLE wake_measures ADD COLUMN live_target TEXT;
ALTER TABLE wake_measures ADD COLUMN live_project TEXT;
ALTER TABLE wake_measures ADD COLUMN live_delay_secs INTEGER;
ALTER TABLE wake_measures ADD COLUMN live_at INTEGER;
ALTER TABLE wake_measures ADD COLUMN live_cancel_reason TEXT;

DROP INDEX idx_wake_measures_due;
CREATE INDEX idx_wake_measures_due ON wake_measures(due_at)
    WHERE state = 'pending' AND (live_target IS NULL OR live_at IS NOT NULL);
CREATE INDEX idx_wake_measures_waiting_live ON wake_measures(live_target, id)
    WHERE state = 'pending' AND live_target IS NOT NULL AND live_at IS NULL;

CREATE TABLE wake_schedules_live (
    id TEXT PRIMARY KEY,
    home_kind TEXT NOT NULL CHECK (home_kind IN ('thread')),
    home_id TEXT NOT NULL,
    every_ms INTEGER NOT NULL,
    anchor_at INTEGER NOT NULL,
    reason TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'muted', 'fired', 'cancelled')),
    condition_json TEXT,
    last_fired_occurrence_at INTEGER,
    last_evaluated_at INTEGER,
    created_by TEXT NOT NULL CHECK (created_by IN ('agent', 'user', 'system')),
    created_at INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at INTEGER NOT NULL DEFAULT (unixepoch()),
    live_target TEXT,
    live_project TEXT,
    live_delay_secs INTEGER,
    live_at INTEGER,
    live_cancel_reason TEXT
);

INSERT INTO wake_schedules_live (
    id, home_kind, home_id, every_ms, anchor_at, reason, state, condition_json,
    last_fired_occurrence_at, last_evaluated_at, created_by, created_at, updated_at
)
SELECT id, home_kind, home_id, every_ms, anchor_at, reason, state, condition_json,
       last_fired_occurrence_at, last_evaluated_at, created_by, created_at, updated_at
FROM wake_schedules;

DROP TABLE wake_schedules;
ALTER TABLE wake_schedules_live RENAME TO wake_schedules;

CREATE INDEX idx_wake_schedules_home ON wake_schedules(home_kind, home_id);
CREATE INDEX idx_wake_schedules_active ON wake_schedules(state) WHERE state = 'active';
CREATE INDEX idx_wake_schedules_waiting_live ON wake_schedules(live_target, id)
    WHERE state IN ('active', 'muted') AND live_target IS NOT NULL AND live_at IS NULL;
