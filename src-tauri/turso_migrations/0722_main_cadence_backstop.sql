-- lineage: private
-- The main cadence's independent backstop deadline: the wall-clock instant
-- (unix ms) its next whole pass over every project is due. One row, written
-- when the runner first starts the backstop and advanced after each pass, so
-- a restart neither restarts the two-hour interval nor sweeps on every boot.
-- Private: it schedules this runner, not shared project state.
CREATE TABLE main_cadence_backstop (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    next_due_unix_ms INTEGER NOT NULL
);
