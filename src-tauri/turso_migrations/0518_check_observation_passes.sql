-- lineage: shared
-- cairn/7717: a check run's plain passes as one row per observation, not one
-- `check_test_results` row per passing test.
--
-- A rust-tests run passes about 18,900 tests. Stored as rows, each carried the
-- observation's UUID and the full test id twice (row and primary key), and the
-- table reached 60M rows, 99.6% of them `passed`. A plain pass (passed on its
-- first attempt, not flaky, no excerpt, no skip provenance) now contributes only
-- its membership and its duration, kept here; every other outcome keeps its row.
--
-- The roster gives each test id of a (project, check) a small ordinal once, so a
-- run writes roster rows only for ids it has never seen. `bitmap` sets bit
-- `ordinal` (byte `ordinal / 8`, bit `ordinal % 8`, least significant first) for
-- each test that plainly passed; `durations` holds one byte per set bit, in
-- ascending ordinal order: `round(ln(1 + ms) / ln(1.1))`, or 255 when the run
-- recorded none. `passed` is the number of set bits.
--
-- `check_observation_passes` is mutable where its observation is not: the
-- retention evictor folds a historical observation's plain-pass rows into it a
-- page at a time, so one observation's set can grow across pages. Both tables
-- are new, so the migration rewrites nothing.

CREATE TABLE check_test_roster (
    project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    check_name TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    test_id TEXT NOT NULL,
    PRIMARY KEY (project_id, check_name, ordinal)
);

CREATE UNIQUE INDEX idx_check_test_roster_test
    ON check_test_roster(project_id, check_name, test_id);

CREATE TABLE check_observation_passes (
    observation_id TEXT PRIMARY KEY
        REFERENCES check_result_observations(id) ON DELETE CASCADE,
    passed INTEGER NOT NULL,
    bitmap BLOB NOT NULL,
    durations BLOB NOT NULL
);
