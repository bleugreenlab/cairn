-- lineage: private
-- cairn/7805: every execution snapshot copied the full text of every skill it
-- named (a recipe execution, every skill in the library): about 92% of
-- `executions.snapshot`, 1.5 GB on the 11-29 store, from a few dozen distinct
-- texts. A snapshot now stores each skill's prompt as `promptSha256`, and the
-- text lives here once (`cairn-db` `storage::skill_prompts`).
--
--   snapshot_skill_prompts      one row per distinct prompt text, keyed by its
--                               sha256. Never deleted: a snapshot that names a
--                               sha holds no other copy of its text.
--   skill_prompt_sharing_state  the one-time walk that brings snapshots written
--                               before this change to the shared form: its
--                               rowid cursor, the rows it rewrote, and when it
--                               reached the end, after which boots skip it.
--                               Runner-transient, like
--                               `cached_result_slimming_state`.
CREATE TABLE snapshot_skill_prompts (
    sha256 TEXT PRIMARY KEY NOT NULL,
    prompt TEXT NOT NULL
);

CREATE TABLE skill_prompt_sharing_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cursor_rowid INTEGER NOT NULL DEFAULT 0,
    rewritten INTEGER NOT NULL DEFAULT 0,
    completed_at INTEGER
);

INSERT INTO skill_prompt_sharing_state (id, cursor_rowid, rewritten, completed_at)
VALUES (1, 0, 0, NULL);
