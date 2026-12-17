-- lineage: private
-- Every shared Codex app-server this runner started, from its start until its
-- exit is confirmed. While `exited_at` is NULL the server is charged one
-- resident process unit on `resource_lane` (always `codex-session-process`)
-- by every lease of that lane, once however many sessions share it, and
-- deduplicated against the admission claims that name it as
-- `pool_key#server_id`. `pid`, `start_token` and `boot_id` identify the
-- process for orphan reconciliation at the next boot, which signals only a
-- process whose pid AND start token still match, on the same machine boot,
-- and then deletes every earlier boot's row. `server_id`
-- (`codex-pool-{boot_at}-{n}`) names the boot that started it.
CREATE TABLE codex_pool_servers (
    server_id TEXT PRIMARY KEY NOT NULL,
    pool_key TEXT NOT NULL,
    resource_lane TEXT NOT NULL,
    pid INTEGER,
    start_token TEXT,
    boot_id TEXT,
    started_at INTEGER NOT NULL,
    exited_at INTEGER
);

CREATE INDEX idx_codex_pool_servers_open
ON codex_pool_servers(resource_lane) WHERE exited_at IS NULL;
