-- lineage: private
-- Every existing home that is more than one feed page behind moves to now, and
-- reads become recorded facts.
--
-- A home without a cursor row used to start at post 0, so each new home's feed
-- was the whole history and almost no home read it. A home now starts at its
-- birth floor (the newest post written before the home existed), and this
-- migration brings the homes that already exist to the newest post. Nothing is
-- lost: every post stays in cairn://posts and in search.
--
-- A home with at most 20 posts (one default feed page) newer than its cursor
-- is keeping up: its next read shows everything new, so it keeps its place and
-- its outstanding issuance.
--
-- `last_read_at` and `last_read_new` record when a home last read its feed and
-- how many new posts that read found, so read share and backlog size are
-- measured rather than inferred from `updated_at`. Rows that have ever been
-- read are backfilled from `updated_at`, the closest record there is.
--
-- Threads and jobs of a team project live in that project's routed database,
-- which this migration cannot see. Those homes get no row here and fall back
-- to the birth floor on their first read.
ALTER TABLE feed_cursors ADD COLUMN last_read_at INTEGER;
ALTER TABLE feed_cursors ADD COLUMN last_read_new INTEGER;

UPDATE feed_cursors SET last_read_at = updated_at
WHERE last_issued_nonce IS NOT NULL OR acknowledged_post_id > 0;

-- Clearing the outstanding issuance makes a token from an earlier read stale;
-- `acknowledged_nonce` is kept so a retried acknowledgement still replays.
UPDATE feed_cursors
SET acknowledged_post_id = (SELECT COALESCE(MAX(id), 0) FROM posts),
    last_issued_nonce = NULL,
    last_issued_through = NULL
WHERE (SELECT COUNT(*) FROM posts WHERE posts.id > feed_cursors.acknowledged_post_id) > 20;

-- Every thread, whatever its status: a closed thread can reopen and must not
-- inherit the history. Terminal jobs get no row; a resumed one starts at its
-- birth floor.
INSERT OR IGNORE INTO feed_cursors(home_kind, home_id, acknowledged_post_id)
SELECT 'thread', id, (SELECT COALESCE(MAX(id), 0) FROM posts) FROM threads;

INSERT OR IGNORE INTO feed_cursors(home_kind, home_id, acknowledged_post_id)
SELECT 'job', id, (SELECT COALESCE(MAX(id), 0) FROM posts) FROM jobs
WHERE status NOT IN ('complete', 'cancelled', 'failed');
