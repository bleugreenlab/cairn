-- lineage: private
-- cairn/7687: a thread's unread transcript entries, counted where they
-- change instead of walking each session's newest events on every sidebar
-- read. `unread_count` is the number of top-level entries of the thread's
-- session job (every rotation of it) above `acknowledged_event_rowid`,
-- uncapped: the sidebar's cap of 100 is applied at read, so a delete can
-- always decrement it exactly. `latest_event_rowid` is the newest such entry,
-- what marking viewed acknowledges. Both are written only by
-- `cairn_db::stored_status::threads`: an event insert increments, an event
-- delete decrements, and marking viewed sets.
ALTER TABLE thread_read_positions ADD COLUMN unread_count INTEGER NOT NULL DEFAULT 0
    CHECK (unread_count >= 0);
ALTER TABLE thread_read_positions ADD COLUMN latest_event_rowid INTEGER NOT NULL DEFAULT 0;

-- A thread with no position yet reads as acknowledged through 0; give it the
-- row that says so, which the event-insert counter then moves.
INSERT INTO thread_read_positions (thread_id, acknowledged_event_rowid, updated_at)
SELECT t.id, 0, CAST(strftime('%s', 'now') AS INTEGER)
  FROM threads t
 WHERE NOT EXISTS (SELECT 1 FROM thread_read_positions rp WHERE rp.thread_id = t.id);

-- Backfill once, from the rule the sidebar derived at read time, uncapped.
UPDATE thread_read_positions SET
    unread_count = COALESCE((
        SELECT COUNT(*) FROM jobs j
          JOIN sessions s ON s.job_id = j.id
          JOIN events e ON e.session_id = s.id
         WHERE j.thread_id = thread_read_positions.thread_id
           AND j.parent_job_id IS NULL AND j.uri_segment = 'thread'
           AND e.parent_tool_use_id IS NULL
           AND e.rowid > thread_read_positions.acknowledged_event_rowid), 0),
    latest_event_rowid = COALESCE((
        SELECT MAX(e.rowid) FROM jobs j
          JOIN sessions s ON s.job_id = j.id
          JOIN events e ON e.session_id = s.id
         WHERE j.thread_id = thread_read_positions.thread_id
           AND j.parent_job_id IS NULL AND j.uri_segment = 'thread'
           AND e.parent_tool_use_id IS NULL), 0);
