-- lineage: private

-- One row per ceremony that pairs a new cairnos box with this orchestrator. It
-- records the ceremony only: placement, credentials and revocation never read
-- it, and it never holds a setup token or its hash.
--
-- box-setup.sealed is written before this row and carries the same revision, so
-- a row restored from an older database is recognised. act_json holds the
-- approved act, whose hardware text comes from the box and is untrusted. An
-- approval counts only if its ceremony opened after connected_at_ms, so one the
-- box never acted on cannot be used again after a reconnection. connection is
-- the revision that connection began at: a report from an earlier one is refused.
CREATE TABLE box_setups (
 id TEXT PRIMARY KEY NOT NULL CHECK(length(id) = 36 AND substr(id, 1, 4) = 'bxs_'
  AND ltrim(substr(id, 5), '0123456789abcdef') = ''),
 revision INTEGER NOT NULL CHECK(revision >= 1),
 state TEXT NOT NULL CHECK(state IN
  ('waiting','paired','approved','proceeding','installed','ticketed','joined','closed')),
 closed_reason TEXT CHECK(closed_reason IS NULL OR length(closed_reason) BETWEEN 1 AND 64),
 box_pin TEXT CHECK(box_pin IS NULL OR (length(box_pin) = 64
  AND ltrim(box_pin, '0123456789abcdef') = '')),
 stick_id TEXT NOT NULL CHECK(length(stick_id) BETWEEN 1 AND 64),
 other_box_tried INTEGER NOT NULL CHECK(other_box_tried IN (0, 1)),
 removal_asked_at_ms INTEGER,
 removal_seen_at_ms INTEGER,
 act_json TEXT CHECK(act_json IS NULL OR length(act_json) BETWEEN 2 AND 65536),
 ceremony_id TEXT,
 executor_id TEXT CHECK(executor_id IS NULL OR length(executor_id) BETWEEN 1 AND 200),
 replaces_executor_id TEXT CHECK(replaces_executor_id IS NULL
  OR length(replaces_executor_id) BETWEEN 1 AND 200),
 removal_json TEXT CHECK(removal_json IS NULL OR length(removal_json) BETWEEN 2 AND 8192),
 connected_at_ms INTEGER,
 connection INTEGER,
 created_at_ms INTEGER NOT NULL CHECK(created_at_ms >= 0),
 expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms > created_at_ms),
 CHECK((state = 'closed') = (closed_reason IS NOT NULL)),
 CHECK((replaces_executor_id IS NULL) = (removal_json IS NULL)),
 CHECK(state IN ('waiting','closed') OR box_pin IS NOT NULL),
 CHECK((box_pin IS NULL) = (connected_at_ms IS NULL)),
 CHECK((box_pin IS NULL) = (connection IS NULL)),
 CHECK(state NOT IN ('approved','proceeding','installed','ticketed','joined')
  OR (act_json IS NOT NULL AND ceremony_id IS NOT NULL))
);
