-- lineage: private
-- cairn/8685: confirmed periods in which this machine had no usable network
-- route (docs/backends.md, "When this machine has no network"). The host
-- connectivity authority (`cairn-core` `services::host_network`) opens an
-- episode after two consecutive no-route observations and closes it on the
-- first usable-route observation. Launches that need the network wait in the
-- admission queue while one is open, and the desktop announces each episode's
-- start and end once.
CREATE TABLE host_network_episodes (
 id TEXT PRIMARY KEY,
 -- The machine this runner's process observed: one row per outage of it.
 host_id TEXT NOT NULL,
 -- Unix seconds of the first observation that confirmed the outage.
 started_at INTEGER NOT NULL,
 -- Unix seconds of the first usable-route observation; NULL while open.
 ended_at INTEGER,
 -- What established the start and the end, as the authority classified it.
 start_evidence TEXT NOT NULL,
 end_evidence TEXT,
 -- Unix seconds a process restart found the episode still open, the gap
 -- between its last observation and the restart being unobserved rather than
 -- proven continuous.
 unobserved_gap_from INTEGER,
 unobserved_gap_to INTEGER,
 -- Unix seconds a desktop acknowledged showing each announcement. An
 -- announcement is owed until acknowledged, so a notice no window was open
 -- to show is shown to the next one.
 offline_notice_acked_at INTEGER,
 recovery_notice_acked_at INTEGER,
 -- The one desktop window delivering each announcement, and since when.
 -- Another window may take a claim only once it has gone unacknowledged
 -- for longer than the delivery lease, so two windows never both show it.
 offline_notice_claimed_by TEXT,
 offline_notice_claimed_at INTEGER,
 recovery_notice_claimed_by TEXT,
 recovery_notice_claimed_at INTEGER
);

-- At most one open episode per host.
CREATE UNIQUE INDEX idx_host_network_episodes_open
ON host_network_episodes(host_id) WHERE ended_at IS NULL;

-- A queued launch that needs the network and waits for this machine's route:
-- the episode it waits on and when it began waiting. A reader ignores either
-- once its episode has closed, so recovery clears them without a fence.
ALTER TABLE runtime_admission_requests ADD COLUMN network_wait_episode_id TEXT;
ALTER TABLE runtime_admission_requests ADD COLUMN network_wait_since INTEGER;
-- Recovery clears, and the snapshot counts, the waits of one episode: only
-- held rows carry one, so the index holds only them.
CREATE INDEX idx_runtime_admission_network_wait
ON runtime_admission_requests(network_wait_episode_id)
WHERE network_wait_episode_id IS NOT NULL;
