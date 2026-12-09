-- lineage: private
-- cairn/8733: a session start cut off by this machine's lost network route
-- (docs/backends.md, "When this machine has no network").
--
-- How far a failed start got, written when the start ends: `preparing`
-- (before the driver's handshake), `handshake` (the provider process was
-- being opened, none of the turn's input sent) or `input_delivery` (the
-- input was being sent, or was). Only a handshake failure can be replayed
-- without sending the input twice.
ALTER TABLE runs ADD COLUMN start_phase TEXT;
-- Unix seconds the failed start's handshake began: the interval an outage
-- must overlap for the failure to be attributed to it.
ALTER TABLE runs ADD COLUMN handshake_started_at INTEGER;

-- A start that failed in its handshake while this machine had no route: its
-- run ended `host_offline`, its turn stayed pending, and one successor launch
-- is owed that replays the exact prepared launch (`launch_json`) on that
-- turn. `owed` until the successor's run exists, then `launched`; `abandoned`
-- when the turn was settled some other way first; `failed`, with `failure`
-- saying why, when the stored launch no longer restores, its turn then failed
-- as an ordinary failed start's is.
CREATE TABLE host_offline_relaunches (
 predecessor_run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
 job_id TEXT NOT NULL,
 session_id TEXT NOT NULL,
 turn_id TEXT NOT NULL,
 -- The host_network_episodes row the failed handshake overlapped.
 episode_id TEXT NOT NULL,
 launch_json TEXT NOT NULL,
 successor_run_id TEXT,
 state TEXT NOT NULL CHECK (state IN ('owed', 'launched', 'abandoned', 'failed')),
 failure TEXT,
 created_at INTEGER NOT NULL,
 settled_at INTEGER
);

-- One owed successor per turn, and recovery reads only the owed ones.
CREATE UNIQUE INDEX idx_host_offline_relaunches_owed
ON host_offline_relaunches(turn_id) WHERE state = 'owed';
