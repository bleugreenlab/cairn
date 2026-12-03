-- lineage: private
CREATE TABLE branch_conflict_episodes (
 id TEXT PRIMARY KEY,
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 source_head TEXT NOT NULL,
 base_head TEXT NOT NULL,
 paths_json TEXT NOT NULL,
 detail TEXT,
 delivery TEXT NOT NULL DEFAULT 'pending' CHECK(delivery IN ('pending','queued','delivered','undeliverable')),
 owner_job_id TEXT,
 message_key TEXT,
 reason TEXT,
 created_at INTEGER NOT NULL,
 closed_at INTEGER
);
CREATE INDEX branch_conflict_episode_project ON branch_conflict_episodes(project_id);
CREATE UNIQUE INDEX branch_conflict_episode_open ON branch_conflict_episodes(project_id, branch) WHERE closed_at IS NULL;
CREATE UNIQUE INDEX branch_conflict_episode_message ON branch_conflict_episodes(message_key);
CREATE TRIGGER branch_conflict_episode_consumed AFTER UPDATE OF delivered_event_id ON attention_pushes
WHEN NEW.delivered_event_id IS NOT OLD.delivered_event_id AND NEW.key LIKE 'direct:reconcile:conflict-episode:%'
BEGIN
 UPDATE branch_conflict_episodes
 SET delivery = CASE WHEN NEW.delivered_event_id IS NULL THEN 'queued' ELSE 'delivered' END,
     reason = CASE WHEN NEW.delivered_event_id IS NULL THEN 'The launch did not reach a process; delivery will be retried' ELSE NULL END
 WHERE message_key = substr(NEW.key, length('direct:reconcile:') + 1);
END;
CREATE TABLE pr_conflict_probes (
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 source_head TEXT NOT NULL,
 base_head TEXT NOT NULL,
 result_json TEXT NOT NULL,
 PRIMARY KEY(project_id, branch, source_head, base_head)
);
CREATE TABLE branch_conflict_clock (
 project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
 branch TEXT NOT NULL,
 sequence INTEGER NOT NULL,
 applied INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(project_id, branch)
);
