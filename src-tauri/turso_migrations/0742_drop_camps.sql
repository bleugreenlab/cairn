-- lineage: private
-- rebuild-fk-off: Reshaped(wake_subscriptions), Conserved(suppressed_wakes)
-- cairn/9683 (tenet 1553): camps are retired. A project-wide notice is one
-- `project_notice` fact addressed to the project, so nothing stores a camp,
-- a member or a read cursor.
--
-- A camp post was already one of its project's posts (`project_id` is set on
-- every one), so dropping `camp_id` leaves it an ordinary project post.

DROP INDEX idx_posts_camp_created;
ALTER TABLE posts DROP COLUMN camp_id;

DROP TABLE camp_read_cursors;

-- Foreign keys are off for this file, so the SET NULL a deleted membership
-- row would cascade to its suppressed wakes is written out.
UPDATE suppressed_wakes SET subscription_id = NULL
 WHERE subscription_id IN (SELECT id FROM wake_subscriptions WHERE job_id IS NULL);
DELETE FROM wake_subscriptions WHERE job_id IS NULL;

-- Every remaining row is a job's subscription; the camp-or-job owner check
-- and the membership columns go, and `job_id` is required. The two triggers
-- that delete from the table are dropped for the rebuild and recreated
-- exactly as 0570 wrote them.
DROP TRIGGER wake_subscriptions_one_shots_end_with_resolution;
DROP TRIGGER wake_subscriptions_one_shots_end_with_fence;
CREATE TABLE wake_subscriptions_job_only_rebuild (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    source_ref TEXT,
    fact_kinds_json TEXT,
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'muted', 'unsubscribed')),
    mute_until_kind TEXT,
    mute_until_ref TEXT,
    created_by TEXT NOT NULL DEFAULT 'agent' CHECK (created_by IN ('agent', 'user', 'system')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    one_shot INTEGER NOT NULL DEFAULT 0,
    match_phrase TEXT,
    request_settlement_key TEXT,
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);
INSERT INTO wake_subscriptions_job_only_rebuild (
    id, job_id, source_kind, source_ref, fact_kinds_json, state, mute_until_kind,
    mute_until_ref, created_by, created_at, updated_at, one_shot, match_phrase,
    request_settlement_key
)
SELECT id, job_id, source_kind, source_ref, fact_kinds_json, state, mute_until_kind,
       mute_until_ref, created_by, created_at, updated_at, one_shot, match_phrase,
       request_settlement_key
  FROM wake_subscriptions;
DROP TABLE wake_subscriptions;
ALTER TABLE wake_subscriptions_job_only_rebuild RENAME TO wake_subscriptions;
CREATE INDEX idx_wake_subscriptions_job ON wake_subscriptions (job_id, state);
CREATE UNIQUE INDEX idx_wake_subscriptions_unique_scope
    ON wake_subscriptions (job_id, source_kind, COALESCE(source_ref, ''), COALESCE(fact_kinds_json, ''), COALESCE(match_phrase, ''));
CREATE INDEX idx_request_settlement_watches
    ON wake_subscriptions (source_kind, source_ref, fact_kinds_json);
CREATE INDEX idx_request_settlement_key
    ON wake_subscriptions (request_settlement_key) WHERE request_settlement_key IS NOT NULL;
CREATE TRIGGER wake_subscriptions_one_shots_end_with_resolution
AFTER UPDATE OF status ON issues
WHEN NEW.status IN ('merged', 'closed', 'done')
  AND OLD.status NOT IN ('merged', 'closed', 'done')
BEGIN
    DELETE FROM wake_subscriptions
     WHERE one_shot = 1
       AND job_id IN (SELECT id FROM jobs WHERE issue_id = NEW.id AND thread_id IS NULL);
END;
CREATE TRIGGER wake_subscriptions_one_shots_end_with_fence
AFTER UPDATE OF lifecycle ON executions
WHEN NEW.lifecycle IN ('superseded', 'withdrawn')
  AND OLD.lifecycle NOT IN ('superseded', 'withdrawn')
BEGIN
    DELETE FROM wake_subscriptions
     WHERE one_shot = 1
       AND job_id IN (SELECT id FROM jobs WHERE execution_id = NEW.id);
END;

DROP TABLE camps;

-- A receipt still waiting to be delivered names the reason it was owed for.
-- A camp reason becomes the project reason, which the drain re-checks against
-- the recipient (an open top-level thread) and never delivers above passive.
-- Settled receipts are delivery history and keep what they recorded.
UPDATE delivery_receipts
   SET reasons_json = replace(reasons_json, '"kind":"camp"', '"kind":"project"')
 WHERE state IN ('queued', 'delivering')
   AND reasons_json LIKE '%"kind":"camp"%';
