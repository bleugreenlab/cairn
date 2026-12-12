-- lineage: private
DROP INDEX idx_wake_subscriptions_unique_scope;
CREATE UNIQUE INDEX idx_wake_subscriptions_unique_scope
    ON wake_subscriptions(job_id, source_kind, COALESCE(source_ref, ''),
                          COALESCE(fact_kinds_json, ''), COALESCE(match_phrase, ''));
