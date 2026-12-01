-- lineage: shared
-- The review push keys an open PR on the head its owner last produced, walking
-- back from `merge_requests.head_sha` through each accepted base-advance replay
-- (`lifecycle::review_push::replay_invariant_head`). Each step asks which
-- accepted install of a branch produced one commit. The journal's only index
-- leads with `store_path`, which the review evaluator cannot name, so without
-- this one every step reads the project's whole acceptance history, which is
-- never pruned automatically.
--
-- `head_after` leads because only the replay step pins it: a branch-wide read
-- of accepted rows (the newest-first claims read) then has no usable prefix
-- here and keeps seeking `idx_branch_advance_acceptances_branch`, where a
-- `(project_id, branch, ...)` prefix would win it and read every store's rows.
-- The predicate must stay written exactly as `REPLAY_PREDECESSOR_SQL` spells
-- it: Turso substitutes a partial index only while the query's terms imply it.
CREATE INDEX idx_branch_advance_acceptances_replayed_head
    ON branch_advance_acceptances(head_after, project_id, branch)
    WHERE status = 'accepted';
