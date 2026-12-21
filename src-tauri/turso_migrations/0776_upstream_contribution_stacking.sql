-- lineage: private
-- The operator's choice on an `open` card whose cut stacks on an
-- open contribution. `stack` lets the card be accepted with the dependency
-- named in the body; `wait` parks it until the dependency merges. Keyed by
-- the canonical request id. chosen_facts_version is the facts version the
-- operator saw. execution_id is the execution whose cut the card files.
-- replay_released_at_ms is set once the dependency's merge is reachable from
-- upstream, which lets the cut branch be replayed onto upstream. A choice the
-- reconcile retires after that replay keeps its row with cleared_at_ms set,
-- which also records that the execution's cut no longer stacks; a new choice
-- replaces a live one.
CREATE TABLE upstream_contribution_stack_choices (
 request_id TEXT PRIMARY KEY,
 execution_id TEXT NOT NULL,
 choice TEXT NOT NULL CHECK (choice IN ('stack','wait')),
 chosen_facts_version INTEGER NOT NULL,
 chosen_at_ms INTEGER NOT NULL,
 replay_released_at_ms INTEGER,
 cleared_at_ms INTEGER
);
CREATE INDEX upstream_contribution_stack_choices_execution
 ON upstream_contribution_stack_choices(execution_id);
