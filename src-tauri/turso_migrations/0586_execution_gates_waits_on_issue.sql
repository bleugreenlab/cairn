-- lineage: shared
-- cairn/8507: the issue a gate's wait edge names, as a column, so the run
-- queue's demand step finds the held work waiting on an entry's issue by an
-- index seek instead of reading predicates as JSON. Set by the one writer
-- (cairn_workflow::gates::store::insert_gates_conn) from `waited_edge`; NULL
-- means the fact names no issue (clock, tenet_verdict). The backfill covers
-- every gate row, satisfied and foreclosed included, so NULL has that one
-- meaning for every reader. Stored predicates already hold the canonical URI
-- under `$.issue` (authoring canonicalizes it).
ALTER TABLE execution_gates ADD COLUMN waits_on_issue TEXT;
UPDATE execution_gates
   SET waits_on_issue = json_extract(predicate_json, '$.issue')
 WHERE json_extract(predicate_json, '$.fact') IN ('issue_resolution', 'pr_state', 'artifact_confirmed', 'check_verdict');
-- Open edges only: a satisfied or foreclosed gate demands nothing.
CREATE INDEX idx_execution_gates_waits_on_issue
    ON execution_gates(waits_on_issue, execution_id)
 WHERE waits_on_issue IS NOT NULL AND satisfied_at IS NULL AND foreclosed_at IS NULL;
