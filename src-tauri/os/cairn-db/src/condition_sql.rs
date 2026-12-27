#[macro_export]
macro_rules! resolved_issue_sql {
    () => {
        "(resolved_issue.merged_at IS NOT NULL OR resolved_issue.closed_at IS NOT NULL OR resolved_issue.done_at IS NOT NULL)"
    };
}

#[macro_export]
macro_rules! resolved_issue_statuses_sql {
    () => {
        "'merged','closed','done'"
    };
}

#[macro_export]
macro_rules! delegated_task_job_sql {
    () => {
        "EXISTS (SELECT 1 FROM delegated_packets dp WHERE dp.execution_id = j.execution_id AND (dp.result_artifact_job_id = j.id OR (j.recipe_node_id IS NOT NULL AND instr(dp.materialized_node_ids, '\"' || j.recipe_node_id || '\"') > 0)))"
    };
}

#[macro_export]
macro_rules! live_execution_sql {
    () => {
        concat!(
            "e.lifecycle NOT IN ('superseded', 'withdrawn') AND NOT EXISTS (SELECT 1 FROM issues resolved_issue WHERE resolved_issue.id = e.issue_id AND ",
            $crate::resolved_issue_sql!(),
            ")"
        )
    };
}

// WHY: spelled exactly as idx_executions_live's predicate, which lets Turso
// substitute that partial index.
#[macro_export]
macro_rules! runnable_execution_status_sql {
    () => {
        "e.status IN ('running','paused')"
    };
}

#[macro_export]
macro_rules! gated_unreleased_sql {
    () => {
        "e.released_at IS NULL AND EXISTS (SELECT 1 FROM execution_gates held_gate WHERE held_gate.execution_id = e.id)"
    };
}

#[macro_export]
macro_rules! awaiting_release_sql {
    () => {
        concat!(
            $crate::gated_unreleased_sql!(),
            " AND ",
            $crate::live_execution_sql!()
        )
    };
}

// WHY: Turso probes a list under OR, CASE or NOT per row and serves a forced
// index only through equality, so this stays a top-level WHERE conjunct and
// names no INDEXED BY.
#[macro_export]
macro_rules! gated_execution_source_sql {
    () => {
        "e.id IN (SELECT gated_source.execution_id FROM execution_gates gated_source)"
    };
}

#[macro_export]
macro_rules! unsatisfied_gate_source_sql {
    () => {
        "e.id IN (SELECT unsatisfied_source.execution_id FROM execution_gates unsatisfied_source WHERE unsatisfied_source.satisfied_at IS NULL)"
    };
}

#[macro_export]
macro_rules! open_prompt_sql {
    () => {
        "p.response IS NULL AND p.withdrawn_at IS NULL AND p.turn_id = j.current_turn_id AND j.status NOT IN ('complete', 'failed', 'cancelled') AND COALESCE(pt.state, '') <> 'cancelled'"
    };
}

#[macro_export]
macro_rules! pending_question_sql {
    () => {
        concat!(
            "(p.response IS NULL AND p.withdrawn_at IS NULL AND ((p.background = 1 AND p.mcp_wait_id IS NULL AND j.status NOT IN ('complete', 'failed', 'cancelled')) OR (",
            $crate::open_prompt_sql!(),
            ")))"
        )
    };
}

// WHY: the permission predicates compare with = and fold a missing key's NULL
// to false with COALESCE rather than IS, so they never rest on how the engine
// plans a null-safe comparison.
#[macro_export]
macro_rules! permission_owns_wait_sql {
    () => {
        "(CASE WHEN json_valid(pr.tool_input) THEN NOT COALESCE(\
            json_extract(pr.tool_input, '$.kind') = 'authority_request' AND \
            json_type(pr.tool_input, '$.queue_move_ask') = 'true', 0) ELSE 1 END)"
    };
}

#[macro_export]
macro_rules! batch_fence_permission_sql {
    () => {
        "(CASE WHEN json_valid(pr.tool_input) THEN COALESCE(
          json_extract(pr.tool_input, '$.verb') = 'run' AND
          json_type(pr.tool_input, '$.descriptor') = 'text' AND
          json_type(pr.tool_input, '$.request') = 'object' AND
          (json_extract(pr.tool_input, '$.origin') IS NULL OR
           json_extract(pr.tool_input, '$.origin') <> 'terminal'), 0) ELSE 0 END)"
    };
}

#[macro_export]
macro_rules! resuming_authority_permission_sql {
    () => {
        "(CASE WHEN json_valid(pr.tool_input) THEN COALESCE(
          json_extract(pr.tool_input, '$.kind') = 'authority_request' AND
          (json_type(pr.tool_input, '$.queue_move_ask') IS NULL OR
           json_type(pr.tool_input, '$.queue_move_ask') <> 'true'), 0) ELSE 0 END)"
    };
}

#[macro_export]
macro_rules! answered_permission_successor_sql {
    () => {
        "t.start_reason = 'permission_response' AND pr.job_id = t.job_id
             AND pr.turn_id IN (t.predecessor_id, t.id)
             AND pr.status IN ('allowed', 'denied') AND pr.resume_error IS NULL AND "
    };
}

#[macro_export]
macro_rules! batch_permission_owns_successor_sql {
    () => {
        concat!(
            $crate::answered_permission_successor_sql!(),
            $crate::batch_fence_permission_sql!()
        )
    };
}

#[macro_export]
macro_rules! permission_owns_successor_sql {
    () => {
        concat!(
            $crate::answered_permission_successor_sql!(),
            "(",
            $crate::batch_fence_permission_sql!(),
            " OR (",
            $crate::resuming_authority_permission_sql!(),
            " AND pr.successor_turn_id = t.id))"
        )
    };
}

#[macro_export]
macro_rules! live_turn_sql {
    ($turn:literal) => {
        concat!(
            "(",
            $turn,
            ".state IN ('pending', 'running', 'yielded') AND (",
            $turn,
            ".state != 'yielded' OR NOT EXISTS (
                SELECT 1 FROM turns successor WHERE successor.predecessor_id = ",
            $turn,
            ".id) AND NOT EXISTS (
                SELECT 1 FROM jobs turn_owner WHERE turn_owner.id = ",
            $turn,
            ".job_id AND turn_owner.current_turn_id <> ",
            $turn,
            ".id)))"
        )
    };
}

// WHY: a primer's turn and run are history stored before the job's first launch, so no reader may
// take them for work the job did. A seeded node output's turn has no run and does stand for work.
#[macro_export]
macro_rules! primer_turn_sql {
    ($turn:literal) => {
        concat!(
            "(",
            $turn,
            ".start_reason = 'seeded' AND ",
            $turn,
            ".run_id IS NOT NULL)"
        )
    };
}

#[macro_export]
macro_rules! primer_run_sql {
    ($run:literal) => {
        concat!("(COALESCE(", $run, ".start_mode, '') = 'seeded')")
    };
}

// WHY: Turso runs the fallback subquery even when COALESCE has its first argument, so without
// the null test every read of a job's head sorts the job's whole turn history. The query plan
// reads the same either way.
// WHY: the fallback is per job; a per-execution or cross-session maximum would hand one job
// another job's turn.
#[macro_export]
macro_rules! job_head_turn_id_sql {
    () => {
        concat!(
            "COALESCE(j.current_turn_id,
            (SELECT t.id FROM turns t WHERE t.job_id = j.id AND j.current_turn_id IS NULL
                AND NOT ",
            $crate::primer_turn_sql!("t"),
            "
              ORDER BY t.created_at DESC, t.sequence DESC LIMIT 1))"
        )
    };
}

#[macro_export]
macro_rules! pending_artifact_gate_sql {
    () => {
        "w.kind = 'artifact_gate' AND w.state = 'pending'"
    };
}

#[macro_export]
macro_rules! parked_on_resume_gate_sql {
    () => {
        concat!(
            "(EXISTS (SELECT 1 FROM turns gate_turn
                       WHERE gate_turn.id = j.current_turn_id
                         AND gate_turn.state = 'yielded' AND gate_turn.yield_reason = 'wait')
              AND EXISTS (SELECT 1 FROM agent_waits w
                           WHERE w.job_id = j.id AND w.predecessor_turn_id = j.current_turn_id AND ",
            $crate::pending_artifact_gate_sql!(),
            "
                             AND EXISTS (SELECT 1 FROM artifacts gate_version
                                          WHERE gate_version.job_id = w.job_id
                                            AND gate_version.output_name = json_extract(w.condition_json, '$.output_name')
                                            AND gate_version.version = json_extract(w.condition_json, '$.version')
                                            AND gate_version.confirmed = 0))
              AND (SELECT COUNT(*) FROM agent_waits live_wait
                    WHERE live_wait.job_id = j.id AND live_wait.state IN ('pending', 'resolving')) = 1)"
        )
    };
}

// WHY: every artifact column read here is in idx_artifacts_awaiting_confirmation,
// so a seek on job_id never reads the artifact row.
#[macro_export]
macro_rules! pending_approval_artifact_sql {
    () => {
        concat!(
            "(a.job_id = j.id AND a.confirmed = 0
              AND j.parent_job_id IS NULL
              AND j.status NOT IN ('complete', 'failed', 'cancelled')
              AND NOT EXISTS (SELECT 1 FROM artifacts n
                               WHERE n.output_name = a.output_name AND n.job_id = a.job_id
                                 AND n.version > a.version)
              AND NOT EXISTS (SELECT 1 FROM artifacts u
                               WHERE a.output_name IS NULL AND u.output_name IS NULL
                                 AND u.job_id = a.job_id AND u.version > a.version)
              AND ((a.resumes_producer = 0
                    AND NOT EXISTS (SELECT 1 FROM merge_requests mr WHERE mr.job_id = j.id))
                   OR (a.resumes_producer = 1 AND EXISTS (SELECT 1 FROM agent_waits w
                               WHERE w.job_id = a.job_id AND ",
            $crate::pending_artifact_gate_sql!(),
            "
                                 AND json_extract(w.condition_json, '$.output_name') = a.output_name
                                 AND json_extract(w.condition_json, '$.version') = a.version))))"
        )
    };
}

#[macro_export]
macro_rules! job_owes_call_answers_sql {
    () => {
        "EXISTS (SELECT 1 FROM resolution_cleanups c JOIN runs r ON r.id = c.run_id
                 WHERE c.kind = 'calls' AND r.job_id = j.id)"
    };
}

#[macro_export]
macro_rules! pending_permission_card_sql {
    () => {
        "pr.status = 'pending'"
    };
}

#[macro_export]
macro_rules! pending_permission_sql {
    () => {
        concat!(
            $crate::pending_permission_card_sql!(),
            " AND ",
            $crate::permission_owns_wait_sql!()
        )
    };
}

#[macro_export]
macro_rules! job_awaits_operator_sql {
    () => {
        concat!(
            "(EXISTS (SELECT 1 FROM prompts p JOIN runs r ON r.id = p.run_id LEFT JOIN turns pt ON pt.id = p.turn_id WHERE COALESCE(p.job_id, r.job_id) = j.id AND ",
            $crate::open_prompt_sql!(),
            ") OR EXISTS (SELECT 1 FROM permission_requests pr JOIN runs r ON r.id = pr.run_id WHERE COALESCE(pr.job_id, r.job_id) = j.id AND ",
            $crate::pending_permission_sql!(),
            "))"
        )
    };
}

#[macro_export]
macro_rules! job_held_sql {
    () => {
        concat!(
            "EXISTS (SELECT 1 FROM provider_limit_holds supply_hold WHERE supply_hold.job_id = j.id AND ",
            $crate::supply_hold_owns_job_sql!(),
            ")"
        )
    };
}

#[macro_export]
macro_rules! launch_held_execution_sql {
    () => {
        concat!(
            "e.id IN (SELECT j.execution_id FROM provider_limit_holds supply_hold
                       JOIN jobs j ON j.id = supply_hold.job_id
                       WHERE supply_hold.kind = 'launch' AND ",
            $crate::supply_hold_owns_job_sql!(),
            ") AND ", $crate::live_execution_sql!(),
            " AND EXISTS (SELECT 1 FROM issues held_issue WHERE held_issue.id = e.issue_id
                           AND held_issue.merged_at IS NULL AND held_issue.closed_at IS NULL AND held_issue.done_at IS NULL)
              AND NOT EXISTS (SELECT 1 FROM jobs live_job WHERE live_job.execution_id = e.id
                   AND (live_job.status = 'running' OR (live_job.status = 'pending'
                        AND NOT EXISTS (SELECT 1 FROM provider_limit_holds h
                            WHERE h.job_id = live_job.id AND h.state = 'active' AND h.kind = 'launch'))))"
        )
    };
}

#[macro_export]
macro_rules! supply_hold_owns_job_sql {
    () => {
        "supply_hold.state = 'active' AND ((supply_hold.kind = 'launch' AND j.status = 'pending') OR (supply_hold.kind = 'resume' AND j.current_turn_id = supply_hold.turn_id))"
    };
}

#[macro_export]
macro_rules! nonterminal_job_sql {
    () => {
        "j.status IN ('pending', 'running', 'blocked', 'idle')"
    };
}

#[macro_export]
macro_rules! open_thread_child_sql {
    () => {
        concat!(
            "i.merged_at IS NULL AND i.closed_at IS NULL AND i.done_at IS NULL AND (EXISTS (SELECT 1 FROM executions e JOIN jobs j ON j.execution_id = e.id WHERE e.issue_id = i.id AND ",
            $crate::live_execution_sql!(),
            " AND NOT (",
            $crate::gated_unreleased_sql!(),
            ") AND ",
            $crate::nonterminal_job_sql!(),
            ") OR EXISTS (SELECT 1 FROM merge_requests open_pr WHERE open_pr.issue_id = i.id AND open_pr.status = 'open'))"
        )
    };
}

#[macro_export]
macro_rules! still_blocked_condition_sql {
    () => {
        "ce.outcome = 'blocked' AND NOT EXISTS (SELECT 1 FROM condition_evaluations routed WHERE routed.execution_id = ce.execution_id AND routed.recipe_node_id = ce.recipe_node_id AND routed.outcome = 'routed')"
    };
}

#[cfg(test)]
mod tests {
    use crate::storage::{LocalDb, RowExt};

    const OWNS_WAIT_WITH_IS: &str = "(CASE WHEN json_valid(pr.tool_input) THEN NOT (
        json_extract(pr.tool_input, '$.kind') IS 'authority_request' AND
        json_type(pr.tool_input, '$.queue_move_ask') IS 'true') ELSE 1 END)";
    const BATCH_FENCE_WITH_IS: &str = "(CASE WHEN json_valid(pr.tool_input) THEN
        json_extract(pr.tool_input, '$.verb') IS 'run' AND
        json_type(pr.tool_input, '$.descriptor') IS 'text' AND
        json_type(pr.tool_input, '$.request') IS 'object' AND
        json_extract(pr.tool_input, '$.origin') IS NOT 'terminal' ELSE 0 END)";
    const RESUMING_AUTHORITY_WITH_IS: &str = "(CASE WHEN json_valid(pr.tool_input) THEN
        json_extract(pr.tool_input, '$.kind') IS 'authority_request' AND
        json_type(pr.tool_input, '$.queue_move_ask') IS NOT 'true' ELSE 0 END)";

    #[tokio::test]
    async fn the_permission_predicates_keep_their_null_safe_answers() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_unsynced_for_test(dir.path().join("truth.db"))
            .await
            .unwrap();
        let batch = r#""verb":"run","descriptor":"ls","request":{}"#;
        let authority = r#""kind":"authority_request""#;
        let table = [
            ("not json".to_string(), [1, 0, 0]),
            ("{}".to_string(), [1, 0, 0]),
            (format!("{{{batch}}}"), [1, 1, 0]),
            (format!(r#"{{{batch},"origin":"agent"}}"#), [1, 1, 0]),
            (format!(r#"{{{batch},"origin":"terminal"}}"#), [1, 0, 0]),
            (format!(r#"{{{batch},"origin":null}}"#), [1, 1, 0]),
            (
                r#"{"verb":"run","descriptor":null,"request":{}}"#.to_string(),
                [1, 0, 0],
            ),
            (
                r#"{"verb":null,"descriptor":"ls","request":{}}"#.to_string(),
                [1, 0, 0],
            ),
            (
                r#"{"verb":"run","descriptor":"ls","request":[]}"#.to_string(),
                [1, 0, 0],
            ),
            (format!(r#"{{{batch},"queue_move_ask":true}}"#), [1, 1, 0]),
            (format!("{{{authority}}}"), [1, 0, 1]),
            (
                format!(r#"{{{authority},"queue_move_ask":true}}"#),
                [0, 0, 0],
            ),
            (
                format!(r#"{{{authority},"queue_move_ask":false}}"#),
                [1, 0, 1],
            ),
            (
                format!(r#"{{{authority},"queue_move_ask":null}}"#),
                [1, 0, 1],
            ),
            (
                format!(r#"{{{authority},"queue_move_ask":"true"}}"#),
                [1, 0, 1],
            ),
            (
                r#"{"kind":null,"queue_move_ask":true}"#.to_string(),
                [1, 0, 0],
            ),
            (r#"{"kind":null}"#.to_string(), [1, 0, 0]),
        ];
        let sql = format!(
            "SELECT {}, {}, {}, {OWNS_WAIT_WITH_IS}, {BATCH_FENCE_WITH_IS}, {RESUMING_AUTHORITY_WITH_IS}
               FROM (SELECT ?1 AS tool_input) pr",
            permission_owns_wait_sql!(),
            batch_fence_permission_sql!(),
            resuming_authority_permission_sql!(),
        );
        for (input, expected) in table {
            let rows = db
                .query_all(sql.clone(), (input.clone(),), |row| {
                    Ok((
                        [row.i64(0)?, row.i64(1)?, row.i64(2)?],
                        [row.i64(3)?, row.i64(4)?, row.i64(5)?],
                    ))
                })
                .await
                .unwrap();
            assert_eq!(rows, [(expected, expected)], "tool_input {input}");
        }
    }

    async fn world() -> LocalDb {
        let db = crate::storage::migrated_test_db("open-thread-child.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('th', 'p', 'harness', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                                created_at, updated_at)
               VALUES('i9', 'p', 9, 'Parent', 'active', 'active', 'none', 1, 1);",
        )
        .await
        .unwrap();
        db
    }

    async fn child(db: &LocalDb, number: i32) {
        db.execute_script(format!(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                                parent_thread_id, created_at, updated_at)
               VALUES('i{number}', 'p', {number}, 'Child {number}', 'active', 'active', 'none',
                      'th', 1, 1);"
        ))
        .await
        .unwrap();
    }

    async fn started(db: &LocalDb, number: i32, lifecycle: &str, status: &str) {
        db.execute_script(format!(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq,
                                    lifecycle)
               VALUES('e{number}', 'r', 'i{number}', 'p', 'running', 1, 1, '{lifecycle}');
             INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status,
                              created_at, updated_at)
               VALUES('j{number}', 'e{number}', 'p', 'i{number}', 'builder', '{status}', 1, 1);"
        ))
        .await
        .unwrap();
    }

    async fn pr(db: &LocalDb, number: i32, status: &str) {
        db.execute_script(format!(
            "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                        target_branch, status, opened_at, updated_at)
               VALUES('mr{number}', 'j{number}', 'p', 'i{number}', 'PR', 'b', 'main', '{status}',
                      1, 1);"
        ))
        .await
        .unwrap();
    }

    async fn counted(db: &LocalDb) -> Vec<i64> {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        concat!(
                            "SELECT i.number FROM issues i WHERE i.parent_thread_id = 'th' AND ",
                            open_thread_child_sql!(),
                            " ORDER BY i.number"
                        ),
                        (),
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.i64(0)?);
                }
                Ok(out)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_child_counts_while_it_has_live_work_or_an_open_pr() {
        let db = world().await;

        child(&db, 1).await;
        started(&db, 1, "canonical", "failed").await;
        db.execute_script(
            "INSERT INTO runs(id, project_id, job_id, issue_id, status, exit_reason,
                              created_at, updated_at)
               VALUES('r1', 'p', 'j1', 'i1', 'failed', 'job_preparation_failed', 1, 1);",
        )
        .await
        .unwrap();

        child(&db, 2).await;
        started(&db, 2, "canonical", "failed").await;
        pr(&db, 2, "open").await;

        child(&db, 3).await;
        started(&db, 3, "canonical", "blocked").await;
        pr(&db, 3, "open").await;

        child(&db, 4).await;
        started(&db, 4, "canonical", "idle").await;

        child(&db, 5).await;
        started(&db, 5, "superseded", "running").await;

        child(&db, 13).await;
        started(&db, 13, "withdrawn", "running").await;

        child(&db, 6).await;

        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                                parent_issue_id, created_at, updated_at)
               VALUES('i7', 'p', 7, 'Grandchild', 'active', 'active', 'none', 'i9', 1, 1);",
        )
        .await
        .unwrap();
        started(&db, 7, "canonical", "running").await;

        child(&db, 8).await;
        started(&db, 8, "canonical", "running").await;
        child(&db, 10).await;
        started(&db, 10, "canonical", "running").await;
        pr(&db, 10, "open").await;
        db.execute_script(
            "UPDATE issues SET merged_at = 5 WHERE id = 'i8';
             UPDATE issues SET closed_at = 5 WHERE id = 'i10';",
        )
        .await
        .unwrap();

        child(&db, 11).await;
        started(&db, 11, "canonical", "failed").await;
        pr(&db, 11, "closed").await;

        child(&db, 12).await;
        db.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e12', 'r', 'i12', 'p', 'held', 1, 1);
             INSERT INTO execution_gates(id, execution_id, seq, predicate_json, created_at)
               VALUES('g12', 'e12', 0, '{\"fact\":\"clock\"}', 1);",
        )
        .await
        .unwrap();

        assert_eq!(counted(&db).await, vec![2, 3, 4]);

        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e1';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e1b', 'r', 'i1', 'p', 'running', 2, 2);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status,
                              created_at, updated_at)
               VALUES('j1b', 'e1b', 'p', 'i1', 'builder', 'pending', 2, 2);",
        )
        .await
        .unwrap();
        assert_eq!(counted(&db).await, vec![1, 2, 3, 4]);
    }
}
