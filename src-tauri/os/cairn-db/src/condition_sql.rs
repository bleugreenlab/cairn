//! The SQL predicates that decide whether a condition evaluation still matters.
//!
//! Several projections must agree on when a blocked condition is waiting on
//! someone: the execution status, the issue's `needs_approval` attention, the
//! attention item's blocked owner, and the guard on recording a new evaluation.
//! They live in different crates, so the predicates are macros that expand to
//! string literals, usable inside `concat!` to build `&'static str` queries.
//!
//! The same holds for gated executions: the gate sweep and the gate census must
//! agree on which held executions are still waiting to start, so that
//! predicate lives here too.

/// True when issue `resolved_issue` is resolved: merged, closed or done. This is the
/// ONE definition of the issue half of execution liveness. [`live_execution_sql!`]
/// (and so the gate sweep's [`awaiting_release_sql!`]) excludes an execution on
/// such an issue, and filing an execution refuses such an issue, so release and
/// filing cannot disagree about which issues take no new work. It reads the
/// resolution timestamps, not `status`. Expects an `issues` row aliased
/// `resolved_issue`.
#[macro_export]
macro_rules! resolved_issue_sql {
    () => {
        "(resolved_issue.merged_at IS NOT NULL OR resolved_issue.closed_at IS NOT NULL OR resolved_issue.done_at IS NOT NULL)"
    };
}

/// The issue statuses a resolution writes, as an SQL list body: the ONE
/// spelling of "resolved" for queries that read `issues.status` rather than the
/// timestamps [`resolved_issue_sql!`] reads. Use inside `concat!`, e.g.
/// `concat!("i.status NOT IN (", resolved_issue_statuses_sql!(), ")")`.
#[macro_export]
macro_rules! resolved_issue_statuses_sql {
    () => {
        "'merged','closed','done'"
    };
}

/// True when job `j` is a sub-agent task: a job whose node a delegation
/// materialized (`delegated_packets.materialized_node_ids`) or whose result a
/// packet awaits. A task's outcome is delivered to its parent as the task's
/// result, and the parent answers it, so a task's failure is never by itself
/// its execution's or its issue's failure: the parent's own outcome decides
/// those. The execution status projection and the issue failure briefing both
/// read this, so the failure they report is the same job. Expects a `jobs` row
/// aliased `j`.
#[macro_export]
macro_rules! delegated_task_job_sql {
    () => {
        "EXISTS (SELECT 1 FROM delegated_packets dp WHERE dp.execution_id = j.execution_id AND (dp.result_artifact_job_id = j.id OR (j.recipe_node_id IS NOT NULL AND instr(dp.materialized_node_ids, '\"' || j.recipe_node_id || '\"') > 0)))"
    };
}

/// True when execution `e` can still act: neither superseded nor withdrawn,
/// and its issue (if any) not resolved ([`resolved_issue_sql!`]). Expects an
/// `executions` row aliased `e`.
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

/// True when execution `e` is in a status an execution runs in: `running` or
/// `paused`. Only such an execution can join the run queue's list, so the
/// queue's facts read is bounded by it beside the list's own rows. It is
/// spelled exactly as the partial `idx_executions_live`'s predicate, which is
/// what lets Turso substitute that index. Expects an `executions` row aliased
/// `e`.
#[macro_export]
macro_rules! runnable_execution_status_sql {
    () => {
        "e.status IN ('running','paused')"
    };
}

/// True when execution `e` was filed with `after:` gates and has not been
/// released. On its own this does NOT mean the execution will start: see
/// [`awaiting_release_sql!`]. Expects an `executions` row aliased `e`.
#[macro_export]
macro_rules! gated_unreleased_sql {
    () => {
        "e.released_at IS NULL AND EXISTS (SELECT 1 FROM execution_gates held_gate WHERE held_gate.execution_id = e.id)"
    };
}

/// True when execution `e` is waiting to start: gated, unreleased, and still
/// live. This is the ONE definition of "held" — the gate sweep releases exactly
/// these, and the gate census lists exactly these as held. A gated, unreleased
/// execution that fails it (superseded, or its issue resolved) can never start,
/// and every surface says so instead of calling it waiting. Expects an
/// `executions` row aliased `e`.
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

/// The executions that have gate rows, as the row source of a statement that
/// LISTS gated or held executions. [`gated_unreleased_sql!`] implies it (and so
/// [`awaiting_release_sql!`] does), so ANDing it changes no result; it lets
/// the planner walk `execution_gates` and seek each execution through
/// `idx_executions_hold_facts` instead of scanning `executions`, whose every
/// row read costs that row's snapshot (cairn/5894). The list is deduplicated,
/// so an execution with several gates comes back once.
///
/// Only as a top-level WHERE conjunct: under OR, CASE or NOT, Turso rebuilds or
/// probes the list per row (cairn/5332), which is why the predicates keep their
/// EXISTS. Name no `INDEXED BY` on `e` beside it: the pinned Turso serves a
/// forced index only through an equality, so the hint turns each seek into a
/// scan of the whole index. Expects an `executions` row aliased `e`.
#[macro_export]
macro_rules! gated_execution_source_sql {
    () => {
        "e.id IN (SELECT gated_source.execution_id FROM execution_gates gated_source)"
    };
}

/// The executions with an UNSATISFIED gate row: [`gated_execution_source_sql!`]
/// narrowed to the rows `idx_execution_gates_unsatisfied` holds, which grow
/// with live work rather than with history. A source only for a statement
/// whose predicate requires an unsatisfied authored gate; an execution whose gates are all satisfied
/// but which is still unreleased is still held, and this would miss it. The
/// same placement rules apply. Expects an `executions` row aliased `e`.
#[macro_export]
macro_rules! unsatisfied_gate_source_sql {
    () => {
        "e.id IN (SELECT unsatisfied_source.execution_id FROM execution_gates unsatisfied_source WHERE unsatisfied_source.satisfied_at IS NULL)"
    };
}

/// True when prompt `p` is an open question on its job `j`'s current turn:
/// unanswered, unwithdrawn, on a live job, on a turn that was not cancelled.
/// Expects `prompts p`, `jobs j` (resolved as `COALESCE(p.job_id, r.job_id)`)
/// and `turns pt` (the prompt's turn, LEFT JOINed). The notification center
/// lists exactly these as questions.
#[macro_export]
macro_rules! open_prompt_sql {
    () => {
        "p.response IS NULL AND p.withdrawn_at IS NULL AND p.turn_id = j.current_turn_id AND j.status NOT IN ('complete', 'failed', 'cancelled') AND COALESCE(pt.state, '') <> 'cancelled'"
    };
}

/// True when question `p` waits on the operator: unanswered and unwithdrawn,
/// and either asked non-blocking (`p.background = 1`) by a job that is still
/// live, or a blocking question holding its job ([`open_prompt_sql!`]).
///
/// The two predicates answer different questions and must not be merged.
/// [`open_prompt_sql!`] is "this question holds its job":
/// [`job_awaits_operator_sql!`] count on it, and a non-blocking asker is not
/// held, since its turn moves on by design. This one is "the operator owes
/// this question an answer", for the surfaces that list questions to the
/// operator: the notification center, a questions listing's open state, the
/// thread seed and the children census. An MCP tool's input request (owned by
/// its durable wait, `mcp_wait_id`) is the wait's to surface, not this one's.
/// Expects `prompts p`, `jobs j` and `turns pt` as [`open_prompt_sql!`] does.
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

/// True when permission request `pr` owns a turn wait, regardless of status.
/// Independent queue cards ask the operator without suspending the caller.
/// Legacy tool inputs need not be JSON.
///
/// The permission predicates compare JSON values with `=` and fold the
/// conjunction's NULL (a missing key) to false with `COALESCE`, rather than
/// comparing null-safely with `IS`: a NULL then has one spelled-out meaning,
/// and the predicate never rests on how the engine plans a null-safe
/// comparison. `condition_sql::tests` holds the truth table.
#[macro_export]
macro_rules! permission_owns_wait_sql {
    () => {
        "(CASE WHEN json_valid(pr.tool_input) THEN NOT COALESCE(\
            json_extract(pr.tool_input, '$.kind') = 'authority_request' AND \
            json_type(pr.tool_input, '$.queue_move_ask') = 'true', 0) ELSE 1 END)"
    };
}

/// Whether `pr` is an agent's fenced run batch, not a terminal permission
/// or a provider-native prompt. Legacy tool inputs can be non-JSON. A batch
/// without an `origin` is not a terminal's.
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

/// Whether `pr` is an authority card whose answer continues its caller: every
/// authority card but an independent queue-move ask.
#[macro_export]
macro_rules! resuming_authority_permission_sql {
    () => {
        "(CASE WHEN json_valid(pr.tool_input) THEN COALESCE(
          json_extract(pr.tool_input, '$.kind') = 'authority_request' AND
          (json_type(pr.tool_input, '$.queue_move_ask') IS NULL OR
           json_type(pr.tool_input, '$.queue_move_ask') <> 'true'), 0) ELSE 0 END)"
    };
}

/// An answered permission and its unstarted response turn, before the
/// permission's kind is narrowed. Aliases: `pr` for the permission and `t` for
/// the response turn.
#[macro_export]
macro_rules! answered_permission_successor_sql {
    () => {
        "t.start_reason = 'permission_response' AND pr.job_id = t.job_id
             AND pr.turn_id IN (t.predecessor_id, t.id)
             AND pr.status IN ('allowed', 'denied') AND pr.resume_error IS NULL AND "
    };
}

/// An answered batch permission still owns its unstarted response turn.
/// Aliases: `pr` for the permission and `t` for the response turn.
#[macro_export]
macro_rules! batch_permission_owns_successor_sql {
    () => {
        concat!(
            $crate::answered_permission_successor_sql!(),
            $crate::batch_fence_permission_sql!()
        )
    };
}

/// An answered batch or authority permission still owns its unstarted
/// response turn: boot keeps that turn for the answer's recovery rather than
/// sweeping it as orphaned, and answers the call through it. An authority
/// card owns only the turn its own answer minted or joined
/// (`successor_turn_id`), never one a later call of the same turn minted
/// after this card was answered inline.
/// Aliases: `pr` for the permission and `t` for the response turn.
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

/// True when wait `w` is a parked resume gate: a producer's `write` of a
/// `context-self` artifact under confirmPolicy `user`, still waiting on its gate
/// owner's answer. The chain a confirmation targets reads it directly, and the
/// pending-approval census and the issue's `needs_approval` attention reach it
/// through [`pending_approval_artifact_sql!`]. Expects an `agent_waits` row
/// aliased `w`.
#[macro_export]
macro_rules! pending_artifact_gate_sql {
    () => {
        "w.kind = 'artifact_gate' AND w.state = 'pending'"
    };
}

/// True when job `j` has stopped on its own resume gate and is waiting on its
/// gate owner rather than working: its current turn yielded for a host wait,
/// that turn parked a resume gate ([`pending_artifact_gate_sql!`]) whose
/// version is stored and unconfirmed, and the gate is the only wait the job
/// holds. A wait pending or resolving beside it (a parallel `run` or
/// `waitFor` call) is work still in flight, and a gate whose version was never
/// stored (a crash between the wait and the store) waits on nothing a gate
/// owner could review. The review evaluator reads such a job as rested, and
/// its startup re-arm finds it here. A provider-limit hold yields with another
/// reason and never matches. Expects a `jobs` row aliased `j`.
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

/// True when artifact `a` is job `j`'s gated artifact waiting on its approver:
/// `j` is top-level and has not ended, owns no pull request (a PR's lifecycle
/// is its own approval), and `a` is the unconfirmed newest version of its chain,
/// a terminal chain (`resumes_producer = 0`) or a resume gate whose parked wait
/// ([`pending_artifact_gate_sql!`]) still names that version. A legacy chain
/// with a NULL `output_name` is compared among its own versions by the `u`
/// probe, because `NULL = NULL` is never true.
///
/// The pending-approval census (`cairn_core::execution::approvals`), the
/// issue's `needs_approval` attention and the attention wake's detail URI all
/// read this one rule, so an issue needs approval exactly when the approvals
/// list shows one. Whether the issue is resolved stays outside it: the status
/// projection writes `issues.status`, so it must not read it, and a resolved
/// issue's progress outranks its attention anyway.
///
/// Expects `jobs` aliased `j` and `artifacts` aliased `a`. Every artifact
/// column it takes is in `idx_artifacts_awaiting_confirmation`, so a reader
/// that seeks `a` on `job_id` never reads an artifact row.
#[macro_export]
macro_rules! pending_approval_artifact_sql {
    () => {
        concat!(
            "(a.job_id = j.id AND a.confirmed = 0
              AND j.parent_job_id IS NULL
              AND j.status NOT IN ('complete', 'failed', 'cancelled')
              AND NOT EXISTS (SELECT 1 FROM merge_requests mr WHERE mr.job_id = j.id)
              AND NOT EXISTS (SELECT 1 FROM artifacts n
                               WHERE n.output_name = a.output_name AND n.job_id = a.job_id
                                 AND n.version > a.version)
              AND NOT EXISTS (SELECT 1 FROM artifacts u
                               WHERE a.output_name IS NULL AND u.output_name IS NULL
                                 AND u.job_id = a.job_id AND u.version > a.version)
              AND (a.resumes_producer = 0
                   OR EXISTS (SELECT 1 FROM agent_waits w
                               WHERE w.job_id = a.job_id AND ",
            $crate::pending_artifact_gate_sql!(),
            "
                                 AND json_extract(w.condition_json, '$.output_name') = a.output_name
                                 AND json_extract(w.condition_json, '$.version') = a.version)))"
        )
    };
}

/// True when permission request `pr` is still a card the operator can decide.
#[macro_export]
macro_rules! pending_permission_card_sql {
    () => {
        "pr.status = 'pending'"
    };
}

/// True when permission request `pr` still suspends its caller.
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

/// True when job `j` waits on the operator: an open question on its current
/// turn ([`open_prompt_sql!`]) or a pending permission request
/// ([`pending_permission_sql!`]). Expects a `jobs` row aliased `j`.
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

/// True when job `j` has an active launch or resume hold. Held work is not placeable,
/// but remains nonterminal, so its execution stays live. Expects a `jobs` row
/// aliased `j`.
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

/// A live execution held entirely at pending job launch, even after release.
/// The hold table supplies candidate execution ids; runnable siblings exclude it.
/// Expects execution alias `e`.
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

/// True when hold `supply_hold` is an active launch or resume hold that still
/// owns job `j`: a launch hold's job is still `pending`, a resume hold's job
/// still rests on the refused head. A hold whose node moved on (an operator's
/// start or continue) holds nothing, even before the scheduler retires it.
/// Expects a `provider_limit_holds` row aliased `supply_hold` and a `jobs`
/// row aliased `j`.
#[macro_export]
macro_rules! supply_hold_owns_job_sql {
    () => {
        "supply_hold.state = 'active' AND ((supply_hold.kind = 'launch' AND j.status = 'pending') OR (supply_hold.kind = 'resume' AND j.current_turn_id = supply_hold.turn_id))"
    };
}

/// True when job `j` has not ended: `pending`, `running`, `blocked` or `idle`.
/// A job that waits on the operator (a question, a permission, a PR or plan
/// awaiting review) is always one of these, so it is covered; `idle` is
/// resumable, which is how a long-running coordinator child waits. Expects a
/// `jobs` row aliased `j`.
#[macro_export]
macro_rules! nonterminal_job_sql {
    () => {
        "j.status IN ('pending', 'running', 'blocked', 'idle')"
    };
}

/// True when issue `i` is an OPEN child for listings: unresolved, with a
/// released live execution and nonterminal job, or an open PR. Includes both
/// running and waiting work. This is a listing predicate, not queue admission.
/// The caller adds `i.parent_thread_id = ?`. Expects an `issues` row aliased `i`;
/// intentionally independent of device scope.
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

/// True when condition row `ce` is blocked and its node has no routed row, so
/// the condition is still routed nowhere. Expects a `condition_evaluations` row
/// aliased `ce`.
#[macro_export]
macro_rules! still_blocked_condition_sql {
    () => {
        "ce.outcome = 'blocked' AND NOT EXISTS (SELECT 1 FROM condition_evaluations routed WHERE routed.execution_id = ce.execution_id AND routed.recipe_node_id = ce.recipe_node_id AND routed.outcome = 'routed')"
    };
}

#[cfg(test)]
mod tests {
    use crate::storage::{LocalDb, RowExt};

    /// The permission predicates as they were spelled with null-safe `IS`,
    /// whose SQLite answers the `=` and `COALESCE` spellings must keep.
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
        // (tool_input, owns a wait, is a fenced batch, is a resuming authority card)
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

    /// A project, a thread `th`, and a parent issue 9 for grandchildren.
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

    /// A direct child of `th` with no execution: a backlog child.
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

    /// A started execution on issue `number` whose one job has `status`.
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

        // Failed at preparation with no PR (cairn/4741's shape): the job
        // failed and its run ended `job_preparation_failed`.
        child(&db, 1).await;
        started(&db, 1, "canonical", "failed").await;
        db.execute_script(
            "INSERT INTO runs(id, project_id, job_id, issue_id, status, exit_reason,
                              created_at, updated_at)
               VALUES('r1', 'p', 'j1', 'i1', 'failed', 'job_preparation_failed', 1, 1);",
        )
        .await
        .unwrap();

        // Failed, but its PR is open.
        child(&db, 2).await;
        started(&db, 2, "canonical", "failed").await;
        pr(&db, 2, "open").await;

        // A PR awaiting review leaves its job blocked.
        child(&db, 3).await;
        started(&db, 3, "canonical", "blocked").await;
        pr(&db, 3, "open").await;

        // A coordinator child waiting idle.
        child(&db, 4).await;
        started(&db, 4, "canonical", "idle").await;

        // Only a superseded execution, its job never ended.
        child(&db, 5).await;
        started(&db, 5, "superseded", "running").await;

        // A withdrawn execution cannot regain liveness through stale job state.
        child(&db, 13).await;
        started(&db, 13, "withdrawn", "running").await;

        // A backlog child.
        child(&db, 6).await;

        // A grandchild: its parent is an issue, not the thread.
        db.execute_script(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                                parent_issue_id, created_at, updated_at)
               VALUES('i7', 'p', 7, 'Grandchild', 'active', 'active', 'none', 'i9', 1, 1);",
        )
        .await
        .unwrap();
        started(&db, 7, "canonical", "running").await;

        // Merged, and closed, with work still running.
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

        // A closed PR with failed jobs.
        child(&db, 11).await;
        started(&db, 11, "canonical", "failed").await;
        pr(&db, 11, "closed").await;

        // A held execution (gated, unreleased) is not work under way.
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

        // A restart makes the failed child count again. It takes the attempt,
        // superseding the failed execution, as a launch does.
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
