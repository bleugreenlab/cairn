use cairn_common::ids;
use cairn_core::execution::canonical;
use cairn_core::execution::gates::authoring::gate_vocabulary;
use cairn_core::execution::gates::sweep::{
    evaluate_gates, next_gate_due_after, release, sweep, sweep_at, sweep_with, testing,
    ReleaseCause, ReleaseOutcome,
};
use cairn_core::execution::gates::vocabulary::{GateContext, GateOutcome};
use cairn_core::execution::recipe::{
    insert_issue_execution_atomic, LaunchGates, LaunchIntent, NewExecution,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{ExecutionGate, TriggerType};
use cairn_core::routes::TriggerClause;
use cairn_core_base::storage::{DbError, DbResult, LocalDb};
use cairn_workflow::gates::store::{list_gates_conn, list_held_executions_conn, HeldExecution};
use std::sync::Arc;

mod tests {
    use super::testing::*;
    use super::*;

    use super::super::vocabulary::green_observation;
    use cairn_core::execution::filing::{patch_execution_gates, GatePatch};
    use cairn_core::execution::gates::vocabulary::{
        CheckVerdictCoordinate, CheckVerdictFact, CheckVerdictScope, GateFact,
    };
    use cairn_core::execution::recipe::LaunchIntent;

    use cairn_core::routes::FieldKind;

    use cairn_core::execution::gates::vocabulary::BoxFuture;
    use cairn_core_base::storage::RowExt;
    use serde_json::{json, Value};
    fn merged_after(number: i32) -> Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
    }
    #[tokio::test]
    async fn a_claim_a_restart_cut_before_its_first_run_is_returned_to_pending_and_advanced() {
        let mut env = env("gate-sweep-restart-claim.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let (execution_id, _, released_at, _) = execution(&env, 2).await;
        assert_eq!(report.released, vec![execution_id.clone()]);
        assert_eq!(advanced(&mut env), vec![execution_id.clone()]);
        let pending_advances = format!(
            "SELECT COUNT(*) FROM effect_outbox
              WHERE kind = 'advance_dag' AND dedupe_key = '{execution_id}' AND state = 'pending'"
        );
        assert_eq!(
            count(&env, &pending_advances).await,
            1,
            "the release's advance is durable, so a restart before it runs replays it"
        );

        let claimed = cairn_core::execution::advancement::advance_execution_with_actions(
            &env.orch,
            &execution_id,
        )
        .await
        .unwrap();
        assert_eq!(claimed.len(), 1, "{claimed:?}");
        let job_id = claimed[0].id.clone();
        env.db
            .execute("UPDATE effect_outbox SET state = 'done'", ())
            .await
            .unwrap();
        let job_status = format!("SELECT status FROM jobs WHERE id = '{job_id}'");
        let runs = format!("SELECT COUNT(*) FROM runs WHERE job_id = '{job_id}'");
        assert_eq!(
            env.db
                .query_opt_text(&job_status, ())
                .await
                .unwrap()
                .as_deref(),
            Some("running")
        );
        assert_eq!(count(&env, &runs).await, 0, "the claim has no run");

        let mut env = restarted(env);
        let boot_at = chrono::Utc::now().timestamp() + 1;
        let boot = env.orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::runs::queries::reconcile_stale_runs(
                &boot,
                boot.services.emitter.as_ref(),
                boot_at,
                &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
            )
        })
        .await
        .unwrap();

        assert_eq!(
            env.db
                .query_opt_text(&job_status, ())
                .await
                .unwrap()
                .as_deref(),
            Some("pending"),
            "boot returns the never-launched claim to pending"
        );
        assert!(
            advanced(&mut env).contains(&execution_id),
            "boot advances the execution"
        );
        assert_eq!(
            count(&env, &pending_advances).await,
            1,
            "through the outbox, so a second restart replays it"
        );
        let (_, status, still_released_at, _) = execution(&env, 2).await;
        assert_eq!(
            (status.as_str(), still_released_at),
            ("running", released_at),
            "the execution stays released: its slot was decided once"
        );

        let reclaimed = cairn_core::execution::advancement::advance_execution_with_actions(
            &env.orch,
            &execution_id,
        )
        .await
        .unwrap();
        assert_eq!(
            reclaimed
                .iter()
                .map(|job| job.id.as_str())
                .collect::<Vec<_>>(),
            vec![job_id.as_str()],
            "the DAG claims the same job again, to start it"
        );
    }
    #[tokio::test]
    async fn filing_an_unheld_attempt_refreshes_stale_completion_before_jobs_start() {
        let env = env("filing-unheld-progress.db").await;
        env.db
            .execute_script(
                "UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 1
                   WHERE id = 'i2';
                 INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('previous', 'recipe', 'i2', 'p', 'complete', 1, 1);",
            )
            .await
            .unwrap();

        let filed = cairn_core::execution::recipe::start_issue_execution(
            &env.orch,
            "i2",
            "p",
            unplanned().into(),
            None,
            None,
            None,
            None,
            None,
            cairn_core::models::TriggerType::Manual,
            LaunchIntent::NewAttempt,
            false,
        )
        .await
        .unwrap();

        assert_eq!(filed.execution.status.to_string(), "running");
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM jobs WHERE issue_id = 'i2'").await,
            0,
            "the filing refresh must precede job creation"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE id = 'i2'
                   AND status = 'active' AND progress = 'active'
                   AND closed_at IS NULL AND merged_at IS NULL AND done_at IS NULL"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id = 'previous' AND lifecycle = 'superseded'"
            )
            .await,
            1
        );
    }
    #[tokio::test]
    async fn filing_a_held_attempt_projects_the_canonical_owner_or_backlog_without_one() {
        for (owner_status, expected) in [
            (None, "backlog"),
            (Some("held"), "backlog"),
            (Some("running"), "active"),
            (Some("complete"), "complete"),
        ] {
            let env = env("filing-held-progress.db").await;
            env.db
                .execute_script(
                    "UPDATE issues SET status = 'complete', progress = 'complete', completed_at = 1
                       WHERE id = 'i2';",
                )
                .await
                .unwrap();
            if let Some(status) = owner_status {
                env.db
                    .execute(
                        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                           VALUES('previous', 'recipe', 'i2', 'p', ?1, 1, 1)",
                        (status,),
                    )
                    .await
                    .unwrap();
            }

            file(&env, 2, merged_after(1)).await.unwrap();

            let (_, status, released_at, jobs) = execution(&env, 2).await;
            assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2' AND lifecycle = 'pending'"
                )
                .await,
                1
            );
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE id = 'previous' AND lifecycle = 'canonical'"
                )
                .await,
                i64::from(owner_status.is_some()),
                "a held successor must not supersede its owner"
            );
            assert_eq!(
                count(
                    &env,
                    &format!(
                        "SELECT COUNT(*) FROM issues WHERE id = 'i2'
                           AND status = '{expected}' AND progress = '{expected}'
                           AND closed_at IS NULL AND merged_at IS NULL AND done_at IS NULL"
                    )
                )
                .await,
                1,
                "canonical owner: {owner_status:?}"
            );
            assert_eq!(
                count(&env, "SELECT COUNT(*) FROM jobs WHERE issue_id = 'i2'").await,
                0
            );
        }
    }
    #[tokio::test]
    async fn a_held_execution_mints_nothing_until_its_gate_and_then_advances_in_place() {
        let mut env = env("gate-sweep-release.db").await;
        let reply = file(&env, 2, merged_after(1)).await.unwrap();

        let (held_id, status, released_at, jobs) = execution(&env, 2).await;
        assert!(!reply.contains("Forecast"), "{reply}");
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM runtime_admission_requests").await,
            0
        );
        assert!(
            advanced(&mut env).is_empty(),
            "a held filing never advances"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM issues WHERE id = 'i2' AND status = 'backlog'"
            )
            .await,
            1,
            "an issue whose only execution is held has not started"
        );

        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.released.is_empty(), "nothing happened yet");

        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(report.released, vec![held_id.clone()]);

        let (released_id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(released_id, held_id, "the SAME row advanced");
        assert_eq!(status, "running");
        assert!(released_at.is_some());
        assert!(jobs > 0, "release minted the jobs");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            1,
            "release never creates a second execution"
        );
        assert_eq!(advanced(&mut env), vec![held_id.clone()]);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id IN (SELECT id FROM executions WHERE issue_id = 'i2') AND release_override_json IS NULL"
            )
            .await,
            1,
            "a satisfied release is not an override"
        );

        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.released.is_empty());
        assert_eq!(execution(&env, 2).await.3, jobs, "no second set of jobs");
        assert!(advanced(&mut env).is_empty());
    }
    fn sql_gate(sql: &str, comparison: &str, threshold: f64) -> Value {
        json!({"fact": "query", "sql": sql, "comparison": comparison, "threshold": threshold})
    }

    #[tokio::test]
    async fn sql_gate_filing_and_patch_refuse_invalid_queries_before_changing_the_hold() {
        let env = env("sql-gate-invalid.db").await;
        file(&env, 3, merged_after(1)).await.unwrap();
        for gate in [
            sql_gate("UPDATE issues SET title = 'changed' RETURNING 0", "=", 0.0),
            sql_gate("SELECT 0; SELECT 0", "=", 0.0),
            sql_gate("SELECT 0", "==", 0.0),
            sql_gate("SELECT FROM issues", "=", 0.0),
            sql_gate("SELECT 0 WHERE 1 = 0", "=", 0.0),
            sql_gate("SELECT 0 UNION ALL SELECT 1", "=", 0.0),
            sql_gate("SELECT 0, 1", "=", 0.0),
            sql_gate("SELECT '0'", "=", 0.0),
            sql_gate("SELECT NULL", "=", 0.0),
            sql_gate("SELECT 1e999", "=", 0.0),
            json!({"fact": "query", "sql": "SELECT 0", "comparison": "=", "threshold": "0"}),
        ] {
            let after = json!([gate]);
            assert!(file(&env, 2, after.clone()).await.is_err(), "{after}");
            assert!(replace(&env, 3, after.clone()).await.is_err(), "{after}");
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i2'"
            )
            .await,
            0
        );
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM issues WHERE title = 'changed'").await,
            0
        );
        resolve_issue(&env, 1, "merged").await;
        let original_id = execution(&env, 3).await.0;
        assert_eq!(
            sweep_at(&env.orch, now()).await.unwrap().released,
            vec![original_id]
        );
    }

    #[tokio::test]
    async fn sql_gate_comparisons_distinguish_matching_and_nonmatching_readings_at_filing() {
        for (comparison, passing, failing) in [
            ("<", 0, 1),
            ("<=", 1, 2),
            (">", 2, 1),
            (">=", 1, 0),
            ("=", 1, 2),
            ("!=", 2, 1),
        ] {
            let env = env("sql-gate-comparisons.db").await;
            for (number, reading, matches) in [(2, passing, true), (3, failing, false)] {
                let sql = format!("SELECT {reading}");
                file(&env, number, json!([sql_gate(&sql, comparison, 1.0)]))
                    .await
                    .unwrap();
                let (_, status, released_at, jobs) = execution(&env, number).await;
                assert_eq!(released_at.is_some(), matches, "{reading} {comparison} 1");
                assert_eq!(
                    (status.as_str(), jobs > 0),
                    (if matches { "running" } else { "held" }, matches),
                    "{reading} {comparison} 1"
                );
            }
        }
    }

    #[tokio::test]
    async fn sql_gate_persists_its_reading_on_cadence_and_releases_on_a_fresh_match() {
        let mut env = env("sql-gate-cadence.db").await;
        env.db
            .execute_script(
                "CREATE TABLE gate_sample (reading); INSERT INTO gate_sample VALUES (42.5);",
            )
            .await
            .unwrap();
        file(
            &env,
            2,
            json!([sql_gate(
                "WITH sample AS (SELECT reading FROM gate_sample) SELECT reading FROM sample",
                "=",
                0.0
            )]),
        )
        .await
        .unwrap();
        let (id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        assert!(advanced(&mut env).is_empty());

        let sampled_at = now() + 60;
        assert!(sweep_at(&env.orch, sampled_at)
            .await
            .unwrap()
            .released
            .is_empty());
        let observation = format!(
            "SELECT COUNT(*) FROM execution_gates WHERE last_reading = 42.5
               AND last_reading_at = {sampled_at} AND query_checked_at = {sampled_at}
               AND query_error IS NULL"
        );
        assert_eq!(count(&env, &observation).await, 1);
        let due = next_gate_due_after(&env.orch, sampled_at).await.unwrap();
        assert!(due > sampled_at + 1 && due <= sampled_at + 60, "{due}");

        env.db
            .execute("UPDATE gate_sample SET reading = 0", ())
            .await
            .unwrap();
        assert!(sweep_at(&env.orch, sampled_at + 1)
            .await
            .unwrap()
            .released
            .is_empty());
        assert_eq!(
            count(&env, &observation).await,
            1,
            "the early sweep did not sample"
        );
        let report = sweep_at(&env.orch, due).await.unwrap();
        assert_eq!(report.released, vec![id.clone()]);
        let (released_id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(released_id, id);
        assert_eq!((status.as_str(), released_at), ("running", Some(due)));
        assert!(jobs > 0);
        assert_eq!(advanced(&mut env), vec![id]);
    }

    #[tokio::test]
    async fn sql_gate_errors_invalidate_a_prior_match_and_wake_the_filer_once_across_restart() {
        for (breaking_sql, repair_sql, diagnostic) in [
            (
                "ALTER TABLE gate_sample RENAME COLUMN reading TO renamed",
                "ALTER TABLE gate_sample RENAME COLUMN renamed TO reading",
                "reading",
            ),
            (
                "UPDATE gate_sample SET reading = 'not numeric'",
                "UPDATE gate_sample SET reading = 0",
                "numeric",
            ),
        ] {
            let env = env("sql-gate-live-error.db").await;
            env.db
                .execute_script(
                    "CREATE TABLE gate_sample (reading); INSERT INTO gate_sample VALUES (1);",
                )
                .await
                .unwrap();
            let sql = sql_gate("SELECT reading FROM gate_sample", "=", 0.0);
            file(&env, 2, json!([sql, merged_after(1)[0]]))
                .await
                .unwrap();
            env.db
                .execute("UPDATE gate_sample SET reading = 0", ())
                .await
                .unwrap();
            let matched_at = now() + 60;
            assert!(sweep_at(&env.orch, matched_at)
                .await
                .unwrap()
                .released
                .is_empty());
            assert_eq!(
                count(
                    &env,
                    &format!(
                        "SELECT COUNT(*) FROM execution_gates WHERE last_reading = 0
                       AND last_reading_at = {matched_at}"
                    )
                )
                .await,
                1
            );

            resolve_issue(&env, 1, "merged").await;
            env.db.execute(breaking_sql, ()).await.unwrap();
            let checked_at = matched_at + 60;
            assert!(sweep_at(&env.orch, checked_at)
                .await
                .unwrap()
                .released
                .is_empty());
            let (id, status, released_at, jobs) = execution(&env, 2).await;
            assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
            let error = env
                .db
                .query_opt_text(
                    "SELECT query_error FROM execution_gates WHERE last_outcome = 'errored'",
                    (),
                )
                .await
                .unwrap()
                .expect("the clause has a persisted SQL diagnostic");
            assert!(error.to_lowercase().contains(diagnostic), "{error}");
            assert_eq!(
                count(
                    &env,
                    &format!(
                        "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'errored'
                       AND last_reading = 0 AND last_reading_at = {matched_at}
                       AND query_checked_at = {checked_at}"
                    )
                )
                .await,
                1,
                "the error advances the check time without replacing the good sample"
            );
            let filer_messages = "SELECT content FROM messages WHERE id IN (
                SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord'
            )";
            let messages = env
                .db
                .query_all(filer_messages, (), |row| row.text(0))
                .await
                .unwrap();
            assert_eq!(messages.len(), 1, "{messages:?}");
            assert!(messages[0].contains(&error), "{messages:?}");

            let env = restarted(env);
            assert!(sweep_at(&env.orch, checked_at + 60)
                .await
                .unwrap()
                .released
                .is_empty());
            assert_eq!(
                env.db
                    .query_all(filer_messages, (), |row| row.text(0))
                    .await
                    .unwrap(),
                messages
            );
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM attention_pushes WHERE recipient = 'coord'"
                )
                .await,
                1
            );

            env.db.execute(repair_sql, ()).await.unwrap();
            assert_eq!(
                sweep_at(&env.orch, checked_at + 120)
                    .await
                    .unwrap()
                    .released,
                vec![id]
            );
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM execution_gates
                   WHERE query_error IS NOT NULL OR last_outcome = 'errored'"
                )
                .await,
                0
            );
        }
    }

    #[tokio::test]
    async fn sql_gate_defers_without_a_wake_while_connection_admission_is_closed() {
        let env = env("sql-gate-maintenance.db").await;
        env.db
            .execute_script(
                "CREATE TABLE gate_sample (reading); INSERT INTO gate_sample VALUES (1);",
            )
            .await
            .unwrap();
        let sql = sql_gate("SELECT reading FROM gate_sample", "=", 0.0);
        file(&env, 2, json!([sql])).await.unwrap();
        env.db
            .execute("UPDATE gate_sample SET reading = 0", ())
            .await
            .unwrap();
        let (held, gates) = snapshot(&env, 2).await;
        let blocked_at = now() + 60;
        let evaluation = env
            .db
            .with_closed_connection_gate_for_test(async {
                tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    evaluate_gates(
                        &env.orch,
                        &env.db,
                        &gate_vocabulary(),
                        &held,
                        &gates,
                        blocked_at,
                    ),
                )
                .await
                .expect("a closed connection gate stalled evaluation")
                .unwrap()
            })
            .await;
        assert!(!evaluation.released);
        assert!(evaluation
            .waiting
            .iter()
            .any(|entry| entry.contains("will retry")));
        let (_, after) = snapshot(&env, 2).await;
        assert_eq!(after, gates, "a deferred sample must not alter evidence");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient = 'coord'"
            )
            .await,
            0
        );
        assert_eq!(
            sweep_at(&env.orch, blocked_at + 1).await.unwrap().released,
            vec![held.execution_id]
        );
    }

    #[tokio::test]
    async fn sql_gate_timeout_does_not_stop_the_following_execution() {
        let mut env = env("sql-gate-timeout.db").await;
        env.db
            .execute_script(
                "CREATE TABLE gate_sample (steps INTEGER); INSERT INTO gate_sample VALUES (1);",
            )
            .await
            .unwrap();
        file(
            &env,
            2,
            json!([sql_gate(
                "WITH RECURSIVE work(n) AS (
                    SELECT 0 UNION ALL SELECT n + 1 FROM work
                    WHERE n < (SELECT steps FROM gate_sample)
                 ) SELECT sum(n) FROM work",
                "=",
                0.0
            )]),
        )
        .await
        .unwrap();
        file(&env, 3, merged_after(1)).await.unwrap();
        assert!(advanced(&mut env).is_empty());

        env.db
            .execute("UPDATE gate_sample SET steps = 100000000", ())
            .await
            .unwrap();
        resolve_issue(&env, 1, "merged").await;
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sweep_at(&env.orch, now() + 60),
        )
        .await
        .expect("slow SQL stalled the sweep")
        .unwrap();
        let following = execution(&env, 3).await.0;
        assert_eq!(report.released, vec![following.clone()]);
        assert_eq!(advanced(&mut env), vec![following]);
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        let error = env
            .db
            .query_opt_text(
                "SELECT query_error FROM execution_gates WHERE last_outcome = 'errored'",
                (),
            )
            .await
            .unwrap()
            .expect("the slow query must report an error");
        let lower = error.to_lowercase();
        assert!(
            lower.contains("deadline") || lower.contains("timed out") || lower.contains("timeout"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn foreclosure_holds_the_execution_and_wakes_its_filer_exactly_once() {
        let env = env("gate-sweep-foreclose.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;

        let first = sweep_at(&env.orch, now()).await.unwrap();
        let second = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(first.foreclosed.len(), 1);
        assert!(second.foreclosed.is_empty(), "the latch admits one sweep");
        assert!(first.released.is_empty() && second.released.is_empty());

        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(
            (status.as_str(), released_at, jobs),
            ("held", None, 0),
            "foreclosure holds: not released, not cancelled"
        );
        let messages = env
            .db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(messages.len(), 1, "exactly one message: {messages:?}");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient = 'coord' AND key LIKE 'gate:%'"
            )
            .await,
            1
        );
    }
    fn resolved_after(number: i32, resolution: &str) -> Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": resolution}])
    }

    #[tokio::test]
    async fn a_done_gate_on_an_issue_already_done_releases_at_filing() {
        let env = env("gate-sweep-already-done.db").await;
        resolve_issue(&env, 1, "done").await;
        file(&env, 2, resolved_after(1, "done")).await.unwrap();
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert!(
            status == "running" && released_at.is_some() && jobs > 0,
            "released at filing: {status}, {released_at:?}, {jobs} jobs"
        );
    }

    #[tokio::test]
    async fn a_done_gate_whose_issue_went_done_unheard_releases_on_the_next_boot_pass() {
        let env = env("gate-sweep-done-unheard.db").await;
        file(&env, 2, resolved_after(1, "done")).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'no_evidence'"
            )
            .await,
            1
        );
        resolve_issue(&env, 1, "done").await;

        let env = restarted(env);
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let (execution_id, status, ..) = execution(&env, 2).await;
        assert_eq!(report.released, vec![execution_id]);
        assert_eq!(status, "running");
    }

    #[tokio::test]
    async fn a_resolution_other_than_the_one_asked_for_forecloses_and_wakes_once() {
        for (resolved, asked, says) in [
            ("done", "merged", "resolved done with no code landed"),
            ("merged", "done", "is merged; a resolution is terminal"),
            ("closed", "done", "is closed; a resolution is terminal"),
        ] {
            let case = format!("{resolved} against {asked}");
            let env = env(&format!("gate-sweep-foreclose-{resolved}-{asked}.db")).await;
            file(&env, 2, resolved_after(1, asked)).await.unwrap();
            resolve_issue(&env, 1, resolved).await;

            let first = sweep_at(&env.orch, now()).await.unwrap();
            let second = sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(first.foreclosed.len(), 1, "{case}");
            assert!(second.foreclosed.is_empty(), "{case}");
            let (_, status, released_at, _) = execution(&env, 2).await;
            assert_eq!((status.as_str(), released_at), ("held", None), "{case}");
            let messages = env
                .db
                .query_all(
                    "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(messages.len(), 1, "{case}: {messages:?}");
            assert!(messages[0].contains(says), "{case}: {}", messages[0]);
        }
    }

    #[tokio::test]
    async fn dismissing_a_foreclosure_notification_does_not_resend_it() {
        use cairn_core::messages::pending::{dismiss_pending_delivery, PendingDeliverySource};
        let env = env("gate-sweep-foreclose-dismiss.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;
        sweep_at(&env.orch, now()).await.unwrap();

        let pushes = "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'gate:%'";
        let messages = "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')";
        assert_eq!(
            (count(&env, pushes).await, count(&env, messages).await),
            (1, 1)
        );
        let push_id = env
            .db
            .query_opt_text(
                "SELECT id FROM attention_pushes WHERE key LIKE 'gate:%'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        dismiss_pending_delivery(&env.db, "coord", &push_id, PendingDeliverySource::Push)
            .await
            .unwrap();
        assert_eq!(
            count(&env, pushes).await,
            0,
            "dismissal deletes the pending push"
        );

        sweep_at(&env.orch, now()).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(count(&env, pushes).await, 0, "no replacement push");
        assert_eq!(count(&env, messages).await, 1, "no duplicate message");
    }
    #[tokio::test]
    async fn an_already_satisfied_self_gate_files_and_releases() {
        let env = env("gate-sweep-self-satisfied.db").await;
        let own_plan = |n: i32| json!([{"fact": "artifact_confirmed", "issue": format!("cairn://p/prj/{n}"), "artifact": "plan"}]);
        env.db
            .execute_script(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('plan3', 'recipe', 'i3', 'p', 'complete', 1, 1),
                         ('plan4', 'recipe', 'i4', 'p', 'complete', 1, 1);
                 INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('planner3', 'plan3', 'p', 'i3', 'complete', 1, 1),
                         ('planner4', 'plan4', 'p', 'i4', 'complete', 1, 1);
                 INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
                   VALUES('plan-a3', 'planner3', 'plan', '{}', 1, 1, 1);",
            )
            .await
            .unwrap();

        file(&env, 3, own_plan(3)).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 3).await;
        assert!(
            released_at.is_some() && jobs > 0,
            "released at creation: {released_at:?}, {jobs} jobs"
        );

        file(&env, 4, own_plan(4)).await.unwrap_err();
    }
    fn canonical(after: Value) -> Vec<String> {
        cairn_core::execution::gates::authoring::canonical_predicates(
            &cairn_core::execution::gates::authoring::parse_after(Some(&after), "after").unwrap(),
            "after",
        )
        .unwrap()
    }
    #[tokio::test]
    async fn the_satisfaction_that_waived_a_self_wait_is_latched_on_filing() {
        let env = env("gate-sweep-self-observed-filing.db").await;
        file(&env, 1, json!([])).await.unwrap();
        let snapshot = env
            .db
            .query_opt_text("SELECT snapshot FROM executions WHERE issue_id = 'i1'", ())
            .await
            .unwrap()
            .unwrap();
        let own_plan = canonical(
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]),
        );
        let observed = own_plan.iter().cloned().collect();

        super::file_held_with_observed_satisfaction(
            &env.orch,
            env.db.clone(),
            "i3",
            "declarative",
            snapshot,
            own_plan,
            observed,
        )
        .await
        .unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'satisfied' AND satisfied_at IS NOT NULL").await,
            1,
            "the waiving observation is latched"
        );
        sweep_at(&env.orch, now()).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 3).await;
        assert!(
            released_at.is_some() && jobs > 0,
            "released: {released_at:?}, {jobs} jobs"
        );
    }
    #[tokio::test]
    async fn a_held_recipe_execution_releases_from_its_stored_snapshot() {
        use cairn_core::models::{
            ExecutionSnapshot, RecipeFile, RecipeSnapshot, RequestedExecution, ResolvedExecution,
        };

        let env = env("gate-sweep-stored-recipe.db").await;
        file(&env, 1, json!([])).await.unwrap();
        let filed: ExecutionSnapshot = serde_json::from_str(
            &env.db
                .query_opt_text("SELECT snapshot FROM executions WHERE issue_id = 'i1'", ())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let recipe = RecipeFile::from_yaml(include_str!(
            "../../../../../cairn-domain/tests/fixtures/legacy-recipes/chore.yaml"
        ))
        .unwrap()
        .into_recipe(Some("default".into()), None);
        let mut stored = filed.clone();
        stored.recipe = RecipeSnapshot {
            id: "chore".into(),
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        };
        let mut build = filed.agents["agent"].clone();
        build.id = "build".into();
        stored.agents = [("build".to_string(), build)].into();

        let mut named = cairn_domain::ExecutionProvenance::legacy("chore".into());
        named.requested = RequestedExecution {
            preset: Some("chore".into()),
            settings: Default::default(),
        };
        let mut preset = filed.provenance.clone().unwrap();
        preset.requested.preset = Some("chore".into());
        for (number, provenance) in [(2, None), (3, Some(named)), (4, Some(preset))] {
            stored.provenance = provenance.clone();
            super::file_held_with_observed_satisfaction(
                &env.orch,
                env.db.clone(),
                &format!("i{number}"),
                "chore",
                stored.to_json().unwrap(),
                canonical(merged_after(5)),
                Default::default(),
            )
            .await
            .unwrap();
            assert_eq!(execution(&env, number).await.1, "held");
            let resolved: ResolvedExecution = serde_json::from_str(
                &env.db
                    .query_opt_text(
                        "SELECT resolved FROM executions WHERE issue_id = ?1",
                        (format!("i{number}"),),
                    )
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                matches!(resolved, ResolvedExecution::LegacyDag { .. }),
                number != 4,
                "issue {number}"
            );
        }

        resolve_issue(&env, 5, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        for number in [2, 3, 4] {
            let (id, _, released_at, jobs) = execution(&env, number).await;
            assert!(released_at.is_some(), "issue {number}");
            assert_eq!(jobs, 1, "issue {number}: {id}");
        }
    }
    #[tokio::test]
    async fn the_satisfaction_that_waived_a_self_wait_is_latched_on_patch() {
        let env = env("gate-sweep-self-observed-patch.db").await;
        file(&env, 5, merged_after(1)).await.unwrap();
        let (execution_id, ..) = execution(&env, 5).await;
        let own_plan = canonical(
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"}]),
        );
        let gates = canonical(json!([
            {"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"},
            {"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "merged"}
        ]));

        cairn_core::execution::gates::authoring::replace_gates_observed(
            &env.orch,
            &execution_id,
            &gates,
            "execution 1 on cairn://p/prj/5",
            own_plan.iter().cloned().collect(),
        )
        .await
        .unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        let latched = format!(
            "SELECT COUNT(*) FROM execution_gates WHERE predicate_json = '{}' AND satisfied_at IS NOT NULL",
            own_plan[0]
        );
        assert_eq!(
            count(&env, &latched).await,
            1,
            "the waiving observation is latched"
        );
        let (_, status, released_at, _) = execution(&env, 5).await;
        assert_eq!(
            (status.as_str(), released_at),
            ("held", None),
            "still held on prj/1"
        );
    }
    #[tokio::test]
    async fn patching_beside_a_latched_self_gate_needs_no_producer() {
        let env = env("gate-sweep-self-latched.db").await;
        let gates = |other: i32| {
            json!([
                {"fact": "artifact_confirmed", "issue": "cairn://p/prj/5", "artifact": "plan"},
                {"fact": "issue_resolution", "issue": format!("cairn://p/prj/{other}"), "resolution": "merged"}
            ])
        };
        file(&env, 5, json!([])).await.unwrap();
        file(&env, 5, gates(1)).await.unwrap();
        env.db
            .execute_script(
                "UPDATE executions SET status = 'complete' WHERE issue_id = 'i5' AND seq = 1;
                 INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('planner5', 'p', 'i5', 'complete', 1, 1);
                 INSERT INTO artifacts(id, job_id, artifact_type, data, confirmed, created_at, updated_at)
                   VALUES('plan-a5', 'planner5', 'plan', '{}', 1, 1, 1);",
            )
            .await
            .unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_gates WHERE predicate_json LIKE '%artifact%' AND satisfied_at IS NOT NULL").await,
            1
        );

        let clauses =
            cairn_core::execution::gates::authoring::parse_after(Some(&gates(2)), "after").unwrap();
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: "/".to_string(),
            run_id: None,
            tool: "write".to_string(),
            payload: Value::Null,
            tool_use_id: None,
            thread_id: None,
            origin: None,
            callback_id: None,
        };
        patch_execution_gates(
            &env.orch,
            &request,
            "prj",
            5,
            2,
            GatePatch::Replace(clauses),
            false,
        )
        .await
        .unwrap();
    }
    #[tokio::test]
    async fn deleting_a_pr_gate_target_forecloses_the_dependent() {
        let env = env("gate-sweep-deleted-pr-target.db").await;
        let after = json!([{"fact": "pr_state", "issue": "cairn://p/prj/1", "state": "merged"}]);
        file(&env, 2, after).await.unwrap();
        env.db
            .execute("DELETE FROM issues WHERE id = 'i1'", ())
            .await
            .unwrap();

        let first = sweep_at(&env.orch, now()).await.unwrap();
        let second = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(first.foreclosed.len(), 1);
        assert!(second.foreclosed.is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')"
            )
            .await,
            1
        );
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
    }
    #[tokio::test]
    async fn a_foreclosure_wake_waits_for_an_addressable_filer_and_arrives_once() {
        let env = env("gate-sweep-foreclose-later.db").await;
        env.db
            .execute("DELETE FROM runs WHERE id = 'run-coord'", ())
            .await
            .unwrap();
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 1, "closed").await;

        let latched = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            latched.foreclosed.len(),
            1,
            "the latch does not wait for a recipient"
        );
        let owed = "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'gate:%'";
        assert_eq!(count(&env, owed).await, 0, "no run to address yet");
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(count(&env, owed).await, 0, "still owed, not dropped");

        env.db
            .execute(
                "INSERT INTO runs(id, project_id, job_id, issue_id, status, created_at, updated_at)
                   VALUES('run-later', 'p', 'coord', 'ip', 'live', 2, 2)",
                (),
            )
            .await
            .unwrap();
        let delivered = sweep_at(&env.orch, now()).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert!(delivered.foreclosed.is_empty(), "the latch is not re-taken");
        assert_eq!(count(&env, owed).await, 1);
        let messages = env
            .db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-later')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(messages.len(), 1, "exactly one late wake: {messages:?}");
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
    }
    #[tokio::test]
    async fn a_chain_walks_one_link_at_a_time() {
        let mut env = env("gate-sweep-chain.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap();
        file(&env, 4, merged_after(3)).await.unwrap();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE status = 'held'"
            )
            .await,
            3,
            "every link is visible from the start"
        );

        for (merge, starts) in [(1, 2), (2, 3), (3, 4)] {
            resolve_issue(&env, merge, "merged").await;
            let report = sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(report.released, vec![execution(&env, starts).await.0]);
            assert_eq!(
                count(
                    &env,
                    "SELECT COUNT(*) FROM executions WHERE status = 'held'"
                )
                .await,
                (4 - starts) as i64,
                "only the next link starts"
            );
        }
        assert_eq!(advanced(&mut env).len(), 3);
    }
    #[tokio::test]
    async fn a_burst_is_released_in_ascending_issue_order_without_a_cap() {
        let mut env = env("gate-sweep-burst.db").await;
        for number in [5, 2, 4, 3] {
            file(&env, number, merged_after(1)).await.unwrap();
        }
        resolve_issue(&env, 1, "merged").await;
        let report = sweep_at(&env.orch, now()).await.unwrap();
        let mut expected = Vec::new();
        for number in [2, 3, 4, 5] {
            expected.push(execution(&env, number).await.0);
        }
        assert_eq!(report.released, expected, "all at once, in issue order");
        assert_eq!(advanced(&mut env), expected);
    }
    #[tokio::test]
    async fn a_clock_gate_in_the_past_releases_at_creation() {
        let mut env = env("gate-sweep-clock-past.db").await;
        let past = chrono::DateTime::from_timestamp(now() - 3600, 0).unwrap();
        let reply = file(
            &env,
            2,
            json!([{"fact": "clock", "notBefore": past.to_rfc3339()}]),
        )
        .await
        .unwrap();
        let (id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id.clone()]);
        filed_agrees(&env, &reply, &id).await;
    }

    async fn membership(env: &Env, execution_id: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT membership_id FROM run_queue WHERE execution_id = ?1",
                (execution_id.to_string(),),
            )
            .await
            .unwrap()
            .expect("listed")
    }

    async fn filed_agrees(env: &Env, reply: &str, execution_id: &str) {
        let (state, _, placement) =
            cairn_core::execution::queue::filing_snapshot(&env.orch, execution_id)
                .await
                .unwrap();
        let placement = placement.expect("first membership records a placement");
        let persisted = env
            .db
            .query_opt_text(
                "SELECT json_extract(payload, '$.filing_snapshot') FROM queue_placements WHERE id = ?1",
                (placement.id.clone(),),
            )
            .await
            .unwrap()
            .expect("the reply's snapshot is persisted with its placement");
        let snapshot: cairn_core::execution::placement::filing::FilingSnapshot =
            serde_json::from_str(&persisted).unwrap();
        assert!(
            reply.contains(&snapshot.line()),
            "reply: {reply}\nrecord: {}",
            snapshot.line()
        );
        assert_eq!(
            snapshot.queued,
            state.item(execution_id).and_then(|item| item.in_line())
        );
        assert_eq!(
            snapshot.ranking_pending,
            placement.status == "provisional" && snapshot.queued.is_some()
        );
    }
    #[tokio::test]
    async fn a_future_clock_gate_bounds_the_scheduler_sleep_and_releases_when_due() {
        let env = env("gate-sweep-clock-future.db").await;
        let due = now() + 3600;
        let at = chrono::DateTime::from_timestamp(due, 0).unwrap();
        file(
            &env,
            2,
            json!([{"fact": "clock", "notBefore": at.to_rfc3339()}]),
        )
        .await
        .unwrap();
        assert_eq!(execution(&env, 2).await.1, "held");

        assert_eq!(next_gate_due_after(&env.orch, now()).await, Some(due));
        assert_eq!(
            next_gate_due_after(&env.orch, due).await,
            None,
            "a due instant already reached is the sweep's, not the sleep bound's"
        );

        assert!(sweep_at(&env.orch, due - 1)
            .await
            .unwrap()
            .released
            .is_empty());
        let report = sweep_at(&env.orch, due).await.unwrap();
        assert_eq!(report.released, vec![execution(&env, 2).await.0]);
        assert_eq!(next_gate_due_after(&env.orch, now()).await, None);
    }
    #[derive(Debug)]
    struct PinnedCheckVerdict(CheckVerdictCoordinate);
    impl GateFact for PinnedCheckVerdict {
        fn fact(&self) -> &'static str {
            CheckVerdictFact.fact()
        }
        fn fields(&self) -> &'static [(&'static str, FieldKind)] {
            CheckVerdictFact.fields()
        }
        fn example(&self) -> TriggerClause {
            CheckVerdictFact.example()
        }
        fn validate(&self, clause: &TriggerClause) -> Result<(), String> {
            CheckVerdictFact.validate(clause)
        }
        fn resolve<'a>(
            &'a self,
            ctx: &'a GateContext<'a>,
            clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<GateOutcome>> {
            Box::pin(async move {
                let issue = clause
                    .get("issue")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                cairn_core::execution::gates::vocabulary::check_verdict_evidence(
                    ctx.db_for_issue(issue).await,
                    &self.0,
                    clause.get("verdict"),
                )
                .map_err(DbError::internal)
            })
        }
        fn foreclosed<'a>(
            &'a self,
            _ctx: &'a GateContext<'a>,
            _clause: &'a TriggerClause,
        ) -> BoxFuture<'a, DbResult<Option<String>>> {
            Box::pin(async move { Ok(None) })
        }
        fn render(&self, clause: &TriggerClause) -> String {
            CheckVerdictFact.render(clause)
        }
    }
    #[tokio::test]
    async fn a_reusable_green_with_no_per_test_rows_releases_a_check_gate() {
        let env = env("gate-sweep-check.db").await;
        file(
            &env,
            2,
            json!([{"fact": "check_verdict", "check": "rust-fmt", "issue": "cairn://p/prj/1", "verdict": "passed"}]),
        )
        .await
        .unwrap();
        let mut vocabulary = gate_vocabulary();
        vocabulary.register(Arc::new(PinnedCheckVerdict(CheckVerdictCoordinate {
            project_id: "p".to_string(),
            check_name: "rust-fmt".to_string(),
            input_hash: "input-gated".to_string(),
            template_input_hash: None,
            governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
                "commit-gated".to_string(),
            ),
            verdict_platforms: vec!["linux".to_string()],
            verdict_environment_hash: "env-gated".to_string(),
            scope: CheckVerdictScope::ByKey,
        })));

        assert!(sweep_with(&env.orch, &vocabulary, now())
            .await
            .unwrap()
            .released
            .is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE last_outcome = 'no_evidence'"
            )
            .await,
            1,
            "no verdict yet is recorded as such, not as a refutation"
        );

        cairn_core::execution::cache::record_fresh_check_observation(
            env.db.clone(),
            green_observation("obs-fmt", "p", "input-gated", "tree-gated", "env-gated"),
        )
        .unwrap();
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM check_test_results").await,
            0,
            "the lane persisted no per-test rows"
        );
        let report = sweep_with(&env.orch, &vocabulary, now()).await.unwrap();
        assert_eq!(report.released, vec![execution(&env, 2).await.0]);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_sweeps_release_exactly_once() {
        let mut env = env("gate-sweep-concurrent.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (id, ..) = execution(&env, 2).await;
        resolve_issue(&env, 1, "merged").await;

        let mut handles = Vec::new();
        for _ in 0..4 {
            let orch = env.orch.clone();
            handles.push(cairn_common::task::spawn(async move {
                sweep(&orch).await.unwrap().released
            }));
        }
        let racing_release = {
            let orch = env.orch.clone();
            let id = id.clone();
            cairn_common::task::spawn(async move {
                release(&orch, &id, ReleaseCause::Satisfied).await.unwrap()
            })
        };
        let mut released = 0;
        for handle in handles {
            released += handle.await.unwrap().len();
        }
        released += usize::from(racing_release.await.unwrap().released());

        assert_eq!(released, 1, "exactly one caller owns the release");
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) - COUNT(DISTINCT recipe_node_id) FROM jobs WHERE execution_id = '{id}'"
                )
            )
            .await,
            0,
            "no node got a second job"
        );
        assert_eq!(advanced(&mut env), vec![id]);
    }
    async fn patch(env: &Env, number: i32, patch: GatePatch) -> Result<String, String> {
        let request = CallbackRequest {
            answer_bound_ms: None,
            cwd: "/".to_string(),
            run_id: None,
            tool: "write".to_string(),
            payload: Value::Null,
            tool_use_id: None,
            thread_id: None,
            origin: None,
            callback_id: None,
        };
        patch_execution_gates(&env.orch, &request, "prj", number, 1, patch, false).await
    }
    use cairn_common::protocol::CallbackRequest;
    #[tokio::test]
    async fn a_wait_cycle_is_refused_naming_its_path() {
        let env = env("gate-sweep-cycle.db").await;
        file(&env, 2, merged_after(3)).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap_err();
        file(&env, 4, merged_after(4)).await.unwrap_err();
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id IN ('i3', 'i4')"
            )
            .await,
            0,
            "a refused filing leaves nothing behind"
        );

        patch(&env, 2, GatePatch::Release).await.unwrap();
        file(&env, 3, merged_after(2)).await.unwrap();
    }
    #[tokio::test]
    async fn a_cycle_through_artifact_and_check_gates_is_refused() {
        let env = env("gate-sweep-cycle-artifact.db").await;
        let plan_of = |n: i32| json!([{"fact": "artifact_confirmed", "issue": format!("cairn://p/prj/{n}"), "artifact": "plan"}]);
        let green_on = |n: i32| json!([{"fact": "check_verdict", "check": "lint", "issue": format!("cairn://p/prj/{n}"), "verdict": "passed"}]);

        file(&env, 2, plan_of(3)).await.unwrap();
        file(&env, 3, plan_of(2)).await.unwrap_err();
        file(&env, 3, green_on(2)).await.unwrap_err();

        file(&env, 4, merged_after(5)).await.unwrap();
        file(
            &env,
            5,
            json!([{"fact": "clock", "notBefore": "2099-01-01T00:00:00Z"}]),
        )
        .await
        .unwrap();
        let clauses =
            cairn_core::execution::gates::authoring::parse_after(Some(&plan_of(4)), "after")
                .unwrap();
        patch(&env, 5, GatePatch::Replace(clauses))
            .await
            .unwrap_err();
    }
    #[tokio::test]
    async fn a_self_wait_on_an_artifact_or_verdict_needs_a_live_producer() {
        let env = env("gate-sweep-self-wait.db").await;
        let own_plan =
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]);
        let own_green = json!([{"fact": "check_verdict", "check": "lint", "issue": "cairn://p/prj/3", "verdict": "passed"}]);

        for after in [&own_plan, &own_green] {
            file(&env, 3, after.clone()).await.unwrap_err();
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'"
            )
            .await,
            0,
            "a refused filing leaves nothing behind"
        );

        file(&env, 3, merged_after(1)).await.unwrap();
        file(&env, 3, own_plan.clone()).await.unwrap_err();

        file(&env, 3, json!([])).await.unwrap();
        file(&env, 3, own_plan).await.unwrap();
        file(&env, 3, own_green).await.unwrap();
        file(&env, 3, merged_after(3)).await.unwrap_err();
    }
    #[tokio::test]
    async fn a_cancelled_canonical_attempt_cannot_produce_self_gate_evidence() {
        let env = env("gate-sweep-cancelled-producer.db").await;
        env.db.execute_script(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('cancelled', 'recipe', 'i3', 'p', 'cancelled', 1, 1);",
        ).await.unwrap();
        for after in [
            json!([{"fact": "artifact_confirmed", "issue": "cairn://p/prj/3", "artifact": "plan"}]),
            json!([{"fact": "check_verdict", "check": "lint", "issue": "cairn://p/prj/3", "verdict": "passed"}]),
        ] {
            file(&env, 3, after).await.unwrap_err();
        }
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i3'"
            )
            .await,
            1,
            "refused filings must leave no held successor",
        );
    }
    #[tokio::test]
    async fn early_release_records_its_principal_and_freezes_the_gates() {
        let mut env = env("gate-sweep-override.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (id, ..) = execution(&env, 2).await;

        patch(&env, 2, GatePatch::Release).await.unwrap();
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id.clone()]);

        let recorded: Value = serde_json::from_str(
            &env.db
                .query_opt_text(
                    "SELECT release_override_json FROM executions WHERE id = ?1",
                    (id.clone(),),
                )
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let expected_principal =
            serde_json::to_value(cairn_common::identity::PrincipalRef::Machine {
                device_id: env.orch.anon_device_manager.device_id(),
            })
            .unwrap();
        assert_eq!(recorded["principal"], expected_principal);
        assert_eq!(recorded["at"].as_i64(), released_at);

        patch(&env, 2, GatePatch::Replace(Vec::new()))
            .await
            .unwrap_err();
        patch(&env, 2, GatePatch::Release).await.unwrap_err();
    }
    #[tokio::test]
    async fn a_gate_patch_keeps_kept_evidence_and_emptying_it_starts_the_execution() {
        let mut env = env("gate-sweep-patch.db").await;
        let future = chrono::DateTime::from_timestamp(now() + 3600, 0).unwrap();
        let clock = json!({"fact": "clock", "notBefore": future.to_rfc3339()});
        file(&env, 2, json!([merged_after(1)[0].clone(), clock.clone()]))
            .await
            .unwrap();
        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        let satisfied_before = count(
            &env,
            "SELECT COUNT(*) FROM execution_gates WHERE satisfied_at IS NOT NULL",
        )
        .await;
        assert_eq!(
            satisfied_before, 1,
            "the merge gate latched; the clock waits"
        );

        let clauses = cairn_core::execution::gates::authoring::parse_after(
            Some(&json!([clock, merged_after(1)[0].clone()])),
            "after",
        )
        .unwrap();
        let summary = patch(&env, 2, GatePatch::Replace(clauses)).await.unwrap();
        assert!(
            summary.contains("now waits after not before"),
            "got: {summary}"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_gates WHERE satisfied_at IS NOT NULL AND seq = 1"
            )
            .await,
            1,
            "a kept clause keeps its latch and takes its new position"
        );

        let summary = patch(&env, 2, GatePatch::Replace(Vec::new()))
            .await
            .unwrap();
        assert!(summary.contains("joined the run queue"), "got: {summary}");
        let (id, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(status, "running");
        assert!(released_at.is_some() && jobs > 0);
        assert_eq!(advanced(&mut env), vec![id]);
    }
    async fn snapshot(env: &Env, number: i32) -> (HeldExecution, Vec<ExecutionGate>) {
        let id = execution(env, number).await.0;
        let held = env
            .db
            .read(|conn| Box::pin(async move { list_held_executions_conn(conn).await }))
            .await
            .unwrap()
            .into_iter()
            .find(|held| held.execution_id == id)
            .unwrap();
        let gates = env
            .db
            .read(move |conn| {
                let id = id.clone();
                Box::pin(async move { list_gates_conn(conn, &id).await })
            })
            .await
            .unwrap();
        (held, gates)
    }
    async fn replace(env: &Env, number: i32, after: Value) -> Result<String, String> {
        let clauses = cairn_core::execution::gates::authoring::parse_after(Some(&after), "after")?;
        patch(env, number, GatePatch::Replace(clauses)).await
    }
    #[tokio::test]
    async fn a_gate_added_while_a_sweep_runs_is_not_bypassed() {
        let mut env = env("gate-sweep-race-add.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (held, stale) = snapshot(&env, 2).await;

        replace(
            &env,
            2,
            json!([merged_after(1)[0].clone(), merged_after(3)[0].clone()]),
        )
        .await
        .unwrap();
        resolve_issue(&env, 1, "merged").await;

        let evaluation =
            evaluate_gates(&env.orch, &env.db, &gate_vocabulary(), &held, &stale, now())
                .await
                .unwrap();
        assert!(
            !evaluation.released,
            "the stale view must not authorize a release"
        );
        let (_, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((status.as_str(), released_at, jobs), ("held", None, 0));
        assert!(advanced(&mut env).is_empty());

        assert!(sweep_at(&env.orch, now())
            .await
            .unwrap()
            .released
            .is_empty());
        resolve_issue(&env, 3, "merged").await;
        assert_eq!(sweep_at(&env.orch, now()).await.unwrap().released.len(), 1);
    }
    #[tokio::test]
    async fn a_gate_swapped_out_while_a_sweep_runs_is_not_bypassed() {
        let env = env("gate-sweep-race-swap.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        let (held, stale) = snapshot(&env, 2).await;

        replace(&env, 2, merged_after(3)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;

        let evaluation =
            evaluate_gates(&env.orch, &env.db, &gate_vocabulary(), &held, &stale, now())
                .await
                .unwrap();
        assert!(!evaluation.released);
        assert_eq!(execution(&env, 2).await.3, 0, "no jobs were minted");
    }
    #[tokio::test]
    async fn a_gate_on_an_unreachable_project_waits_instead_of_foreclosing() {
        let env = env("gate-sweep-unreachable.db").await;
        file(
            &env,
            2,
            json!([{"fact": "issue_resolution", "issue": "cairn://p/ghost/1", "resolution": "merged"}]),
        )
        .await
        .unwrap();
        let report = sweep_at(&env.orch, now()).await.unwrap();
        assert!(report.foreclosed.is_empty() && report.released.is_empty());
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')"
            )
            .await,
            0
        );
    }
    #[tokio::test]
    async fn a_held_execution_on_a_resolved_issue_never_starts() {
        let mut env = env("gate-sweep-owner-closed.db").await;
        file(&env, 2, merged_after(1)).await.unwrap();
        resolve_issue(&env, 2, "closed").await;
        resolve_issue(&env, 1, "merged").await;

        assert!(sweep_at(&env.orch, now())
            .await
            .unwrap()
            .released
            .is_empty());
        let (id, _, released_at, jobs) = execution(&env, 2).await;
        assert_eq!((released_at, jobs), (None, 0));
        assert_eq!(
            release(&env.orch, &id, ReleaseCause::Satisfied)
                .await
                .unwrap(),
            ReleaseOutcome::NotHeld
        );
        patch(&env, 2, GatePatch::Release).await.unwrap_err();
        assert!(advanced(&mut env).is_empty());
    }
    async fn lifecycle(env: &Env, id: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT lifecycle FROM executions WHERE id = ?1",
                (id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap()
    }
    async fn seed_live_attempt(env: &Env) {
        env.db
            .execute_script(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('live', 'recipe', 'i5', 'p', 'running', 1, 1);
                 INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, uri_segment, created_at, updated_at)
                   VALUES('live-job', 'live', 'p', 'i5', 'Builder', 'running', 'builder', 1, 1);",
            )
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn a_held_next_attempt_fences_nothing_until_it_starts() {
        let env = env("gate-sweep-pending.db").await;
        seed_live_attempt(&env).await;

        let summary = file(&env, 5, merged_after(1)).await.unwrap();
        assert!(
            summary.contains("Filing it fenced nothing: execution 1 keeps running"),
            "got: {summary}"
        );
        let (held, ..) = execution(&env, 5).await;
        assert_eq!(lifecycle(&env, &held).await, "pending");
        assert_eq!(
            lifecycle(&env, "live").await,
            "canonical",
            "the live attempt still owns it"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE id = 'live-job' AND status = 'running'"
            )
            .await,
            1,
            "its job was not cancelled"
        );
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM execution_supersessions").await,
            0
        );

        resolve_issue(&env, 1, "merged").await;
        assert_eq!(
            sweep_at(&env.orch, now()).await.unwrap().released,
            vec![held.clone()]
        );
        assert_eq!(lifecycle(&env, &held).await, "canonical");
        assert_eq!(lifecycle(&env, "live").await, "superseded");
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) FROM execution_supersessions
                      WHERE superseded_execution_id = 'live' AND successor_execution_id = '{held}'
                        AND actor_kind = 'gate-release'"
                )
            )
            .await,
            1,
            "release performed the supersede a launch would have"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE issue_id = 'i5' AND lifecycle = 'canonical'"
            )
            .await,
            1
        );
    }
    #[tokio::test]
    async fn a_release_after_the_prior_attempt_finished_cancels_nothing() {
        let env = env("gate-sweep-pending-finished.db").await;
        seed_live_attempt(&env).await;
        file(&env, 5, merged_after(1)).await.unwrap();
        env.db
            .execute_script(
                "INSERT INTO runs(id, job_id, project_id, issue_id, status, created_at, updated_at)
                   VALUES('finished-run', 'live-job', 'p', 'i5', 'exited', 1, 3);
                 UPDATE jobs SET status = 'complete' WHERE id = 'live-job';
                 UPDATE executions SET status = 'complete', completed_at = 3 WHERE id = 'live';",
            )
            .await
            .unwrap();

        resolve_issue(&env, 1, "merged").await;
        assert_eq!(sweep_at(&env.orch, now()).await.unwrap().released.len(), 1);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM jobs WHERE id = 'live-job' AND status = 'complete'"
            )
            .await,
            1,
            "a finished job is left exactly as it finished"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE id = 'live' AND status = 'complete'"
            )
            .await,
            1
        );
    }
    #[tokio::test]
    async fn a_queued_execution_can_be_held_until_a_node_launches() {
        let env = env("gate-sweep-rehold.db").await;
        env.orch
            .update_settings(cairn_core::models::UpdateSettings {
                max_concurrent_executions: Some(1),
                ..Default::default()
            })
            .unwrap();
        file(&env, 1, json!([])).await.unwrap();
        let reply = file(&env, 2, json!([])).await.unwrap();
        let (id, _, _, jobs) = execution(&env, 2).await;
        assert!(jobs > 0);
        let queue = cairn_core::execution::queue::read(&env.orch).await.unwrap();
        assert!(queue.item(&id).is_some() && !queue.runs(&id), "{queue:?}");
        filed_agrees(&env, &reply, &id).await;
        let first = membership(&env, &id).await;
        let insertion = |state: &str, membership: &str| {
            format!(
                "SELECT COUNT(*) FROM queue_placement_jobs WHERE kind = 'insertion'
                  AND execution_id = '{id}' AND membership_id = '{membership}'{state}"
            )
        };
        assert_eq!(count(&env, &insertion("", &first)).await, 1);

        async fn as_operator(env: &Env, after: Value) -> Result<String, String> {
            let operator = CallbackRequest {
                origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
                ..Default::default()
            };
            let clauses =
                cairn_core::execution::gates::authoring::parse_after(Some(&after), "after")
                    .unwrap();
            patch_execution_gates(
                &env.orch,
                &operator,
                "prj",
                2,
                1,
                GatePatch::Replace(clauses),
                false,
            )
            .await
        }
        replace(&env, 2, merged_after(1)).await.unwrap_err();
        let empty = as_operator(&env, json!([])).await.unwrap_err();
        assert!(empty.contains("no gates to remove"), "got: {empty}");

        let summary = as_operator(&env, merged_after(1)).await.unwrap();
        assert!(summary.contains("left the run queue"), "got: {summary}");
        let (same, status, released_at, jobs) = execution(&env, 2).await;
        assert_eq!(
            (same.as_str(), status.as_str(), released_at, jobs),
            (id.as_str(), "held", None, 0)
        );
        let queue = cairn_core::execution::queue::read(&env.orch).await.unwrap();
        assert!(queue.item(&id).is_none(), "{queue:?}");
        assert_eq!(
            count(&env, &insertion(" AND state = 'cancelled'", &first)).await,
            1,
            "leaving the list ends that membership's obligation"
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions
                  WHERE reason = 'reheld' AND actor_kind = 'operator'"
            )
            .await,
            1
        );

        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        let (_, _, released_at, jobs) = execution(&env, 2).await;
        assert!(released_at.is_some() && jobs > 0);
        let second = membership(&env, &id).await;
        assert_ne!(second, first);
        assert_eq!(count(&env, &insertion("", &second)).await, 1);
        assert_eq!(
            count(
                &env,
                &format!(
                    "SELECT COUNT(*) FROM queue_placements
                      WHERE execution_id = '{id}' AND membership_id = '{second}' AND status = 'provisional'"
                ),
            )
            .await,
            1
        );
        env.db
            .execute(
                "UPDATE jobs SET status = 'running' WHERE execution_id = ?1",
                (id.clone(),),
            )
            .await
            .unwrap();
        let started = as_operator(&env, merged_after(3)).await.unwrap_err();
        assert!(started.contains("has already started"), "got: {started}");
    }
}

async fn file_held_with_observed_satisfaction(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    issue_id: &str,
    recipe_id: &str,
    snapshot: String,
    gates: Vec<String>,
    satisfied: std::collections::HashSet<String>,
) -> Result<String, String> {
    let exec_id = ids::mint_child(issue_id);
    insert_issue_execution_atomic(
        db,
        orch.db.clone(),
        issue_id.to_string(),
        NewExecution {
            id: exec_id.clone(),
            recipe_id: recipe_id.to_string(),
            issue_id: Some(issue_id.to_string()),
            project_id: None,
            status: "held".to_string(),
            started_at: 1,
            completed_at: None,
            snapshot: Some(snapshot),
            seq: None,
            initiator: None,
            triggered_by: TriggerType::Manual.to_string(),
            runner_device_id: orch.anon_device_manager.device_id(),
            lifecycle: cairn_core::models::ExecutionLifecycle::Canonical,
        },
        LaunchIntent::NewAttempt,
        canonical::SupersessionActor::operator_ui(),
        LaunchGates {
            predicates: gates,
            satisfied,
            filed_at: orch.services.clock.now(),
            principal: None,
        },
        None,
    )
    .await?;
    Ok(exec_id)
}
