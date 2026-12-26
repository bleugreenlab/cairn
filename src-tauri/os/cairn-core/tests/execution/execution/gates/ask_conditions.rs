use cairn_core::execution::approvals::ApprovalScope;
use cairn_core::execution::gates::ask_conditions::*;
use cairn_core_base::storage::RowExt;
use serde_json::Value;

mod tests {
    use super::*;
    use crate::execution::gates::env;
    use cairn_core::execution::approvals::pending_approvals;
    use cairn_core::execution::gates::sweep::sweep_at;
    use cairn_core::execution::gates::sweep::testing::{count, now, resolve_issue, Env, NOW};
    use serde_json::json;

    const WAKES: &str = "SELECT COUNT(*) FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')";
    const PUSHES: &str = "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'ask-condition:%'";

    async fn pending_plan(env: &Env, issue: &str, number: i32) {
        env.db
            .execute_script(format!(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
                   VALUES('e-{issue}', 'recipe', '{issue}', 'p', 'running', 1, 1);
                 INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status, uri_segment, created_at, updated_at)
                   VALUES('planner-{issue}', 'e-{issue}', 'p', '{issue}', 'Planner', 'running', 'planner', 1, 1);
                 INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                   VALUES('plan-{issue}', 'planner-{issue}', 'plan', '{{}}', 1, 'plan', 0, 100, 100);"
            ))
            .await
            .unwrap();
        let _ = number;
    }

    async fn defer_on(env: &Env, issue: &str, until: Value) -> Result<String, String> {
        defer(
            &env.orch,
            &env.db,
            &format!("planner-{issue}"),
            Some("plan"),
            Some(&until),
            Some("test".into()),
            false,
        )
        .await
    }

    fn merged(number: i32) -> Value {
        json!([{"fact": "issue_resolution", "issue": format!("cairn://p/prj/{number}"), "resolution": "merged"}])
    }

    async fn wake_messages(env: &Env) -> Vec<String> {
        env.db
            .query_all(
                "SELECT content FROM messages WHERE id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'run-coord')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn fired_kinds(env: &Env) -> Vec<Option<String>> {
        env.db
            .query_all(
                "SELECT fired_kind FROM ask_conditions ORDER BY fired_at IS NULL, created_at, id",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_deferral_until_an_issue_merges_rewakes_its_approver_exactly_once() {
        let env = env("ask-conditions-merge.db").await;
        pending_plan(&env, "i2", 2).await;
        let summary = defer_on(
            &env,
            "i2",
            json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1", "outcome": "merged"}]),
        )
        .await
        .unwrap();
        assert!(
            summary.contains("Adjusted: `payload.defer.until[0].outcome`"),
            "{summary}"
        );

        let before = sweep_at(&env.orch, now()).await.unwrap();
        assert!(before.asks.fired.is_empty(), "{before:?}");
        assert_eq!(count(&env, WAKES).await, 0, "nothing before the merge");

        resolve_issue(&env, 1, "merged").await;
        let fired = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(fired.asks.fired.len(), 1, "{fired:?}");
        assert_eq!(fired.asks.fired[0].1, "satisfied");
        let messages = wake_messages(&env).await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(count(&env, PUSHES).await, 1);

        let again = sweep_at(&env.orch, now()).await.unwrap();
        assert!(again.asks.fired.is_empty() && again.asks.delivered.is_empty());
        assert_eq!(count(&env, WAKES).await, 1, "exactly once");
    }

    async fn attention(env: &Env, issue: &str) -> String {
        env.db
            .query_opt_text(
                "SELECT attention FROM issues WHERE id = ?1",
                (issue.to_string(),),
            )
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_deferral_that_can_never_come_true_rewakes_once_with_the_reason() {
        let env = env("ask-conditions-foreclose.db").await;
        pending_plan(&env, "i2", 2).await;
        env.db
            .write(|conn| {
                Box::pin(async move {
                    cairn_core::transitions::outcome::recompute_issue_status_conn(conn, "i2").await
                })
            })
            .await
            .unwrap();
        assert_eq!(attention(&env, "i2").await, "needs_approval");
        defer_on(&env, "i2", merged(1)).await.unwrap();
        assert_eq!(
            attention(&env, "i2").await,
            "none",
            "a deferred approval owes nothing until it fires"
        );
        resolve_issue(&env, 1, "closed").await;

        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(
            attention(&env, "i2").await,
            "needs_approval",
            "a fired deferral is owed again"
        );
        sweep_at(&env.orch, now()).await.unwrap();
        let messages = wake_messages(&env).await;
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert_eq!(
            fired_kinds(&env).await,
            vec![Some("foreclosed".to_string())]
        );
    }

    async fn runs_report(env: &Env, number: i32) {
        use cairn_core::models::{
            ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
        };
        let recipe =
            RecipeFile::from_yaml(cairn_core::execution::report_resolution::REPORT_RECIPE_YAML)
                .unwrap()
                .into_recipe(None, Some("p".to_string()));
        let snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            Default::default(),
            Default::default(),
            TriggerContext {
                issue_id: Some(format!("i{number}")),
                project_id: "p".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        env.db
            .execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                   VALUES(?1, 'report', ?2, 'p', 'running', 1, 1, ?3, 'canonical')",
                (
                    format!("report-{number}"),
                    format!("i{number}"),
                    snapshot.to_json().unwrap(),
                ),
            )
            .await
            .unwrap();
    }

    async fn fired_reasons(env: &Env) -> Vec<Option<String>> {
        env.db
            .query_all(
                "SELECT fired_reason FROM ask_conditions ORDER BY fired_at IS NULL, created_at, id",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_merged_deferral_on_a_report_ending_issue_is_filed_as_done() {
        let env = env("ask-conditions-report-done.db").await;
        runs_report(&env, 1).await;
        pending_plan(&env, "i2", 2).await;
        let reply = defer_on(&env, "i2", merged(1)).await.unwrap();
        assert!(
            reply
                .contains("Adjusted: `payload.defer.until[0].resolution` `merged` \u{2192} `done`"),
            "{reply}"
        );
        let stored = env
            .db
            .query_all("SELECT until_json FROM ask_conditions", (), |row| {
                row.text(0)
            })
            .await
            .unwrap();
        assert!(stored[0].contains(r#""resolution":"done""#), "{stored:?}");

        resolve_issue(&env, 1, "done").await;
        let fired = sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(fired.asks.fired.len(), 1, "{fired:?}");
        assert_eq!(fired.asks.fired[0].1, "satisfied");
    }

    #[tokio::test]
    async fn a_done_resolution_satisfies_done_and_omitted_and_forecloses_merged() {
        for (case, until, kind) in [
            (
                "omitted",
                json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1"}]),
                "satisfied",
            ),
            (
                "done",
                json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "done"}]),
                "satisfied",
            ),
            ("merged", merged(1), "foreclosed"),
        ] {
            let env = env(&format!("ask-conditions-done-{case}.db")).await;
            pending_plan(&env, "i2", 2).await;
            let reply = defer_on(&env, "i2", until).await.unwrap();
            assert!(!reply.contains("Adjusted:"), "{case}: {reply}");
            resolve_issue(&env, 1, "done").await;
            sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(
                fired_kinds(&env).await,
                vec![Some(kind.to_string())],
                "{case}"
            );
            assert_eq!(
                wake_messages(&env).await.len(),
                1,
                "{case}: wakes its owner"
            );
            if kind == "foreclosed" {
                let reason = fired_reasons(&env).await.remove(0).unwrap_or_default();
                assert!(
                    reason.contains("resolved done with no code landed"),
                    "{reason}"
                );
            }
        }
    }

    async fn review(env: &Env) -> Option<cairn_core::execution::approvals::ReviewState> {
        env.db
            .read(|conn| {
                Box::pin(async move {
                    cairn_core::execution::approvals::review_state_conn(
                        conn,
                        "planner-i2",
                        Some("plan"),
                    )
                    .await
                })
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_deferral_clears_silently_when_the_plan_is_confirmed_or_revised() {
        use cairn_core::execution::approvals::{ClearedDeferral, ReviewState};
        for (case, sql) in [
            ("confirmed", "UPDATE artifacts SET confirmed = 1 WHERE id = 'plan-i2'"),
            (
                "revised",
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES('plan-i2-v2', 'planner-i2', 'plan', '{}', 2, 'plan', 0, 200, 200)",
            ),
        ] {
            let env = env(&format!("ask-conditions-clear-{case}.db")).await;
            pending_plan(&env, "i2", 2).await;
            defer_on(&env, "i2", merged(1)).await.unwrap();
            let Some(ReviewState::Deferred { by, until, version, .. }) = review(&env).await else {
                panic!("{case}: a deferred plan reads deferred: {:?}", review(&env).await);
            };
            assert_eq!((by.as_deref(), version), (Some("test"), 1), "{case}");
            assert!(until.contains("merged"), "{case}: {until}");
            env.db.execute(sql, ()).await.unwrap();
            sweep_at(&env.orch, now()).await.unwrap();
            if case == "revised" {
                let Some(ReviewState::Awaiting { version, cleared, .. }) = review(&env).await else {
                    panic!("the new version awaits its approver: {:?}", review(&env).await);
                };
                assert_eq!(version, 2);
                assert_eq!(cleared, Some(ClearedDeferral { version: 1, until: until.clone() }));
            }
            resolve_issue(&env, 1, "merged").await;
            sweep_at(&env.orch, now()).await.unwrap();
            assert_eq!(fired_kinds(&env).await, vec![Some("cleared".to_string())], "{case}");
            assert_eq!(count(&env, WAKES).await, 0, "{case}: nobody is woken");
        }
    }

    #[tokio::test]
    async fn an_operator_approved_deferral_resurfaces_in_the_center_not_by_message() {
        let env = env("ask-conditions-operator.db").await;
        env.db
            .execute_script(
                "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                   VALUES('i7', 'p', 7, 'Top level', 'active', 'active', 'none', 1, 1);",
            )
            .await
            .unwrap();
        pending_plan(&env, "i7", 7).await;
        defer_on(&env, "i7", merged(1)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();

        assert_eq!(count(&env, "SELECT COUNT(*) FROM messages").await, 0);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM ask_conditions WHERE delivered_at IS NOT NULL"
            )
            .await,
            1
        );
        let approval = pending_approvals(&env.db, ApprovalScope::Issues(vec!["i7".into()]))
            .await
            .unwrap()
            .remove(0);
        assert!(approval.deferral.is_none());
        let condition = env
            .db
            .query_opt_text("SELECT id FROM ask_conditions", ())
            .await
            .unwrap();
        assert_eq!(
            approval.resurfaced_by, condition,
            "a new occurrence for the center"
        );
    }

    #[tokio::test]
    async fn dismissing_a_resurface_push_does_not_resend_it() {
        use cairn_core::messages::pending::{dismiss_pending_delivery, PendingDeliverySource};
        let env = env("ask-conditions-dismiss.db").await;
        pending_plan(&env, "i2", 2).await;
        defer_on(&env, "i2", merged(1)).await.unwrap();
        resolve_issue(&env, 1, "merged").await;
        sweep_at(&env.orch, now()).await.unwrap();
        let push_id = env
            .db
            .query_opt_text(
                "SELECT id FROM attention_pushes WHERE key LIKE 'ask-condition:%'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        dismiss_pending_delivery(&env.db, "coord", &push_id, PendingDeliverySource::Push)
            .await
            .unwrap();
        assert_eq!(count(&env, PUSHES).await, 0);
        sweep_at(&env.orch, now()).await.unwrap();
        sweep_at(&env.orch, now()).await.unwrap();
        assert_eq!(count(&env, PUSHES).await, 0, "no replacement push");
        assert_eq!(count(&env, WAKES).await, 1, "no duplicate message");
    }

    #[tokio::test]
    async fn a_clock_deferral_fires_on_time() {
        let env = env("ask-conditions-clock.db").await;
        pending_plan(&env, "i2", 2).await;
        let due = NOW + 100;
        let at = chrono::DateTime::from_timestamp(due, 0)
            .unwrap()
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        defer_on(&env, "i2", json!([{"fact": "clock", "notBefore": at}]))
            .await
            .unwrap();
        assert_eq!(
            cairn_core::execution::gates::sweep::next_gate_due_after(&env.orch, NOW).await,
            Some(due),
            "the sweep loop sleeps until the deferral is due"
        );
        sweep_at(&env.orch, due - 1).await.unwrap();
        assert_eq!(count(&env, WAKES).await, 0);
        sweep_at(&env.orch, due).await.unwrap();
        assert_eq!(count(&env, WAKES).await, 1);
    }

    #[tokio::test]
    async fn defer_refuses_what_it_cannot_honour_and_re_deferring_supersedes() {
        let env = env("ask-conditions-refusals.db").await;
        pending_plan(&env, "i2", 2).await;

        defer_on(
            &env,
            "i2",
            json!([{"fact": "issue_resolutoin", "issue": "cairn://p/prj/1"}]),
        )
        .await
        .unwrap_err();
        defer_on(
            &env,
            "i2",
            json!([{"fact": "issue_resolution", "issue": "cairn://p/prj/1", "resolution": "abandoned"}]),
        )
        .await
        .unwrap_err();
        defer_on(&env, "i2", json!([])).await.unwrap_err();

        resolve_issue(&env, 3, "merged").await;
        defer_on(&env, "i2", merged(3)).await.unwrap_err();
        resolve_issue(&env, 4, "closed").await;
        defer_on(&env, "i2", merged(4)).await.unwrap_err();

        defer_on(&env, "i2", merged(1)).await.unwrap();
        defer_on(&env, "i2", merged(5)).await.unwrap();
        assert_eq!(
            fired_kinds(&env).await,
            vec![Some("superseded".to_string()), None],
            "deferring again replaces the open deferral"
        );

        env.db
            .execute("UPDATE artifacts SET confirmed = 1", ())
            .await
            .unwrap();
        defer_on(&env, "i2", merged(1)).await.unwrap_err();
    }

    #[tokio::test]
    async fn an_undeferred_stale_approval_wakes_nobody() {
        let env = env("ask-conditions-stale.db").await;
        pending_plan(&env, "i2", 2).await;
        let later = NOW + 30 * 86_400;
        sweep_at(&env.orch, later).await.unwrap();
        sweep_at(&env.orch, later + 86_400).await.unwrap();
        assert_eq!(count(&env, "SELECT COUNT(*) FROM messages").await, 0);
        assert_eq!(
            count(&env, "SELECT COUNT(*) FROM attention_pushes").await,
            0
        );
        let approval = pending_approvals(&env.db, ApprovalScope::Issues(vec!["i2".into()]))
            .await
            .unwrap()
            .remove(0);
        assert!(approval.is_stale(later));
    }

    #[test]
    fn the_defer_payload_refuses_acting_now_beside_it() {
        for other in ["confirmed", "action"] {
            defer_until(&json!({"defer": {"until": []}, other: true})).unwrap_err();
        }
        assert!(defer_until(&json!({"defer": "after 4526"})).is_err());
        assert!(defer_until(&json!({"defer": {"after": []}}))
            .unwrap_err()
            .contains("only one is until"));
        assert_eq!(
            defer_until(&json!({"defer": {"until": [1]}})).unwrap(),
            Some(&json!([1]))
        );
    }

    #[tokio::test]
    async fn the_owed_listing_reads_through_its_partial_index() {
        let env = env("ask-conditions-plan.db").await;
        let plan = cairn_core::execution::approvals::testing::query_plan(
            &env.db,
            OWED_SQL.to_string(),
            Vec::new(),
        )
        .await;
        assert!(plan.contains("idx_ask_conditions_owed"), "{plan}");
        assert!(!plan.contains("SCAN j"), "{plan}");
    }
}
