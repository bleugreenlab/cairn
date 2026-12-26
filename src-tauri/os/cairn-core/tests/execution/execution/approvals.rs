use cairn_core::execution::approvals::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::Value as SqlValue;

mod tests {
    pub use super::testing::*;
    use super::*;
    async fn pending(db: &LocalDb) -> Vec<PendingApproval> {
        pending_approvals(db, ApprovalScope::Issues(vec!["i4".into()]))
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_running_planner_with_an_unconfirmed_plan_is_pending() {
        let db = approvals_fixture("approvals-running.db").await;
        write_plan(&db, "a1", 1, 0, 500).await;
        let listed = pending(&db).await;
        assert_eq!(listed.len(), 1, "{listed:#?}");
        let approval = &listed[0];
        assert_eq!(approval.artifact_id, "a1");
        assert_eq!(approval.node_name, "Planner");
        assert_eq!(approval.pending_since, 500);
        assert_eq!(approval.artifact_uri, "cairn://p/prj/4/1/planner/plan");
        assert_eq!(approval.what(), "plan");
        for scope in [
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            assert_eq!(pending_approvals(&db, scope).await.unwrap(), listed);
        }
    }
    #[tokio::test]
    async fn the_newest_unconfirmed_version_is_the_one_pending() {
        let db = approvals_fixture("approvals-revised.db").await;
        write_plan(&db, "a1", 1, 0, 500).await;
        write_plan(&db, "a2", 2, 0, 700).await;
        let listed = pending(&db).await;
        assert_eq!(
            listed
                .iter()
                .map(|a| a.artifact_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a2"]
        );
        assert_eq!(listed[0].pending_since, 700, "a revision restarts the wait");
    }
    #[tokio::test]
    async fn nothing_is_pending_once_it_cannot_be_approved() {
        let cases: [(&str, &str); 6] = [
            ("confirmed", "UPDATE artifacts SET confirmed = 1"),
            (
                "a confirmed later version",
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES ('a9', 'j-plan', 'plan', '{}', 2, 'plan', 1, 900, 900)",
            ),
            ("the job ended", "UPDATE jobs SET status = 'complete'"),
            ("the issue merged", "UPDATE issues SET status = 'merged'"),
            (
                "the job owns a PR",
                "INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                 VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1)",
            ),
            ("a task job", "UPDATE jobs SET parent_job_id = 'j-plan'"),
        ];
        for (index, (case, sql)) in cases.into_iter().enumerate() {
            let db = approvals_fixture(&format!("approvals-not-pending-{index}.db")).await;
            write_plan(&db, "a1", 1, 0, 500).await;
            db.execute(sql, ()).await.unwrap();
            assert!(pending(&db).await.is_empty(), "{case}");
        }
    }
    #[tokio::test]
    async fn an_unnamed_legacy_chain_is_pending_only_at_its_newest_version() {
        let db = approvals_fixture("approvals-unnamed.db").await;
        for (id, version, at) in [("u1", 1, 500), ("u2", 2, 600)] {
            db.execute(
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, confirmed, created_at, updated_at)
                 VALUES (?1, 'j-plan', 'plan', '{}', ?2, 0, ?3, ?3)",
                cairn_db::turso::params![id, version, at],
            )
            .await
            .unwrap();
        }
        let listed = pending(&db).await;
        assert_eq!(
            listed
                .iter()
                .map(|a| a.artifact_id.as_str())
                .collect::<Vec<_>>(),
            vec!["u2"]
        );
        db.execute("UPDATE artifacts SET confirmed = 1 WHERE id = 'u2'", ())
            .await
            .unwrap();
        assert!(
            pending(&db).await.is_empty(),
            "the older version is not pending"
        );
    }
    #[tokio::test]
    async fn stale_is_a_week_undeferred() {
        let db = approvals_fixture("approvals-stale.db").await;
        write_plan(&db, "a1", 1, 0, 0).await;
        let approval = pending(&db).await.remove(0);
        assert!(!approval.is_stale(STALE_AFTER_SECS));
        assert!(approval.is_stale(STALE_AFTER_SECS + 1));
        assert_eq!(approval.stale_from(), Some(STALE_AFTER_SECS + 1));
        let deferred = PendingApproval {
            deferral: Some(OpenDeferral {
                condition_id: "c".into(),
                until: Vec::new(),
                until_rendered: String::new(),
                created_at: 0,
                created_by: None,
            }),
            ..approval
        };
        assert!(!deferred.is_stale(10 * STALE_AFTER_SECS));
        assert_eq!(deferred.stale_from(), None);
    }
    #[tokio::test]
    async fn the_issue_needs_approval_exactly_when_the_census_lists_one() {
        const PLAN: &str = "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
             VALUES ('a1', 'j-plan', 'plan', '{}', 1, 'plan', 0, 500, 500);";
        const GATE: &str = "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j-plan','claude','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j-plan','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j-plan',1,'yielded','initial',1,1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
               VALUES ('g1','j-plan','proposal','{}',1,'proposal',0,1,500,500);
             INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w','j-plan','r','s','t','call','{\"output_name\":\"proposal\",\"version\":1}','pending',1,'artifact_gate');";
        const REOPENED: &str = "a reopened resume gate on a job owning an open PR";
        const OPEN_MR: &str = "an unconfirmed plan on a job owning an open PR";
        const CREATE_PR: &str = "UPDATE jobs SET status = 'idle', delivery_lifecycle = 1;
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('pr1', 'j-plan', 'create-pr', '{}', 1, 'create-pr', 1, 500, 500);";
        const PUBLISHED: &str =
            "an Idle delivery builder whose auto-confirmed create-pr opened its PR";
        const DEFERRAL: &str = "INSERT INTO ask_conditions(id, ask_kind, ask_id, job_id, issue_id, effect, until_json, created_at)
               VALUES ('c', 'artifact', 'a1', 'j-plan', 'i4', 'resurface', '[]', 600);";
        const DEFERRED: &str = "an unconfirmed plan its approver deferred";
        let cases: [(&str, String, &str); 15] = [
            (DEFERRED, format!("{PLAN} {DEFERRAL}"), "none"),
            (
                "an unconfirmed plan whose deferral fired",
                format!("{PLAN} {DEFERRAL} UPDATE ask_conditions SET fired_at = 700, fired_kind = 'satisfied';"),
                "needs_approval",
            ),
            (
                "a deferral on an older version of a revised plan",
                format!(
                    "{PLAN} {DEFERRAL} INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                       VALUES ('a2', 'j-plan', 'plan', '{{}}', 2, 'plan', 0, 700, 700);"
                ),
                "needs_approval",
            ),
            (
                "an Idle delivery builder's auto-confirmed create-pr",
                CREATE_PR.to_string(),
                "idle",
            ),
            (
                PUBLISHED,
                format!(
                    "{CREATE_PR} INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                       VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);"
                ),
                "needs_approval",
            ),
            (
                "blocked on an unconfirmed plan",
                format!("{PLAN} UPDATE jobs SET status = 'blocked';"),
                "needs_approval",
            ),
            (
                "running a turn with an unconfirmed plan",
                PLAN.to_string(),
                "needs_approval",
            ),
            (
                "running on a parked resume gate",
                GATE.to_string(),
                "needs_approval",
            ),
            (
                "a resume gate whose wait was answered",
                format!("{GATE} UPDATE agent_waits SET state = 'resolved';"),
                "none",
            ),
            (
                "v1 unconfirmed under a confirmed v2",
                format!(
                    "{PLAN} INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                       VALUES ('a2', 'j-plan', 'plan', '{{}}', 2, 'plan', 1, 600, 600);"
                ),
                "none",
            ),
            (
                "confirmed and complete",
                format!(
                    "{PLAN} UPDATE artifacts SET confirmed = 1; UPDATE jobs SET status = 'complete';"
                ),
                "none",
            ),
            (
                "blocked on a missing output",
                "UPDATE jobs SET status = 'blocked';".to_string(),
                "idle",
            ),
            (
                "a blocked task job owing its return",
                format!("{PLAN} UPDATE jobs SET status = 'blocked', parent_job_id = 'j-plan';"),
                "idle",
            ),
            (
                OPEN_MR,
                format!(
                    "{PLAN} INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                       VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);"
                ),
                "needs_approval",
            ),
            (
                REOPENED,
                format!(
                    r#"{PLAN} {GATE}
                       INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                         VALUES ('mr', 'j-plan', 'p', 'i4', 'T', 'b', 'main', 'open', 1, 1);
                       INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, resumes_producer, created_at, updated_at)
                         VALUES ('g2','j-plan','proposal','{{}}',2,'proposal',0,1,600,600);
                       UPDATE agent_waits SET condition_json = '{{"output_name":"proposal","version":2}}';"#
                ),
                "needs_approval",
            ),
        ];
        for (index, (case, setup, expected)) in cases.into_iter().enumerate() {
            let db = approvals_fixture(&format!("approvals-parity-{index}.db")).await;
            db.execute_script(setup).await.unwrap();
            db.write(|conn| {
                Box::pin(async move {
                    cairn_core::transitions::outcome::recompute_issue_status_conn(conn, "i4").await
                })
            })
            .await
            .unwrap();
            let attention = db
                .query_opt_text("SELECT attention FROM issues WHERE id = 'i4'", ())
                .await
                .unwrap()
                .unwrap();
            let approvals = pending(&db).await;
            if case == REOPENED {
                assert_eq!(approvals.iter().map(|a| a.version).collect::<Vec<_>>(), [2]);
                let (lookup, state) = db
                    .read(|conn| {
                        Box::pin(async move {
                            Ok((
                                pending_approval_for_job_conn(conn, "j-plan").await?,
                                review_state_conn(conn, "j-plan", Some("proposal")).await?,
                            ))
                        })
                    })
                    .await
                    .unwrap();
                assert_eq!(lookup.unwrap().version, 2);
                assert!(
                    matches!(state, Some(ReviewState::Awaiting { version: 2, .. })),
                    "{state:?}"
                );
            }
            let listed = !approvals.is_empty();
            assert_eq!(attention, expected, "{case}");
            if case == OPEN_MR || case == PUBLISHED {
                assert!(!listed, "a PR's lifecycle is its own approval: {case}");
            } else if case == DEFERRED {
                assert!(listed, "the census still lists a deferred approval");
                assert!(approvals[0].deferral.is_some(), "{approvals:#?}");
            } else {
                assert_eq!(listed, attention == "needs_approval", "{case}");
            }
        }
    }
    #[tokio::test]
    async fn the_pending_approval_reads_never_touch_an_artifact_row() {
        let db = approvals_fixture("approvals-plan.db").await;
        for scope in [
            ApprovalScope::Issues(vec!["i4".into(), "i5".into()]),
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            for (sql, params) in scoped_statements(&scope) {
                let plan = query_plan(&db, sql, params).await;
                assert!(
                    plan.contains("idx_artifacts_awaiting_confirmation"),
                    "{scope:?}:\n{plan}"
                );
                assert!(
                    !plan.contains("SCAN j") && !plan.contains("SCAN a"),
                    "{scope:?}:\n{plan}"
                );
            }
        }
        let plan = query_plan(
            &db,
            format!("{CONDITIONS_SQL} (?, ?) ORDER BY created_at ASC, id ASC"),
            vec![SqlValue::Text("a".into()), SqlValue::Text("b".into())],
        )
        .await;
        assert!(plan.contains("idx_ask_conditions_ask"), "{plan}");
        assert!(!plan.contains("SCAN ask_conditions"), "{plan}");
    }
    #[tokio::test]
    async fn the_execution_seq_is_index_only_under_the_hold_facts_index() {
        let db = approvals_fixture("approvals-plan-executions.db").await;
        let pinned = query_plan(
            &db,
            scoped_statements(&ApprovalScope::Jobs(vec!["j-plan".into()]))
                .remove(0)
                .0,
            vec![SqlValue::Text("j-plan".into())],
        )
        .await;
        assert!(!pinned.contains("SCAN e"), "{pinned}");
        db.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_executions_hold_facts
                ON executions(id, issue_id, seq, lifecycle, released_at, runner_device_id,
                              release_override_json)",
        )
        .await
        .unwrap();
        for scope in [
            ApprovalScope::Issues(vec!["i4".into()]),
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            for (sql, params) in scoped_statements(&scope) {
                let plan = query_plan(&db, sql, params).await;
                assert_index_only(&plan, &["a", "n", "u", "e"]);
            }
        }
    }
}
