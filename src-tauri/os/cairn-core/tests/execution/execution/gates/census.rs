use cairn_core::execution::gates::census::*;
use cairn_core::models::{ExecutionGate, ExecutionGateCensus, GateEvidenceState, ReleaseOverride};
use cairn_core_base::storage::RowExt;
use cairn_db::sql::IN_LIST_CHUNK;
use cairn_db::turso::Value as SqlValue;
use std::collections::HashMap;

mod tests {
    use super::test_support::hold_execution;
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn issue_with_two_executions() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("gate-census.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'cairn', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i', 'p', 7, 'Gated', 'complete', 'complete', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e-done', 'r', 'i', 'p', 'complete', 1, 1, 'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e-held', 'r', 'i', 'p', 'held', 2, 2);",
        )
        .await
        .unwrap();
        hold_execution(&db, "e-held").await;
        db
    }

    #[tokio::test]
    async fn a_held_execution_beside_a_completed_one_is_the_only_one_held() {
        let db = issue_with_two_executions().await;
        let (held, census) = db
            .read(|conn| {
                Box::pin(async move {
                    let held = gated_executions_for_issues_conn(conn, &["i".to_string()]).await?;
                    let census = census_for_executions_conn(
                        conn,
                        &["e-done".to_string(), "e-held".to_string()],
                    )
                    .await?;
                    Ok((held, census))
                })
            })
            .await
            .unwrap();

        let held = &held["i"].held;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].execution_id, "e-held");
        assert_eq!(held[0].seq, Some(2));
        assert!(
            !census.contains_key("e-done"),
            "an ungated execution has no census"
        );
    }

    async fn query_plan(db: &LocalDb, sql: String, n: usize) -> Vec<String> {
        db.read(move |conn| {
            let sql = format!("EXPLAIN QUERY PLAN {sql}");
            Box::pin(async move {
                let bound = vec![SqlValue::Text("x".into()); n];
                let mut rows = conn.query(&sql, bound).await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push(row.text(3)?);
                }
                Ok(plan)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn census_statements_never_scan() {
        let db = cairn_core_base::storage::migrated_test_db("gate-census-plan.db").await;
        for (label, sql, bound) in [("executions", executions_census_sql(3), 3)] {
            let plan = query_plan(&db, sql, bound).await;
            for alias in ["e", "successor"] {
                assert!(
                    plan.iter().any(|line| line
                        == &format!(
                            "SEARCH {alias} USING COVERING INDEX idx_executions_hold_facts (id=?)"
                        )),
                    "{label}: {alias} is sought in the hold-facts index: {plan:#?}"
                );
            }
            assert!(
                plan.iter()
                    .any(|line| line.contains("idx_execution_gates_execution")),
                "{label}: the gate probes seek by execution: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")
                    && !line
                        .starts_with("SCAN execution_gates AS gated_source USING COVERING INDEX")),
                "{label}: no table in the census is scanned: {plan:#?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains("sqlite_autoindex_executions_1")),
                "{label}: no execution is read from its row: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn stored_standing_statements_read_only_the_partial_index() {
        let db = cairn_core_base::storage::migrated_test_db("gate-standing-plan.db").await;
        for (label, sql, bound) in [
            ("project", project_standing_sql(), 1),
            ("issues", issues_standing_sql(3), 3),
            ("open project", open_project_standing_sql(), 1),
        ] {
            let plan = query_plan(&db, sql, bound).await;
            assert!(
                plan.iter()
                    .any(|line| line.contains("idx_executions_gate_standing")),
                "{label}: executions come from the standing index: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")
                    && !line.contains("idx_executions_gate_standing")),
                "{label}: nothing else is scanned: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn gated_executions_span_chunks() {
        let db = issue_with_two_executions().await;
        let mut ids: Vec<String> = (0..IN_LIST_CHUNK).map(|n| format!("absent-{n}")).collect();
        ids.push("i".to_string());
        let gated = db
            .read(move |conn| {
                let ids = ids.clone();
                Box::pin(async move { gated_executions_for_issues_conn(conn, &ids).await })
            })
            .await
            .unwrap();
        assert_eq!(gated.len(), 1);
        assert_eq!(gated["i"].held[0].execution_id, "e-held");
    }

    async fn listings(
        db: &LocalDb,
    ) -> (IssueGatedExecutions, HashMap<String, ExecutionGateCensus>) {
        db.read(|conn| {
            Box::pin(async move {
                let mut gated =
                    oracle::gated_executions_for_issues_conn(conn, &["i".to_string()]).await?;
                let census = census_for_executions_conn(conn, &["e-held".to_string()]).await?;
                Ok((gated.remove("i").unwrap_or_default(), census))
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_superseded_gated_execution_wont_start_and_is_not_held() {
        let db = issue_with_two_executions().await;
        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e-held';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e-next', 'r', 'i', 'p', 'running', 3, 3);
             INSERT INTO execution_supersessions(id, issue_id, superseded_execution_id,
                 successor_execution_id, reason, actor_kind, created_at)
               VALUES('s', 'i', 'e-held', 'e-next', 'successor_created', 'system', 3);",
        )
        .await
        .unwrap();

        let (gated, census) = listings(&db).await;
        assert!(gated.held.is_empty(), "a superseded row is not waiting");
        assert_eq!(gated.wont_start.len(), 1);
        let census = &census["e-held"];
        assert!(!census.held);
        assert_eq!(census.gates.len(), 2, "its gates are still listed");
    }

    #[tokio::test]
    async fn a_gated_execution_on_a_resolved_issue_wont_start() {
        for (column, resolution) in [("merged_at", "merged"), ("closed_at", "closed")] {
            let db = issue_with_two_executions().await;
            db.execute(
                format!("UPDATE issues SET status = '{resolution}', {column} = 5 WHERE id = 'i'"),
                (),
            )
            .await
            .unwrap();

            let (gated, census) = listings(&db).await;
            assert!(gated.held.is_empty(), "{resolution}: not waiting");
            assert!(!census["e-held"].held);
        }
    }

    #[tokio::test]
    async fn a_pending_gated_execution_is_still_waiting() {
        let db = issue_with_two_executions().await;
        db.execute(
            "UPDATE executions SET lifecycle = 'pending' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();

        let (gated, census) = listings(&db).await;
        assert!(gated.wont_start.is_empty());
        assert_eq!(gated.held.len(), 1);
        assert!(census["e-held"].held);
        assert_eq!(census["e-held"].wont_start, None);
    }

    #[tokio::test]
    async fn the_census_and_the_sweep_agree_on_what_is_waiting() {
        let db = issue_with_two_executions().await;
        let releasable = || async {
            db.read(|conn| {
                Box::pin(async move {
                    cairn_workflow::gates::store::list_held_executions_conn(conn).await
                })
            })
            .await
            .unwrap()
            .into_iter()
            .map(|held| held.execution_id)
            .collect::<Vec<_>>()
        };
        assert_eq!(releasable().await, vec!["e-held".to_string()]);
        assert_eq!(listings(&db).await.0.held.len(), 1);

        db.execute(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();
        assert!(releasable().await.is_empty());
        let (gated, _) = listings(&db).await;
        assert!(gated.held.is_empty());
    }

    #[tokio::test]
    async fn a_released_execution_is_no_longer_held() {
        let db = issue_with_two_executions().await;
        db.execute(
            "UPDATE executions SET released_at = 9, release_override_json = '{\"principal\":\"operator\",\"at\":9}' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();
        let (held, census) = db
            .read(|conn| {
                Box::pin(async move {
                    Ok((
                        oracle::gated_executions_for_issues_conn(conn, &["i".to_string()]).await?,
                        census_for_executions_conn(conn, &["e-held".to_string()]).await?,
                    ))
                })
            })
            .await
            .unwrap();
        assert!(held.is_empty());
        assert!(!census["e-held"].held);
        assert!(census["e-held"]
            .summary
            .starts_with("released early by operator (override)"));
    }

    fn gate(predicate: &str) -> ExecutionGate {
        ExecutionGate {
            id: "g".into(),
            execution_id: "e".into(),
            seq: 0,
            predicate_json: predicate.into(),
            satisfied_at: None,
            last_outcome: None,
            last_reading: None,
            last_reading_at: None,
            query_error: None,
            query_checked_at: None,
            query_error_since: None,
            foreclosed_at: None,
            foreclosed_reason: None,
            created_at: 1,
        }
    }

    #[test]
    fn query_census_keeps_a_good_reading_visible_when_the_query_errors() {
        let mut query = gate(
            r#"{"fact":"query","sql":"SELECT remaining FROM drain","comparison":"=","threshold":0}"#,
        );
        query.last_outcome = Some("errored".into());
        query.last_reading = Some(42.0);
        query.last_reading_at = Some(1);
        query.query_error = Some("no such column: remaining".into());
        query.query_checked_at = Some(2);
        let census = census(&[query], None, None, None).expect("gate census");
        assert!(census.held);
        let entry = &census.gates[0];
        assert_eq!(entry.state, GateEvidenceState::Errored);
        assert!(entry.predicate.contains("wants = 0"), "{entry:?}");
        assert!(
            entry.evidence.contains("no such column: remaining"),
            "{entry:?}"
        );
        assert!(
            entry
                .evidence
                .contains("last reading: 42 at 1970-01-01T00:00:01"),
            "{entry:?}"
        );
    }

    const CHECK: &str = r#"{"fact":"check_verdict","check":"rust-tests","issue":"cairn://p/cairn/4724","verdict":"passed"}"#;
    const MERGED: &str =
        r#"{"fact":"issue_resolution","issue":"cairn://p/cairn/4724","resolution":"merged"}"#;

    #[test]
    fn each_evidence_state_has_its_own_phrase() {
        let no_evidence = ExecutionGate {
            last_outcome: Some("no_evidence".into()),
            ..gate(CHECK)
        };
        let refuted = ExecutionGate {
            last_outcome: Some("refuted".into()),
            ..gate(CHECK)
        };
        let foreclosed = ExecutionGate {
            last_outcome: Some("refuted".into()),
            foreclosed_at: Some(5),
            foreclosed_reason: Some("cairn/4724 closed without merging".into()),
            ..gate(MERGED)
        };
        let satisfied = ExecutionGate {
            satisfied_at: Some(5),
            last_outcome: Some("refuted".into()),
            ..gate(MERGED)
        };
        let rendered: Vec<(GateEvidenceState, String)> =
            [&no_evidence, &refuted, &foreclosed, &satisfied]
                .into_iter()
                .map(|gate| {
                    let entry = render_gate(vocabulary(), gate);
                    (entry.state, entry.evidence)
                })
                .collect();
        assert_eq!(
            rendered,
            vec![
                (GateEvidenceState::NoEvidence, "no verdict yet".to_string()),
                (GateEvidenceState::Refuted, "evidence says no".to_string()),
                (
                    GateEvidenceState::Foreclosed,
                    "can never be satisfied: cairn/4724 closed without merging".to_string()
                ),
                (GateEvidenceState::Satisfied, "satisfied".to_string()),
            ],
            "foreclosure outranks the last resolution; a latched gate stays met"
        );
    }

    #[test]
    fn a_manual_release_renders_as_an_override_with_its_principal() {
        let census = census(
            &[gate(CHECK)],
            Some(10),
            Some(r#"{"principal":{"kind":"agent","node":"cairn://p/cairn/4735/1/coordinator"},"at":10}"#),
            Some("superseded"),
        )
        .unwrap();
        assert_eq!(census.wont_start, None);
        assert!(!census.held);
        assert_eq!(
            census.release_override,
            Some(ReleaseOverride {
                principal: "cairn://p/cairn/4735/1/coordinator".into(),
                at: Some(10),
            })
        );
        assert_eq!(
            census.summary,
            "released early by cairn://p/cairn/4735/1/coordinator (override), not waiting on check rust-tests passed on cairn://p/cairn/4724 (no verdict yet)"
        );
    }

    #[test]
    fn an_unparseable_predicate_still_renders() {
        let entry = render_gate(vocabulary(), &gate("not json"));
        assert_eq!(entry.predicate, "not json");
    }
}
