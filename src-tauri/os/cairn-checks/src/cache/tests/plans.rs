use super::*;

#[tokio::test]
async fn check_lookups_seek_the_primary_key() {
    let db = cairn_core_base::storage::migrated_test_db("check-lookup-plan.db").await;
    for (label, sql, binds) in [
        ("head rows", head_rows_sql(), 5),
        (
            "reusable verdict",
            reusable_check_result_sql(&["linux".into(), "macos".into()], Some(1), "in_tree"),
            9,
        ),
        ("passing row", passing_row_sql(), 3),
        ("infra rows", infra_rows_sql(2), 5),
        ("claim escalation", claim_escalation_sql(), 6),
        ("charge streak", charge_streak_sql(2), 6),
        ("reset streak", reset_streak_sql(2), 5),
        ("projected verdict row", projected_verdict_row_sql(), 5),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        assert!(
            plan.iter()
                .any(|line| line.contains(CHECK_RESULT_CACHE_KEY_INDEX)
                    && line.contains("project_id=? AND check_name=? AND input_hash=?")),
            "{label}: seeks the key on all three lane columns: {plan:#?}"
        );
        assert!(
            !plan.iter().any(|line| line.starts_with("SCAN")),
            "{label}: scans nothing: {plan:#?}"
        );
    }
}
#[tokio::test]
async fn observation_lookups_seek_their_index() {
    let db = cairn_core_base::storage::migrated_test_db("observation-lookup-plan.db").await;
    let handle = query_plan(&db, observation_by_handle_sql(), 2).await;
    assert!(
        handle
            .iter()
            .any(|line| line.contains(CHECK_OBSERVATION_HANDLE_INDEX)
                && line.contains("project_id=? AND public_handle=?")),
        "by handle: seeks the handle index on both columns: {handle:#?}"
    );
    assert!(
        !handle.iter().any(|line| line.starts_with("SCAN")),
        "by handle: scans nothing: {handle:#?}"
    );

    for (label, sql, binds) in [
        ("manifest", observation_tests_sql(), 1),
        ("global counts", observation_test_totals_sql(), 1),
    ] {
        let plan = query_plan(&db, sql, binds).await;
        for table in ["check_test_results", "check_deferred_tests"] {
            assert!(
                plan.iter()
                    .any(|line| line.starts_with(&format!("SEARCH {table} "))
                        && line.contains("observation_id=?")),
                "{label}: seeks {table} by observation: {plan:#?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.starts_with(&format!("SCAN {table}"))),
                "{label}: never walks {table}: {plan:#?}"
            );
        }
    }
}
async fn query_plan(db: &LocalDb, sql: String, binds: usize) -> Vec<String> {
    db.read(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            let bound = vec![Value::Text("x".into()); binds];
            let mut rows = conn
                .query(&format!("EXPLAIN QUERY PLAN {sql}"), bound)
                .await?;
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
