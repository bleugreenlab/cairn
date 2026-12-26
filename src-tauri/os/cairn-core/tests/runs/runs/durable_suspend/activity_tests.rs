use super::*;

#[tokio::test(flavor = "current_thread")]
async fn wait_writers_store_the_activity_they_leave() {
    use cairn_core::execution::queue::testing::{assert_activity, seed_project, seed_turn_job};
    let db =
        std::sync::Arc::new(cairn_core_base::storage::migrated_test_db("wait-activity.db").await);
    seed_project(&db).await;
    seed_turn_job(&db, 1, "running", "yielded").await;
    db.execute_script(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w','j1','r-j1','s-j1','t1','call','{\"kind\":\"duration\"}','pending',1,'duration');",
        )
        .await
        .unwrap();
    cairn_core::execution::queue::testing::seed_stored_status(&db).await;
    assert_activity(&db, "e1", "active", "seeding").await;

    let store = |condition: Condition| {
        let db = db.clone();
        async move {
            let columns = ConditionColumns::of(&condition, None).unwrap();
            db.write(move |conn| {
                let columns = columns.clone();
                Box::pin(async move { store_columns_for_test(conn, "w", &columns, None).await })
            })
            .await
            .unwrap()
        }
    };
    let person = Condition::OperatorRequest {
        request_id: "request".into(),
        contribution_id: None,
        settled_attempts: Vec::new(),
    };
    assert!(store(person.clone()).await);
    assert_activity(&db, "e1", "dormant", "conversion to a person's wait").await;
    assert!(store(Condition::Duration).await);
    assert_activity(&db, "e1", "active", "conversion back to a timer").await;
    assert!(store(person).await);
    assert_activity(&db, "e1", "dormant", "conversion to a person's wait again").await;

    assert!(mark_abandoned(&db, "w", AbandonCause::Superseded)
        .await
        .unwrap());
    assert_activity(&db, "e1", "active", "abandonment (resolving)").await;
    cancel_abandoned(&db, "w", AbandonCause::Superseded)
        .await
        .unwrap();
    assert_activity(&db, "e1", "dormant", "cancel the abandoned wait").await;
}
