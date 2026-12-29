use cairn_core::routes::worker::testing::*;
use cairn_core::routes::worker::*;
use cairn_core_base::storage::route_state;
use std::time::Duration;

#[tokio::test]
async fn a_hung_route_delays_neither_producers_nor_thread_wakes() {
    let temp = tempfile::tempdir().unwrap();
    let hang = format!(
            "name: Hang\ndescription: never answers\nnodes:\n  - id: in\n    type: trigger\n    when: {{ fact: github_comment }}\n  - id: wait\n    type: response\n    response: {}\n  - id: out\n    type: sink\n    sink: {{ kind: message, target: 'cairn://p/cairn/42' }}\nedges:\n  - {{ from: in, to: wait }}\n  - {{ from: wait, to: out }}\n",
            cairn_core::routes::dispatcher::HANGING_RESPONSE
        );
    let (orch, db) = orchestrator(temp.path(), &[("hang", &hang)]).await;
    crate::common::unit_test_defaults(&orch);
    standing_triggers(
        &db,
        "watcher",
        r#"[{"fact":"file_changed","pathPrefix":"src/"}]"#,
    )
    .await;

    let stuck = tokio::time::timeout(Duration::from_secs(1), mint_github(&orch, 1))
        .await
        .expect("minting never waits on a route")
        .unwrap();
    let policy = EventLogPolicy::default();
    index_pass(&orch, &policy).await.unwrap();
    assert_eq!(row(&db, stuck).await.route_state, route_state::QUEUED);

    let lane_orch = orch.clone();
    let lane = cairn_common::task::spawn(async move {
        let mut policy = EventLogPolicy::default();
        policy.dispatch_timeout = Duration::from_secs(3600);
        route_pass(&lane_orch, &policy).await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(row(&db, stuck).await.route_state, route_state::RUNNING);

    let later = tokio::time::timeout(Duration::from_secs(5), async {
        let id = agent_write(&orch, &db, "writer", "src/a/x.rs").await;
        index_pass(&orch, &policy).await.unwrap();
        assert_eq!(flush_due_wakes(&orch, i64::MAX).await.unwrap(), 1);
        id
    })
    .await
    .expect("the index lane does not wait for the route lane");
    assert!(db
        .query_opt_text(
            "SELECT wakes_json FROM fact_log WHERE identity = ?1",
            (format!("file-change:{later}"),),
        )
        .await
        .unwrap()
        .is_some_and(|wakes| wakes.contains("coalesced")));
    assert_eq!(
        db.query_opt_text("SELECT delivered_action FROM fact_log_wakes", ())
            .await
            .unwrap()
            .as_deref(),
        Some("delivered")
    );
    lane.abort();

    let bounded = mint_github(&orch, 2).await.unwrap();
    index_pass(&orch, &policy).await.unwrap();
    let mut policy = EventLogPolicy::default();
    policy.dispatch_timeout = Duration::from_millis(100);
    route_pass(&orch, &policy).await.unwrap();
    let settled = row(&db, bounded).await;
    assert_eq!(
        (settled.route_state.as_str(), settled.route_note.as_deref()),
        (route_state::FAILED, Some("timeout"))
    );
}
