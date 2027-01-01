use cairn_common::wire_vocabulary::ResidentRelayId;
use cairn_core::internal::dev_instances::home_owner::{launch_actor, LaunchActor};
use cairn_core::internal::dev_instances::launch_ticket::{Issuer, TerminalIssuer};
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

fn job(id: &str) -> LaunchActor {
    LaunchActor::Job {
        job_id: id.into(),
        node: Some(format!("cairn://p/cairn/1/1/{id}")),
    }
}

async fn orchestrator() -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    cairn_fleet::project_services::testing::seed_project(&local).await;
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

async fn run_of_job(orch: &Orchestrator, id: &str, number: i64) {
    let db = &orch.db.local;
    db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES(?1, 'p', ?2, 'I', 'active', 'active', 'none', 1, 1)",
            (id, number),
        )
        .await
        .unwrap();
    db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
             VALUES(?1, 'rec', ?1, 'p', 'running', 1, 1, '{}')",
            (id,),
        )
        .await
        .unwrap();
    db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, status, agent_config_id, created_at, updated_at)
             VALUES(?1, 'p', ?1, ?1, 'builder', 'running', 'build', 1, 1)",
            (id,),
        )
        .await
        .unwrap();
    db.execute(
        "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
             VALUES(?1, ?1, 'p', ?1, 'running', 1, 1)",
        (id,),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn the_actor_is_whoever_the_runner_admitted() {
    let orch = orchestrator().await;
    run_of_job(&orch, "run-a", 1).await;
    let terminal = |creator: Option<&str>| {
        Issuer::Terminal(TerminalIssuer {
            relay_id: ResidentRelayId("relay".into()),
            uri: "cairn://p/cairn/terminal/dev".into(),
            created_by_run_id: creator.map(str::to_string),
        })
    };
    assert_eq!(
        launch_actor(&orch, None).await.unwrap(),
        LaunchActor::Operator
    );
    assert_eq!(
        launch_actor(&orch, Some(&terminal(None))).await.unwrap(),
        LaunchActor::Operator,
        "a terminal no run created was started by the app or /api/invoke"
    );
    assert_eq!(
        launch_actor(&orch, Some(&Issuer::Run("run-a".into())))
            .await
            .unwrap(),
        job("run-a")
    );
    assert_eq!(
        launch_actor(&orch, Some(&terminal(Some("run-a"))))
            .await
            .unwrap(),
        job("run-a")
    );
    launch_actor(&orch, Some(&Issuer::Run("run-unknown".into())))
        .await
        .unwrap_err();
}
