use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::project_services::mint_service_run;
use cairn_fleet::project_services::{protocol, rows, testing, ServiceOwner};
use serde_json::json;

async fn change(
    orch: &Orchestrator,
    run_id: &str,
    target: &str,
    mode: ChangeMode,
    payload: serde_json::Value,
) -> Result<String, String> {
    let request = McpCallbackRequest {
        run_id: Some(run_id.to_string()),
        tool: "write".into(),
        ..Default::default()
    };
    let item = ChangeItem {
        target: target.to_string(),
        mode,
        payload: Some(payload),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|applied| applied.summary)
        .map_err(|failure| failure.error)
}

#[tokio::test]
async fn a_run_under_a_deny_fence_gets_no_launch_ticket() {
    let (orch, _config) = attached_orchestrator().await;
    let db = orch.db.local.clone();
    testing::seed_project(&db).await;
    let job = rows::ensure_service_job(&db, "p", &ServiceOwner::Project, "judge")
        .await
        .unwrap();
    let run_id = mint_service_run(&db, "p", &job).await.unwrap();

    change(
        &orch,
        &run_id,
        "cairn://dev/launch-ticket",
        ChangeMode::Append,
        json!({}),
    )
    .await
    .expect_err("a Deny fence refuses the ticket");
}

#[tokio::test]
async fn a_service_call_writes_the_database_of_the_thread_it_acts_for() {
    let (orch, _config) = attached_orchestrator().await;
    let db = orch.db.local.clone();
    testing::seed_project(&db).await;
    for name in ["prep", "other"] {
        cairn_core::threads::crud::create(
            &db,
            cairn_core::models::CreateThread {
                parent_thread_id: None,
                project_id: "p".into(),
                name: Some(name.into()),
                jurisdiction: None,
                definition: None,
                model: None,
            },
        )
        .await
        .unwrap();
    }
    let job = rows::ensure_service_job(&db, "p", &ServiceOwner::Project, "judge")
        .await
        .unwrap();
    let register = |role: cairn_fleet::project_services::runs::ServiceRunRole| {
        let (db, job, orch) = (db.clone(), job.clone(), orch.clone());
        async move {
            let run_id = mint_service_run(&db, "p", &job).await.unwrap();
            orch.project_services.runs.insert(
                &run_id,
                cairn_fleet::project_services::runs::ServiceRun {
                    project_id: "p".into(),
                    project_key: "cairn".into(),
                    owner: ServiceOwner::Project,
                    service: "judge".into(),
                    generation: 1,
                    default_branch: "main".into(),
                    lease_service_id: None,
                    role,
                },
            );
            run_id
        }
    };
    let delegated =
        |kind, acting_for: &str| cairn_fleet::project_services::runs::ServiceRunRole::Delegated {
            caller_kind: kind,
            acting_for: acting_for.into(),
            scope: cairn_fleet::project_services::runs::delegation_for(
                &ServiceOwner::Project,
                &protocol::CallerFrame {
                    kind,
                    acting_for: acting_for.into(),
                    agent: None,
                    viewer: None,
                    instrument: None,
                },
            ),
        };
    let run_id = register(delegated(
        protocol::CallerKind::Page,
        "cairn://p/cairn/prep",
    ))
    .await;

    change(
        &orch,
        &run_id,
        "cairn://p/cairn/prep/db",
        ChangeMode::Patch,
        json!({"sql": "CREATE TABLE attempts (id INTEGER PRIMARY KEY, passed INTEGER)"}),
    )
    .await
    .expect("the call creates a table in its thread's database");
    change(
        &orch,
        &run_id,
        "cairn://p/cairn/prep/db/attempts",
        ChangeMode::Append,
        json!({"passed": 1}),
    )
    .await
    .expect("the call writes a row in its thread's database");

    change(
        &orch,
        &run_id,
        "cairn://p/cairn/other/db",
        ChangeMode::Patch,
        json!({"sql": "CREATE TABLE stolen (id INTEGER PRIMARY KEY)"}),
    )
    .await
    .unwrap_err();

    orch.project_services.runs.remove(&run_id);
    assert!(change(
        &orch,
        &run_id,
        "cairn://p/cairn/prep/db/attempts",
        ChangeMode::Append,
        json!({"passed": 0}),
    )
    .await
    .is_err());

    let agent = register(delegated(
        protocol::CallerKind::Agent,
        "cairn://p/cairn/prep/task/scout",
    ))
    .await;
    change(
        &orch,
        &agent,
        "cairn://p/cairn/prep/db/attempts",
        ChangeMode::Append,
        json!({"passed": 0}),
    )
    .await
    .expect("an agent-thread caller's call writes its thread's database");
    assert!(change(
        &orch,
        &agent,
        "cairn://p/cairn/other/db",
        ChangeMode::Patch,
        json!({"sql": "CREATE TABLE x (id INTEGER PRIMARY KEY)"}),
    )
    .await
    .is_err());

    for role in [
        delegated(protocol::CallerKind::Page, "cairn://p/cairn/12/1/builder"),
        delegated(protocol::CallerKind::Agent, "cairn://p/cairn/12/1/builder"),
        cairn_fleet::project_services::runs::ServiceRunRole::Standing,
    ] {
        let shut = register(role.clone()).await;
        assert!(
            change(
                &orch,
                &shut,
                "cairn://p/cairn/prep/db/attempts",
                ChangeMode::Append,
                json!({"passed": 0}),
            )
            .await
            .is_err(),
            "{role:?}"
        );
        let refused = change(
            &orch,
            &shut,
            "cairn://p/cairn/prep/threads",
            ChangeMode::Append,
            json!({"name": "planted", "jurisdiction": "x"}),
        )
        .await
        .unwrap_err();
        assert!(
            refused.contains("acts for no thread"),
            "{role:?}: {refused}"
        );
    }

    let refused = change(
        &orch,
        &agent,
        "cairn://p/cairn/prep/threads",
        ChangeMode::Append,
        json!({"name": "scout", "jurisdiction": "A narrow watch"}),
    )
    .await
    .unwrap_err();
    assert!(
        refused.contains("Services cannot file operator requests"),
        "{refused}"
    );
}

// WHY: this needs cairn_exec, a dev-dependency cairn-core cannot expose through test-utils.
#[path = "../../../../cairn-core/tests/domains/attached_executor.rs"]
mod attached;
use attached::attached_orchestrator;
