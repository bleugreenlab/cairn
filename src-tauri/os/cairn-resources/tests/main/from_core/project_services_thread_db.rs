//! Moved from cairn-core `project_services/mod.rs` (`thread_db_tests`).

use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::project_services::*;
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

/// A page's call to a service lands in the page's thread database, through
/// the store's own ownership rule; another thread's database stays shut.
/// Launching a dev instance starts a runtime outside the fence, so a run
/// whose fence is `Deny`, as a service run's always is, gets no ticket.
#[tokio::test]
async fn a_run_under_a_deny_fence_gets_no_launch_ticket() {
    let (orch, _config) = attached_orchestrator().await;
    let db = orch.db.local.clone();
    testing::seed_project(&db).await;
    let job = rows::ensure_service_job(&db, "p", &ServiceOwner::Project, "judge")
        .await
        .unwrap();
    let run_id = rows::mint_run(&db, "p", &job).await.unwrap();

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
    let (orch, config) = attached_orchestrator().await;
    let db = orch.db.local.clone();
    testing::seed_project(&db).await;
    for name in ["prep", "other"] {
        let thread = cairn_core::threads::crud::create(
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
        cairn_core::threads::db_store::use_test_path(
            &thread.id,
            config.path().join(format!("{name}.db")),
        );
    }
    let job = rows::ensure_service_job(&db, "p", &ServiceOwner::Project, "judge")
        .await
        .unwrap();
    let register = |role: authority::ServiceRunRole| {
        let (db, job, orch) = (db.clone(), job.clone(), orch.clone());
        async move {
            let run_id = rows::mint_run(&db, "p", &job).await.unwrap();
            orch.project_services.runs.insert(
                &run_id,
                authority::ServiceRun {
                    project_id: "p".into(),
                    project_key: "cairn".into(),
                    owner: ServiceOwner::Project,
                    service: "judge".into(),
                    generation: 1,
                    default_branch: "main".into(),
                    role,
                },
            );
            run_id
        }
    };
    let delegated = |kind, acting_for: &str| authority::ServiceRunRole::Delegated {
        caller_kind: kind,
        acting_for: acting_for.into(),
        scope: authority::delegation_for(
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

    // Once the call ends, its run writes nothing.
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

    // An agent acting in a thread (here one of its tasks) writes that
    // thread's database and no other.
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

    // A draft page (an issue node's) has no owning thread, an issue-node
    // agent has none either, and the service's own standing run acts for
    // no thread at all.
    for role in [
        delegated(protocol::CallerKind::Page, "cairn://p/cairn/12/1/builder"),
        delegated(protocol::CallerKind::Agent, "cairn://p/cairn/12/1/builder"),
        authority::ServiceRunRole::Standing,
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
        // Nor does it create a child under a thread it does not act for.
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

    // A child thread exists only by the operator's act, asked for by an agent
    // run; even a service call the thread delegated cannot ask for one.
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

// An executor-attached orchestrator, as fleet::service_placement's tests build one. It
// needs `cairn_exec`, a dev-dependency core cannot expose through `test-utils`.
mod attached {
    use cairn_common::executor_protocol::{
        DeclineReason, ExecutorMessage, OfferSummary, ResidencyRuntimeConfig,
    };

    use cairn_core::internal::db::DbState;

    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core::internal::services::testing::TestServicesBuilder;
    use cairn_core::internal::storage::{LocalDb, SearchIndex};
    use cairn_exec::blocking::offload;
    use cairn_exec::{ExecutorRuntime, Fleet as ExecutorPool};

    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use tokio::sync::mpsc;

    pub async fn attached_orchestrator() -> (Orchestrator, tempfile::TempDir) {
        let (orch, config, _link) = attached_orchestrator_with_link().await;
        (orch, config)
    }
    /// The same orchestrator, plus the connection generation its colocated link
    /// attached at — the fence `disconnect_advertised_executor` matches on, and
    /// therefore what a test needs to take the machine away.
    pub async fn attached_orchestrator_with_link() -> (Orchestrator, tempfile::TempDir, u64) {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("cairn.turso.db"))
            .await
            .unwrap();
        let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
        let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = Orchestrator::builder(
            db_state,
            services,
            config.path().to_path_buf(),
            std::sync::Arc::new(cairn_resources::ResourcesHost),
        )
        .build();
        let link = attach_executor_runtime(&orch, config.path().join("executor-home")).await;
        (orch, config, link)
    }
    pub async fn attach_executor_runtime(orch: &Orchestrator, home: PathBuf) -> u64 {
        const EXECUTOR_ID: &str = cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
        let fleet = orch.fleet.clone();
        let generation = Arc::new(AtomicU64::new(0));
        let (snapshot_fleet, snapshot_generation) = (fleet.clone(), generation.clone());
        let (event_fleet, event_generation) = (fleet.clone(), generation.clone());
        // The binary establishes its kernel lineage at startup, off the
        // runtime; without it a process the kernel withholds makes every
        // cell's cleanup unknown.
        let established =
            offload(move || ExecutorRuntime::new(home).with_established_occupancy_lineage()).await;
        let runtime = established
            .with_snapshot_callback(move |_reason, snapshot, health| {
                snapshot_fleet.handle_executor_message(
                    EXECUTOR_ID,
                    snapshot_generation.load(Ordering::Acquire),
                    ExecutorMessage::SnapshotUpdated { snapshot, health },
                );
            })
            .with_resident_process_event_callback(move |event| {
                let (fleet, generation) = (event_fleet.clone(), event_generation.clone());
                Box::pin(async move {
                    fleet.handle_executor_message(
                        EXECUTOR_ID,
                        generation.load(Ordering::Acquire),
                        ExecutorMessage::ResidentProcessEvent { event },
                    );
                })
            })
            // Every placed service is started relayed, and an executor that
            // serves no relay refuses it, as the executor binary always serves
            // one. Nothing here calls back, so the address reaches nothing.
            .with_resident_relay(|_identity| cairn_exec::ResidentRelayLease {
                callback_url: "http://127.0.0.1:9/resident/test/api/mcp".into(),
                registration: Box::new(()),
            });
        let pool = ExecutorPool::new(runtime);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        // A service with no named machine requires bun, which every real
        // executor advertises from its first frame.
        let attached = fleet.attach_executor_with_toolchains(sender, &["bun"]);
        generation.store(attached, Ordering::Release);
        // The room its own admission leaves, as the executor binary announces
        // it once the link opens: placement happens only against it.
        let room_fleet = fleet.clone();
        pool.spawn_room_publisher(move |seq, room| {
            room_fleet.handle_executor_message(
                EXECUTOR_ID,
                attached,
                ExecutorMessage::Room { seq, room },
            );
            true
        });
        cairn_common::task::spawn(async move {
            while let Some(message) = receiver.recv().await {
                match message {
                    ExecutorMessage::Offer { entry_id, summary } => {
                        let pool = pool.clone();
                        let answer = offload(move || answer_offer(&pool, entry_id, &summary)).await;
                        fleet.handle_executor_message(EXECUTOR_ID, attached, answer);
                    }
                    ExecutorMessage::Lost { entry_id } => {
                        let pool = pool.clone();
                        offload(move || {
                            if let Some(id) = pool.release_claim(&entry_id) {
                                pool.release_request_identity(&id);
                            }
                        })
                        .await;
                    }
                    ExecutorMessage::Cancel { request_id, .. } => {
                        let pool = pool.clone();
                        offload(move || pool.cancel_request(&request_id)).await;
                    }
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        config,
                        operation,
                        granted_entry_id,
                        object_routes: _,
                    } => {
                        if let ResidencyRuntimeConfig::Install(config) = config {
                            let pool = pool.clone();
                            offload(move || pool.configure(config)).await;
                        }
                        let (pool, fleet) = (pool.clone(), fleet.clone());
                        cairn_common::task::spawn(async move {
                            let result = pool.operate_residency(operation, granted_entry_id).await;
                            fleet.handle_executor_message(
                                EXECUTOR_ID,
                                attached,
                                ExecutorMessage::ResidencyResponse {
                                    correlation_id,
                                    result,
                                },
                            );
                        });
                    }
                    ExecutorMessage::Shutdown { .. } => break,
                    _ => {}
                }
            }
        });
        attached
    }
    /// Answer an offer in the executor link handler's order: claim, then bind
    /// the request identity. A refused claim has bound nothing, and a claim
    /// whose identity is already live here gives its capacity back without
    /// touching the binding, which belongs to whatever already holds it.
    pub fn answer_offer(
        pool: &ExecutorPool,
        entry_id: String,
        summary: &OfferSummary,
    ) -> ExecutorMessage {
        match pool.try_claim(&entry_id, summary) {
            Ok(()) if pool.bind_request_identity(&summary.request_id) => {
                ExecutorMessage::Claim { entry_id }
            }
            Ok(()) => {
                pool.release_claim(&entry_id);
                cairn_exec::AdmissionRefusal::new(
                    DeclineReason::Constraint,
                    Some("this machine already holds that request identity".into()),
                )
                .into_decline(entry_id)
            }
            Err(refusal) => refusal.into_decline(entry_id),
        }
    }
}
use attached::attached_orchestrator;
