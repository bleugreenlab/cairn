use super::*;

fn notice_for(kind: NoticeKind, resident_kind: ResidentProcessKind) -> OwnerNotice {
    OwnerNotice {
        executor_id: "id-fedora".into(),
        name: "fedora".into(),
        build_id: "build-new".into(),
        operation_id: "turn-1".into(),
        resident: Resident {
            key: "process:cell-1/terminal:lab/1".into(),
            label: "terminal `lab` of proj/1".into(),
            address: super::super::rollout::ResidentAddress {
                process_key: "terminal:lab".into(),
                kind: Some(resident_kind),
                holder: Some(ResidencyHolder::Job {
                    job_id: "job-thread".into(),
                }),
                owner: None,
                project_id: None,
                selector: None,
            },
        },
        kind,
    }
}

async fn owner_with_a_terminal(
    name: &str,
) -> (
    Orchestrator,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
) {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    let temp = tempfile::tempdir().unwrap().keep();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
    db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread-1','proj-1','general','active','none',1,1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-thread','thread-1','proj-1','thread','thread','idle',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-1','proj-1','job-thread','live',1,1);
             INSERT INTO sessions (id, job_id, backend, status, created_at, updated_at)
               VALUES ('sess-1','job-thread','claude','open',1,1);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES ('turn-1','sess-1','run-1','job-thread',1,'yielded',1,1);
             INSERT INTO job_terminals (id, job_id, session_id, command, status, created_at, slug, residency_holder)
               VALUES ('t-1','job-thread','terminal:lab','./prove','running',1,'lab','job:job-thread');",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    (orch, db)
}

async fn park(db: &cairn_core_base::storage::LocalDb, id: &str, batch: Option<&str>) {
    use cairn_core::runs::durable_suspend::Condition;
    let condition = Condition::Terminal {
        uri: "cairn://p/proj/t/thread/terminal/lab".into(),
        slug: "lab".into(),
        owner: Some(cairn_core::execution::terminal_refs::TerminalOwner::Job {
            job_id: "job-thread".into(),
        }),
        on: cairn_core::runs::batches::types::TerminalWaitEvent::Output,
        phrase: Some("PROVED".into()),
    };
    let insert = |id: String, json: String, kind: &'static str| async move {
        db.execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,created_at)
                 VALUES(?1,'job-thread','run-1','sess-1','turn-1',?1,?2,?3,'pending',1)",
                cairn_db::turso::params![id, json, kind],
            )
            .await
            .unwrap();
    };
    insert(
        id.to_string(),
        serde_json::to_string(&condition).unwrap(),
        condition.kind(),
    )
    .await;
    if let Some(batch) = batch {
        insert(
            batch.to_string(),
            r#"{"kind":"run_batch","request_id":"req","commits":false,"label":"cargo test"}"#
                .into(),
            "run_batch",
        )
        .await;
    }
}

async fn wait_row(db: &cairn_core_base::storage::LocalDb, id: &str) -> (String, Option<String>) {
    db.query_one(
        "SELECT state, resolution_json FROM agent_waits WHERE id = ?1",
        cairn_db::turso::params![id.to_string()],
        |row| Ok((row.text(0)?, row.opt_text(1)?)),
    )
    .await
    .unwrap()
}

fn announced_at(at: u64) -> OwnerNotice {
    notice_for(
        NoticeKind::Announced {
            restart_no_earlier_than_unix_ms: at,
            commands_in_flight: 0,
        },
        ResidentProcessKind::Terminal { slug: "lab".into() },
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cycling_notice_ends_the_owners_parked_terminal_wait_with_the_notice() {
    let (orch, db) = owner_with_a_terminal("self-update-ends-wait").await;
    park(&db, "wait-1", None).await;
    let at = 1_800_000_000_000 + 5 * 60_000;

    assert_eq!(
        deliver_owner_notice(&orch, &announced_at(at), 7).await,
        ResidentNotice::Told { at_unix_ms: 7 }
    );
    let (state, answer) = wait_row(&db, "wait-1").await;
    assert_ne!(state, "pending", "the wait is ended, not left parked");
    let answer = answer.unwrap();

    let ending = notice_for(
        NoticeKind::Ending,
        ResidentProcessKind::Terminal { slug: "lab".into() },
    );
    deliver_owner_notice(&orch, &ending, 8).await;
    assert_eq!(
        wait_row(&db, "wait-1").await.1.as_deref(),
        Some(answer.as_str()),
        "an answered wait is never answered again"
    );

    let urgency: Option<String> = db
        .query_one(
            "SELECT urgency FROM messages WHERE id = ?1",
            cairn_db::turso::params![
                cairn_core::messages::delivery::system_direct_once_message_id(&format!(
                    "self-update:turn-1:{}:announced",
                    announced_at(at).resident.key
                ))
            ],
            |row| row.opt_text(0),
        )
        .await
        .unwrap();
    assert_eq!(urgency.as_deref(), Some("steer"));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ending_notice_ends_a_wait_armed_after_the_announcement() {
    let (orch, db) = owner_with_a_terminal("self-update-ending-wait").await;
    deliver_owner_notice(&orch, &announced_at(1_800_000_300_000), 7).await;
    park(&db, "wait-late", None).await;

    let ending = notice_for(
        NoticeKind::Ending,
        ResidentProcessKind::Terminal { slug: "lab".into() },
    );
    deliver_owner_notice(&orch, &ending, 8).await;
    let (state, answer) = wait_row(&db, "wait-late").await;
    assert_ne!(state, "pending");
    answer.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cycling_notice_never_resumes_a_turn_with_work_in_flight() {
    let (orch, db) = owner_with_a_terminal("self-update-work-in-flight").await;
    park(&db, "wait-1", Some("batch-1")).await;

    assert_eq!(
        deliver_owner_notice(&orch, &announced_at(1_800_000_300_000), 7).await,
        ResidentNotice::Told { at_unix_ms: 7 }
    );
    assert_eq!(wait_row(&db, "wait-1").await.0, "pending");
    assert_eq!(wait_row(&db, "batch-1").await.0, "pending");
}

#[tokio::test]
async fn an_owner_is_told_each_notice_once() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("self-update-notices").await);
    db.execute_script(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread-1','proj-1','general','active','none',1,1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-thread','thread-1','proj-1','thread','thread','idle',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-1','proj-1','job-thread','live',1,1);
             INSERT INTO job_terminals (id, job_id, session_id, command, title, status, created_at, slug, residency_holder)
               VALUES ('t-1','job-thread','terminal:lab','','Shell','running',1,'lab','job:job-thread');",
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db.clone(), search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    let terminal = ResidentProcessKind::Terminal { slug: "lab".into() };
    let announced = notice_for(
        NoticeKind::Announced {
            restart_no_earlier_than_unix_ms: 1,
            commands_in_flight: 0,
        },
        terminal.clone(),
    );
    let ending = notice_for(NoticeKind::Ending, terminal.clone());

    for _ in 0..2 {
        assert_eq!(
            deliver_owner_notice(&orch, &announced, 7).await,
            ResidentNotice::Told { at_unix_ms: 7 }
        );
    }
    assert_eq!(
        deliver_owner_notice(&orch, &ending, 8).await,
        ResidentNotice::Told { at_unix_ms: 8 }
    );
    let delivered = |key: &str| {
        let id = cairn_core::messages::delivery::system_direct_once_message_id(key);
        let db = db.clone();
        async move {
            db.query_one(
                    "SELECT COUNT(*) FROM message_recipients WHERE message_id = ?1 AND recipient_run_id = 'run-1'",
                    cairn_db::turso::params![id.as_str()],
                    |row| row.i64(0),
                )
                .await
                .unwrap()
        }
    };
    assert_eq!(
        delivered("self-update:turn-1:process:cell-1/terminal:lab/1:announced").await,
        1
    );
    assert_eq!(
        delivered("self-update:turn-1:process:cell-1/terminal:lab/1:ending").await,
        1
    );

    db.execute_script("UPDATE jobs SET branch = 'agent/proj-1-builder-0' WHERE id = 'job-thread';")
        .await
        .unwrap();
    let mut dev = notice_for(
        NoticeKind::Ending,
        ResidentProcessKind::DevInstance {
            source_terminal_session_id: None,
        },
    );
    dev.resident.key = "process:cell-2/dev/1".into();
    dev.resident.address.process_key = "dev".into();
    dev.resident.address.holder = Some(ResidencyHolder::DevInstance {
        instance_id: "inst-1".into(),
    });
    dev.resident.address.owner = Some(cairn_common::executor_protocol::CellOwnerRef {
        project_id: "proj-1".into(),
        project_key: Some("proj".into()),
        issue_number: Some(1),
        job_id: None,
        execution_seq: None,
        node_kind: Some("builder".into()),
    });
    dev.resident.address.project_id = Some("proj-1".into());
    dev.resident.address.selector = Some("agent/proj-1-builder-0".into());
    assert_eq!(
        deliver_owner_notice(&orch, &dev, 10).await,
        ResidentNotice::Told { at_unix_ms: 10 }
    );
    assert_eq!(
        delivered("self-update:turn-1:process:cell-2/dev/1:ending").await,
        1
    );

    let mut orphan = notice_for(NoticeKind::Ending, terminal);
    orphan.resident.address.holder = Some(ResidencyHolder::ProjectTerminals {
        project_id: "proj-1".into(),
    });
    orphan.resident.address.process_key = "terminal:nobody".into();
    assert_eq!(
        deliver_owner_notice(&orch, &orphan, 9).await,
        ResidentNotice::OwnerNotFound
    );
}

#[tokio::test]
async fn rollout_cannot_open_an_uninitialized_fleet_projection() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::LocalDb;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("startup.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db, search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    {
        let mut projection = orch.fleet.drain_projection.lock().unwrap();
        projection.initialized = false;
        projection.initialization_error = None;
    }
    assert!(orch.fleet.drain_initialization_error().is_none());
    assert!(advance(&orch, 1_700_000_000_000).is_err());
    assert!(!orch.fleet.drain_projection_initialized());
    assert!(!temp.path().join("settings.yaml").exists());
}

#[tokio::test]
async fn a_stable_pass_writes_and_publishes_nothing() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::LocalDb;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(
        LocalDb::open_migrated_for_test(temp.path().join("stable.db"))
            .await
            .unwrap(),
    );
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(db, search)),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    let settings = temp.path().join("settings.yaml");
    let revision = || {
        orch.fleet
            .drain_projection
            .lock()
            .unwrap()
            .view("remote-id")
            .machine_revision
    };

    persist_required_for_test(&orch, &desired("build-a"), 1).unwrap();
    let first = revision();
    assert_eq!(orch.fleet.owned_drain_records("remote-id").len(), 1);
    let committed = std::fs::read_to_string(&settings).unwrap();

    std::fs::write(&settings, "buildSlots: [not, a, fleet").unwrap();
    persist_required_for_test(&orch, &desired("build-a"), 2).unwrap();
    persist_required_for_test(&orch, &desired("build-a"), 3).unwrap();
    assert_eq!(
        std::fs::read_to_string(&settings).unwrap(),
        "buildSlots: [not, a, fleet"
    );
    assert_eq!(revision(), first);
    assert!(persist_required_for_test(&orch, &desired("build-b"), 4).is_err());

    std::fs::write(&settings, committed).unwrap();
    persist_required_for_test(&orch, &desired("build-b"), 5).unwrap();
    assert!(revision() > first);
    let records = orch.fleet.owned_drain_records("remote-id");
    assert_eq!(records.len(), 1);
    assert!(records[0].reason.contains("build-b"));

    persist_required_for_test(&orch, &[], 6).unwrap();
    assert!(orch.fleet.owned_drain_records("remote-id").is_empty());
    assert!(orch
        .fleet
        .self_update_runtime
        .tokens
        .lock()
        .unwrap()
        .is_empty());
}

#[test]
fn exactness_requires_every_token_committed_and_no_orphan() {
    let principal = principal();
    let mut config = FleetConfig::default();
    let tokens = apply_required_drains(
        &mut config,
        &desired("build-a"),
        "boot",
        &principal,
        1,
        &HashMap::new(),
    )
    .unwrap();
    let records = |config: &FleetConfig| -> HashMap<_, _> {
        config.drain_records_executor_ids().into_iter().collect()
    };
    let exact = |config: &FleetConfig, required: &[SelfUpdateDrain], tokens: &HashMap<_, _>| {
        holds_exact(&records(config), required, "boot", &principal, tokens)
    };
    assert!(exact(&config, &desired("build-a"), &tokens));
    assert!(!exact(&config, &desired("build-b"), &tokens));
    assert!(!exact(&config, &[], &tokens));
    assert!(!exact(&config, &desired("build-a"), &HashMap::new()));
    assert!(!holds_exact(
        &records(&config),
        &desired("build-a"),
        "boot",
        &PrincipalRef::Machine {
            device_id: "other".into()
        },
        &tokens
    ));
    assert!(!exact(&config, &[], &HashMap::new()));

    let mut orphaned = config.clone();
    let mut context = tokens["remote-id"].context.clone();
    context.operation_id = "stale-turn".into();
    context.turn_id = "stale-turn".into();
    orphaned
        .drains
        .impose_runtime("other-id", context, &principal, "stale", &[], 2)
        .unwrap();
    assert!(!exact(&orphaned, &desired("build-a"), &tokens));

    let mut lost = config.clone();
    lost.drains.release_runtime(&tokens["remote-id"]).unwrap();
    assert!(!exact(&lost, &desired("build-a"), &tokens));
    let mut shared = config.clone();
    shared
        .drains
        .impose_thread("remote-id", "thread-a", &principal, "maintenance", &[], 3)
        .unwrap();
    apply_required_drains(
        &mut shared,
        &desired("build-a"),
        "prior-boot",
        &principal,
        4,
        &HashMap::new(),
    )
    .unwrap();
    assert!(exact(&shared, &desired("build-a"), &tokens));
}

fn principal() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "runner".into(),
    }
}

fn desired(build: &str) -> Vec<SelfUpdateDrain> {
    vec![SelfUpdateDrain {
        executor_id: "remote-id".into(),
        operation_id: "turn".into(),
        build_id: build.into(),
    }]
}

#[test]
fn retries_are_stable_and_release_preserves_other_owners() {
    let mut config = FleetConfig::default();
    let principal = principal();
    config
        .drains
        .impose_thread("remote-id", "thread-a", &principal, "maintenance", &[], 1)
        .unwrap();
    let tokens = apply_required_drains(
        &mut config,
        &desired("build-a"),
        "boot",
        &principal,
        2,
        &HashMap::new(),
    )
    .unwrap();
    let revision = config.drains.machine_revision("remote-id");
    let retry = apply_required_drains(
        &mut config,
        &desired("build-a"),
        "boot",
        &principal,
        3,
        &tokens,
    )
    .unwrap();
    assert_eq!(tokens, retry);
    assert_eq!(config.drains.machine_revision("remote-id"), revision);
    let retargeted = apply_required_drains(
        &mut config,
        &desired("build-b"),
        "boot",
        &principal,
        4,
        &tokens,
    )
    .unwrap();
    assert!(retargeted["remote-id"].generation > tokens["remote-id"].generation);
    assert!(!config.drains.release_runtime(&tokens["remote-id"]).unwrap());
    apply_required_drains(&mut config, &[], "boot", &principal, 5, &retargeted).unwrap();
    let remaining = config.drains.records("remote-id");
    assert_eq!(remaining.len(), 1);
    assert!(
        matches!(&remaining[0].owner, DrainOwner::Thread { thread_id } if thread_id == "thread-a")
    );
}

#[test]
fn a_replaced_runtime_record_is_neither_released_nor_overwritten() {
    let mut config = FleetConfig::default();
    let principal = principal();
    let tokens = apply_required_drains(
        &mut config,
        &desired("build-a"),
        "boot",
        &principal,
        1,
        &HashMap::new(),
    )
    .unwrap();
    let replacement = config
        .drains
        .impose_runtime(
            "remote-id",
            tokens["remote-id"].context.clone(),
            &principal,
            "replacement reason",
            &[],
            2,
        )
        .unwrap();
    let before = config.drains.clone();
    assert!(apply_required_drains(&mut config, &[], "boot", &principal, 3, &tokens).is_err());
    assert_eq!(config.drains, before);
    assert!(apply_required_drains(
        &mut config,
        &desired("build-a"),
        "boot",
        &principal,
        4,
        &tokens
    )
    .is_err());
    assert_eq!(
        config.drains.records("remote-id")[0].generation,
        replacement.generation
    );
}

#[test]
fn startup_recovers_only_prior_boot_self_update_tokens() {
    let mut config = FleetConfig::default();
    let principal = principal();
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let old = apply_required_drains(
        &mut config,
        &desired("build-a"),
        "prior-boot",
        &principal,
        1,
        &HashMap::new(),
    )
    .unwrap();
    let mut quiesce_context = old["remote-id"].context.clone();
    quiesce_context.kind = RuntimeDrainKind::Quiesce;
    let quiesce = config
        .drains
        .impose_runtime("remote-id", quiesce_context, &principal, "quiesce", &[], 2)
        .unwrap();
    config
        .drains
        .impose_operator("remote-id", &principal, "operator maintenance", &[], 3)
        .unwrap();
    let mut current = old["remote-id"].context.clone();
    current.runner_boot_id = fleet.self_update_runtime.boot_id.clone();
    current.operation_id = "current-turn".into();
    current.turn_id = "current-turn".into();
    let current = config
        .drains
        .impose_runtime(
            "remote-id",
            current,
            &principal,
            "current self-update",
            &[],
            4,
        )
        .unwrap();
    cairn_fleet::self_update::recover_orphans(&mut config, &fleet.self_update_runtime.boot_id)
        .unwrap();
    let remaining = config.drains.records("remote-id");
    assert_eq!(remaining.len(), 3);
    assert!(!remaining
        .iter()
        .any(|record| record.generation == old["remote-id"].generation));
    assert!(remaining
        .iter()
        .any(|record| record.generation == quiesce.generation));
    assert!(remaining
        .iter()
        .any(|record| record.generation == current.generation));
    let revision = config.drains.machine_revision("remote-id");
    cairn_fleet::self_update::recover_orphans(&mut config, &fleet.self_update_runtime.boot_id)
        .unwrap();
    assert_eq!(config.drains.machine_revision("remote-id"), revision);
}
