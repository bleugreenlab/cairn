use super::*;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

#[test]
fn a_removed_macs_report_names_the_launch_daemon_root_must_remove() {
    let mac = RemoteExecutorConfig {
        host: "bgsrv-mac".into(),
        ssh_user: "cairnrelease".into(),
        platform: RemotePlatform::DarwinArm64,
        binary_path: "/Users/cairnrelease/.local/bin/cairn-exec".into(),
        cairn_home: "/Users/cairnrelease/.cairn-exec".into(),
        executor_id: "cairn-release-mac".into(),
        device_id: "cairn-release-mac-device".into(),
        display_name: "cairn-release-mac".into(),
        project_ids: Vec::new(),
        bootstrapped_at_unix_ms: None,
        legacy_retired_at_unix_ms: None,
        legacy_tunnel_port: None,
        extra_ssh_args: Vec::new(),
    };
    let left = LeftOnHost::after_removal(&mac);
    let command =
        "sudo scripts/setup-self-hosted-runner-macos.sh --remove-executor-daemon-user cairnrelease";
    assert_eq!(left.retained_registration.as_deref(), Some(command));
    assert!(left.summary.contains(command), "{}", left.summary);
    assert!(
        left.service
            .contains("LaunchDaemon computer.cairn.exec.cairnrelease"),
        "{}",
        left.service
    );

    let windows = LeftOnHost::left_enrolled(&RemoteExecutorConfig {
        platform: RemotePlatform::WindowsX86_64,
        ..mac.clone()
    });
    assert!(windows
        .retained_registration
        .as_deref()
        .unwrap()
        .contains("Scheduled Task"));
    assert!(windows.summary.contains("remains enrolled"));
    assert!(!windows.summary.contains("revoked"));
    assert!(!windows.manual_steps.is_empty());
    let linux = LeftOnHost::after_removal(&RemoteExecutorConfig {
        platform: RemotePlatform::LinuxX86_64,
        ..mac
    });
    assert_eq!(linux.retained_registration, None);
    assert!(!linux.summary.contains("LaunchDaemon"));
}

async fn test_orchestrator(config_dir: &std::path::Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("management.db"))
        .await
        .unwrap();
    let search =
        std::sync::Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        std::sync::Arc::new(DbState::new(std::sync::Arc::new(local), search)),
        std::sync::Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    orch
}

#[tokio::test]
async fn a_renamed_machine_answers_only_to_its_enrolled_name() {
    use cairn_common::executor_protocol::{
        ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
    };
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let mut remote = drain_remote_config();
    remote.host = "fedora".into();
    remote.executor_id = "fedora".into();
    remote.device_id = "fedora-device".into();
    remote.display_name = "bginf-halo".into();
    mutate_fleet(&orch, |config| {
        config
            .remote_executors
            .insert("fedora".into(), remote.clone());
        Ok(())
    })
    .unwrap();
    orch.fleet
        .declare_enrolled_remote("fedora", "bginf-halo", "linux", "x86_64");
    let advertisement = ExecutorAdvertisement {
        identity: ExecutorIdentity {
            device_id: "fedora-device".into(),
            executor_id: "fedora".into(),
            display_name: "fedora".into(),
        },
        capabilities: ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
            os: "linux".into(),
            arch: "x86_64".into(),
            logical_cores: 32,
            concurrency_capacity: None,
            toolchains: Vec::new(),
            projects_served: Vec::new(),
            disk_budget_bytes: None,
            memory_budget_bytes: None,
            sandbox: None,
            toolchain_detection: None,
            build_prerequisites: None,
            containment: None,
            page_call_programs: None,
            github_credential: None,
            publish_isolation: None,
            windows_isolation: None,
            machine_services: Vec::new(),
            credential_floor_service_residents: false,
            resident_output_end: false,
            terminal_command_hold: false,
            service_recovery: false,
            service_bounds: None,
            command_cgroups: None,
            fence_unavailable: None,
            isolated_bucket_projections: false,
            memory_limited_cargo_jobs: false,
            node: None,
        },
        current_load: 0,
        observed_at_unix_ms: 0,
        liveness_observed_at_unix_ms: None,
        facts_stale_refresh_blocked: None,
        last_refresh: None,
        node_scratches: Vec::new(),
    };
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet
        .attach_advertised_executor(
            cairn_core::internal::fleet::ExecutorHello::current(advertisement),
            sender,
            false,
        )
        .unwrap();

    assert_eq!(
        orch.fleet.executor_public_name("fedora"),
        Some("bginf-halo".to_string())
    );
    assert_eq!(orch.fleet.executor_ids_named("bginf-halo"), ["fedora"]);
    assert!(
        orch.fleet.executor_ids_named("fedora").is_empty(),
        "the machine's own label is not a second address"
    );

    orch.fleet
        .declare_enrolled_remote("fedora", "fedora", "linux", "x86_64");
    assert_eq!(orch.fleet.executor_ids_named("fedora"), ["fedora"]);
    assert!(orch.fleet.executor_ids_named("bginf-halo").is_empty());
}

#[test]
fn drain_timestamps_are_checked_unix_milliseconds() {
    assert_eq!(
        drain_timestamp_ms(1_700_000_001).unwrap(),
        1_700_000_001_000
    );
    assert_eq!(drain_timestamp_ms(0).unwrap(), 0);
    assert!(drain_timestamp_ms(-1).is_err());
    assert!(drain_timestamp_ms(i64::MAX).is_err());
}

fn drain_test_operator(device_id: &str, credential: &str) -> Result<ProvenOperator, String> {
    use cairn_common::identity::*;
    let principal = PrincipalRef::Machine {
        device_id: device_id.into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new(credential).unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: device_id.into(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    ProvenOperator::from_appearance(
        AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap(),
    )
}

async fn seed_drain_threads(orch: &Orchestrator) {
    orch.db.local.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('dw','Drain tests',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('dp','dw','Drain tests','drains','/tmp/drains',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('ta','dp','alpha','active','none',1,1),('tb','dp','beta','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,agent_config_id,status,created_at,updated_at,uri_segment) VALUES('ja','ta','dp','thread','thread','running',1,1,'thread'),('jb','tb','dp','thread','thread','running',1,1,'thread');
             INSERT INTO jobs(id,parent_job_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('child','ja','dp','task','running',1,1,'child'),('grandchild','child','dp','task','running',1,1,'grandchild');
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('ra','dp','ja','live',1,1),('rb','dp','jb','live',1,1);"
        ).await.unwrap();
}

fn drain_request(run: &str) -> cairn_common::protocol::CallbackRequest {
    cairn_common::protocol::CallbackRequest {
        run_id: Some(run.into()),
        tool: "write".into(),
        payload: serde_json::json!({"owner":"operator","threadId":"tb"}),
        ..Default::default()
    }
}

#[test]
fn trusted_drains_ordinary_runner_credential_is_not_operator_authority() {
    assert!(drain_test_operator("desktop", "desktop_operator_credential").is_ok());
    assert!(drain_test_operator("desktop", "runner_session_token").is_err());
    assert!(drain_reason(Some("  ")).is_err());
}

#[tokio::test]
async fn trusted_drains_thread_clear_preserves_operator_and_other_thread() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    set_operator_drain(&orch, "local", true, None, None, &operator)
        .await
        .unwrap();
    set_thread_drain(
        &orch,
        "local",
        true,
        Some("alpha hold"),
        &[],
        &drain_request("ra"),
    )
    .await
    .unwrap();
    set_thread_drain(
        &orch,
        "local",
        true,
        Some("beta hold"),
        &[],
        &drain_request("rb"),
    )
    .await
    .unwrap();
    let cleared = set_thread_drain(&orch, "local", false, None, &[], &drain_request("ra"))
        .await
        .unwrap();
    assert!(cleared.enabled);
    assert_eq!(cleared.remaining_records.len(), 2);
    assert_eq!(cleared.changed_records.len(), 1);
    assert!(cleared
        .remaining_records
        .iter()
        .any(|record| record.owner == cairn_config::drain::DrainOwner::Operator));
    assert!(cleared.remaining_records.iter().any(|record| record.owner
        == cairn_config::drain::DrainOwner::Thread {
            thread_id: "tb".into()
        }));
    set_operator_drain(&orch, "local", false, None, None, &operator)
        .await
        .unwrap_err();
    let stranger =
        drain_test_operator("different-operator", "desktop_operator_credential").unwrap();
    assert!(
        set_operator_drain(&orch, "local", true, Some("takeover"), None, &stranger)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn trusted_drains_ancestry_is_nearest_and_unattributed_calls_refuse() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    assert_eq!(
        owning_drain_thread(&orch.db.local, "grandchild")
            .await
            .unwrap(),
        "ta"
    );
    orch.db
        .local
        .execute(
            "UPDATE jobs SET parent_job_id='grandchild',thread_id=NULL WHERE id='ja'",
            (),
        )
        .await
        .unwrap();
    assert!(owning_drain_thread(&orch.db.local, "grandchild")
        .await
        .unwrap_err()
        .contains("cyclic"));
    assert!(thread_drain_actor(&orch, &Default::default())
        .await
        .is_err());
    let mut instrument = drain_request("rb");
    instrument.origin = Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal);
    assert!(thread_drain_actor(&orch, &instrument).await.is_err());
    assert!(thread_drain_actor(&orch, &drain_request("not-a-run"))
        .await
        .is_err());
}

#[tokio::test]
async fn trusted_drains_issue_ancestry_resolves_delegated_jobs_and_refuses_parentless_or_cycles() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    orch.db.local.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('parent-issue','dp',1,'Parent','active','ta',1,1);
             INSERT INTO issues(id,project_id,number,title,status,parent_issue_id,created_at,updated_at) VALUES('nested-issue','dp',2,'Nested','active','parent-issue',1,1);
             INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at) VALUES('issue-job','dp','nested-issue','builder','running',1,1);
             INSERT INTO jobs(id,project_id,parent_job_id,node_name,status,created_at,updated_at) VALUES('issue-task','dp','issue-job','task','running',1,1),('ownerless','dp',NULL,'builder','running',1,1);"
        ).await.unwrap();
    assert_eq!(
        owning_drain_thread(&orch.db.local, "issue-task")
            .await
            .unwrap(),
        "ta"
    );
    assert!(owning_drain_thread(&orch.db.local, "ownerless")
        .await
        .is_err());
    orch.db.local.execute("UPDATE issues SET parent_thread_id=NULL,parent_issue_id='nested-issue' WHERE id='parent-issue'", ()).await.unwrap();
    assert!(owning_drain_thread(&orch.db.local, "issue-task")
        .await
        .unwrap_err()
        .contains("cyclic issue"));
}

#[tokio::test]
async fn trusted_drains_runtime_release_is_exact_and_does_not_clear_others() {
    use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    set_operator_drain(&orch, "local", true, Some("operator hold"), None, &operator)
        .await
        .unwrap();
    let context = RuntimeDrainContext {
        kind: RuntimeDrainKind::SelfUpdate,
        operation_id: "update".into(),
        turn_id: "turn".into(),
        runner_boot_id: "boot".into(),
        admission_effect: AdmissionEffect::RefuseNewEnvironments,
    };
    let old =
        impose_runtime_drain(&orch, "local", context.clone(), Some("old runtime reason")).unwrap();
    let current =
        impose_runtime_drain(&orch, "local", context, Some("replacement runtime reason")).unwrap();
    assert!(!release_runtime_drain(&orch, &old).unwrap());
    mutate_fleet(&orch, |config| {
        config.drains.impose_thread(
            super::super::COLOCATED_EXECUTOR_ID,
            "thread",
            operator.principal_for_test(),
            "other hold",
            &[],
            2,
        )
    })
    .unwrap();
    assert!(release_runtime_drain(&orch, &current).unwrap());
    assert!(orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
    assert_eq!(
        cairn_core::config::settings::load_fleet(temp.path())
            .drains
            .records(super::super::COLOCATED_EXECUTOR_ID)
            .len(),
        2
    );
}

fn drain_remote_config() -> RemoteExecutorConfig {
    RemoteExecutorConfig {
        host: "remote-test.invalid".into(),
        ssh_user: "test".into(),
        platform: super::super::RemotePlatform::LinuxX86_64,
        binary_path: "/tmp/cairn-exec".into(),
        cairn_home: "/tmp/cairn-exec-home".into(),
        executor_id: "remote-stable".into(),
        device_id: "old-device".into(),
        display_name: "remote-test".into(),
        project_ids: Vec::new(),
        bootstrapped_at_unix_ms: None,
        legacy_retired_at_unix_ms: None,
        legacy_tunnel_port: None,
        extra_ssh_args: Vec::new(),
    }
}

#[tokio::test]
async fn trusted_drains_removal_ingress_replays_receipt_without_touching_reenrollment() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    let actor = RemovalActor::from(&operator);
    let remote = drain_remote_config();
    let id = remote.executor_id.clone();
    let receipt = mutate_fleet(&orch, |config| {
        config.remote_executors.insert(id.clone(), remote.clone());
        config
            .drains
            .impose_operator(&id, operator.principal_for_test(), "old hold", &[], 1)?;
        let frozen = config.prepare_removal(&id, operator.principal_for_test())?;
        config.apply_removal(RemovalApplication {
            install_id: orch.anon_device_manager.device_id().to_string(),
            operation_id: "exact-removal".into(),
            provenance: operator.provenance_for_test().into(),
            frozen,
        })
    })
    .unwrap();
    mutate_fleet(&orch, |config| {
        let mut replacement = remote.clone();
        replacement.device_id = "replacement-device".into();
        config.remote_executors.insert(id.clone(), replacement);
        config.drains.impose_operator(
            &id,
            operator.principal_for_test(),
            "replacement hold",
            &[],
            2,
        )?;
        Ok(())
    })
    .unwrap();
    let before = cairn_core::config::settings::load_fleet(temp.path());
    let replay = remove(&orch, &id, true, &actor, Some("exact-removal"))
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.receipt, Some(receipt));
    let after = cairn_core::config::settings::load_fleet(temp.path());
    assert_eq!(before.remote_executors, after.remote_executors);
    assert_eq!(before.drains, after.drains);
    assert!(
        remove(&orch, "remote-test", true, &actor, Some("exact-removal"))
            .await
            .is_err(),
        "a mutable public name cannot replay against a replacement"
    );
    assert!(remove(&orch, &id, true, &actor, None)
        .await
        .unwrap_err()
        .contains("operationId"));
    let unproven = RemovalActor::without_clear_authority_for_test(
        operator.principal_for_test().clone(),
        "thread",
    );
    assert!(
        remove(&orch, &id, true, &unproven, Some("unproven-removal"))
            .await
            .unwrap_err()
            .contains("cannot clear drains")
    );
}

fn unproven_local_actor(device_id: &str) -> RemovalActor {
    use cairn_common::identity::*;
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::None,
        None,
        None,
        None,
        None,
        VerificationStrength::new("none").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::LocalInvoke,
        Address::None,
        verification,
        1,
        None,
    )
    .unwrap();
    RemovalActor::unproven(
        AppearanceSnapshot::new(
            PrincipalRef::Machine {
                device_id: device_id.into(),
            },
            evidence,
            vec![],
            None,
        )
        .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn trusted_drains_unproven_removal_never_clears_or_replays_a_clear() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    let unproven = unproven_local_actor("operator");
    assert!(!unproven.is_operator_for_test());
    assert_eq!(unproven.principal_for_test(), operator.principal_for_test());
    let remote = drain_remote_config();
    let id = remote.executor_id.clone();
    let install_id = orch.anon_device_manager.device_id().to_string();
    let apply = |config: &mut FleetConfig, operation: &str| {
        let frozen = config.prepare_removal(&id, operator.principal_for_test())?;
        config.apply_removal(RemovalApplication {
            install_id: install_id.clone(),
            operation_id: operation.into(),
            provenance: operator.provenance_for_test().into(),
            frozen,
        })
    };
    mutate_fleet(&orch, |config| {
        config.remote_executors.insert(id.clone(), remote.clone());
        config
            .drains
            .impose_operator(&id, operator.principal_for_test(), "old hold", &[], 1)?;
        apply(config, "cleared")?;
        config.remote_executors.insert(id.clone(), remote.clone());
        apply(config, "plain")?;
        config.remote_executors.insert(id.clone(), remote.clone());
        config.drains.impose_operator(
            &id,
            operator.principal_for_test(),
            "standing hold",
            &[],
            2,
        )?;
        Ok(())
    })
    .unwrap();

    assert!(remove(&orch, &id, true, &unproven, Some("cleared"))
        .await
        .unwrap_err()
        .contains("unproven replay"));
    let plain = remove(&orch, &id, true, &unproven, Some("plain"))
        .await
        .unwrap();
    assert!(plain.replayed);
    assert!(plain.receipt.unwrap().application.frozen.removed.is_empty());
    assert!(remove(&orch, &id, true, &unproven, Some("fresh"))
        .await
        .unwrap_err()
        .contains("cannot clear drains"));
    let fleet = cairn_core::config::settings::load_fleet(temp.path());
    assert_eq!(fleet.drains.records(&id).len(), 1);
    assert!(!fleet.drains.removal_receipts().contains_key("fresh"));

    let mut other = remote.clone();
    other.executor_id = "remote-other".into();
    other.display_name = "remote-other".into();
    other.device_id = "other-device".into();
    mutate_fleet(&orch, |config| {
        config.remote_executors.insert("remote-other".into(), other);
        Ok(())
    })
    .unwrap();
    assert!(
        remove(&orch, "remote-other", true, &unproven, Some("undrained"))
            .await
            .unwrap_err()
            .contains("remote executors are unavailable on this host")
    );
}

#[tokio::test]
async fn trusted_drains_legacy_clear_preserves_overlapping_operator_record() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join("settings.yaml"),
        "buildSlots:\n  drainedMachines: [local]\n",
    )
    .unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    set_operator_drain(&orch, "local", true, Some("operator hold"), None, &operator)
        .await
        .unwrap();
    let outcome = clear_operator_legacy_drain(&orch, "local", &operator).unwrap();
    assert!(outcome.enabled);
    assert_eq!(outcome.remaining_records.len(), 1);
    assert_eq!(
        outcome.remaining_records[0].owner,
        cairn_config::drain::DrainOwner::Operator
    );
    assert_eq!(
        outcome.changed_records[0].owner,
        cairn_config::drain::DrainOwner::Legacy
    );
}

#[tokio::test]
async fn trusted_drains_operator_lifts_only_their_own_drain_at_the_exact_generation() {
    use cairn_config::drain::DrainOwner;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    let imposed = set_operator_drain(&orch, "local", true, Some("repair"), None, &operator)
        .await
        .unwrap();
    let generation = imposed.changed_records[0].generation;
    assert!(
        set_operator_drain(&orch, "local", true, None, Some(generation), &operator)
            .await
            .unwrap_err()
            .contains("only to lifting")
    );
    set_thread_drain(
        &orch,
        "local",
        true,
        Some("alpha hold"),
        &[],
        &drain_request("ra"),
    )
    .await
    .unwrap();
    let operator_stands = || {
        cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .records(super::super::COLOCATED_EXECUTOR_ID)
            .iter()
            .any(|record| record.owner == DrainOwner::Operator)
    };
    assert!(
        set_operator_drain(&orch, "local", false, None, None, &operator)
            .await
            .unwrap_err()
            .contains("expectedGeneration")
    );
    assert!(
        set_operator_drain(&orch, "local", false, None, Some(generation + 7), &operator)
            .await
            .unwrap_err()
            .contains("refresh")
    );
    let stranger =
        drain_test_operator("different-operator", "desktop_operator_credential").unwrap();
    assert!(
        set_operator_drain(&orch, "local", false, None, Some(generation), &stranger)
            .await
            .unwrap_err()
            .contains("another principal")
    );
    assert!(operator_stands());
    let lifted = set_operator_drain(&orch, "local", false, None, Some(generation), &operator)
        .await
        .unwrap();
    assert!(!operator_stands());
    assert!(lifted.enabled, "the thread's hold still refuses admission");
    assert_eq!(lifted.changed_records.len(), 1);
    assert_eq!(lifted.changed_records[0].owner, DrainOwner::Operator);
    assert_eq!(
        lifted
            .remaining_records
            .iter()
            .map(|record| record.owner.clone())
            .collect::<Vec<_>>(),
        vec![DrainOwner::Thread {
            thread_id: "ta".into()
        }]
    );
    set_thread_drain(&orch, "local", false, None, &[], &drain_request("ra"))
        .await
        .unwrap();
    assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
}

#[tokio::test]
async fn trusted_drains_service_run_cannot_borrow_its_callers_thread() {
    use cairn_fleet::project_services::runs::{DelegatedScope, ServiceRun, ServiceRunRole};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    orch.project_services.runs.insert(
        "ra",
        ServiceRun {
            project_id: "dp".into(),
            project_key: "drains".into(),
            owner: cairn_fleet::project_services::ServiceOwner::Thread {
                id: "ta".into(),
                home: cairn_uri::ThreadHome::top("alpha"),
            },
            service: "test".into(),
            generation: 1,
            lease_service_id: None,
            default_branch: "main".into(),
            role: ServiceRunRole::Delegated {
                caller_kind: cairn_fleet::project_services::protocol::CallerKind::Agent,
                acting_for: "cairn://p/drains/alpha".into(),
                scope: DelegatedScope::Owner {
                    thread: cairn_uri::ThreadHome::top("alpha"),
                },
            },
        },
    );
    assert!(thread_drain_actor(&orch, &drain_request("ra"))
        .await
        .is_err());
}

#[tokio::test]
async fn trusted_drains_failed_parse_does_not_publish_a_new_hold() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    mutate_fleet(&orch, |_| Ok(())).unwrap();
    assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
    std::fs::write(temp.path().join("settings.yaml"), "fleet: [invalid").unwrap();
    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    assert!(
        set_operator_drain(&orch, "local", true, None, None, &operator)
            .await
            .is_err()
    );
    assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
}

#[tokio::test]
async fn memory_diagnostic_resolves_only_registered_run_and_local_generation() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor(sender);
    let selection = MemoryDiagnosticSelection {
        run_id: "not-registered".into(),
        duration_ms: 60_000,
    };
    assert!(resolve_memory_diagnostic(&orch, "local", generation, Some(&selection)).is_err());
    assert!(resolve_memory_diagnostic(&orch, "local", generation + 1, None).is_err());
    if cfg!(debug_assertions) {
        assert!(resolve_memory_diagnostic(&orch, "local", generation, None)
            .unwrap()
            .is_none());
    } else {
        assert!(resolve_memory_diagnostic(&orch, "local", generation, None).is_err());
    }
    orch.fleet.seed_host_for_test("remote", Default::default());
    assert!(resolve_memory_diagnostic(&orch, "remote", 1, None).is_err());
}

#[tokio::test]
async fn profile_activation_tolerates_generation_change_before_live_application() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (first_sender, _first_executor) = tokio::sync::mpsc::unbounded_channel();
    let snapshotted_generation = orch.fleet.attach_executor(first_sender);
    let expected_policy = ExecutorRuntimePolicy {
        cpu_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
            entry: 0.75,
            clear: 0.60,
            ..cairn_common::executor_protocol::StallInstrumentPolicy::CPU_DEFAULT
        },
        ..Default::default()
    };
    orch.fleet.set_desired_executor_runtime_policy(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        expected_policy.clone(),
    );
    let (replacement_sender, mut replacement_executor) = tokio::sync::mpsc::unbounded_channel();
    let replacement_generation = orch.fleet.attach_executor(replacement_sender);
    let ExecutorMessage::RuntimePolicyRequest {
        policy: attached_policy,
        ..
    } = replacement_executor
        .recv()
        .await
        .expect("replacement receives desired policy while attaching")
    else {
        panic!("replacement received an unexpected attach message");
    };
    assert_eq!(attached_policy, expected_policy);
    assert!(matches!(
        replacement_executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));

    let application = apply_profile_runtime_policy(
        &orch,
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        snapshotted_generation,
        expected_policy.clone(),
    );
    let response = async {
        let ExecutorMessage::RuntimePolicyRequest {
            correlation_id,
            policy,
        } = replacement_executor
            .recv()
            .await
            .expect("replacement receives policy")
        else {
            panic!("replacement received an unexpected message");
        };
        assert_eq!(policy, expected_policy);
        orch.fleet.handle_executor_message(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            replacement_generation,
            ExecutorMessage::RuntimePolicyResponse {
                correlation_id,
                result: Ok(policy),
            },
        );
    };
    let (applied, ()) = tokio::join!(application, response);
    let applied = applied.expect("connection churn does not fail durable profile activation");

    assert_eq!(applied, Some(replacement_generation));
    assert!(replacement_generation > snapshotted_generation);
}

#[tokio::test]
async fn a_drain_is_persisted_before_the_machine_is_told() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    seed_drain_threads(&orch).await;
    mutate_fleet(&orch, |_| Ok(())).unwrap();
    let (sender, mut executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));

    let outcome = set_thread_drain(
        &orch,
        cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
        true,
        Some("thread maintenance"),
        &["cairn://p/cairn/6226".into()],
        &drain_request("ra"),
    )
    .await
    .expect("a drain resolves and records");

    assert!(outcome.enabled);
    assert!(
        cairn_core::config::settings::load_fleet(&orch.config_dir)
            .is_machine_drained(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        "the drain has to be on disk, or the next runner does not know about it"
    );
    let records = cairn_core::config::settings::load_fleet(&orch.config_dir)
        .drains
        .records(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID);
    assert_eq!(records[0].reason, "thread maintenance");
    assert_eq!(records[0].refs, ["cairn://p/cairn/6226"]);
    assert_eq!(
        orch.fleet
            .drain_blockers(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID)[0]
            .refs,
        records[0].refs
    );
    assert!(orch
        .fleet
        .is_drained(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID));
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: true, .. })
    ));

    set_thread_drain(
        &orch,
        cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
        false,
        None,
        &[],
        &drain_request("ra"),
    )
    .await
    .expect("clearing a drain resolves");
    assert!(
        !cairn_core::config::settings::load_fleet(&orch.config_dir)
            .is_machine_drained(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        "clearing has to reach disk too, or a cleared machine comes back drained"
    );
}

const FLEET_PROBE: &str = "name: Probe\nruntime: native\nplacement: fleet\ntransport: mcp-stdio\nargs: [serve]\nartifacts:\n  version: 1.0.0\n  prove: [--version]\n  targets:\n    x86_64-unknown-linux-gnu:\n      url: https://example.invalid/probe\n      sha256: eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54\n      size: 10\n      executable: probe\n";

fn install_fleet_pack(config_dir: &std::path::Path) -> tempfile::TempDir {
    let resources = tempfile::tempdir().unwrap();
    let root = resources.path().join("packs/kit");
    std::fs::create_dir_all(root.join("services/probe")).unwrap();
    std::fs::write(
        root.join("cairn-pack.yaml"),
        "id: kit\nname: Kit\nversion: 1.0.0\n",
    )
    .unwrap();
    std::fs::write(root.join("services/probe/service.yaml"), FLEET_PROBE).unwrap();
    cairn_packs::sync_one_pack(
        &cairn_core_base::services::RealGitClient,
        &cairn_core_base::services::RealFileSystem,
        resources.path(),
        config_dir,
        "kit",
    )
    .unwrap();
    resources
}

#[tokio::test]
async fn a_fleet_service_takes_an_override_or_null_and_refuses_an_install() {
    use cairn_config::fleet::{MachineSelection, SetByKind};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let _resources = install_fleet_pack(&orch.config_dir);
    let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
    let operator = || MachineServiceAuthority::Operator(Box::new(test_operator()));
    let row = || cairn_core::config::settings::load_fleet(&orch.config_dir).machine_services;

    plan_machine_services(
        &orch,
        "local",
        &probe_change(Some(MachineSelection::default())),
    )
    .unwrap_err();
    assert!(row().is_empty());

    let summaries = write(&orch, &probe_change(overriding("/opt/probe")), &operator())
        .await
        .unwrap();
    assert_eq!(summaries.len(), 1);
    let held = row().selection(&key, "local").cloned().unwrap();
    assert_eq!(held.override_command(), Some("/opt/probe"));
    assert_eq!(held.set_by.unwrap().kind, SetByKind::Operator);

    let reduction = MachineServiceAuthority::Reduction(ReductionActor::Agent {
        node_uri: "cairn://p/cairn/1/1/builder".to_string(),
    });
    assert_eq!(
        write(&orch, &probe_change(None), &reduction).await.unwrap(),
        ["cleared kit/probe's override on local; it runs the pack's artifact"]
    );
    assert!(row().is_empty());

    write(&orch, &probe_change(overriding("/opt/probe")), &operator())
        .await
        .unwrap();
    cairn_core::config::machine_services::delete_pack_service(&orch, "kit", "probe").unwrap();
    assert!(row().is_empty(), "removing the item clears its overrides");
}

fn test_operator() -> ProvenOperator {
    drain_test_operator("device-1", "desktop_operator_credential").unwrap()
}

fn probe_change(selection: Option<cairn_config::fleet::MachineSelection>) -> MachineServiceChanges {
    MachineServiceChanges::from([("kit/probe".to_string(), selection)])
}

fn overriding(command: &str) -> Option<cairn_config::fleet::MachineSelection> {
    Some(cairn_config::fleet::MachineSelection::overriding(command))
}

async fn write(
    orch: &Orchestrator,
    changes: &MachineServiceChanges,
    authority: &MachineServiceAuthority,
) -> Result<Vec<String>, String> {
    let plan = plan_machine_services(orch, "local", changes)?;
    set_machine_services(orch, "local", changes, authority, &plan).await
}

#[test]
fn a_change_is_classified_against_the_row_whoever_set_it() {
    use cairn_config::fleet::{MachineSelection, SetBy, SetByKind};
    let artifact = MachineSelection::default();
    let mut attributed = MachineSelection::overriding("/opt/a");
    attributed.set_by = Some(SetBy {
        kind: SetByKind::Operator,
        principal: "op".to_string(),
        node_uri: None,
        approval: None,
        at_unix_ms: 1,
    });
    let a = MachineSelection::overriding("/opt/a");
    let b = MachineSelection::overriding("/opt/b");
    let classify = |wanted, held, fleet| classify_change(wanted, held, fleet, "kit/probe 1.0");
    assert_eq!(
        classify(Some(&artifact), None, false),
        MachineServiceChange::SelectArtifact {
            program: "kit/probe 1.0".to_string()
        }
    );
    assert_eq!(
        classify(Some(&a), None, false),
        MachineServiceChange::SelectOverride {
            command: "/opt/a".to_string()
        }
    );
    assert_eq!(
        classify(Some(&b), Some(&attributed), false),
        MachineServiceChange::SelectOverride {
            command: "/opt/b".to_string()
        },
        "changing one override to another is a new selection"
    );
    assert_eq!(
        classify(Some(&a), Some(&attributed), false),
        MachineServiceChange::Unchanged,
        "re-sending what runs is unchanged whoever chose it"
    );
    assert_eq!(
        classify(Some(&artifact), Some(&attributed), false),
        MachineServiceChange::ClearOverride {
            command: "/opt/a".to_string()
        }
    );
    assert_eq!(
        classify(None, Some(&attributed), false),
        MachineServiceChange::Unselect
    );
    assert_eq!(
        classify(None, Some(&attributed), true),
        MachineServiceChange::ClearOverride {
            command: "/opt/a".to_string()
        }
    );
    assert_eq!(classify(None, None, false), MachineServiceChange::Unchanged);
    for (change, widens) in [
        (classify(Some(&artifact), None, false), true),
        (classify(Some(&a), None, false), true),
        (classify(Some(&artifact), Some(&attributed), false), false),
        (classify(None, Some(&attributed), false), false),
        (classify(Some(&a), Some(&attributed), false), false),
    ] {
        assert_eq!(change.widens(), widens, "{change:?}");
    }
}

#[tokio::test]
async fn only_an_authority_that_may_widen_selects_and_the_row_names_who_did() {
    use cairn_config::fleet::{SetBy, SetByKind};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let _resources = install_fleet_pack(&orch.config_dir);
    let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
    let row = || cairn_core::config::settings::load_fleet(&orch.config_dir).machine_services;
    let node = "cairn://p/cairn/6097/1/builder".to_string();
    let reduction = MachineServiceAuthority::Reduction(ReductionActor::Agent {
        node_uri: node.clone(),
    });

    write(&orch, &probe_change(overriding("/opt/probe")), &reduction)
        .await
        .unwrap_err();
    assert!(row().is_empty(), "a refusal writes nothing");

    let approved = MachineServiceAuthority::Approved {
        node_uri: node.clone(),
        approval: "grant-7".to_string(),
    };
    write(&orch, &probe_change(overriding("/opt/probe")), &approved)
        .await
        .unwrap();
    let set_by = row()
        .selection(&key, "local")
        .unwrap()
        .set_by
        .clone()
        .unwrap();
    assert_eq!(set_by.kind, SetByKind::Agent);
    assert_eq!(set_by.node_uri.as_deref(), Some(node.as_str()));
    assert_eq!(set_by.approval.as_deref(), Some("grant-7"));

    write(
        &orch,
        &probe_change(overriding("/opt/probe")),
        &MachineServiceAuthority::Operator(Box::new(test_operator())),
    )
    .await
    .unwrap();
    assert_eq!(
        row().selection(&key, "local").unwrap().set_by.as_ref(),
        Some(&set_by)
    );

    let mut forged = cairn_config::fleet::MachineSelection::overriding("/opt/other");
    forged.set_by = Some(SetBy {
        kind: SetByKind::Operator,
        principal: "me".to_string(),
        node_uri: None,
        approval: None,
        at_unix_ms: 1,
    });
    plan_machine_services(&orch, "local", &probe_change(Some(forged))).unwrap_err();
}

#[tokio::test]
async fn a_plan_that_no_longer_matches_the_row_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let _resources = install_fleet_pack(&orch.config_dir);
    let operator = MachineServiceAuthority::Operator(Box::new(test_operator()));
    write(&orch, &probe_change(overriding("/opt/probe")), &operator)
        .await
        .unwrap();
    let clearing = probe_change(None);
    let judged = plan_machine_services(&orch, "local", &clearing).unwrap();
    assert!(!judged.widens());
    write(&orch, &probe_change(overriding("/opt/other")), &operator)
        .await
        .unwrap();
    set_machine_services(
        &orch,
        "local",
        &clearing,
        &MachineServiceAuthority::Reduction(ReductionActor::Agent {
            node_uri: "cairn://p/cairn/1/1/builder".to_string(),
        }),
        &judged,
    )
    .await
    .unwrap_err();
    let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
    assert_eq!(
        cairn_core::config::settings::load_fleet(&orch.config_dir)
            .machine_services
            .selection(&key, "local")
            .and_then(|selection| selection.override_command().map(str::to_string)),
        Some("/opt/other".to_string())
    );
}

#[tokio::test]
async fn an_override_an_agent_could_rewrite_is_refused_by_name_whoever_asks() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    let _resources = install_fleet_pack(&orch.config_dir);
    let home = cairn_common::paths::cairn_home();
    let at = |rest: &str| home.join(rest).to_string_lossy().into_owned();
    let temp_dir = std::env::temp_dir().join("probe");
    let cases = [
        (at("worktrees/cairn-1/bin/probe"), "a worktree"),
        (at("build-slots/cairn/slot-1/probe"), "a build cell"),
        (
            at("tmp/n922831e5cd6/tree/probe"),
            "a node scratch or residence",
        ),
        (at("tmp/c94c5a8dd531/probe"), "a build cell's scratch"),
        (at("scratch/cairn.1.1.builder/probe"), "a node scratch"),
        (
            temp_dir.to_string_lossy().into_owned(),
            "a temp directory ($TMPDIR)",
        ),
        (
            "/var/folders/k1/xyz/T/probe".to_string(),
            "a temp directory ($TMPDIR)",
        ),
        ("/tmp/probe".to_string(), "a temp directory ($TMPDIR)"),
        (
            "/home/dev/.cairn-exec/build-slots/cairn/slot-2/probe".to_string(),
            "a build cell",
        ),
    ];
    for authority in [
        MachineServiceAuthority::Operator(Box::new(test_operator())),
        MachineServiceAuthority::Approved {
            node_uri: "cairn://p/cairn/1/1/builder".to_string(),
            approval: "grant-1".to_string(),
        },
    ] {
        for (path, place) in &cases {
            let error = write(&orch, &probe_change(overriding(path)), &authority)
                .await
                .unwrap_err();
            assert!(
                error.starts_with(&format!(
                    "Refused: {path} is inside {place}, which agents can write"
                )),
                "{path}: {error}"
            );
        }
    }
    assert!(cairn_core::config::settings::load_fleet(&orch.config_dir)
        .machine_services
        .is_empty());
}

#[cfg(unix)]
#[test]
fn a_symlinked_roots_real_target_is_held_by_that_root() {
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real-app");
    std::fs::create_dir_all(real.join("bin")).unwrap();
    let alias = temp.path().join("alias-app");
    std::os::unix::fs::symlink(&real, &alias).unwrap();
    let target = real
        .canonicalize()
        .unwrap()
        .join("bin/service")
        .to_string_lossy()
        .into_owned();
    let spellings = [target.clone(), target];
    let roots = vec![(
        alias.to_string_lossy().into_owned(),
        "a project checkout".to_string(),
    )];
    assert_eq!(
        place_holding(&spellings, roots, true, false).as_deref(),
        Some("a project checkout")
    );
    assert_ne!(
        place_holding(&spellings, Vec::new(), true, false).as_deref(),
        Some("a project checkout")
    );
}

fn plan_on(
    target: Option<&'static str>,
    fleet: bool,
    change: MachineServiceChange,
) -> MachineServicePlan {
    let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
    MachineServicePlan {
        executor_id: "exec".to_string(),
        device_id: "device".to_string(),
        machine: "lab".to_string(),
        target,
        fleet_keys: if fleet {
            std::collections::BTreeSet::from([key.clone()])
        } else {
            Default::default()
        },
        changes: vec![(key, change)],
    }
}

#[test]
fn the_card_says_what_runs_where_and_what_it_can_read() {
    let command = MachineServiceChange::SelectOverride {
        command: "/opt/probe".to_string(),
    };
    let mac = plan_on(Some("aarch64-apple-darwin"), false, command.clone()).card_summary();
    assert!(
        mac.starts_with("select kit/probe on lab, running /opt/probe."),
        "{mac}"
    );
}

#[tokio::test]
async fn a_machine_service_request_is_bound_to_its_exact_act() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let override_of = |command: &str| {
        plan_on(
            Some("aarch64-apple-darwin"),
            false,
            MachineServiceChange::SelectOverride {
                command: command.to_string(),
            },
        )
    };
    let shown = machine_service_request(&orch, &override_of("/opt/probe"));
    assert!(shown.requires_act_binding());
    assert_eq!(shown.summary, override_of("/opt/probe").card_summary());
    let approval = cairn_common::authorization::AuthorityConstraintSet::for_approval(
        &shown,
        shown.bind_act().as_ref(),
        cairn_common::authorization::AuthorityLifetimeKind::Session,
    )
    .unwrap();
    assert!(approval.covers(&machine_service_request(&orch, &override_of("/opt/probe"))));
    assert!(!approval.covers(&machine_service_request(&orch, &override_of("/opt/other"))));
    let mut renamed = override_of("/opt/probe");
    renamed.machine = "lab-2".to_string();
    assert!(!approval.covers(&machine_service_request(&orch, &renamed)));
}

#[tokio::test]
async fn publish_only_is_never_patched_in_or_out() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);
    set_machine_role(
        &orch,
        cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
        cairn_core::internal::fleet::MachineRole::PublishOnly,
    )
    .unwrap_err();
    mutate_fleet(&orch, |config| {
        config.set_machine_role(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            cairn_core::internal::fleet::MachineRole::PublishOnly,
        );
        Ok(())
    })
    .unwrap();
    set_machine_role(
        &orch,
        cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
        cairn_core::internal::fleet::MachineRole::General,
    )
    .unwrap_err();
    assert_eq!(
        cairn_core::config::settings::load_fleet(&orch.config_dir)
            .machine_role(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        cairn_core::internal::fleet::MachineRole::PublishOnly
    );
}

#[tokio::test]
async fn a_role_is_persisted_and_adopted_from_what_was_persisted() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
    orch.fleet.attach_executor(sender);

    for role in [
        cairn_core::internal::fleet::MachineRole::ExplicitOnly,
        cairn_core::internal::fleet::MachineRole::BuildsOnly,
        cairn_core::internal::fleet::MachineRole::ExplicitOnly,
        cairn_core::internal::fleet::MachineRole::BuildsOnly,
    ] {
        set_machine_role(
            &orch,
            cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
            role,
        )
        .unwrap();
        assert_eq!(
            cairn_core::config::settings::load_fleet(&orch.config_dir)
                .machine_role(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
            role
        );
        assert_eq!(
            orch.fleet
                .live_machine_role_for_test(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
            Some(role)
        );
    }
    let reloaded = cairn_core::config::settings::load_fleet(&orch.config_dir);
    assert_eq!(
        reloaded.machine_role(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        cairn_core::internal::fleet::MachineRole::BuildsOnly,
        "the role has to be on disk, or the next runner does not know about it"
    );
    assert_eq!(
        orch.fleet
            .machine_role(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        cairn_core::internal::fleet::MachineRole::BuildsOnly
    );
    assert!(
        orch.fleet
            .live_machine_role_for_test(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID)
            == Some(cairn_core::internal::fleet::MachineRole::BuildsOnly),
        "the attached entry placement reads is restamped"
    );

    set_machine_role(
        &orch,
        cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME,
        cairn_core::internal::fleet::MachineRole::General,
    )
    .unwrap();
    assert!(cairn_core::config::settings::load_fleet(&orch.config_dir)
        .machine_roles
        .is_empty());
    assert_eq!(
        orch.fleet
            .live_machine_role_for_test(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID),
        Some(cairn_core::internal::fleet::MachineRole::General)
    );
}

#[test]
fn an_enrollment_request_refuses_unknown_keys_and_names_bad_roles() {
    let good = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
        "host": "sp1.local", "sshUser": "dev", "role": "explicitOnly"
    }))
    .unwrap();
    assert_eq!(
        good.role,
        Some(cairn_core::internal::fleet::MachineRole::ExplicitOnly)
    );
    let aliased = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
        "host": "sp1.local", "ssh_user": "dev", "project_keys": ["CAIRN"]
    }))
    .expect("the snake_case aliases the contract advertises decode");
    assert_eq!(aliased.project_keys, Some(vec!["CAIRN".to_string()]));
    let unknown_kind = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
        "host": "fedora", "sshUser": "cairn-publish", "role": "publishOnly",
        "publishKinds": ["desktopRelease", "docs"]
    }))
    .expect_err("an unknown publication kind is refused")
    .to_string();
    for kind in cairn_common::executor_protocol::PublicationKind::ALL {
        assert!(unknown_kind.contains(kind.as_str()), "{unknown_kind}");
    }
}

#[test]
fn publish_kinds_resolve_only_for_a_publisher() {
    use cairn_common::executor_protocol::PublicationKind::DesktopRelease;
    use cairn_core::internal::fleet::MachineRole;
    let defaults = declaration_defaults(&request("fedora"), &FleetConfig::default()).unwrap();
    let with = |role: Option<MachineRole>, kinds: Option<Vec<_>>| {
        resolve_role_and_publish_kinds(
            &EnrollmentRequest {
                role,
                publish_kinds: kinds,
                ..request("fedora")
            },
            &defaults,
        )
    };
    assert_eq!(
        with(Some(MachineRole::PublishOnly), Some(vec![DesktopRelease])),
        Ok((MachineRole::PublishOnly, vec![DesktopRelease]))
    );
    assert_eq!(
        with(Some(MachineRole::PublishOnly), None),
        Ok((MachineRole::PublishOnly, Vec::new())),
        "omitted is the default set"
    );
    assert_eq!(
        with(None, Some(vec![DesktopRelease])),
        Err(cairn_config::fleet::PUBLISH_KINDS_NEED_PUBLISH_ONLY.to_string())
    );
    assert!(with(Some(MachineRole::PublishOnly), Some(Vec::new())).is_err());

    let held = RemoteExecutorDeclaration {
        role: MachineRole::PublishOnly,
        publish_kinds: vec![DesktopRelease],
        ..defaults.clone()
    };
    assert_eq!(
        resolve_role_and_publish_kinds(&request("fedora"), &held),
        Ok((MachineRole::PublishOnly, vec![DesktopRelease])),
        "a re-enrolment that names nothing keeps the kinds held"
    );
}

#[test]
fn a_repeated_enrollment_keeps_the_stored_role() {
    let first = declaration_defaults(&request("sp1.local"), &FleetConfig::default()).unwrap();
    assert_eq!(
        first.role,
        cairn_core::internal::fleet::MachineRole::General
    );
    let mut configured = FleetConfig::default();
    configured.remote_executors.insert(
        first.executor_id.clone(),
        RemoteExecutorConfig {
            host: first.host.clone(),
            ssh_user: first.ssh_user.clone(),
            platform: super::super::RemotePlatform::LinuxArm64,
            binary_path: "/home/dev/.local/bin/cairn-exec".into(),
            cairn_home: "/home/dev/.cairn-exec".into(),
            executor_id: first.executor_id.clone(),
            device_id: first.device_id.clone(),
            display_name: first.display_name.clone(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        },
    );
    configured.set_machine_role(
        &first.executor_id,
        cairn_core::internal::fleet::MachineRole::InferenceOnly,
    );
    let repeated = declaration_defaults(&request("sp1.local"), &configured).unwrap();
    assert_eq!(
        repeated.role,
        cairn_core::internal::fleet::MachineRole::InferenceOnly
    );
}

fn request(host: &str) -> EnrollmentRequest {
    EnrollmentRequest {
        host: host.into(),
        ssh_user: "dev".into(),
        ..EnrollmentRequest::default()
    }
}

#[test]
fn a_second_account_on_an_enrolled_host_derives_its_own_identity() {
    let ordinary = declaration_defaults(&request("fedora"), &FleetConfig::default()).unwrap();
    let mut configured = FleetConfig::default();
    configured.remote_executors.insert(
        ordinary.executor_id.clone(),
        RemoteExecutorConfig {
            host: ordinary.host.clone(),
            ssh_user: ordinary.ssh_user.clone(),
            platform: super::super::RemotePlatform::LinuxX86_64,
            binary_path: "/home/dev/.local/bin/cairn-exec".into(),
            cairn_home: "/home/dev/.cairn-exec".into(),
            executor_id: ordinary.executor_id.clone(),
            device_id: ordinary.device_id.clone(),
            display_name: ordinary.display_name.clone(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        },
    );
    let publisher = declaration_defaults(
        &EnrollmentRequest {
            ssh_user: "cairn-publish".into(),
            ..request("fedora")
        },
        &configured,
    )
    .unwrap();
    assert_eq!(publisher.executor_id, "cairn-publish-fedora");
    assert_eq!(publisher.ssh_user, "cairn-publish");
    assert_eq!(publisher.cairn_home, None, "derived from its own account");
    assert_eq!(publisher.binary_path, None, "derived from its own account");

    let readd = declaration_defaults(&request("fedora"), &configured).unwrap();
    assert_eq!(readd.executor_id, "fedora", "the same account is a re-add");
}

#[test]
fn repeated_minimal_enrollment_reuses_the_persisted_declaration() {
    let first = declaration_defaults(&request("builder.local"), &FleetConfig::default())
        .expect("initial defaults resolve");
    let mut configured = FleetConfig::default();
    configured.remote_executors.insert(
        first.executor_id.clone(),
        RemoteExecutorConfig {
            host: first.host.clone(),
            ssh_user: first.ssh_user.clone(),
            platform: super::super::RemotePlatform::LinuxX86_64,
            binary_path: "/home/dev/.local/bin/cairn-exec".into(),
            cairn_home: "/home/dev/.cairn-exec".into(),
            executor_id: first.executor_id.clone(),
            device_id: first.device_id.clone(),
            display_name: first.display_name.clone(),
            project_ids: first.project_ids.clone(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: first.extra_ssh_args.clone(),
        },
    );

    let repeated = declaration_defaults(&request("builder.local"), &configured)
        .expect("repeated defaults resolve");

    assert_eq!(first.binary_path, None);
    assert_eq!(
        repeated.binary_path.as_deref(),
        Some("/home/dev/.local/bin/cairn-exec")
    );
}

#[tokio::test]
async fn removing_a_displayed_bare_failure_clears_every_fleet_projection() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let operations = orch.fleet.management().operations();
    let operation = operations.start("Build host", "178.156.196.213", "build-host-id");
    operations
        .progress(&operation.id)
        .failed("attach failed", EnrollmentCleanup::Complete);
    orch.fleet
        .declare_enrolled_remote("build-host-id", "Build host", "linux", "x86_64");

    for reference in ["Build host", "178.156.196.213", "build-host-id"] {
        assert_eq!(
            resolve_executor_reference(&orch, reference).unwrap(),
            "build-host-id"
        );
    }

    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    let result = remove(
        &orch,
        "Build host",
        false,
        &RemovalActor::from(&operator),
        Some("clear-failed-enrollment"),
    )
    .await
    .unwrap();

    assert_eq!(result.result.display_name, "Build host");
    assert!(result.result.config.is_none());
    assert!(operations.all().is_empty());
    assert!(orch.fleet.unattached_enrolled_remotes().is_empty());
    assert!(resolve_executor_reference(&orch, "Build host").is_err());
}

fn after_the_window(operations: &EnrollmentOperations) {
    operations.reap_at(
        std::time::Instant::now()
            + ENROLLMENT_OPERATION_ABANDONED_AFTER
            + std::time::Duration::from_secs(1),
    );
}

#[tokio::test]
async fn an_abandoned_enrollment_of_an_unconfigured_machine_is_removable() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let operations = orch.fleet.management().operations().clone();
    let operation = operations.start("sp2", "sp2.local", "sp2-id");
    orch.fleet
        .declare_enrolled_remote("sp2-id", "sp2", "linux", "x86_64");

    let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
    let actor = RemovalActor::from(&operator);
    remove(
        &orch,
        "sp2",
        false,
        &actor,
        Some("clear-abandoned-enrollment"),
    )
    .await
    .expect_err("a live enrollment is not dismissed");
    assert!(!operations.all()[0].phase.is_terminal());
    assert_eq!(operations.all()[0].id, operation.id);

    after_the_window(&operations);
    remove(
        &orch,
        "sp2",
        false,
        &actor,
        Some("clear-abandoned-enrollment"),
    )
    .await
    .expect("an abandoned enrollment is dismissed");
    assert!(operations.all().is_empty());
    assert!(orch.fleet.unattached_enrolled_remotes().is_empty());
}

#[test]
fn every_kind_of_occupancy_refuses_removal_on_its_own() {
    for occupancy in [
        ExecutorOccupancy {
            running: 1,
            ..ExecutorOccupancy::default()
        },
        ExecutorOccupancy {
            queued: 1,
            ..ExecutorOccupancy::default()
        },
        ExecutorOccupancy {
            resident_cells: 1,
            ..ExecutorOccupancy::default()
        },
        ExecutorOccupancy {
            resident_processes: 1,
            ..ExecutorOccupancy::default()
        },
    ] {
        let reading = OccupancyReading {
            occupancy,
            silence_ms: None,
        };
        removal_refusal(reading, "bglab-ub", false)
            .err()
            .unwrap_or_else(|| panic!("{occupancy:?} must refuse removal"));
    }
}

#[test]
fn an_empty_machine_may_be_removed() {
    assert!(removal_refusal(OccupancyReading::default(), "bglab-ub", false).is_ok());
}

#[test]
fn a_fossil_occupancy_is_refused_as_history_and_never_by_pointing_at_drain() {
    removal_refusal(
        OccupancyReading {
            occupancy: ExecutorOccupancy {
                resident_cells: 4,
                resident_processes: 1,
                ..ExecutorOccupancy::default()
            },
            silence_ms: Some(15 * 60 * 1_000),
        },
        "bglab-sp1",
        false,
    )
    .expect_err("a non-empty reading still refuses by default");
}

#[test]
#[allow(clippy::single_element_loop)]
fn an_acknowledged_removal_crosses_any_occupancy() {
    let occupancy = ExecutorOccupancy {
        running: 2,
        queued: 1,
        resident_cells: 5,
        resident_processes: 1,
    };
    for silence_ms in [None] {
        assert!(removal_refusal(
            OccupancyReading {
                occupancy,
                silence_ms
            },
            "bglab-sp1",
            true
        )
        .is_ok());
    }
}

#[test]
fn a_build_root_is_validated_and_marked() {
    use cairn_common::executor_paths::{read_build_root_marker, write_build_root_marker};
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("home").join(".cairn");
    std::fs::create_dir_all(&home).unwrap();
    let volume = temp.path().join("Volumes").join("Builds");

    super::prepare_build_root(&volume, &home).unwrap_err();
    assert!(!volume.exists(), "nothing is created in a volume's place");
    super::prepare_build_root(std::path::Path::new("Builds"), &home).unwrap_err();
    let inside = home.join("elsewhere");
    std::fs::create_dir_all(&inside).unwrap();
    super::prepare_build_root(&inside, &home).unwrap_err();
    super::prepare_build_root(temp.path(), &home).unwrap_err();

    std::fs::create_dir_all(&volume).unwrap();
    let fresh = super::prepare_build_root(&volume, &home).unwrap();
    assert_eq!(read_build_root_marker(&volume).unwrap(), fresh.id);
    assert!(!fresh.id.is_empty());

    write_build_root_marker(&volume, "this-drive").unwrap();
    let adopted = super::prepare_build_root(&volume, &home).unwrap();
    assert_eq!(adopted.id, "this-drive");
    assert_eq!(adopted.path, std::fs::canonicalize(&volume).unwrap());
}
