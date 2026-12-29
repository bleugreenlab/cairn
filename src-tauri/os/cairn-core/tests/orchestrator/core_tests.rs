use cairn_core::internal::orchestrator::store_lock::branch_preparation_operation;
use cairn_core::internal::orchestrator::store_lock::JJ_STORE_LOCK_SAMPLE_CAPACITY;
use cairn_core::internal::orchestrator::*;
use cairn_core::models::ContextTokenState;
use cairn_core_base::account::jwt::encrypt_jwt_for_storage;
use cairn_core_base::api::ApiConfig;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_models::types::catalog::DiscoveredModel;
use cairn_models::types::catalog::ProviderModelCatalog;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[test]
fn startup_silence_warms_until_deadline_then_becomes_evidence() {
    let boot_at = 1_000;
    assert!(fleet_is_warming(0, boot_at, 1_089_999));
    assert!(!fleet_is_warming(0, boot_at, 1_090_000));
    assert!(!fleet_is_warming(1, boot_at, 1_001_000));
}

#[test]
fn keyed_lock_maps_prune_only_unreferenced_locks() {
    let map: Mutex<HashMap<String, Arc<Mutex<()>>>> = Mutex::new(HashMap::new());
    let held = shared_keyed_lock(&map, "job-held".to_string());
    let guard = held.lock().unwrap();
    let waiter = shared_keyed_lock(&map, "job-held".to_string());
    assert!(Arc::ptr_eq(&held, &waiter), "one lock per key");
    drop(shared_keyed_lock(&map, "job-done".to_string()));

    let other = shared_keyed_lock(&map, "job-other".to_string());
    let keys: HashSet<String> = map.lock().unwrap().keys().cloned().collect();
    assert_eq!(
        keys,
        HashSet::from(["job-held".to_string(), "job-other".to_string()]),
        "the abandoned lock went; the held one stayed"
    );

    drop(waiter);
    let again = shared_keyed_lock(&map, "job-held".to_string());
    assert!(
        Arc::ptr_eq(&held, &again),
        "still held, so still the same lock"
    );
    assert!(again.try_lock().is_err(), "and it is still locked");
    drop(guard);
    drop((held, again, other));

    let fresh = shared_keyed_lock(&map, "job-next".to_string());
    assert_eq!(map.lock().unwrap().len(), 1, "released locks are pruned");
    drop(fresh);
}

async fn test_db() -> Arc<DbState> {
    let local =
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("orch.db"))
            .await
            .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    Arc::new(DbState::new(Arc::new(local), search))
}

#[tokio::test(start_paused = true)]
async fn an_admission_commit_signal_invalidates_the_orchestrator_cache() {
    let db = test_db().await;
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        db.clone(),
        services,
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let key = cairn_core::runtime_admission::PROVIDER_ADMISSION_KEY;

    orch.provider_admission_cache.get(key).await.unwrap();
    orch.provider_admission_cache.settle(key).await;
    let generation = orch.provider_admission_cache.generation(key);
    let rebuilds = orch.provider_admission_cache.rebuilds();

    db.local.provider_admission_changed();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while orch.provider_admission_cache.generation(key) == generation {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the database signal must reach the cache listener");
    orch.provider_admission_cache.settle(key).await;

    assert_eq!(
        orch.provider_admission_cache.rebuilds(),
        rebuilds + 1,
        "the listener must drive one fresh admission snapshot"
    );
}

#[tokio::test(start_paused = true)]
async fn codex_pool_lifecycle_publishes_without_a_database_commit() {
    use cairn_core::runtime_admission::PROVIDER_ADMISSION_KEY as KEY;
    use cairn_models::codex::app_server::AppServerClient;
    use cairn_session::backends::codex::pool::{AttachmentKind, Liveness, PoolHost, TestPoolHost};
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    let orch = OrchestratorBuilder::new(
        test_db().await,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let cache = &orch.provider_admission_cache;
    let pool = orch.codex_pool();
    let refresh = |before| async move {
        tokio::time::timeout(Duration::from_secs(1), async {
            while cache.generation(KEY) == before {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("a pool change must reach the cache listener");
        cache.settle(KEY).await;
        cache.get(KEY).await.unwrap()
    };
    assert!(cache
        .get(KEY)
        .await
        .unwrap()
        .snapshot
        .codex_servers
        .is_empty());

    let reject_probe = Arc::new(AtomicBool::new(false));
    let reject_release = Arc::new(AtomicBool::new(false));
    let mut notification_senders = Vec::new();
    let mut build = |_: &str| {
        let reject_probe = reject_probe.clone();
        let reject_release = reject_release.clone();
        let (client, notifications) = AppServerClient::for_test_with_notifications(
            move |request| {
                let result = match request["method"].as_str() {
                    Some("thread/goal/get") => json!({ "goal": null }),
                    Some("thread/unsubscribe") if !reject_release.load(Ordering::SeqCst) => {
                        json!({ "status": "notLoaded" })
                    }
                    Some("thread/loaded/list") if !reject_probe.load(Ordering::SeqCst) => {
                        json!({ "data": [], "nextCursor": null })
                    }
                    other => return Err(format!("scripted rejection of {other:?}")),
                };
                Ok(json!({ "result": result }))
            },
            Arc::default(),
        );
        notification_senders.push(notifications);
        Ok((
            Arc::new(client),
            Arc::new(TestPoolHost::default()) as Arc<dyn PoolHost>,
        ))
    };
    let pool_key = "private-pool-key".to_string();
    let before = cache.generation(KEY);
    let mut ticket = pool.reserve_slot(&pool_key);
    let first_server = pool.start_shard(&mut ticket, &mut build).unwrap();
    drop(ticket);
    let started = refresh(before).await;
    let first = &started.snapshot.codex_servers[0];
    let started_at = first.started_at_unix_ms;
    assert_eq!(first.idle_since_unix_ms, Some(started_at));
    let wire: serde_json::Value = serde_json::from_str(started.json().get()).unwrap();
    assert_eq!(
        wire["codexServers"],
        json!([{
            "serverId": first_server.id(),
            "startedAtUnixMs": started_at,
            "idleSinceUnixMs": started_at,
            "liveThreads": 0,
            "sessions": 0,
            "consecutiveProbeFailures": 0,
            "retiring": false,
            "closed": false,
            "releaseUncertainCount": 0
        }])
    );

    let before = cache.generation(KEY);
    let rebuilds = cache.rebuilds();
    let mut attachments = Vec::new();
    for i in 0..100 {
        let mut ticket = pool.reserve_slot(&pool_key);
        let server = pool.start_shard(&mut ticket, &mut build).unwrap();
        let (attachment, _rx) = server
            .attach(
                &format!("private-thread-{i}"),
                ticket,
                AttachmentKind::Session,
                None,
                None,
                Arc::default(),
            )
            .unwrap();
        attachments.push(attachment);
    }
    let attached = refresh(before).await;
    assert_eq!(
        cache.rebuilds() - rebuilds,
        1,
        "one rebuild for 100 attaches"
    );
    assert_eq!(attached.snapshot.codex_servers.len(), 2);
    assert_eq!(
        attached
            .snapshot
            .codex_servers
            .iter()
            .map(|server| server.sessions)
            .sum::<usize>(),
        100
    );
    assert!(attached.snapshot.codex_servers.iter().all(|server| {
        server.live_threads == server.sessions && server.idle_since_unix_ms.is_none()
    }));
    assert!(!attached.json().get().contains("private-thread"));
    assert!(!attached.json().get().contains("private-pool-key"));

    let before = cache.generation(KEY);
    reject_probe.store(true, Ordering::SeqCst);
    assert!(matches!(
        first_server.check_health(),
        Liveness::Suspect { .. }
    ));
    let suspect = refresh(before).await;
    assert!(suspect
        .snapshot
        .codex_servers
        .iter()
        .any(|server| server.server_id == first_server.id()
            && server.consecutive_probe_failures == 1));
    let before = cache.generation(KEY);
    reject_probe.store(false, Ordering::SeqCst);
    assert!(matches!(
        first_server.check_health(),
        Liveness::Responsive { .. }
    ));
    let healthy = refresh(before).await;
    assert!(healthy
        .snapshot
        .codex_servers
        .iter()
        .all(|server| server.consecutive_probe_failures == 0));

    let before = cache.generation(KEY);
    reject_release.store(true, Ordering::SeqCst);
    let released = attachments.remove(0);
    released.release();
    assert!(first_server.settle_releases(Duration::from_secs(5)));
    let uncertain = refresh(before).await;
    assert!(
        uncertain
            .snapshot
            .codex_servers
            .iter()
            .any(|server| server.server_id == first_server.id()
                && server.release_uncertain_count == 1)
    );
    assert_eq!(
        uncertain
            .snapshot
            .codex_servers
            .iter()
            .map(|server| server.sessions)
            .sum::<usize>(),
        99
    );
    let before = cache.generation(KEY);
    reject_release.store(false, Ordering::SeqCst);
    for attachment in &attachments {
        attachment.release();
    }
    first_server.retry_uncertain_releases();
    assert!(first_server.settle_releases(Duration::from_secs(5)));
    assert!(attachments
        .last()
        .unwrap()
        .server()
        .settle_releases(Duration::from_secs(5)));
    let idle = refresh(before).await;
    assert!(idle.snapshot.codex_servers.iter().all(|server| {
        server.sessions == 0
            && server.idle_since_unix_ms.is_some()
            && server.release_uncertain_count == 0
    }));
    assert!(idle
        .snapshot
        .codex_servers
        .iter()
        .any(|server| server.server_id == first_server.id()
            && server.started_at_unix_ms == started_at));

    cache.invalidate(KEY, "clock-only");
    cache.settle(KEY).await;
    assert_eq!(
        cache.get(KEY).await.unwrap().snapshot.revision,
        idle.snapshot.revision
    );

    let before = cache.generation(KEY);
    let (_retained, _rx) = first_server
        .attach_for_test(
            "retained",
            AttachmentKind::Session,
            None,
            None,
            Arc::default(),
        )
        .unwrap();
    refresh(before).await;
    let before = cache.generation(KEY);
    first_server.drain_for_test();
    let retired = refresh(before).await;
    assert!(retired.snapshot.codex_servers.iter().any(|server| {
        server.server_id == first_server.id() && server.retiring && !server.closed
    }));

    let before = cache.generation(KEY);
    first_server.lose_channel_for_test();
    let remaining = refresh(before).await;
    assert_eq!(remaining.snapshot.codex_servers.len(), 1);
    assert_ne!(
        remaining.snapshot.codex_servers[0].server_id,
        first_server.id()
    );
}

#[tokio::test]
async fn a_process_sweep_tick_names_its_async_and_blocking_sub_sweeps() {
    let orch = OrchestratorBuilder::new(
        test_db().await,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let capture = cairn_common::logging::ProfilerCapture::install();
    orch.process_sweep_tick().await;

    let ticks = capture.span_meta("process_sweep");
    assert_eq!(ticks.len(), 1, "{ticks:?}");
    let sweeps = ticks[0]["sweeps"].as_str().expect("sub-sweeps recorded");
    for name in [
        "heal_failed_dependencies",
        "sweep_stranded_yields",
        "sweep_process_lifetimes",
    ] {
        assert!(
            sweeps
                .split(',')
                .filter_map(|part| part.split_once('='))
                .any(|(part, ms)| part == name && ms.parse::<f64>().is_ok()),
            "{name} is missing from {sweeps}"
        );
    }
}

#[tokio::test]
async fn clones_taken_before_first_use_share_one_semantic_search() {
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        test_db().await,
        services,
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let clone = orch.clone();
    assert!(Arc::ptr_eq(orch.semantic_search(), clone.semantic_search()));
}

#[tokio::test]
async fn a_default_test_orchestrator_drives_the_provisioned_jj() {
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = OrchestratorBuilder::new(
        test_db().await,
        services,
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    match cairn_vcs::jj::testing::provisioned_jj() {
        Some(sidecar) => assert_eq!(
            std::path::Path::new(&orch.jj_binary_path),
            sidecar.as_path(),
            "a test orchestrator must drive the build slot's provisioned jj, not PATH's"
        ),
        None => assert_eq!(
            orch.jj_binary_path, "jj",
            "with no provisioned sidecar, PATH is the documented fallback"
        ),
    }
}

fn healthy_non_macos_executor() -> cairn_common::executor_protocol::ExecutorHealthSnapshot {
    use cairn_common::executor_protocol::{
        AdmissionHealth, CpuPressure, DiskAccounting, DiskHealth, DiskHealthStatus,
        ExecutorAdvertisement, ExecutorCapabilities, ExecutorHealthSnapshot, ExecutorHealthStatus,
        ExecutorIdentity, ExecutorRuntimePolicy, HostHealth, MachineMemory, MachineTelemetry,
        MachineVolume, ProcessTelemetry,
    };
    use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

    let identity = ExecutorIdentity {
        device_id: "device".into(),
        executor_id: "bglab-win".into(),
        display_name: "bglab-win".into(),
    };
    ExecutorHealthSnapshot {
        drain_state: Default::default(),
        build_volume: None,
        model_residents: Vec::new(),
        publish_kinds: Vec::new(),
        effective_publish_isolation: None,
        identity: identity.clone(),
        public_name: "bglab-win".into(),
        colocated: false,
        status: ExecutorHealthStatus::Online,
        heartbeat_age_ms: 0,
        liveness_age_ms: Some(0),
        telemetry_stale: false,
        advertisement: ExecutorAdvertisement {
            identity,
            capabilities: ExecutorCapabilities {
                cross_linux_targets: Vec::new(),
                os: "windows".into(),
                arch: "x86_64".into(),
                logical_cores: 16,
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
                external_program_residents: false,
                node: None,
            },
            current_load: 0,
            observed_at_unix_ms: 0,
            liveness_observed_at_unix_ms: Some(0),
            facts_stale_refresh_blocked: None,
            last_refresh: None,
            node_scratches: Vec::new(),
        },
        admission: AdmissionHealth::default(),
        queues: Vec::new(),
        host: HostHealth::default(),
        disk: DiskHealth {
            status: DiskHealthStatus::Ok,
            ..DiskHealth::default()
        },
        machine: MachineTelemetry {
            outside_cpu: Measurement::measured(
                10,
                cairn_common::executor_protocol::OutsideCpu {
                    window_ms: 5_000,
                    ..Default::default()
                },
            ),
            host_temp: None,
            storage_guard: None,
            build_volume: None,
            build_disk_accounting: None,
            restored_holdings: None,
            former_build_roots: Vec::new(),
            cpu: Measurement::measured(
                10,
                CpuPressure {
                    utilization: 0.4,
                    user: 0.3,
                    system: 0.1,
                    logical_cores: 16,
                    clusters: None,
                },
            ),
            memory: Measurement::measured(
                10,
                MachineMemory {
                    total_bytes: 64_000,
                    available_bytes: 40_000,
                },
            ),
            volume: Measurement::measured(
                10,
                MachineVolume {
                    total_inodes: None,
                    free_inodes: None,
                    total_bytes: 900_000,
                    free_bytes: 400_000,
                },
            ),
            disk_accounting: Measurement::measured(10, DiskAccounting::default()),
            process: ProcessTelemetry {
                resident_bytes: Measurement::measured(10, 17_000),
                physical_footprint_bytes: Measurement::unavailable(
                    10,
                    MeasurementGap::UnsupportedPlatform,
                ),
                virtual_bytes: Measurement::unavailable(10, MeasurementGap::UnsupportedPlatform),
                allocator: Measurement::unavailable(10, MeasurementGap::UnsupportedPlatform),
                retained: Default::default(),
            },
        },
        inventory: Default::default(),
        connection_generation: 1,
        applied_policy: ExecutorRuntimePolicy::default(),
        drain_mode: false,
        role: Default::default(),
        resident_processes: Default::default(),
        command_processes: Default::default(),
        evicted_cells: Vec::new(),
        unadopted_cells: Vec::new(),
        busy_declined_cells: Vec::new(),
        repository_faults: Vec::new(),
        removed_cairn_refs: Vec::new(),
        quarantines: None,
        build_skew: None,
        stopped_commands: Vec::new(),
        memory_record: Default::default(),
    }
}

#[test]
fn a_healthy_non_macos_executor_stays_healthy_despite_its_unsupported_footprint() {
    use cairn_common::executor_protocol::{MachineMeasurement, SubstrateHealthStatus};
    use cairn_common::wire_vocabulary::MeasurementGap;

    let executor = healthy_non_macos_executor();
    assert_eq!(
        executor.machine.gaps(),
        vec![
            (
                MachineMeasurement::ProcessPhysicalFootprint,
                MeasurementGap::UnsupportedPlatform
            ),
            (
                MachineMeasurement::ProcessVirtual,
                MeasurementGap::UnsupportedPlatform
            ),
            (
                MachineMeasurement::ProcessAllocator,
                MeasurementGap::UnsupportedPlatform
            )
        ]
    );
    assert_eq!(executor.machine.placement_gaps(), vec![]);

    let reasons = executor_health_reasons(&executor);
    assert_eq!(
        reasons,
        vec![],
        "a healthy machine must say nothing; a reason a working platform \
             emits forever makes the whole vocabulary unreadable"
    );
    assert_eq!(
        substrate_health_status(&reasons),
        SubstrateHealthStatus::Healthy
    );
}

#[test]
fn a_missing_placement_input_still_reaches_the_verdict() {
    use cairn_common::executor_protocol::{
        MachineMeasurement, SubstrateHealthReason, SubstrateHealthStatus,
    };
    use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

    let mut executor = healthy_non_macos_executor();
    executor.machine.memory = Measurement::unavailable(10, MeasurementGap::SamplingFailed);
    executor.machine.disk_accounting = Measurement::unavailable(10, MeasurementGap::SamplingFailed);

    let reasons = executor_health_reasons(&executor);
    assert_eq!(
        reasons,
        vec![SubstrateHealthReason::MeasurementUnavailable {
            executor_id: "bglab-win".into(),
            measurement: MachineMeasurement::Memory,
            reason: MeasurementGap::SamplingFailed,
        }]
    );
    assert_eq!(
        substrate_health_status(&reasons),
        SubstrateHealthStatus::Unknown
    );
}

#[test]
fn substrate_health_status_precedence_reaches_unknown() {
    use cairn_common::executor_protocol::{
        MachineMeasurement, SkippedEntry, SkippedEntryOperation, SkippedEntryReason,
        SubstrateHealthReason, SubstrateHealthStatus,
    };
    use cairn_common::wire_vocabulary::MeasurementGap;

    assert_eq!(
        substrate_health_status(&[
            SubstrateHealthReason::MeasurementUnavailable {
                executor_id: "one".into(),
                measurement: MachineMeasurement::Volume,
                reason: MeasurementGap::SamplingFailed,
            },
            SubstrateHealthReason::StaleExecutor {
                executor_id: "one".into(),
            },
        ]),
        SubstrateHealthStatus::Degraded
    );
    assert_eq!(
        substrate_health_status(&[SubstrateHealthReason::DiskAccountingPartial {
            executor_id: "one".into(),
            skipped_entries: 2,
            skipped: vec![SkippedEntry {
                path: "build-slots/slot-3".into(),
                operation: SkippedEntryOperation::ReadDirectory,
                reason: SkippedEntryReason::PermissionDenied,
            }],
        }]),
        SubstrateHealthStatus::Degraded
    );
    assert_eq!(
        substrate_health_status(&[SubstrateHealthReason::StaleTelemetry {
            executor_id: "one".into(),
            age_ms: 600_000,
        }]),
        SubstrateHealthStatus::Degraded,
        "aged facts degrade the snapshot; they do not make it unknown, because \
             the facts are still there"
    );
    assert_eq!(
        substrate_health_status(&[SubstrateHealthReason::NoExecutors]),
        SubstrateHealthStatus::Blocked
    );
}

#[tokio::test]
async fn build_spawns_nothing_that_outlives_the_orchestrator() {
    let db = test_db().await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .browser_command_tx(Some(tx))
    .build();
    drop(orch);
    let closed = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv()).await;
    assert!(
        matches!(closed, Ok(None)),
        "browser command channel stayed open after drop(orch): build() spawned a task holding an Orchestrator clone"
    );
}

#[tokio::test]
async fn store_phase_trace_is_correlated_bounded_and_does_not_retain_guard() {
    let db = test_db().await;
    let config_dir = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let store = config_dir.join("jj-stores").join("phase-test");

    let guard = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "phase operation",
        )
        .await;
    let trace = guard.trace();
    let correlation = trace.correlation_id.clone();
    let phase = trace.phase("local mutation");
    drop(guard);

    orch.acquire_jj_store_lock_with_timeout(
        &store,
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        "phase overlap probe",
        Some(std::time::Duration::from_millis(100)),
    )
    .await
    .expect("phase instrumentation does not retain the guard");
    drop(phase);

    for _ in 0..(JJ_STORE_LOCK_SAMPLE_CAPACITY + 20) {
        drop(trace.phase("local mutation"));
    }

    let all = orch.jj_store_lock_metrics.lock().unwrap();
    let metrics = all.get(store.to_string_lossy().as_ref()).unwrap();
    let samples = metrics
        .phase_ms
        .get("phase operation/local mutation")
        .unwrap();
    assert_eq!(samples.len(), JJ_STORE_LOCK_SAMPLE_CAPACITY);
    assert!(!correlation.is_empty());
}

#[tokio::test]
async fn aborted_store_lock_waiter_releases_registration() {
    let db = test_db().await;
    let config_dir = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let store = config_dir.join("jj-stores").join("abort-test");
    let held = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "abort test holder",
        )
        .await;
    let waiting_orch = orch.clone();
    let waiting_store = store.clone();
    let waiter = cairn_common::task::spawn(async move {
        waiting_orch
            .acquire_jj_store_lock_with_timeout(
                &waiting_store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "aborted waiter",
                None,
            )
            .await
    });

    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            let waiter_count = orch
                .substrate_health_snapshot()
                .store_locks
                .iter()
                .find(|lock| lock.store == store.to_string_lossy())
                .map_or(0, |lock| lock.waiter_count);
            if waiter_count == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the blocked acquisition registers as a waiter");

    waiter.abort();
    let _ = waiter.await;
    assert_eq!(
        orch.substrate_health_snapshot()
            .store_locks
            .iter()
            .find(|lock| lock.store == store.to_string_lossy())
            .unwrap()
            .waiter_count,
        0
    );
    drop(held);
}

#[tokio::test]
async fn a_waiting_branch_preparation_reports_its_holder_and_queue_position() {
    let db = test_db().await;
    let config_dir = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let store = config_dir.join("jj-stores").join("preparation-wait");
    let held = orch
        .acquire_jj_store_lock(
            &store,
            StoreLockClass::Background,
            "sibling reconcile (test): feature",
        )
        .await;
    assert!(orch.branch_preparation_wait("job-1").is_none());

    let waiting_orch = orch.clone();
    let waiting_store = store.clone();
    let preparation = cairn_common::task::spawn(async move {
        drop(
            waiting_orch
                .acquire_jj_store_lock(
                    &waiting_store,
                    StoreLockClass::Foreground,
                    branch_preparation_operation("job-1"),
                )
                .await,
        );
    });
    let (status, position, _) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Some(wait) = orch.branch_preparation_wait("job-1") {
                break wait;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the queued preparation is visible");
    assert_eq!(position, 0);
    assert_eq!(
        status
            .holder
            .as_ref()
            .map(|(operation, _)| operation.as_str()),
        Some("sibling reconcile (test): feature")
    );

    drop(held);
    preparation.await.unwrap();
    assert!(orch.branch_preparation_wait("job-1").is_none());
}

#[tokio::test]
async fn store_lock_timeout_returns_without_acquiring_and_releases_waiter() {
    let db = test_db().await;
    let config_dir = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let store = config_dir.join("jj-stores").join("timeout-test");
    let held = orch
        .hold_jj_store_lock_on_another_task(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "timeout test holder",
        )
        .await;

    let result = orch
        .acquire_jj_store_lock_with_timeout(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "timeout test waiter",
            Some(std::time::Duration::from_millis(10)),
        )
        .await;
    assert!(result.is_err(), "a bounded waiter must time out");

    held.release().await;
    orch.acquire_jj_store_lock_with_timeout(
        &store,
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        "timeout test retry",
        Some(std::time::Duration::from_millis(100)),
    )
    .await
    .expect("the lock remains usable after a timed-out waiter");

    let snapshot = orch.substrate_health_snapshot();
    let lock = snapshot
        .store_locks
        .iter()
        .find(|lock| lock.store == store.to_string_lossy())
        .expect("the per-store lock metrics remain queryable");
    assert_eq!(lock.waiter_count, 0);
    assert!(lock.waits.sample_count >= 3);
    assert!(lock.waits.max_ms.is_some_and(|wait| wait >= 10));
    assert!(lock.holds.sample_count >= 1);
    assert!(lock.waits.sample_count <= JJ_STORE_LOCK_SAMPLE_CAPACITY as u64);
    assert!(lock.holds.sample_count <= JJ_STORE_LOCK_SAMPLE_CAPACITY as u64);
}

#[tokio::test]
async fn review_request_ids_survive_settlement_until_the_next_wave() {
    let orch = Orchestrator::builder(
        test_db().await,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let slot = orch
        .try_begin_turn_end_checks("job-1", "attempt-1")
        .expect("the slot is free");
    orch.set_turn_end_check_request_id("job-1", "rust-tests".to_string(), "request-1".to_string());
    drop(slot);
    assert_eq!(
        orch.recent_turn_end_check_request_ids("job-1")
            .get("rust-tests")
            .map(String::as_str),
        Some("request-1")
    );

    let _slot = orch
        .try_begin_turn_end_checks("job-1", "attempt-2")
        .expect("the slot is free again");
    assert!(orch.recent_turn_end_check_request_ids("job-1").is_empty());
}

async fn insert_account_jwt(db: &DbState, jwt: &str) {
    let enc = encrypt_jwt_for_storage(jwt).unwrap();
    db.local
        .write(|conn| {
            let enc = enc.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO account (user_id, email, name, device_id, plan,
                             jwt_encrypted, jwt_expires_at, org_memberships, connected_at, updated_at)
                         VALUES ('u1','a@b.com','A','dev','free', ?1, ?2, NULL, 0, 0)",
                    (enc.as_str(), chrono::Utc::now().timestamp() + 3600),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

async fn insert_anon_jwt(db: &DbState, jwt: &str) {
    let enc = encrypt_jwt_for_storage(jwt).unwrap();
    db.local
        .write(|conn| {
            let enc = enc.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO anon_device (device_id, jwt_encrypted, jwt_expires_at,
                             created_at, updated_at)
                         VALUES ('anon-dev', ?1, ?2, 0, 0)",
                    (enc.as_str(), chrono::Utc::now().timestamp() + 3600),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

async fn insert_expired_account_jwt(db: &DbState, jwt: &str) {
    let enc = encrypt_jwt_for_storage(jwt).unwrap();
    db.local
        .write(|conn| {
            let enc = enc.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO account (user_id, email, name, device_id, plan,
                             jwt_encrypted, jwt_expires_at, org_memberships, connected_at, updated_at)
                         VALUES ('u1','a@b.com','A','dev','free', ?1, ?2, NULL, 0, 0)",
                    (enc.as_str(), chrono::Utc::now().timestamp() - 10),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

fn managers(db: Arc<DbState>) -> (Arc<AccountManager>, Arc<AnonDeviceManager>) {
    let account = Arc::new(AccountManager::new(
        db.clone(),
        Arc::new(CapturingEmitter::new()),
    ));
    let anon = Arc::new(AnonDeviceManager::new(db, ApiConfig::default()));
    (account, anon)
}

#[derive(Clone, Default)]
struct RecordingEmitter {
    events: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
}

impl EventEmitter for RecordingEmitter {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push((event.to_string(), payload));
        Ok(())
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.emit(event, serde_json::Value::Null)
    }
}

#[tokio::test]
async fn context_token_snapshot_round_trips_and_emits() {
    let db = test_db().await;
    let emitter = RecordingEmitter::default();
    let captured_events = emitter.events.clone();
    let services = Arc::new(TestServicesBuilder::new().with_emitter(emitter).build());
    let orch = OrchestratorBuilder::new(
        db,
        services,
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let state = ContextTokenState {
        run_id: "run-1".to_string(),
        session_id: Some("session-1".to_string()),
        backend: "codex".to_string(),
        model: Some("gpt-5".to_string()),
        used_tokens: 18_676,
        context_window: Some(258_400),
        auto_compact_limit: None,
        reasoning_tokens: Some(0),
        last_output_tokens: Some(5),
        captured_at: 123,
        estimate: false,
    };

    orch.store_context_token_snapshot(state.clone());

    assert_eq!(
        orch.get_context_token_state("session-1").await,
        Some(state.clone())
    );
    let payloads: Vec<_> = captured_events
        .lock()
        .unwrap()
        .iter()
        .filter(|(event, _)| event == "context-tokens-updated")
        .map(|(_, payload)| payload.clone())
        .collect();
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["sessionId"], "session-1");
    assert_eq!(payloads[0]["state"]["usedTokens"], 18_676);
}

#[tokio::test]
async fn codex_context_token_state_does_not_fall_back_to_turn_sum() {
    let db = test_db().await;
    db.local
        .execute_script(
            "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-ctx', 'default', 'Context Project', 'CTX', '/tmp/ctx', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-ctx', 'project-ctx', 'running', 'gpt-5', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-ctx', 'job-ctx', 'codex', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-ctx', 'project-ctx', 'job-ctx', 'exited', 'session-ctx', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-old', 'run-ctx', 'session-ctx', 1, 10, 'result:success', '{}',
                    NULL, 10, 100, 999, NULL, 25, 3);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-latest', 'run-ctx', 'session-ctx', 2, 20, 'result:success', '{}',
                    NULL, 20, 200, 999, NULL, 50, 7);
                ",
        )
        .await
        .unwrap();

    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.model_catalog.write().unwrap().insert(
        "codex".to_string(),
        ProviderModelCatalog {
            backend: "codex".to_string(),
            models: vec![DiscoveredModel {
                maker: None,
                id: "gpt-5".to_string(),
                model: "gpt-5".to_string(),
                display_name: "GPT-5".to_string(),
                description: None,
                hidden: false,
                is_default: true,
                default_reasoning_effort: None,
                supported_reasoning_efforts: Vec::new(),
                context_window: Some(258_400),
                canonical_slug: None,
                serving_account_ids: Vec::new(),
                pricing: None,
                supported_parameters: Vec::new(),
                router: false,
                modalities: None,
                serves: None,
                availability: None,
                availability_by_verb: Default::default(),
                tokenizer: None,
            }],
            options: Vec::new(),
            refreshed_at: Some(20),
            error: None,
        },
    );

    assert!(orch.get_context_token_state("session-ctx").await.is_none());
}

#[tokio::test]
async fn claude_context_token_state_derives_full_model_id_from_event_data() {
    let db = test_db().await;
    db.local
        .execute_script(
            "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-claude-ctx', 'default', 'Claude Context Project', 'CLCTX', '/tmp/clctx', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-claude-ctx', 'project-claude-ctx', 'running', NULL, 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-claude-ctx', 'job-claude-ctx', 'claude', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-claude-ctx', 'project-claude-ctx', 'job-claude-ctx', 'exited', 'session-claude-ctx', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-assistant-final', 'run-claude-ctx', 'session-claude-ctx', 10, 10, 'assistant',
                    json_object('raw', json_object('message', json_object('model', 'claude-opus-5-5'))),
                    NULL, 10, 7, 31468, 6200, 38, 12);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-result-cumulative', 'run-claude-ctx', 'session-claude-ctx', 11, 11, 'result:success', '{}',
                    NULL, 11, 7, 118888, 37711, 439, NULL);
                ",
        )
        .await
        .unwrap();

    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let state = orch
        .get_context_token_state("session-claude-ctx")
        .await
        .unwrap();
    assert_eq!(state.run_id, "run-claude-ctx");
    assert_eq!(state.backend, "claude");
    assert_eq!(state.model, Some("claude-opus-5-5".to_string()));
    assert_eq!(state.context_window, Some(1_000_000));
    assert_eq!(state.used_tokens, 37_713);
    assert_ne!(state.used_tokens, 157_045);
    assert_eq!(state.reasoning_tokens, Some(12));
    assert_eq!(state.last_output_tokens, Some(38));
    assert_eq!(state.captured_at, 10);
}

fn occupancy_of(state: &ContextTokenState) -> Option<(i64, i64)> {
    Some((state.used_tokens, state.context_window?))
}

async fn insert_model_less_claude_session(db: &DbState, prefix: &str, init_data: Option<&str>) {
    let init = init_data
        .map(|data| {
            format!(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at)
                     VALUES ('{prefix}-init', '{prefix}-run', '{prefix}-session', 1, 5, 'system:init',
                        '{data}', NULL, 5);"
            )
        })
        .unwrap_or_default();
    db.local
        .execute_script(format!(
            "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('{prefix}-project', 'default', 'Model-less', '{prefix}', '/tmp/{prefix}', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('{prefix}-job', '{prefix}-project', 'running', NULL, 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('{prefix}-session', '{prefix}-job', 'CLAUDE', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('{prefix}-run', '{prefix}-project', '{prefix}-job', 'exited', '{prefix}-session', 1, 1);
                {init}
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('{prefix}-assistant', '{prefix}-run', '{prefix}-session', 2, 10, 'assistant', '{{}}',
                    NULL, 10, 4, 150000, 19000, 996, NULL);
                "
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn claude_context_token_state_falls_back_to_the_init_reported_model() {
    use cairn_models::continuation::window_pressure_reached;
    let db = test_db().await;
    insert_model_less_claude_session(
        &db,
        "CLINIT",
        Some(r#"{"raw":{"model":"claude-opus-5-5"}}"#),
    )
    .await;
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let state = orch
        .get_context_token_state("CLINIT-session")
        .await
        .unwrap();
    assert_eq!(state.model.as_deref(), Some("claude-opus-5-5"));
    assert_eq!(state.context_window, Some(1_000_000));
    assert_eq!(state.used_tokens, 170_000);
    assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
}

async fn insert_claude_session(
    db: &DbState,
    prefix: &str,
    job_model: &str,
    init_model: &str,
    model_usage: Option<&str>,
    used: i64,
) {
    let result = model_usage
        .map(|usage| {
            format!(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                        parent_tool_use_id, created_at)
                     VALUES ('{prefix}-result', '{prefix}-run', '{prefix}-session', 3, 11,
                        'result:success', '{{\"raw\":{{\"modelUsage\":{usage}}}}}', NULL, 11);"
            )
        })
        .unwrap_or_default();
    db.local
        .execute_script(format!(
            "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('{prefix}-project', 'default', 'Claude', '{prefix}', '/tmp/{prefix}', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('{prefix}-job', '{prefix}-project', 'running', '{job_model}', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('{prefix}-session', '{prefix}-job', 'CLAUDE', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('{prefix}-run', '{prefix}-project', '{prefix}-job', 'exited', '{prefix}-session', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at)
                 VALUES ('{prefix}-init', '{prefix}-run', '{prefix}-session', 1, 5, 'system:init',
                    '{{\"raw\":{{\"model\":\"{init_model}\"}}}}', NULL, 5);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('{prefix}-assistant', '{prefix}-run', '{prefix}-session', 2, 10, 'assistant', '{{}}',
                    NULL, 10, 0, {used}, 0, 0, NULL);
                {result}
                "
        ))
        .await
        .unwrap();
}

async fn claude_state(db: Arc<DbState>, session_id: &str) -> ContextTokenState {
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.get_context_token_state(session_id).await.unwrap()
}

#[tokio::test]
async fn a_default_tier_sonnet_5_5_session_is_not_compacted_at_160k() {
    use cairn_models::continuation::window_pressure_reached;
    let db = test_db().await;
    insert_claude_session(&db, "SON55", "sonnet", "claude-sonnet-5-5", None, 160_000).await;

    let state = claude_state(db, "SON55-session").await;
    assert_eq!(state.model.as_deref(), Some("sonnet"));
    assert_eq!(state.context_window, Some(1_000_000));
    assert_eq!(state.used_tokens, 160_000);
    assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
    assert!(window_pressure_reached(Some((160_000, 200_000)), 0.8));
}

#[tokio::test]
async fn an_older_clis_haiku_4_5_session_keeps_its_200k_window() {
    use cairn_models::continuation::window_pressure_reached;
    let db = test_db().await;
    insert_claude_session(
        &db,
        "HAI45",
        "haiku",
        "claude-haiku-4-5-20251001",
        Some(r#"{"claude-haiku-4-5-20251001":{"contextWindow":200000}}"#),
        170_000,
    )
    .await;

    let state = claude_state(db, "HAI45-session").await;
    assert_eq!(state.context_window, Some(200_000));
    assert!(window_pressure_reached(occupancy_of(&state), 0.8));
}

#[tokio::test]
async fn the_window_the_cli_reported_outranks_the_table() {
    let db = test_db().await;
    insert_claude_session(
        &db,
        "SON5",
        "sonnet",
        "claude-sonnet-5",
        Some(r#"{"claude-sonnet-5":{"contextWindow":1000000}}"#),
        170_000,
    )
    .await;

    let state = claude_state(db, "SON5-session").await;
    assert_eq!(state.context_window, Some(1_000_000));
}

#[tokio::test]
async fn claude_context_token_state_without_any_model_has_no_window() {
    use cairn_models::continuation::window_pressure_reached;
    let db = test_db().await;
    insert_model_less_claude_session(&db, "CLNONE", None).await;
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let state = orch
        .get_context_token_state("CLNONE-session")
        .await
        .unwrap();
    assert_eq!(state.model, None);
    assert_eq!(state.used_tokens, 170_000);
    assert_eq!(state.context_window, None);
    assert_eq!(occupancy_of(&state), None);
    assert!(!window_pressure_reached(occupancy_of(&state), 0.8));
}

#[tokio::test]
async fn openrouter_context_window_sourced_from_catalog_not_hardcoded() {
    let db = test_db().await;
    db.local
        .execute_script(
            "
                INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-or', 'default', 'OR Project', 'ORP', '/tmp/orp', 1, 1);
                INSERT INTO jobs(id, project_id, status, model, created_at, updated_at)
                 VALUES ('job-or', 'project-or', 'running', 'anthropic/claude-sonnet-4.5', 1, 1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES ('session-or', 'job-or', 'openrouter', 'open', 1, 1, 1);
                INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-or', 'project-or', 'job-or', 'exited', 'session-or', 1, 1);
                INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                    parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                    cache_create_tokens, output_tokens, thinking_tokens)
                 VALUES ('event-or', 'run-or', 'session-or', 1, 10, 'assistant', '{}',
                    NULL, 10, 10, 0, 0, 40, 5);
                ",
        )
        .await
        .unwrap();

    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.model_catalog.write().unwrap().insert(
        "openrouter".to_string(),
        ProviderModelCatalog {
            backend: "openrouter".to_string(),
            models: vec![DiscoveredModel {
                maker: None,
                id: "anthropic/claude-sonnet-4.5".to_string(),
                model: "anthropic/claude-sonnet-4.5".to_string(),
                display_name: "Claude Sonnet 4.5".to_string(),
                description: None,
                hidden: false,
                is_default: false,
                default_reasoning_effort: None,
                supported_reasoning_efforts: Vec::new(),
                context_window: Some(200_000),
                canonical_slug: None,
                serving_account_ids: Vec::new(),
                pricing: None,
                supported_parameters: Vec::new(),
                router: false,
                modalities: None,
                serves: None,
                availability: None,
                availability_by_verb: Default::default(),
                tokenizer: None,
            }],
            options: Vec::new(),
            refreshed_at: Some(10),
            error: None,
        },
    );

    let state = orch.get_context_token_state("session-or").await.unwrap();
    assert_eq!(state.backend, "openrouter");
    assert_eq!(state.model, Some("anthropic/claude-sonnet-4.5".to_string()));
    assert_eq!(state.context_window, Some(200_000));
    assert_ne!(state.context_window, Some(1_000_000));
}

#[tokio::test]
async fn embed_token_prefers_account_jwt() {
    let db = test_db().await;
    insert_account_jwt(&db, "account-jwt").await;
    use cairn_core_base::account::anon_device::{InstallationCredential, InstallationSecrets};

    struct BoundInstallation;
    impl InstallationSecrets for BoundInstallation {
        fn load(&self) -> Result<Option<InstallationCredential>, String> {
            Ok(Some(InstallationCredential {
                seed: String::new(),
                device_id: Some("install_test".into()),
                token: Some("bound-jwt".into()),
                expires_at: chrono::Utc::now().timestamp() + 3600,
            }))
        }

        fn save(&self, _: &InstallationCredential) -> Result<(), String> {
            unreachable!()
        }
    }

    let (account, _) = managers(db.clone());
    let anon = AnonDeviceManager::new(db, ApiConfig::default())
        .with_installation_secrets(Arc::new(BoundInstallation));
    assert_eq!(anon.get_anon_jwt().unwrap().as_deref(), Some("bound-jwt"));
    assert_eq!(
        resolve_embed_token(&account, &anon),
        Some("account-jwt".to_string())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_in_device_does_not_select_a_workspace_embedding_offer() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    insert_account_jwt(&orch.db, "account-jwt").await;
    assert_eq!(
        resolve_embed_token(&orch.account_manager, &orch.anon_device_manager).as_deref(),
        Some("account-jwt")
    );
    assert_eq!(orch.embedding_selection(), None);
    assert!(!orch.history_consented());
    assert!(!orch.embedder().ready());
}

#[tokio::test]
async fn embed_token_falls_back_to_anon_when_no_account() {
    let db = test_db().await;
    insert_anon_jwt(&db, "anon-jwt").await;
    let (account, anon) = managers(db);
    assert_eq!(
        resolve_embed_token(&account, &anon),
        Some("anon-jwt".to_string())
    );
}

#[tokio::test]
async fn embed_token_skips_expired_account_jwt_for_anon() {
    let db = test_db().await;
    insert_expired_account_jwt(&db, "stale-account-jwt").await;
    insert_anon_jwt(&db, "anon-jwt").await;
    let (account, anon) = managers(db);
    assert_eq!(
        resolve_embed_token(&account, &anon),
        Some("anon-jwt".to_string())
    );
}

#[tokio::test]
async fn embed_token_none_when_account_expired_and_no_anon() {
    let db = test_db().await;
    insert_expired_account_jwt(&db, "stale-account-jwt").await;
    let (account, anon) = managers(db);
    assert_eq!(resolve_embed_token(&account, &anon), None);
}
