use cairn_common::executor_protocol::{
    DeploymentOperation, DeploymentPhaseReport, EngineMemoryReading, StartProgress,
};
use cairn_common::wire_vocabulary::Measurement;
use cairn_core::internal::surface_testing::sparks_db;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_fleet::model_room::DeploymentReportReceived;
use cairn_fleet::models::inventory::load_inventory;
use cairn_fleet::models::records::testing::*;
use cairn_fleet::models::records::{load_history, load_states, need_of, MachineReading};
use cairn_fleet::models::settings::{FootprintSource, LoadRow};
use cairn_inference::control::{AllocationWatch, FailureCause, Phase, Request, START_TIMEOUT_SECS};
use cairn_inference::fit::DeploymentNeedBasis;
use cairn_inference::{control, DeploymentId, Inventory};
use cairn_inference_host::inference_control::*;
use std::collections::BTreeMap;

fn report(command_id: &str, phase: DeploymentPhaseReport) -> DeploymentReportReceived {
    DeploymentReportReceived {
        executor: SP1.into(),
        command_id: command_id.into(),
        deployment: DSV4F.into(),
        phase,
    }
}
#[tokio::test]
async fn a_load_and_stop_runs_through_the_head() {
    let db = sparks_db("inference-control-cycle").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();

    let said = request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    assert!(said.contains("bginf-sp1, bginf-sp2"), "{said}");
    assert_eq!(phase(&db, DSV4F).await.label(), "reserving");
    assert!(
        heads.sent.lock().unwrap().is_empty(),
        "nothing is sent until placement launches it"
    );

    launch(&db, &heads, &DSV4F.into(), 2_000).await.unwrap();
    let (executor, start_id, deployment, operation) = heads.last_sent();
    assert_eq!(
        (executor.as_str(), deployment.as_str()),
        (SP1, DSV4F),
        "only the head acts"
    );
    let DeploymentOperation::Start {
        script,
        health_url,
        cleanup,
        timeout_secs,
        ..
    } = operation
    else {
        panic!("a start was sent");
    };
    assert_eq!(script, "./start-dsv4f-tp2.sh");
    assert_eq!(health_url, "http://10.20.20.40:8888/v1/models");
    assert_eq!(timeout_secs, START_TIMEOUT_SECS);
    assert_eq!(cleanup.unwrap().script, "./stop-dsv4f-tp2.sh");
    assert_eq!(phase(&db, DSV4F).await.label(), "starting");

    on_report(
        &db,
        report(
            "start-old",
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        3_000,
    )
    .await
    .unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "starting");

    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Starting { progress: None },
        ),
        3_000,
    )
    .await
    .unwrap();
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        302_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 302_000,
            load_ms: Some(300_000)
        }
    );
    let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
    assert_eq!(loads.len(), 1);
    assert_eq!(
        (
            loads[0].healthy,
            loads[0].load_ms,
            loads[0].requested_at,
            loads[0].sent_at
        ),
        (true, Some(300_000), 1_000, Some(2_000))
    );

    heads.attach(SP1, 10, 100);
    heads.attach(SP2, 10, 98);
    tick(&db, &heads, &mut probes, 302_000 + SETTLE_MS)
        .await
        .unwrap();
    let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
    assert_eq!(
        loads[0].footprint,
        Some(BTreeMap::from([
            (SP1.to_string(), 100u64 << 30),
            (SP2.to_string(), 98u64 << 30)
        ]))
    );

    let said = request(&db, &heads, DSV4F, Request::Stop, 400_000)
        .await
        .unwrap();
    assert!(
        said.starts_with("Deployment dsv4f-tp2: stop sent to its head bginf-sp1"),
        "{said}"
    );
    let (executor, stop_id, _, operation) = heads.last_sent();
    assert_eq!(executor, SP1);
    assert!(
        matches!(operation, DeploymentOperation::Stop { ref script, .. } if script == "./stop-dsv4f-tp2.sh")
    );
    assert!(
        phase(&db, DSV4F).await.reserves(),
        "a stopping model still occupies its machines"
    );
    on_report(
        &db,
        report(&stop_id, DeploymentPhaseReport::Stopped),
        430_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Stopped { since_ms: 430_000 }
    );
}
#[tokio::test]
async fn a_failed_start_reports_why_and_records_the_load() {
    let db = sparks_db("inference-control-failed").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    launch(&db, &heads, &DSV4F.into(), 2_000).await.unwrap();
    let (_, start_id, _, _) = heads.last_sent();
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Failed {
                reason: "the start command exited 127: not found".into(),
                infrastructure: false,
            },
        ),
        5_000,
    )
    .await
    .unwrap();
    let failed = phase(&db, DSV4F).await;
    assert_eq!(
        failed,
        Phase::Failed {
            at_ms: 5_000,
            reason: "the start command exited 127: not found".into(),
            was_healthy: false,
            cause: FailureCause::Profile,
        }
    );
    assert!(!failed.reserves(), "a failed start frees its machines");
    let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
    assert_eq!(
        (loads[0].healthy, loads[0].reason.as_deref()),
        (false, Some("the start command exited 127: not found"))
    );
}
async fn started(db: &LocalDb, heads: &FakeHeads) -> String {
    request(db, heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    launch(db, heads, &DSV4F.into(), 2_000).await.unwrap();
    let (_, start_id, _, operation) = heads.last_sent();
    assert!(matches!(operation, DeploymentOperation::Start { .. }));
    on_report(
        db,
        report(
            &start_id,
            DeploymentPhaseReport::Starting { progress: None },
        ),
        3_000,
    )
    .await
    .unwrap();
    start_id
}
const STUDIO: &str = "bginf-studio";
const LEGACY: u64 = 291_127_296;
const ENGINE: u64 = 17_003_132_344;
fn settled(bytes: u64, source: Option<FootprintSource>) -> LoadRow {
    LoadRow {
        profile: QWEN.into(),
        requested_at: 0,
        sent_at: None,
        finished_at: 1,
        healthy: true,
        load_ms: Some(1),
        reason: None,
        footprint: Some(BTreeMap::from([(STUDIO.to_string(), bytes)])),
        peak: None,
        footprint_source: source,
        timing: None,
    }
}
#[test]
fn an_apple_driver_counter_footprint_never_becomes_a_reservation() {
    let mut inventory = Inventory::default();
    inventory.insert_profile(apple(QWEN));
    let on_studio = deployment(QWEN, &[STUDIO]);
    let need = |inventory: &Inventory, loads: Vec<LoadRow>| {
        need_of(inventory, &on_studio, Some(&loads), None, |_| None).unwrap()
    };
    for legacy in [None, Some(FootprintSource::GpuReading)] {
        let need = need(&inventory, vec![settled(LEGACY, legacy)]);
        assert_eq!(need.basis, DeploymentNeedBasis::Stated, "{legacy:?}");
        assert_eq!(need.per_machine[STUDIO], 34_000_000_000);
    }
    let attributed = need(
        &inventory,
        vec![
            settled(ENGINE, Some(FootprintSource::EngineTree)),
            settled(LEGACY, None),
        ],
    );
    assert_eq!(attributed.basis, DeploymentNeedBasis::Measured);
    assert_eq!(attributed.per_machine[STUDIO], ENGINE);

    let mut elsewhere = Inventory::default();
    elsewhere.insert_profile(profile(QWEN, 1));
    let gpu = need(&elsewhere, vec![settled(LEGACY, None)]);
    assert_eq!(gpu.basis, DeploymentNeedBasis::Measured);
}
#[test]
fn load_peak_is_reserved_until_healthy() {
    use cairn_common::executor_protocol::MachineModelResident;
    use cairn_fleet::model_room::{resident_misfit, resident_room};
    let mut inventory = Inventory::default();
    inventory.insert_profile(apple(QWEN));
    let deployment = deployment(QWEN, &[STUDIO]);
    let settled_bytes = (15.8 * (1u64 << 30) as f64) as u64;
    let peak_bytes = (23.8 * (1u64 << 30) as f64) as u64;
    let mut load = settled(settled_bytes, Some(FootprintSource::EngineTree));
    load.peak = Some(BTreeMap::from([(STUDIO.to_string(), peak_bytes)]));
    let phases = [
        Phase::Reserving {
            since_ms: 0,
            waiting_on: None,
            withheld: false,
        },
        Phase::Starting {
            since_ms: 0,
            requested_ms: 0,
            leftover: Default::default(),
        },
        Phase::Healthy {
            since_ms: 1,
            load_ms: Some(1),
        },
    ];
    for phase in &phases {
        let loads = vec![load.clone()];
        let need = need_of(&inventory, &deployment, Some(&loads), Some(phase), |_| None).unwrap();
        let healthy = matches!(phase, Phase::Healthy { .. });
        assert_eq!(
            need.per_machine[STUDIO],
            if healthy { settled_bytes } else { peak_bytes }
        );
        let resident = MachineModelResident {
            model: QWEN.into(),
            deployment: QWEN.into(),
            phase: phase.label().into(),
            held_bytes: Some(need.per_machine[STUDIO]),
            unified: true,
            pinned: false,
            leased: false,
            evictable_at_unix_ms: None,
            engine_names: Vec::new(),
            live_usage: None,
        };
        let residents = [resident];
        assert_eq!(
            resident_room(&residents, Some(settled_bytes)).unmet_bytes,
            if healthy {
                0
            } else {
                peak_bytes - settled_bytes
            }
        );
        assert_eq!(
            resident_misfit(10 << 30, 0, 4 << 30, &residents, Some(settled_bytes)).is_some(),
            !healthy
        );
    }
    for source in [None, Some(FootprintSource::GpuReading)] {
        load.footprint_source = source;
        let loads = vec![load.clone()];
        let need = need_of(&inventory, &deployment, Some(&loads), None, |_| None).unwrap();
        assert_eq!(need.per_machine[STUDIO], 34_000_000_000);
        assert!(loads[0].peak_evidence().is_none());
    }
    load.footprint_source = Some(FootprintSource::EngineTree);
    load.peak = None;
    for phase in &phases {
        let loads = vec![load.clone()];
        assert_eq!(
            need_of(&inventory, &deployment, Some(&loads), Some(phase), |_| None)
                .unwrap()
                .per_machine[STUDIO],
            settled_bytes
        );
    }
    load.peak = Some(BTreeMap::from([(STUDIO.to_string(), 1)]));
    let loads = vec![load];
    assert_eq!(
        need_of(&inventory, &deployment, Some(&loads), None, |_| None)
            .unwrap()
            .per_machine[STUDIO],
        settled_bytes
    );
}
#[test]
fn an_apple_engine_is_lost_only_by_its_own_reading() {
    use cairn_common::executor_protocol::EngineMemoryState;
    let mut inventory = Inventory::default();
    inventory.insert_profile(apple(QWEN));
    let on_studio = deployment(QWEN, &[STUDIO]);
    let history = BTreeMap::new();
    let reading = |state: EngineMemoryState, bytes: Option<u64>, counter: Option<u64>| {
        BTreeMap::from([(
            STUDIO.to_string(),
            MachineReading {
                gpu_allocated_bytes: counter,
                engines: Measurement::measured(1, vec![engine(QWEN, state, bytes)]),
                ..MachineReading::default()
            },
        )])
    };
    let mut watch = AllocationWatch::default();
    let mut observe = |readings: BTreeMap<String, MachineReading>| {
        watch.observe(&allocations_of(
            &inventory, &on_studio, &readings, &history, None,
        ))
    };
    assert_eq!(
        observe(reading(EngineMemoryState::Complete, Some(ENGINE), None)),
        None
    );
    assert_eq!(
        observe(reading(
            EngineMemoryState::Complete,
            Some(ENGINE),
            Some(20_201_472)
        )),
        None
    );
    assert_eq!(
        observe(reading(
            EngineMemoryState::Partial {
                unreadable: 1,
                lower_bound_bytes: 1 << 20,
            },
            None,
            None
        )),
        None
    );
    assert_eq!(
        observe(reading(EngineMemoryState::Unidentified, None, None)),
        None
    );
    let lost =
        observe(reading(EngineMemoryState::Gone, None, None)).expect("its counted engine is gone");
    assert!(
        lost.contains("the memory it held on bginf-studio fell to 0.0 GiB"),
        "{lost}"
    );
}
#[tokio::test]
async fn a_healthy_apple_deployment_is_measured_again_from_its_own_engine() {
    use cairn_common::executor_protocol::EngineMemoryState;
    let db = sparks_db("inference-control-apple-remeasure").await;
    db.execute(
        "UPDATE inference_profiles SET body_json = ?2 WHERE id = ?1",
        params![QWEN, serde_json::to_string(&apple(QWEN)).unwrap()],
    )
    .await
    .unwrap();
    let healthy = Phase::Healthy {
        since_ms: 1_000,
        load_ms: Some(900),
    };
    db.execute(
        "INSERT INTO inference_deployment_state (deployment_id, phase_json, command_id, updated_at)
             VALUES (?1, ?2, NULL, 1000)",
        params![QWEN, serde_json::to_string(&healthy).unwrap()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1000, 'healthy', 900, ?2)",
        params![QWEN, format!("{{\"{SP1}\":{LEGACY}}}")],
    )
    .await
    .unwrap();
    let heads = FakeHeads::default();
    heads.attach(SP1, 100, 0);
    heads.apple(SP1, Vec::new());
    let mut probes = Probes::default();
    let footprint = || async {
        let loads = load_history(&db).await.unwrap()[&DeploymentId::from(QWEN)].clone();
        (
            loads[0].footprint.clone().unwrap()[SP1],
            loads[0].footprint_source,
        )
    };

    tick(&db, &heads, &mut probes, 1_000 + SETTLE_MS)
        .await
        .unwrap();
    assert_eq!(footprint().await, (LEGACY, None));
    let inventory = load_inventory(&db).await.unwrap();
    let qwen = &inventory.deployments[&DeploymentId::from(QWEN)];
    let loads = load_history(&db).await.unwrap();
    let need = need_of(&inventory, qwen, loads.get(&qwen.id), None, |_| None).unwrap();
    assert_eq!(need.basis, DeploymentNeedBasis::Stated);

    let mut measured_engine = engine(QWEN, EngineMemoryState::Complete, Some(ENGINE));
    measured_engine.peak_bytes = Some(ENGINE + (8 << 30));
    heads.apple(SP1, vec![measured_engine]);
    tick(&db, &heads, &mut probes, 6_000 + SETTLE_MS)
        .await
        .unwrap();
    assert_eq!(
        footprint().await,
        (ENGINE, Some(FootprintSource::EngineTree))
    );
    let loads = load_history(&db).await.unwrap();
    let need = need_of(&inventory, qwen, loads.get(&qwen.id), None, |_| None).unwrap();
    assert_eq!(need.basis, DeploymentNeedBasis::Measured);
    assert_eq!(need.per_machine[SP1], ENGINE + (8 << 30));
    assert_eq!(
        loads[&qwen.id][0].peak_evidence().unwrap()[SP1],
        ENGINE + (8 << 30)
    );
    let healthy_need = need_of(
        &inventory,
        qwen,
        loads.get(&qwen.id),
        Some(&healthy),
        |_| None,
    )
    .unwrap();
    assert_eq!(healthy_need.per_machine[SP1], ENGINE);

    heads.apple(
        SP1,
        vec![engine(QWEN, EngineMemoryState::Complete, Some(ENGINE + 1))],
    );
    tick(&db, &heads, &mut probes, 11_000 + SETTLE_MS)
        .await
        .unwrap();
    assert_eq!(footprint().await.0, ENGINE);
}
async fn insert_footprint(db: &LocalDb, gib: u64) {
    db.execute(
        "INSERT INTO inference_deployment_loads
               (deployment_id, profile_id, requested_at, finished_at, outcome, load_ms, footprint_json)
             VALUES (?1, ?1, 0, 1, 'healthy', 1, ?2)",
        params![DSV4F, format!("{{\"{SP1}\":{},\"{SP2}\":{}}}", gib << 30, gib << 30)],
    )
    .await
    .unwrap();
}
#[tokio::test]
async fn health_answering_before_the_start_script_exits_is_healthy() {
    let db = sparks_db("inference-control-health-first").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    let start_id = started(&db, &heads).await;

    tick(&db, &heads, &mut probes, 40_000).await.unwrap();
    let (_, probe_id, _, operation) = heads.last_sent();
    assert!(
        matches!(operation, DeploymentOperation::Probe { .. }),
        "a starting deployment is probed"
    );
    on_report(
        &db,
        report(
            &probe_id,
            DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        ),
        403_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 403_000,
            load_ms: Some(401_000)
        }
    );
    let states = load_states(&db).await.unwrap();
    assert_eq!(
        states[&DeploymentId::from(DSV4F)].command_id.as_deref(),
        Some(start_id.as_str()),
        "the start script is still running"
    );

    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        404_000,
    )
    .await
    .unwrap();
    let late =
        "the start command exited 1 after its health check had answered: warm-up request timed out";
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Failed {
                reason: late.into(),
                infrastructure: false,
            },
        ),
        450_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 403_000,
            load_ms: Some(401_000)
        },
        "health decides, not the script"
    );
    let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
    assert_eq!(loads.len(), 1);
    assert_eq!(
        (
            loads[0].healthy,
            loads[0].load_ms,
            loads[0].reason.as_deref()
        ),
        (true, Some(401_000), Some(late))
    );
}
#[tokio::test]
async fn a_starts_timing_lands_on_its_load_and_a_superseded_ones_does_not() {
    let timed = DeploymentPhaseReport::Healthy {
        ran_start: true,
        timing: Some(split_timing()),
    };
    async fn engine(db: &LocalDb) -> Vec<(Option<u64>, Option<u64>)> {
        load_history(db).await.unwrap()[&DeploymentId::from(DSV4F)]
            .iter()
            .map(|load| (load.load_ms, load.engine_load_ms()))
            .collect()
    }

    let db = sparks_db("inference-control-timing-reported").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let start_id = started(&db, &heads).await;
    on_report(&db, report(&start_id, timed.clone()), 213_000)
        .await
        .unwrap();
    assert_eq!(
        engine(&db).await,
        [(Some(211_000), Some(5_000))],
        "the startup total stays the runner's own, beside the head's split"
    );

    let db = sparks_db("inference-control-timing-probed").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    let start_id = started(&db, &heads).await;
    tick(&db, &heads, &mut probes, 40_000).await.unwrap();
    let (_, probe_id, _, _) = heads.last_sent();
    on_report(
        &db,
        report(
            &probe_id,
            DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        ),
        213_000,
    )
    .await
    .unwrap();
    assert_eq!(engine(&db).await, [(Some(211_000), None)]);
    on_report(&db, report("start-old", timed.clone()), 214_000)
        .await
        .unwrap();
    assert_eq!(
        engine(&db).await,
        [(Some(211_000), None)],
        "another command's timing is recorded nowhere"
    );
    on_report(&db, report(&start_id, timed), 214_000)
        .await
        .unwrap();
    assert_eq!(engine(&db).await, [(Some(211_000), Some(5_000))]);
}
#[tokio::test]
async fn only_the_running_starts_progress_is_kept_and_only_while_it_runs() {
    use cairn_common::executor_protocol::{StartStep, WeightBytes};

    let db = sparks_db("inference-control-progress").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let start_id = started(&db, &heads).await;
    let at = |done| DeploymentPhaseReport::Starting {
        progress: Some(StartProgress {
            step: StartStep::Weights,
            rank: 1,
            weights: WeightBytes {
                done,
                cached: 0,
                total: Some(16_800_000_000),
            },
        }),
    };
    async fn held(db: &LocalDb) -> Option<u64> {
        start_progress(db)
            .await
            .unwrap()
            .get(&DeploymentId::from(DSV4F))
            .map(|progress| progress.weights.done)
    }
    on_report(&db, report(&start_id, at(1_000)), 4_000)
        .await
        .unwrap();
    assert_eq!(held(&db).await, Some(1_000));
    on_report(&db, report("start-old", at(9_999)), 5_000)
        .await
        .unwrap();
    assert_eq!(
        held(&db).await,
        Some(1_000),
        "a superseded start's progress is dropped"
    );
    on_report(&db, report(&start_id, at(8_000_000_000)), 6_000)
        .await
        .unwrap();
    assert_eq!(held(&db).await, Some(8_000_000_000));
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: Some(split_timing()),
            },
        ),
        530_000,
    )
    .await
    .unwrap();
    assert_eq!(
        held(&db).await,
        None,
        "a healthy deployment carries no start progress"
    );
}
#[tokio::test]
async fn a_start_script_that_never_exits_is_healthy_and_stays_so() {
    let db = sparks_db("inference-control-foreground").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    let start_id = started(&db, &heads).await;
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        302_000,
    )
    .await
    .unwrap();
    let past_every_bound = 2_000 + (control::START_REPORT_BOUND_SECS as i64 + 60) * 1_000;
    tick(&db, &heads, &mut probes, past_every_bound)
        .await
        .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 302_000,
            load_ms: Some(300_000)
        }
    );
}
#[tokio::test]
async fn an_engine_that_stops_answering_fails_and_frees_its_machines() {
    let db = sparks_db("inference-control-health-lost").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    let start_id = started(&db, &heads).await;
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        400_000,
    )
    .await
    .unwrap();
    tick(&db, &heads, &mut probes, 440_000).await.unwrap();
    let (_, probe_id, _, operation) = heads.last_sent();
    assert!(matches!(operation, DeploymentOperation::Probe { .. }));
    on_report(
        &db,
        report(&probe_id, DeploymentPhaseReport::Stopped),
        441_000,
    )
    .await
    .unwrap();
    let failed = phase(&db, DSV4F).await;
    assert_eq!(
        failed,
        Phase::Failed {
            at_ms: 441_000,
            reason: "it stopped answering its health check".into(),
            was_healthy: true,
            cause: FailureCause::Profile,
        }
    );
    assert!(!failed.reserves(), "both Sparks are released");
}
#[tokio::test]
async fn gpu_memory_collapsing_under_a_start_or_a_healthy_model_fails_it() {
    let db = sparks_db("inference-control-collapse").await;
    let heads = FakeHeads::default();
    insert_footprint(&db, 100).await;
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    started(&db, &heads).await;

    heads.attach(SP1, 28, 82);
    heads.attach(SP2, 28, 82);
    tick(&db, &heads, &mut probes, 10_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "starting");
    heads.attach(SP1, 110, 0);
    tick(&db, &heads, &mut probes, 15_000).await.unwrap();
    let Phase::Failed { at_ms, reason, .. } = phase(&db, DSV4F).await else {
        panic!("the start failed");
    };
    assert_eq!(at_ms, 15_000);
    assert_eq!(
        reason,
        "its engine is gone: the memory it held on bginf-sp1 fell to 0.0 GiB after reaching 82.0 GiB (its footprint is 100.0 GiB)"
    );
    let loads = &load_history(&db).await.unwrap()[&DeploymentId::from(DSV4F)];
    assert_eq!(
        (loads[0].healthy, loads[0].reason.as_deref()),
        (false, Some(reason.as_str()))
    );

    heads.attach(SP2, 110, 0);
    request(&db, &heads, DSV4F, Request::Start, 20_000)
        .await
        .unwrap();
    launch(&db, &heads, &DSV4F.into(), 21_000).await.unwrap();
    let (_, start_id, _, _) = heads.last_sent();
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        100_000,
    )
    .await
    .unwrap();
    heads.attach(SP1, 10, 100);
    heads.attach(SP2, 10, 100);
    tick(&db, &heads, &mut probes, 101_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "healthy");
    heads.attach(SP2, 110, 1);
    tick(&db, &heads, &mut probes, 106_000).await.unwrap();
    let Phase::Failed { reason, .. } = phase(&db, DSV4F).await else {
        panic!("the healthy model failed");
    };
    assert!(
        reason.contains("the memory it held on bginf-sp2 fell to 1.0 GiB"),
        "{reason}"
    );
}
#[tokio::test]
async fn a_rapid_restart_does_not_carry_the_previous_starts_peak_into_the_new_start() {
    let db = sparks_db("inference-control-rapid-restart").await;
    let heads = FakeHeads::default();
    insert_footprint(&db, 100).await;
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    let start_id = started(&db, &heads).await;
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        10_000,
    )
    .await
    .unwrap();
    heads.attach(SP1, 28, 82);
    heads.attach(SP2, 28, 82);
    tick(&db, &heads, &mut probes, 11_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "healthy");

    request(&db, &heads, DSV4F, Request::Stop, 12_000)
        .await
        .unwrap();
    let (_, stop_id, _, operation) = heads.last_sent();
    assert!(matches!(operation, DeploymentOperation::Stop { .. }));
    on_report(
        &db,
        report(&stop_id, DeploymentPhaseReport::Stopped),
        13_000,
    )
    .await
    .unwrap();
    request(&db, &heads, DSV4F, Request::Start, 14_000)
        .await
        .unwrap();
    launch(&db, &heads, &DSV4F.into(), 15_000).await.unwrap();

    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    tick(&db, &heads, &mut probes, 16_000).await.unwrap();
    assert!(matches!(
        phase(&db, DSV4F).await,
        Phase::Starting {
            since_ms: 15_000,
            requested_ms: 14_000,
            ..
        }
    ));
}
#[tokio::test]
async fn a_start_ignores_pre_start_gpu_samples_but_still_fails_on_a_post_start_crash() {
    let db = sparks_db("inference-control-stale-gpu-sample").await;
    let heads = FakeHeads::default();
    insert_footprint(&db, 100).await;
    heads.attach(SP1, 28, 82);
    heads.attach(SP2, 110, 0);
    let mut probes = Probes::default();
    started(&db, &heads).await;

    tick(&db, &heads, &mut probes, 10_000).await.unwrap();
    heads.attach(SP1, 110, 0);
    tick(&db, &heads, &mut probes, 11_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "starting");

    heads.attach(SP1, 28, 82);
    tick(&db, &heads, &mut probes, 12_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "starting");
    heads.attach(SP1, 110, 0);
    tick(&db, &heads, &mut probes, 13_000).await.unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "failed");
}
#[tokio::test]
async fn a_start_ignores_the_previous_engine_but_fails_when_its_own_crashes() {
    use cairn_common::executor_protocol::EngineMemoryState;
    let run = |pid, held: Option<u64>| EngineMemoryReading {
        root_pid: Some(pid),
        ..engine(
            QWEN,
            held.map_or(EngineMemoryState::Gone, |_| EngineMemoryState::Complete),
            held,
        )
    };
    let old = |held| run(1, held);
    let new = |held| run(2, held);
    for (clock, executor_clock_ms) in [("ahead", 60_000), ("level", 0), ("behind", -60_000)] {
        for (case, samples) in [
            (
                "old engine seen going",
                vec![old(Some(ENGINE)), old(None), new(Some(ENGINE)), new(None)],
            ),
            ("new engine at once", vec![new(Some(ENGINE)), new(None)]),
        ] {
            let name = format!("{case}, clock {clock}");
            let db = sparks_db(&format!(
                "inference-control-previous-engine-{clock}-{}",
                samples.len()
            ))
            .await;
            db.execute(
                "UPDATE inference_profiles SET body_json = ?2 WHERE id = ?1",
                params![QWEN, serde_json::to_string(&apple(QWEN)).unwrap()],
            )
            .await
            .unwrap();
            let heads = FakeHeads::default();
            let sample = |sampled_ms: i64, engine| {
                let at = (sampled_ms + executor_clock_ms) as u64;
                heads.apple_at(SP1, at, vec![engine]);
            };
            heads.attach(SP1, 100, 0);
            sample(100_500, old(Some(ENGINE)));
            let mut probes = Probes::default();
            request(&db, &heads, QWEN, Request::Start, 100_000)
                .await
                .unwrap();
            launch(&db, &heads, &QWEN.into(), 101_000).await.unwrap();

            let mut now_ms = 101_000;
            for engine in samples {
                assert_eq!(phase(&db, QWEN).await.label(), "starting", "{name}");
                now_ms += 1_000;
                sample(now_ms - 500, engine);
                tick(&db, &heads, &mut probes, now_ms).await.unwrap();
            }
            let Phase::Failed {
                at_ms,
                reason,
                was_healthy,
                ..
            } = phase(&db, QWEN).await
            else {
                panic!("the new engine's crash failed the start: {name}");
            };
            assert_eq!(at_ms, now_ms);
            assert!(!was_healthy);
            assert!(
                reason.contains(
                    "the memory it held on bginf-sp1 fell to 0.0 GiB after reaching 15.8 GiB"
                ),
                "{reason}"
            );
        }
    }
}
#[tokio::test]
async fn a_reserving_start_records_what_it_waits_on_and_gives_up_at_its_bound() {
    let db = sparks_db("inference-control-wait").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    let mut probes = Probes::default();
    request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    note_waiting(
        &db,
        &DSV4F.into(),
        "memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB".into(),
        2_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Reserving {
            since_ms: 1_000,
            waiting_on: Some("memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB".into()),
            withheld: false,
        }
    );
    tick(&db, &heads, &mut probes, 3_000).await.unwrap();
    let (_, probe_id, _, operation) = heads.last_sent();
    assert!(
        matches!(operation, DeploymentOperation::Probe { .. }),
        "it may already be running"
    );
    assert!(probe_id.starts_with(PROBE_PREFIX));

    let bound = (control::FIT_WAIT_SECS as i64 + 1) * 1_000;
    tick(&db, &heads, &mut probes, 1_000 + bound).await.unwrap();
    let Phase::Failed { reason, .. } = phase(&db, DSV4F).await else {
        panic!("a start that never fits fails");
    };
    assert!(
        reason.contains("memory: bginf-sp2 has 20.0 GiB free and needs 100.0 GiB"),
        "{reason}"
    );
}
#[tokio::test]
async fn a_reserving_start_whose_model_already_answers_is_adopted() {
    let db = sparks_db("inference-control-adopt").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    on_report(
        &db,
        report(
            "probe-1",
            DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        ),
        2_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 2_000,
            load_ms: None
        }
    );
}
#[tokio::test]
async fn a_second_start_and_an_unsendable_stop_are_refused_by_name() {
    let db = sparks_db("inference-control-refusals").await;
    let heads = FakeHeads::default();
    request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    assert_eq!(
        request(&db, &heads, DSV4F, Request::Start, 1_002)
            .await
            .unwrap_err(),
        "Cairn did not start dsv4f-tp2: it is already starting"
    );
    assert!(request(&db, &heads, "nope", Request::Start, 1_003)
        .await
        .unwrap_err()
        .starts_with("there is no deployment nope"));

    let said = request(&db, &heads, DSV4F, Request::Stop, 1_004)
        .await
        .unwrap();
    assert!(said.contains("nothing ran"), "{said}");

    *heads.refuse.lock().unwrap() = Some("executor bginf-sp1 is not attached".into());
    let refusal = request(&db, &heads, DSV4F, Request::Stop, 1_005)
        .await
        .unwrap_err();
    assert_eq!(
        refusal,
        "Cairn did not stop dsv4f-tp2: the stop could not be sent: executor bginf-sp1 is not attached"
    );
    assert_eq!(phase(&db, DSV4F).await.label(), "failed");
}
#[tokio::test]
async fn a_stopped_model_back_after_a_power_cycle_is_healthy_again() {
    let db = sparks_db("inference-control-power-cycle").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    let mut probes = Probes::default();
    request(&db, &heads, DSV4F, Request::Stop, 1_000)
        .await
        .unwrap();
    let (_, stop_id, _, _) = heads.last_sent();
    on_report(&db, report(&stop_id, DeploymentPhaseReport::Stopped), 2_000)
        .await
        .unwrap();
    tick(&db, &heads, &mut probes, 3_000).await.unwrap();
    let (_, probe_id, _, operation) = heads.last_sent();
    assert!(matches!(operation, DeploymentOperation::Probe { .. }));
    on_report(
        &db,
        report(
            &probe_id,
            DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        ),
        4_000,
    )
    .await
    .unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "healthy");
}
#[tokio::test]
async fn a_deployment_cairn_never_touched_is_probed_once_and_adopted_if_it_answers() {
    let db = sparks_db("inference-control-untouched").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    let mut probes = Probes::default();
    tick(&db, &heads, &mut probes, 1_000).await.unwrap();
    assert!(
        heads.sent.lock().unwrap().is_empty(),
        "the tick probes only rows"
    );

    probe_unknown(&db, &heads, &mut probes, 1_000)
        .await
        .unwrap();
    let probed: Vec<String> = heads
        .sent
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, _, op)| matches!(op, DeploymentOperation::Probe { .. }))
        .map(|(_, _, deployment, _)| deployment.clone())
        .collect();
    assert_eq!(probed, [DSV4F, QWEN]);
    probe_unknown(&db, &heads, &mut probes, 2_000)
        .await
        .unwrap();
    assert_eq!(
        heads.sent.lock().unwrap().len(),
        2,
        "not again within the interval"
    );

    let (_, probe_id, _, _) = heads.sent.lock().unwrap()[0].clone();
    on_report(
        &db,
        report(
            &probe_id,
            DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        ),
        3_000,
    )
    .await
    .unwrap();
    assert_eq!(
        phase(&db, DSV4F).await,
        Phase::Healthy {
            since_ms: 3_000,
            load_ms: None
        }
    );
    on_report(
        &db,
        DeploymentReportReceived {
            deployment: QWEN.into(),
            ..report("probe-2", DeploymentPhaseReport::Stopped)
        },
        3_000,
    )
    .await
    .unwrap();
    assert!(
        !load_states(&db)
            .await
            .unwrap()
            .contains_key(&DeploymentId::from(QWEN)),
        "one that does not answer stays unknown"
    );
    let probes_of = |heads: &FakeHeads, deployment: &str| {
        heads
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, d, op)| {
                d == deployment && matches!(op, DeploymentOperation::Probe { .. })
            })
            .count()
    };
    probe_unknown(&db, &heads, &mut probes, 1_000 + 10 * PROBE_INTERVAL_MS)
        .await
        .unwrap();
    assert_eq!(
        probes_of(&heads, QWEN),
        1,
        "a silent deployment is not asked again while its head stays attached"
    );
    heads.detach(SP1);
    probe_unknown(&db, &heads, &mut probes, 1_000 + 11 * PROBE_INTERVAL_MS)
        .await
        .unwrap();
    heads.attach(SP1, 110, 0);
    probe_unknown(&db, &heads, &mut probes, 1_000 + 12 * PROBE_INTERVAL_MS)
        .await
        .unwrap();
    assert_eq!(
        probes_of(&heads, QWEN),
        2,
        "its head attaching again asks once more"
    );
    assert!(heads.starts().is_empty());
}

#[tokio::test]
async fn an_unreadable_key_holds_a_start_and_a_stop_and_silences_probes() {
    use cairn_core::security::secret_store::break_for_test;

    let db = sparks_db("inference-control-unreadable-key").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    let id = DeploymentId::from(DSV4F);
    let sent = || heads.sent.lock().unwrap().len();
    let start = |at| request(&db, &heads, DSV4F, Request::Start, at);
    let stop = |at| request(&db, &heads, DSV4F, Request::Stop, at);

    start(1_000).await.unwrap();
    let broken = break_for_test();
    launch(&db, &heads, &id, 2_000).await.unwrap();
    let Phase::Reserving {
        waiting_on: Some(why),
        ..
    } = phase(&db, DSV4F).await
    else {
        panic!("the start waits for its key");
    };
    assert!(why.contains("API key could not be read"), "{why}");
    assert_eq!(sent(), 0);
    drop(broken);

    launch(&db, &heads, &id, 3_000).await.unwrap();
    let (_, start_id, _, operation) = heads.last_sent();
    let DeploymentOperation::Start {
        api_key: Some(started_with),
        ..
    } = operation
    else {
        panic!("a start was sent with a key");
    };
    on_report(
        &db,
        report(
            &start_id,
            DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: None,
            },
        ),
        4_000,
    )
    .await
    .unwrap();

    let before = sent();
    let mut probes = Probes::default();
    let broken = break_for_test();
    tick(&db, &heads, &mut probes, 5_000).await.unwrap();
    let refused = stop(6_000).await.unwrap_err();
    assert!(refused.contains("API key could not be read"), "{refused}");
    assert_eq!(phase(&db, DSV4F).await.label(), "healthy");
    assert_eq!(sent(), before, "nothing is sent without the key");
    drop(broken);

    tick(&db, &heads, &mut probes, 5_000 + PROBE_INTERVAL_MS)
        .await
        .unwrap();
    let (_, _, _, operation) = heads.last_sent();
    assert!(
        matches!(&operation, DeploymentOperation::Probe { api_key, .. } if api_key.as_ref() == Some(&started_with))
    );
    stop(6_000 + PROBE_INTERVAL_MS).await.unwrap();
    let (_, _, _, operation) = heads.last_sent();
    assert!(
        matches!(&operation, DeploymentOperation::Stop { api_key, .. } if api_key.as_ref() == Some(&started_with))
    );
}

#[tokio::test]
async fn a_start_that_was_never_sent_can_be_cancelled_without_its_key() {
    let db = sparks_db("inference-control-cancel-unreadable").await;
    let heads = FakeHeads::default();
    heads.attach(SP1, 110, 0);
    heads.attach(SP2, 110, 0);
    request(&db, &heads, DSV4F, Request::Start, 1_000)
        .await
        .unwrap();
    let _broken = cairn_core::security::secret_store::break_for_test();
    request(&db, &heads, DSV4F, Request::Stop, 2_000)
        .await
        .unwrap();
    assert_eq!(phase(&db, DSV4F).await.label(), "stopped");
    assert!(heads.sent.lock().unwrap().is_empty());
}
