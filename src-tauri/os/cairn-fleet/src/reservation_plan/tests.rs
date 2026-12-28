use super::*;
use crate::eligibility::capabilities_with_cores;
use crate::testing::{fleet_entry, NOW};
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, ExecutionWarmth, MutationPolicy, PlacementRejectionReason,
    ProcessBatchExecution, ProcessBatchItem, ProcessSandboxMode, RepositoryLocator,
};
use cairn_common::wire_vocabulary::CellPriority;

const GIB: u64 = 1 << 30;

#[tokio::test]
async fn rust_lint_prices_the_width_its_executor_will_run() {
    use cairn_common::executor_protocol::{
        BuildJobs, ExecutionAllocation, NoCapReason, PeakProcess,
    };
    use cairn_common::wire_vocabulary::ServiceBounds;

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("cargo-width.db").await);
    let mut request = provenance_request();
    request.command = "cargo clippy --workspace".into();
    request.command_class = CellCommandClass::CargoClippy;
    request.command_resource_identity.as_mut().unwrap().suite = Some("rust-lint".into());
    let plan = ReservationPlan::new(db.clone(), &request, None);
    let mut caps = capabilities_with_cores(8);
    caps.memory_budget_bytes = Some(14 * GIB);
    caps.service_bounds = Some(ServiceBounds {
        memory_max_bytes: Some(43 * GIB / 4),
        ..Default::default()
    });
    let context = ReservationPlan::context_for("device", "executor", &caps);
    for (jobs, tree) in [(8, 12 * GIB), (1, 171 * GIB / 20)] {
        let metadata = CellExecutionMeta {
            stop: None,
            allocation: Some(
                ExecutionAllocation::uncapped(jobs, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs::new(jobs)),
            ),
            peak_rss_bytes: Some(tree),
            peak_process: Some(PeakProcess {
                bytes: 851 * GIB / 100,
                name: Some("clippy-driver".into()),
            }),
            warmth: Some(ExecutionWarmth::Cold),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, u64::from(9 - jobs))
        };
        resource_profiles::observe_suite(
            db.clone(),
            plan.suite.as_deref(),
            request.command_class,
            &context,
            &metadata,
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
    for (supports_narrowing, expected_width) in [(false, 8), (true, 1)] {
        caps.memory_limited_cargo_jobs = supports_narrowing;
        let resolved = plan
            .resolve_for(
                &request,
                "device",
                "executor",
                &caps,
                0,
                resource_profiles::DurationContext {
                    class: request.command_class,
                    warmth: ExecutionWarmth::Cold,
                    now_unix_ms: NOW,
                },
            )
            .await;
        assert_eq!(
            resolved
                .rationale
                .slot_price
                .expect("width-specific tree")
                .jobs,
            expected_width
        );
        assert_eq!(resolved.reservation.concurrency_units, 8);
        if supports_narrowing {
            assert_eq!(
                resolved
                    .reservation
                    .cargo_jobs(8, caps.memory_budget_bytes, Some(43 * GIB / 4)),
                1
            );
            assert!(resolved.reservation.memory_charge_bytes() <= 43 * GIB / 4);
        } else {
            assert!(resolved.reservation.cargo_worker_demand_bytes.is_none());
        }
    }
}

#[tokio::test]
async fn a_stated_admission_floors_resolved_evidence_and_never_becomes_a_measurement() {
    use cairn_common::executor_protocol::{StatedAdmission, StatedMemorySetBy};
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("stated-admission.db").await);
    let mut request = provenance_request();
    request.command_class = CellCommandClass::Other;
    let inline = |body: &str, stated: Option<StatedAdmission>| ProcessBatchItem {
        stop_grace_ms: None,
        execution: ProcessBatchExecution::Direct,
        program: "uv".into(),
        args: vec!["run".into(), "-".into()],
        stdin: Some(body.into()),
        stated_admission: stated,
        ..cache_batch_item(Vec::new())
    };
    let batch = |sequential: bool, items: Vec<ProcessBatchItem>| ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let floor = |gib: u64| StatedAdmission {
        memory_bytes: Some(gib * GIB),
        ..StatedAdmission::default()
    };
    let capabilities = ExecutorCapabilities {
        memory_budget_bytes: Some(96 * GIB),
        ..capabilities_with_cores(16)
    };
    let resolve = |batch: ProcessBatch| {
        let (db, request, capabilities) = (db.clone(), request.clone(), capabilities.clone());
        async move {
            let plan = ReservationPlan::new(db, &request, Some(&batch));
            let resolved = plan
                .resolve_for(
                    &request,
                    "device",
                    "executor",
                    &capabilities,
                    0,
                    resource_profiles::DurationContext {
                        class: request.command_class,
                        warmth: ExecutionWarmth::Cold,
                        now_unix_ms: NOW,
                    },
                )
                .await;
            (plan, resolved)
        }
    };

    let (_, floored) = resolve(batch(true, vec![inline("build()", Some(floor(18)))])).await;
    assert_eq!(floored.reservation.memory_bytes, 18 * GIB);
    assert_eq!(floored.reservation.measured_peak_bytes, None);
    assert_ne!(
        floored.reservation.source,
        ResourceReservationSource::Learned
    );
    let stated = floored
        .reservation
        .stated
        .expect("the statement rides along");
    assert_eq!(stated.floor_bytes, Some(18 * GIB));
    assert!(!stated.exclusive);
    let rationale = floored
        .rationale
        .stated_admission
        .clone()
        .expect("runner-stamped provenance");
    assert_eq!(rationale.memory_set_by, StatedMemorySetBy::Floor);
    assert_eq!(rationale.items, [0]);
    assert_eq!(rationale.classified, CellCommandClass::Other);
    assert!(
        floored
            .memory_basis()
            .starts_with("priced on 18.0 GiB stated floor ("),
        "{}",
        floored.memory_basis()
    );

    let mut learned = floored.clone();
    learned.reservation.memory_bytes = 24 * GIB;
    learned.reservation.stated = None;
    learned.rationale.stated_admission = None;
    ReservationPlan::new(
        db.clone(),
        &request,
        Some(&batch(true, vec![inline("build()", Some(floor(18)))])),
    )
    .admission
    .expect("stated")
    .apply(&mut learned);
    assert_eq!(learned.reservation.memory_bytes, 24 * GIB);
    let rationale = learned.rationale.stated_admission.clone().unwrap();
    assert_eq!(rationale.memory_set_by, StatedMemorySetBy::Resolved);
    assert!(
        learned
            .memory_basis()
            .contains("24.0 GiB resolved (stated floor 18.0 GiB)"),
        "{}",
        learned.memory_basis()
    );

    let two = |sequential| {
        batch(
            sequential,
            vec![inline("a", Some(floor(10))), inline("b", Some(floor(8)))],
        )
    };
    assert_eq!(
        resolve(two(true)).await.1.reservation.memory_bytes,
        10 * GIB
    );
    assert_eq!(
        resolve(two(false)).await.1.reservation.memory_bytes,
        18 * GIB
    );

    let classed = |body: &str, class: CellCommandClass| {
        inline(
            body,
            Some(StatedAdmission {
                class: Some(class),
                ..floor(18)
            }),
        )
    };
    let identity = |item: ProcessBatchItem| {
        ReservationPlan::new(db.clone(), &request, Some(&batch(true, vec![item]))).batch_suites[0]
            .identity
            .clone()
    };
    let release = identity(classed("build()", CellCommandClass::ReleaseBuild))
        .expect("a stated class earns an identity");
    assert_eq!(
        identity(classed("build()", CellCommandClass::ReleaseBuild)),
        Some(release.clone())
    );
    assert_ne!(
        identity(classed("other()", CellCommandClass::ReleaseBuild)),
        Some(release.clone())
    );
    assert_ne!(
        identity(classed("build()", CellCommandClass::CargoCheck)),
        Some(release)
    );
    assert_eq!(identity(inline("build()", Some(floor(18)))), None);
    assert_eq!(identity(inline("build()", None)), None);
    let argv_body = |program: &str, flag: &str, body: &str| ProcessBatchItem {
        stop_grace_ms: None,
        execution: ProcessBatchExecution::Direct,
        program: program.into(),
        args: vec![flag.into(), body.into()],
        stdin: None,
        stated_admission: Some(StatedAdmission {
            class: Some(CellCommandClass::ReleaseBuild),
            ..floor(18)
        }),
        ..cache_batch_item(Vec::new())
    };
    for (program, flag) in [("bun", "-e"), ("python3", "-c")] {
        let first = identity(argv_body(program, flag, "build('a')"));
        assert!(first.is_some(), "{program}");
        assert_eq!(identity(argv_body(program, flag, "build('a')")), first);
        assert_ne!(
            identity(argv_body(program, flag, "build('b')")),
            first,
            "{program}"
        );
    }

    let (_, mut small) = fleet_entry("bginf-sp1", "linux", 0, &[]);
    small
        .advertisement
        .make_mut()
        .capabilities
        .memory_budget_bytes = Some(32 * GIB);
    let mut demand = floored.reservation.clone();
    demand.stated = Some(cairn_common::executor_protocol::StatedReservation {
        floor_bytes: Some(64 * GIB),
        exclusive: false,
    });
    let reason =
        crate::connection::stated_floor_rejection(&small, &demand).expect("refused outright");
    assert!(!crate::eligibility::waits_on_machine(&reason));
    assert_eq!(
        reason.describe(),
        "its caller stated a 64.0 GiB memory floor, and this machine admits at most 32.0 GiB"
    );
    assert_eq!(
        crate::connection::stated_floor_rejection(&small, &floored.reservation),
        None
    );
}

#[tokio::test]
async fn a_parallel_batch_is_charged_for_every_item_it_runs_at_once() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("parallel-batch-width.db").await);
    let mut request = provenance_request();
    request.command_class = CellCommandClass::Other;
    let batch = |sequential: bool, items: usize| ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: (0..items).map(|_| cache_batch_item(Vec::new())).collect(),
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let units = |batch: ProcessBatch, capabilities: ExecutorCapabilities| {
        let (db, request) = (db.clone(), request.clone());
        async move {
            let resolved = ReservationPlan::new(db, &request, Some(&batch))
                .resolve_for(
                    &request,
                    "device",
                    "executor",
                    &capabilities,
                    0,
                    resource_profiles::DurationContext {
                        class: request.command_class,
                        warmth: ExecutionWarmth::Cold,
                        now_unix_ms: NOW,
                    },
                )
                .await;
            assert!(
                resolved.reservation.memory_charge_bytes() > 0,
                "members without identities retain their conservative class prior"
            );
            resolved.reservation.concurrency_units
        }
    };

    assert_eq!(units(batch(false, 3), capabilities_with_cores(16)).await, 3);
    assert_eq!(
        units(batch(true, 3), capabilities_with_cores(16)).await,
        1,
        "a sequential batch runs one item at a time"
    );
    let small = capabilities_with_cores(2);
    assert_eq!(
        units(batch(false, 40), small.clone()).await,
        small.admission_concurrency_budget(),
        "a batch wider than the machine runs in waves rather than never fitting"
    );

    let mut compile = provenance_request();
    compile.command_class = CellCommandClass::CargoCheck;
    for sequential in [true, false] {
        let resolved = ReservationPlan::new(db.clone(), &compile, Some(&batch(sequential, 3)))
            .resolve_for(
                &compile,
                "device",
                "executor",
                &capabilities_with_cores(16),
                0,
                resource_profiles::DurationContext {
                    class: compile.command_class,
                    warmth: ExecutionWarmth::Cold,
                    now_unix_ms: NOW,
                },
            )
            .await;
        assert_eq!(resolved.reservation.concurrency_units, 8, "{sequential}");
    }

    let capabilities = capabilities_with_cores(12);
    let duration = resource_profiles::DurationContext {
        class: compile.command_class,
        warmth: ExecutionWarmth::Cold,
        now_unix_ms: NOW,
    };
    for batch in [None, Some(batch(true, 3)), Some(batch(false, 3))] {
        let plan = ReservationPlan::new(db.clone(), &compile, batch.as_ref());
        for (standing, expected, worked_out) in
            [(0, 12, 1), (2, 10, 1), (2, 10, 0), (3, 9, 1), (0, 12, 1)]
        {
            let resolved = plan
                .resolve_for(
                    &compile,
                    "device",
                    "executor",
                    &capabilities,
                    standing,
                    duration,
                )
                .await;
            assert_eq!(resolved.reservation.concurrency_units, expected);
            assert_eq!(plan.take_needs_worked_out(), worked_out);
            assert_eq!(plan.needs_held(), 1);
        }
    }
}

#[tokio::test]
async fn a_class_suites_build_jobs_never_price_an_ad_hoc_compile() {
    const GIB: u64 = 1 << 30;
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("class-suite-build-jobs.db").await);
    let mut capabilities = capabilities_with_cores(16);
    capabilities.memory_budget_bytes = Some(120 * GIB);
    capabilities.service_bounds = Some(cairn_common::wire_vocabulary::ServiceBounds {
        memory_max_bytes: Some(20 * GIB),
        ..Default::default()
    });
    let context = ReservationPlan::context_for("device", "executor", &capabilities);
    let request = provenance_request();
    let census = CellExecutionMeta {
        stop: None,
        peak_process: Some(cairn_common::executor_protocol::PeakProcess {
            bytes: 30 * GIB,
            name: Some("rustc".into()),
        }),
        build_job_processes: Some(cairn_common::executor_protocol::BuildJobProcesses {
            processes: 40,
            largest_bytes: 30 * GIB,
            typical_bytes: GIB,
        }),
        ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
    };
    for suite in ["class:cargoTest", "rust-tests"] {
        resource_profiles::observe_suite(
            db.clone(),
            Some(&format!("{}/{suite}", request.project_id)),
            CellCommandClass::CargoTest,
            &context,
            &census,
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
    let resolve = |item: ProcessBatchItem| {
        let (db, request, capabilities) = (db.clone(), request.clone(), capabilities.clone());
        async move {
            let batch = ProcessBatch {
                bucket_projection: None,
                grant_widening: None,
                preview: None,
                files: Vec::new(),
                runtime_packages: Vec::new(),
                sequential: true,
                stop_on_error: false,
                sandbox_mode: ProcessSandboxMode::Unconfined,
                timeout_bases: Vec::new(),
                items: vec![item],
                runner_context_id: None,
                execution_residency: None,
                containment: None,
                node_scratch: None,
            };
            ReservationPlan::new(db, &request, Some(&batch))
                .resolve_for(
                    &request,
                    "device",
                    "executor",
                    &capabilities,
                    0,
                    resource_profiles::DurationContext {
                        class: CellCommandClass::CargoTest,
                        warmth: ExecutionWarmth::Cold,
                        now_unix_ms: NOW,
                    },
                )
                .await
        }
    };
    let ad_hoc = ProcessBatchItem {
        stop_grace_ms: None,
        args: vec!["cargo test -p cairn-codec --lib".into()],
        ..cache_batch_item(Vec::new())
    };
    let configured = ProcessBatchItem {
        stop_grace_ms: None,
        command_resource_identity: Some(CommandResourceIdentity {
            version: 1,
            key: "rust-tests:cold".into(),
            suite: Some("rust-tests".into()),
        }),
        ..ad_hoc.clone()
    };
    let bound = 20 * GIB;

    let small = resolve(ad_hoc).await;
    assert_eq!(small.rationale.slot_price, None);
    assert!(
        small.reservation.memory_charge_bytes() <= bound,
        "another command's 30 GiB job never refuses this one at the bound: {:?}",
        small.reservation
    );
    assert_eq!(
        small
            .rationale
            .class_prior
            .as_ref()
            .map(|charge| charge.charged_bytes),
        Some(bound / 4 * 3),
        "charged the class's rustc up to the bound's share: {:?}",
        small.rationale
    );
    let identity = resource_profiles::ad_hoc_identity(
        &request.project_id,
        "cargo test -p cairn-codec --lib",
        CellCommandClass::CargoTest,
    )
    .unwrap();
    resource_profiles::observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &resource_profiles::ProfileContext {
            executor_class: "elsewhere-device:elsewhere".into(),
            ..context.clone()
        },
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 3 * GIB,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(3 * GIB, None, 0, 2)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let measured = resolve(ProcessBatchItem {
        stop_grace_ms: None,
        args: vec!["cargo test -p cairn-codec --lib -- one::test".into()],
        ..cache_batch_item(Vec::new())
    })
    .await;
    assert!(
        measured.reservation.memory_charge_bytes() >= 3 * GIB / 4 * 5,
        "a command measured on another machine is charged its own process: {:?}",
        measured.reservation
    );
    assert!(
        measured.rationale.class_prior.is_none()
            && measured.reservation.memory_charge_bytes() < 10 * GIB,
        "its own measurement, not the class's 30 GiB rustc (cairn/7870): {:?}",
        measured.reservation
    );
    let suite = resolve(configured).await;
    assert!(
        suite.reservation.memory_charge_bytes() > bound,
        "a configured suite's measured 30 GiB process is still refused at a 20 GiB bound: {:?}",
        suite.reservation
    );
}

#[tokio::test]
async fn work_with_no_measurement_of_its_own_is_charged_its_class_prior() {
    use cairn_common::executor_protocol::{
        fits, AnnouncedRoom, ClassPriorCharge, CompileSlots, MemoryRoom, Need, RoomShort,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    const GIB: u64 = 1 << 30;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("class-prior-charge.db").await);
    let mut capabilities = capabilities_with_cores(32);
    capabilities.memory_budget_bytes = Some(60 * GIB);
    let context = ReservationPlan::context_for("bbs-device", "bbs", &capabilities);
    let request = provenance_request();
    resource_profiles::observe_suite(
        db.clone(),
        Some(&format!("{}/class:cargoTest", request.project_id)),
        CellCommandClass::CargoTest,
        &resource_profiles::ProfileContext {
            executor_class: "fedora-device:fedora".into(),
            ..context.clone()
        },
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 24 * GIB,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let resolve = |capabilities: ExecutorCapabilities| {
        let (db, request) = (db.clone(), request.clone());
        async move {
            let batch = ProcessBatch {
                bucket_projection: None,
                grant_widening: None,
                preview: None,
                files: Vec::new(),
                runtime_packages: Vec::new(),
                sequential: true,
                stop_on_error: false,
                sandbox_mode: ProcessSandboxMode::Unconfined,
                timeout_bases: Vec::new(),
                items: vec![ProcessBatchItem {
                    stop_grace_ms: None,
                    args: vec!["cargo test -p cairn-common --lib".into()],
                    ..cache_batch_item(Vec::new())
                }],
                runner_context_id: None,
                execution_residency: None,
                containment: None,
                node_scratch: None,
            };
            ReservationPlan::new(db, &request, Some(&batch))
                .resolve_for(
                    &request,
                    "bbs-device",
                    "bbs",
                    &capabilities,
                    0,
                    resource_profiles::DurationContext {
                        class: CellCommandClass::CargoTest,
                        warmth: ExecutionWarmth::Cold,
                        now_unix_ms: NOW,
                    },
                )
                .await
        }
    };
    let estimate = 24 * GIB / 4 * 5;
    let resolved = resolve(capabilities.clone()).await;
    assert_eq!(
        resolved
            .process_evidence
            .demand
            .as_ref()
            .map(|demand| demand.demand_bytes()),
        Some(estimate),
        "placement judges it on the class's rustc"
    );
    assert!(resolved.reservation.memory_charge_bytes() >= estimate);
    assert_eq!(
        resolved.rationale.class_prior,
        Some(ClassPriorCharge {
            process_bytes: estimate,
            charged_bytes: estimate,
            suite: Some("class:cargoTest".into()),
            measured_on: Some("fedora".into()),
        })
    );

    let need = Need::of(
        &resolved.reservation,
        CellCommandClass::CargoTest,
        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
        true,
        PipeFloorWork::ShortCommand,
        false,
        None,
        CompileSlots::of(32),
    );
    let room = |owed_bytes: u64, compiling: u32| AnnouncedRoom {
        standing: Default::default(),
        slots: CompileSlots::of(32),
        compiling,
        test_cores: 0,
        cores: cairn_common::executor_protocol::Allowance {
            limit: 32,
            committed: u64::from(compiling) * 8,
        },
        memory: Some(MemoryRoom {
            available_bytes: 46 * GIB,
            owed_bytes,
            total_bytes: 46 * GIB,
        }),
        memory_budget: None,
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    };
    assert_eq!(fits(&room(0, 0), &need), Ok(()), "an idle machine takes it");
    assert!(matches!(
        fits(&room(30 * GIB + GIB / 2, 1), &need),
        Err(RoomShort::Memory(_))
    ));

    let mut small = capabilities.clone();
    small.memory_budget_bytes = Some(16 * GIB);
    let held = resolve(small).await;
    assert_eq!(held.reservation.memory_charge_bytes(), 12 * GIB);
    assert_eq!(
        held.rationale
            .class_prior
            .as_ref()
            .map(|charge| (charge.process_bytes, charge.charged_bytes)),
        Some((estimate, 12 * GIB))
    );
}

#[tokio::test]
async fn a_declared_reservation_is_refused_at_an_ungrouped_bound_by_its_measured_process() {
    const GIB: u64 = 1 << 30;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("declared-bound.db").await);
    let mut capabilities = capabilities_with_cores(16);
    capabilities.memory_budget_bytes = Some(120 * GIB);
    let context = ReservationPlan::context_for("device", "executor", &capabilities);
    let mut request = provenance_request();
    request.resource_reservation = ResourceReservation {
        memory_bytes: 4 * GIB,
        source: ResourceReservationSource::Declared,
        ..ResourceReservation::default()
    };
    resource_profiles::observe_suite(
        db.clone(),
        Some(&format!("{}/rust-tests", request.project_id)),
        CellCommandClass::CargoTest,
        &context,
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 30 * GIB,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            stop_grace_ms: None,
            args: vec!["cargo test --workspace".into()],
            command_resource_identity: Some(CommandResourceIdentity {
                version: 1,
                key: "rust-tests:cold".into(),
                suite: Some("rust-tests".into()),
            }),
            ..cache_batch_item(Vec::new())
        }],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let resolved = ReservationPlan::new(db, &request, Some(&batch))
        .resolve_for(
            &request,
            "device",
            "executor",
            &capabilities,
            0,
            resource_profiles::DurationContext {
                class: CellCommandClass::CargoTest,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: NOW,
            },
        )
        .await;
    assert_eq!(resolved.reservation.memory_bytes, 4 * GIB);
    assert_eq!(
        resolved.reservation.source,
        ResourceReservationSource::Declared
    );

    let (_, mut bounded) = fleet_entry("bounded", "linux", 0, &[]);
    assert!(bounded.health.host.shared_memory.is_none());
    bounded.advertisement.make_mut().capabilities.service_bounds =
        Some(cairn_common::wire_vocabulary::ServiceBounds {
            memory_max_bytes: Some(20 * GIB),
            ..Default::default()
        });
    assert_eq!(
        crate::connection::executor_bound_rejection(&bounded, &request.resource_reservation),
        None,
        "the 4 GiB statement alone runs under the bound"
    );
    let Some(PlacementRejectionReason::ExceedsExecutorMemoryBound {
        charge_bytes,
        bound_bytes,
    }) = crate::connection::executor_bound_rejection(&bounded, &resolved.reservation)
    else {
        panic!(
            "the measured 30 GiB process is refused at the 20 GiB bound: {:?}",
            resolved.reservation
        );
    };
    assert_eq!(bound_bytes, 20 * GIB);
    assert!(charge_bytes >= 30 * GIB, "{charge_bytes}");

    let (_, unbounded) = fleet_entry("unbounded", "linux", 0, &[]);
    assert_eq!(
        crate::connection::executor_bound_rejection(&unbounded, &resolved.reservation),
        None
    );
}

#[tokio::test]
async fn a_declared_concurrency_and_a_learned_lookup_are_both_on_the_record() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("reservation-provenance.db").await);
    let capabilities = capabilities_with_cores(16);
    let mut request = provenance_request();
    request.command_class = CellCommandClass::Other;
    request.resource_reservation = ResourceReservation {
        stated: None,
        memory_bytes: 0,
        disk_growth_bytes: 0,
        concurrency_units: 1,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    let resolved = ReservationPlan::new(db.clone(), &request, None)
        .resolve_for(
            &request,
            "device",
            "executor",
            &capabilities,
            0,
            resource_profiles::DurationContext {
                class: request.command_class,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: NOW,
            },
        )
        .await;
    assert_eq!(
        resolved.rationale.declared_concurrency_units,
        Some(1),
        "the declared half says who declared it"
    );
    assert_eq!(resolved.reservation.concurrency_units, 1);
    assert_eq!(
        resolved.reservation.source,
        ResourceReservationSource::Unmeasured,
        "declaring CPU concurrency must not declare memory or disable width pricing"
    );
    assert_eq!(
        resolved.rationale.fallback,
        Some(cairn_common::executor_protocol::ReservationFallback::NoProfileRecorded),
        "and the learned half still explains itself in its own terms"
    );

    request.resource_reservation.concurrency_units = ResourceReservation::WHOLE_MACHINE_CONCURRENCY;
    let exclusive = ReservationPlan::new(db.clone(), &request, None)
        .resolve_for(
            &request,
            "device",
            "executor",
            &capabilities,
            0,
            resource_profiles::DurationContext {
                class: request.command_class,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: NOW,
            },
        )
        .await;
    assert_eq!(
        exclusive.reservation.concurrency_units,
        capabilities.admission_concurrency_budget()
    );
    assert_eq!(
        exclusive.rationale.declared_concurrency_units,
        Some(capabilities.admission_concurrency_budget())
    );
    request.resource_reservation.concurrency_units = 0;
    let zero = ReservationPlan::new(db.clone(), &request, None)
        .resolve_for(
            &request,
            "device",
            "executor",
            &capabilities,
            0,
            resource_profiles::DurationContext {
                class: request.command_class,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: NOW,
            },
        )
        .await;
    assert_ne!(zero.reservation.source, ResourceReservationSource::Declared);
    assert_eq!(zero.rationale.declared_concurrency_units, Some(0));
    request.resource_reservation.memory_bytes = 123_456;
    let stated = ReservationPlan::new(db, &request, None)
        .resolve_for(
            &request,
            "device",
            "executor",
            &capabilities,
            0,
            resource_profiles::DurationContext {
                class: request.command_class,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: NOW,
            },
        )
        .await;
    assert_eq!(stated.reservation.memory_bytes, 123_456);
    assert_eq!(
        stated.reservation.source,
        ResourceReservationSource::Declared
    );
}

#[tokio::test]
async fn a_parked_requests_needs_are_worked_out_once_and_only_its_own_lessons_redo_them() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("needs-worked-out-once.db").await);
    let capabilities = capabilities_with_cores(16);
    let identity = |key: &str| CommandResourceIdentity {
        version: 1,
        key: key.into(),
        suite: None,
    };
    let (x, y) = (identity("needs-x"), identity("needs-y"));
    let request_for = |identity: &CommandResourceIdentity| {
        let mut request = provenance_request();
        request.command_resource_identity = Some(identity.clone());
        request
    };
    let (request_x, request_y) = (request_for(&x), request_for(&y));
    let (plan_x, plan_y) = (
        ReservationPlan::new(db.clone(), &request_x, None),
        ReservationPlan::new(db.clone(), &request_y, None),
    );
    let duration = resource_profiles::DurationContext {
        class: request_x.command_class,
        warmth: ExecutionWarmth::Cold,
        now_unix_ms: NOW,
    };
    macro_rules! place {
        ($plan:expr, $request:expr) => {
            $plan.resolve_for($request, "device", "executor", &capabilities, 0, duration)
        };
    }

    let unmeasured = place!(&plan_x, &request_x).await;
    place!(&plan_y, &request_y).await;
    assert_eq!(plan_x.take_needs_worked_out(), 1);
    assert_eq!(plan_y.take_needs_worked_out(), 1);
    assert_eq!(
        unmeasured.reservation.source,
        ResourceReservationSource::Unmeasured
    );

    let before = db.read_statement_count();
    for _ in 0..200 {
        assert_eq!(
            place!(&plan_x, &request_x).await.reservation,
            unmeasured.reservation
        );
        place!(&plan_y, &request_y).await;
    }
    assert_eq!(plan_x.take_needs_worked_out(), 0);
    assert_eq!(plan_y.take_needs_worked_out(), 0);
    assert_eq!(
        db.read_statement_count(),
        before,
        "a pass that learned nothing reads nothing"
    );

    let context = ReservationPlan::context_for("device", "executor", &capabilities);
    resource_profiles::seed_memory_profile_for_test(db.clone(), &x, &context, 6 * GIB).await;
    let learned = place!(&plan_x, &request_x).await;
    place!(&plan_y, &request_y).await;
    assert_eq!(plan_x.take_needs_worked_out(), 1);
    assert_eq!(plan_y.take_needs_worked_out(), 0);
    assert_eq!(
        learned.reservation.source,
        ResourceReservationSource::Learned
    );
    assert!(learned.reservation.memory_bytes >= 6 * GIB);

    drop(profile_reads::Writing::apart_from_needs(&db));
    place!(&plan_x, &request_x).await;
    assert_eq!(plan_x.take_needs_worked_out(), 0);

    plan_x
        .resolve_for(&request_x, "device", "other", &capabilities, 0, duration)
        .await;
    assert_eq!(plan_x.take_needs_worked_out(), 1);
    assert_eq!(plan_x.needs_held(), 2);
}

fn cache_batch_item(env: Vec<(String, String)>) -> ProcessBatchItem {
    ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "stream:0".into(),
        execution: ProcessBatchExecution::NativeShell,
        program: String::new(),
        args: vec!["cargo build".into()],
        env,
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    }
}

fn provenance_request() -> CellRequest {
    CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "provenance".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "cargo test --workspace".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::CargoTest,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 5_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: Some(CommandResourceIdentity {
            version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
            key: "check:rust".into(),
            suite: None,
        }),
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    }
}

#[tokio::test]
async fn needs_are_redone_for_every_fact_pricing_reads_and_for_no_other() {
    use cairn_common::executor_protocol::ContainmentObservations;
    use cairn_common::wire_vocabulary::ServiceBounds;
    type Edit = fn(&mut ExecutorCapabilities);

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("pricing-facts.db").await);
    let request = provenance_request();
    let plan = ReservationPlan::new(db, &request, None);
    let duration = resource_profiles::DurationContext {
        class: request.command_class,
        warmth: ExecutionWarmth::Cold,
        now_unix_ms: NOW,
    };
    let base = capabilities_with_cores(16);
    let edits: [(&str, u64, Edit); 10] = [
        ("os", 1, |caps| caps.os = "plan9".into()),
        ("arch", 1, |caps| caps.arch = "riscv64".into()),
        ("toolchains", 1, |caps| caps.toolchains.push("zig".into())),
        ("concurrency", 1, |caps| caps.concurrency_capacity = Some(3)),
        ("memory budget", 1, |caps| {
            caps.memory_budget_bytes = Some(5 * GIB)
        }),
        ("disk budget", 1, |caps| {
            caps.disk_budget_bytes = Some(5 * GIB)
        }),
        ("service bound", 1, |caps| {
            caps.service_bounds = Some(ServiceBounds {
                memory_max_bytes: Some(5 * GIB),
                ..Default::default()
            })
        }),
        ("cargo limit", 1, |caps| {
            caps.memory_limited_cargo_jobs = !caps.memory_limited_cargo_jobs
        }),
        ("containment", 0, |caps| {
            caps.containment = Some(ContainmentObservations::default())
        }),
        ("projects served", 0, |caps| {
            caps.projects_served.push("another".into())
        }),
    ];
    for (name, redone, edit) in edits {
        let mut changed = base.clone();
        edit(&mut changed);
        plan.resolve_for(&request, "device", "executor", &base, 0, duration)
            .await;
        plan.take_needs_worked_out();
        plan.resolve_for(&request, "device", "executor", &changed, 0, duration)
            .await;
        assert_eq!(plan.take_needs_worked_out(), redone, "{name}");
    }
    assert_eq!(plan.needs_held(), 1);
}
