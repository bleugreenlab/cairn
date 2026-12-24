use std::sync::Arc;

use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CommandResourceIdentity, PlacementRejectionReason,
};

use cairn_common::wire_vocabulary::Measurement;

use crate::connection::{kernel_kills_for_memory, selected_executor};
use crate::reservation_plan::ReservationPlan;
use crate::runtime::FleetRuntime;
use crate::testing::{fleet_entry_at, provenance_request};
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    MachineMemory, ProcessBatch, ProcessBatchExecution, ProcessBatchItem, ProcessSandboxMode,
};

type Fleet = FleetRuntime<()>;
use crate::placement_facts::{judge_process_evidence, ProcessFit};
use crate::resource_profiles;

const GIB: u64 = 1 << 30;

fn rustc(peak_bytes: u64, kills_here: Option<(u32, u64)>) -> resource_profiles::ProcessDemand {
    resource_profiles::ProcessDemand {
        peak_bytes,
        name: Some("rustc".into()),
        suite: Some("rust-tests".into()),
        measured_on: Some("bgsrv-ub2-device:bgsrv-ub2".into()),
        kills_here: kills_here.map(
            |(alone, machine_total_bytes)| resource_profiles::SuiteKills {
                alone,
                machine_total_bytes,
                memory_brake: Some(true),
                crowded: None,
                event: None,
            },
        ),
        basis: Default::default(),
    }
}

const SP1_TOTAL: u64 = 130_663_231_488;
const SP1_STANDING: u64 = 10_029_236_224;
const SP1: &str = "bginf-sp1-device:bginf-sp1";

fn sp1_rustc(kills: resource_profiles::SuiteKills) -> resource_profiles::ProcessDemand {
    resource_profiles::ProcessDemand {
        measured_on: Some("bginf-sp2-device:bginf-sp2".into()),
        kills_here: Some(kills),
        ..rustc(26_017_456_128, None)
    }
}

fn sp1_crowded() -> cairn_common::executor_protocol::CrowdedKills {
    cairn_common::executor_protocol::CrowdedKills {
        count: 3,
        most_co_resident: Some(18),
        memory_brake: false,
        last_killed_at_unix_ms: 1_794_100_665_217,
    }
}

#[test]
fn crowded_kills_do_not_end_a_machines_fit() {
    let crowded = sp1_rustc(resource_profiles::SuiteKills {
        crowded: Some(sp1_crowded()),
        ..Default::default()
    });
    assert_eq!(
        refuse(&crowded, SP1_TOTAL, Some(SP1_STANDING), None, SP1),
        None
    );
}

fn refuse(
    demand: &resource_profiles::ProcessDemand,
    total_bytes: u64,
    standing_bytes: Option<u64>,
    memory_budget_bytes: Option<u64>,
    here: &str,
) -> Option<PlacementRejectionReason> {
    let evidence = resource_profiles::ProcessEvidence {
        demand: Some(demand.clone()),
        unattributed: None,
        unmeasured_compile: false,
        test_phase: None,
        unreadable_memory: Vec::new(),
        slot_tree: None,
    };
    match judge_process_evidence(
        &evidence,
        total_bytes,
        standing_bytes,
        memory_budget_bytes,
        None,
        here,
        true,
    )? {
        ProcessFit::Refused(reason) => Some(reason),
        ProcessFit::Waived(waiver) => {
            panic!("a named demand on Linux is never waived: {waiver:?}")
        }
        ProcessFit::Deferred(misfit) => {
            panic!("a measured demand is never deferred: {misfit:?}")
        }
    }
}

#[test]
fn a_ten_gib_process_fits_a_large_machine_and_not_a_small_one() {
    let demand = rustc(10 * GIB, None);
    refuse(
        &demand,
        13 * GIB,
        Some(2 * GIB + 7 * GIB / 10),
        Some(11 * GIB),
        "bgsrv-ub-device:bgsrv-ub",
    )
    .expect("refused on the small machine");
    assert_eq!(
        refuse(
            &demand,
            125 * GIB,
            Some(6 * GIB),
            Some(110 * GIB),
            "fedora:fedora"
        ),
        None
    );
}

#[test]
fn without_standing_use_the_cap_is_the_capacity() {
    let Some(PlacementRejectionReason::ProcessTooLarge(misfit)) = refuse(
        &rustc(7 * GIB, None),
        13 * GIB,
        None,
        Some(11 * GIB),
        "bgsrv-ub-device:bgsrv-ub",
    ) else {
        panic!("8.75 GiB does not fit an 8.25 GiB cap");
    };
    assert_eq!(
        misfit.capacity_bytes,
        resource_profiles::memory_reservation_cap(11 * GIB)
    );
}

#[test]
#[allow(clippy::single_element_loop)]
fn repeated_unknown_kills_preserve_the_process_size_guard() {
    let total = 13 * GIB;
    let here = "bgsrv-ub-device:bgsrv-ub";
    for kills in [2] {
        assert_eq!(
            refuse(
                &rustc(2 * GIB, Some((kills, total))),
                total,
                Some(GIB),
                None,
                here
            ),
            None
        );
        assert!(refuse(
            &rustc(20 * GIB, Some((kills, total))),
            total,
            Some(GIB),
            None,
            here
        )
        .is_some());
    }
}

#[test]
fn an_unnamed_peak_is_waived_on_any_platform_with_its_arithmetic_shown() {
    let here = "bgsrv-mac-device:bgsrv-mac";
    let evidence = resource_profiles::ProcessEvidence {
        demand: None,
        unattributed: Some(resource_profiles::ProcessDemand {
            peak_bytes: 16_751_935_488,
            name: None,
            suite: Some("rust-tests".into()),
            measured_on: Some(here.into()),
            kills_here: None,
            basis: Default::default(),
        }),
        unmeasured_compile: false,
        test_phase: None,
        unreadable_memory: Vec::new(),
        slot_tree: None,
    };
    let budget = Some(24 * GIB / 100 * 85);
    for kernel_kills in [false, true] {
        let Some(ProcessFit::Waived(waiver)) =
            judge_process_evidence(&evidence, 24 * GIB, None, budget, None, here, kernel_kills)
        else {
            panic!("an unnamed peak never refuses (kernel kills: {kernel_kills})");
        };
        assert_eq!(
            waiver.reason,
            cairn_common::executor_protocol::ProcessFitWaiverReason::UnattributedPeak
        );
    }
}

#[test]
fn a_named_misfit_is_waived_only_where_nothing_kills() {
    let evidence = resource_profiles::ProcessEvidence {
        demand: Some(rustc(10 * GIB, None)),
        unattributed: None,
        unmeasured_compile: false,
        test_phase: None,
        unreadable_memory: Vec::new(),
        slot_tree: None,
    };
    let judge = |kernel_kills| {
        judge_process_evidence(
            &evidence,
            13 * GIB,
            Some(2 * GIB),
            None,
            None,
            "m-device:m",
            kernel_kills,
        )
    };
    assert!(matches!(
        judge(true),
        Some(ProcessFit::Refused(
            PlacementRejectionReason::ProcessTooLarge(_)
        ))
    ));
    let Some(ProcessFit::Waived(waiver)) = judge(false) else {
        panic!("no kernel memory killer, no refusal");
    };
    assert_eq!(
        waiver.reason,
        cairn_common::executor_protocol::ProcessFitWaiverReason::NoMemoryKiller
    );
    assert!(!kernel_kills_for_memory("macos"));
    assert!(kernel_kills_for_memory("linux"));
}

#[test]
fn a_fitting_unnamed_peak_leaves_no_record() {
    let evidence = resource_profiles::ProcessEvidence {
        demand: Some(rustc(GIB, None)),
        unattributed: Some(resource_profiles::ProcessDemand {
            name: None,
            ..rustc(2 * GIB, None)
        }),
        unmeasured_compile: false,
        test_phase: None,
        unreadable_memory: Vec::new(),
        slot_tree: None,
    };
    assert_eq!(
        judge_process_evidence(
            &evidence,
            13 * GIB,
            Some(GIB),
            None,
            None,
            "m-device:m",
            true
        ),
        None
    );
}

const UB_TOTAL: u64 = 12_992_276_070;
const UB_STANDING: u64 = 2_684_354_560;
const UB: &str = "bgsrv-ub-device:bgsrv-ub";
const KILLED_RUSTC: u64 = 9_910_000_000;

fn linux(executor_class: &str, arch: &str) -> resource_profiles::ProfileContext {
    resource_profiles::ProfileContext {
        executor_class: executor_class.into(),
        os: "linux".into(),
        arch: arch.into(),
        toolchain_fingerprint: "bun\u{1f}rust".into(),
    }
}

fn workspace_compile(key: &str) -> CommandResourceIdentity {
    CommandResourceIdentity {
        version: 1,
        key: key.into(),
        suite: Some("workspace-compile".into()),
    }
}

fn rustc_completion(peak: u64, at: u64) -> CellExecutionMeta {
    CellExecutionMeta {
        stop: None,
        peak_process: Some(cairn_common::executor_protocol::PeakProcess {
            bytes: peak,
            name: Some("rustc".into()),
        }),
        ..resource_profiles::oom_killed_for_test(peak, None, 0, at)
    }
}

async fn evidence_on_ub(
    db: Arc<cairn_db::storage::LocalDb>,
    identity: &CommandResourceIdentity,
) -> resource_profiles::ProcessEvidence {
    let class = cairn_common::executor_protocol::CellCommandClass::CargoCheck;
    let suite = resource_profiles::suite_key("cairn", Some(identity), class);
    resource_profiles::resolve_process_demand(
        db,
        Some(identity),
        suite.as_deref(),
        class,
        None,
        &linux(UB, "x86_64"),
    )
    .await
}

#[tokio::test]
async fn an_aarch64_peak_refuses_a_cold_x86_identity_on_the_small_machine() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-fit-borrowed.db").await);
    let id = workspace_compile("workspace-compile:6a649d48");
    let unnamed = CellExecutionMeta {
        peak_process: None,
        ..rustc_completion(4 * GIB, 1)
    };
    resource_profiles::observe_completed(
        db.clone(),
        Some(&id),
        CellCommandClass::CargoTest,
        &linux("fedora:fedora", "x86_64"),
        &unnamed,
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::CompletedSource::default(),
    )
    .await;
    resource_profiles::observe_completed(
        db.clone(),
        Some(&id),
        CellCommandClass::CargoTest,
        &linux("bginf-sp1-device:bginf-sp1", "aarch64"),
        &rustc_completion(12 * GIB, 2),
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let evidence = evidence_on_ub(db, &id).await;
    let Some(ProcessFit::Refused(PlacementRejectionReason::ProcessTooLarge(misfit))) =
        judge_process_evidence(&evidence, UB_TOTAL, Some(UB_STANDING), None, None, UB, true)
    else {
        panic!("a borrowed measurement refuses like one taken here: {evidence:?}");
    };
    misfit.describe();
    assert_eq!(
        judge_process_evidence(
            &evidence,
            62 * GIB,
            Some(4 * GIB),
            None,
            None,
            "bbs:bbs",
            true
        ),
        None,
        "a 62 GiB machine holds it"
    );
}

#[test]
fn the_executors_memory_bound_is_what_one_process_can_have() {
    const UB2_TOTAL: u64 = 154 * GIB / 10;
    const UB2_BOUND: u64 = 45 * GIB / 4;
    let evidence = resource_profiles::ProcessEvidence {
        demand: Some(resource_profiles::ProcessDemand {
            peak_bytes: 10 * GIB,
            name: Some("rustc".into()),
            suite: Some("rust-tests".into()),
            measured_on: Some("bginf-sp1-device:bginf-sp1".into()),
            kills_here: None,
            basis: cairn_common::executor_protocol::ProcessDemandBasis::ThisPlatform,
        }),
        ..resource_profiles::ProcessEvidence::default()
    };
    let judge = |bound| {
        judge_process_evidence(
            &evidence,
            UB2_TOTAL,
            Some(2 * GIB),
            None,
            bound,
            "bgsrv-ub2-device:bgsrv-ub2",
            true,
        )
    };
    assert_eq!(judge(None), None, "13.4 GiB of room holds 12.5 GiB");
    let Some(ProcessFit::Refused(PlacementRejectionReason::ProcessTooLarge(misfit))) =
        judge(Some(UB2_BOUND))
    else {
        panic!("the bound refuses it");
    };
    assert_eq!(misfit.capacity_bytes, UB2_BOUND);
    assert_eq!(misfit.bound_bytes, Some(UB2_BOUND));
    let Some(ProcessFit::Refused(PlacementRejectionReason::ProcessTooLarge(roomier))) =
        judge_process_evidence(
            &evidence,
            12 * GIB,
            Some(2 * GIB),
            None,
            Some(UB2_BOUND),
            "m-device:m",
            true,
        )
    else {
        panic!("10 GiB of room refuses 12.5 GiB");
    };
    assert_eq!(roomier.bound_bytes, None);
}

#[test]
fn a_proved_heavy_prior_refuses_only_a_killing_kernel_that_cannot_fit_it() {
    let mut evidence = resource_profiles::ProcessEvidence {
        demand: Some(resource_profiles::ProcessDemand {
            peak_bytes: 33 * GIB,
            name: Some("rustc".into()),
            suite: Some("class:cargoTest".into()),
            measured_on: None,
            kills_here: None,
            basis: cairn_common::executor_protocol::ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: Some("cairn-core".into()),
            },
        }),
        ..Default::default()
    };
    let judge = |evidence: &_, total, bound, kills| {
        judge_process_evidence(
            evidence,
            total,
            Some(0),
            None,
            bound,
            "ub2-device:ub2",
            kills,
        )
    };
    let total = 154 * GIB / 10;
    let bound = Some(45 * GIB / 4);
    let Some(ProcessFit::Refused(reason @ PlacementRejectionReason::ProcessTooLarge(_))) =
        judge(&evidence, total, bound, true)
    else {
        panic!("a proved misfit refuses");
    };
    assert!(reason.describe().contains("proved to compile cairn-core"));
    assert!(matches!(
        judge(&evidence, total, bound, false),
        Some(ProcessFit::Waived(waiver))
            if waiver.reason == cairn_common::executor_protocol::ProcessFitWaiverReason::NoMemoryKiller
    ));
    assert_eq!(judge(&evidence, 62 * GIB, None, true), None);
    evidence.demand.as_mut().unwrap().basis =
        cairn_common::executor_protocol::ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None,
        };
    assert!(matches!(
        judge(&evidence, total, bound, true),
        Some(ProcessFit::Deferred(_))
    ));
}

#[tokio::test]
async fn the_class_prior_defers_the_small_machine() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-fit-prior.db").await);
    resource_profiles::observe_suite(
        db.clone(),
        Some("cairn/rust-tests"),
        CellCommandClass::CargoTest,
        &linux("bgsrv-ub2-device:bgsrv-ub2", "x86_64"),
        &rustc_completion(KILLED_RUSTC, 1),
        resource_profiles::CompletionKind::Failed,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let evidence = evidence_on_ub(db, &workspace_compile("workspace-compile:cold")).await;
    let Some(ProcessFit::Deferred(misfit)) =
        judge_process_evidence(&evidence, UB_TOTAL, Some(UB_STANDING), None, None, UB, true)
    else {
        panic!("a class prior defers: {evidence:?}");
    };
    PlacementRejectionReason::ProcessDeferred(misfit).describe();
    assert_eq!(
        judge_process_evidence(
            &evidence,
            62 * GIB,
            Some(4 * GIB),
            None,
            None,
            "bbs:bbs",
            true
        ),
        None
    );
    assert!(
        matches!(
            judge_process_evidence(&evidence, 10 * GIB, None, None, None, UB, false),
            Some(ProcessFit::Waived(_))
        ),
        "a platform with no memory killer prices a prior as it prices a measurement"
    );
}

#[tokio::test]
async fn a_class_suites_peak_defers_an_unmeasured_command() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-fit-class-suite.db").await);
    let class = CellCommandClass::CargoTest;
    let bbs = linux("bbs-device:bbs", "x86_64");
    let windows = resource_profiles::ProfileContext {
        os: "windows".into(),
        ..linux("bgsrv-win-device:bgsrv-win", "x86_64")
    };
    let peak = 29_700 * GIB / 1000;
    let total = 27_800 * GIB / 1000;
    let standing = 23_300 * GIB / 1000;
    let codec = resource_profiles::ad_hoc_identity(
        "cairn",
        "cargo test --manifest-path src-tauri/Cargo.toml -p cairn-codec --lib -- one",
        class,
    )
    .unwrap();
    let configured = CommandResourceIdentity {
        version: 1,
        key: "rust-tests:cold".into(),
        suite: Some("rust-tests".into()),
    };
    let mut evidence = Vec::new();
    for identity in [&codec, &configured] {
        let suite = resource_profiles::suite_key("cairn", Some(identity), class);
        resource_profiles::observe_suite(
            db.clone(),
            suite.as_deref(),
            class,
            &bbs,
            &rustc_completion(peak, 1),
            resource_profiles::CompletionKind::Failed,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
        evidence.push(
            resource_profiles::resolve_process_demand(
                db.clone(),
                Some(identity),
                suite.as_deref(),
                class,
                None,
                &windows,
            )
            .await,
        );
    }
    let here = "bgsrv-win-device:bgsrv-win";
    let Some(ProcessFit::Deferred(misfit)) =
        judge_process_evidence(&evidence[0], total, Some(standing), None, None, here, true)
    else {
        panic!("a class suite's peak defers: {:?}", evidence[0]);
    };
    PlacementRejectionReason::ProcessDeferred(misfit).describe();
    assert!(
        matches!(
            judge_process_evidence(&evidence[1], total, Some(standing), None, None, here, true),
            Some(ProcessFit::Refused(
                PlacementRejectionReason::ProcessTooLarge(_)
            ))
        ),
        "a configured suite's peak is a measurement of the suite: {:?}",
        evidence[1]
    );
}

#[tokio::test]
async fn a_suite_killed_here_at_its_measured_size_is_refused_on_the_next_request() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-fit-killed.db").await);
    for at in [1, 2] {
        let mut kill = resource_profiles::oom_killed_for_test(KILLED_RUSTC, Some(UB_TOTAL), 0, at);
        if let Some(cairn_common::executor_protocol::CommandStop::OomKilled {
            process_name, ..
        }) = &mut kill.stop
        {
            *process_name = Some("rustc".into());
        }
        resource_profiles::observe_suite(
            db.clone(),
            Some("cairn/workspace-compile"),
            CellCommandClass::CargoTest,
            &linux(UB, "x86_64"),
            &kill,
            resource_profiles::CompletionKind::Failed,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
    let evidence = evidence_on_ub(db, &workspace_compile("workspace-compile:next")).await;
    let demand = evidence.demand.as_ref().unwrap();
    assert_eq!(
        demand
            .kills_here
            .as_ref()
            .map(|kills| (kills.alone, kills.machine_total_bytes)),
        Some((2, UB_TOTAL))
    );
    let Some(ProcessFit::Refused(reason)) =
        judge_process_evidence(&evidence, UB_TOTAL, Some(UB_STANDING), None, None, UB, true)
    else {
        panic!("refused where it was killed");
    };
    reason.describe();
}

#[tokio::test]
async fn an_old_kill_still_posted_is_never_counted_again() {
    const GIB: u64 = 1024 * 1024 * 1024;
    const DAY: u64 = 24 * 60 * 60 * 1_000;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("resident-kill-horizon.db").await);
    let pool = Fleet::default().open_admission_for_test();
    let now = unix_time_ms();
    let (id, mut entry) = fleet_entry_at("bgsrv-ub", "linux", 0, &[], now);
    Arc::make_mut(&mut entry.advertisement)
        .capabilities
        .memory_budget_bytes = Some(11_042_782_208);
    let kill = |pid: u32, at: u64, command: &str| cairn_common::executor_protocol::OomKillReport {
        killed_at_unix_ms: at,
        pid,
        process_name: Some("rustc".into()),
        footprint_bytes: Some(2 * GIB),
        owner: Some(
            cairn_common::executor_protocol::LiveUsageSubject::Resident {
                cell_id: "cell".into(),
                process_key: format!("terminal:{pid}"),
                generation: 1,
            },
        ),
        project_id: Some("p".into()),
        command_class: Some(cairn_common::executor_protocol::CellCommandClass::classify(
            command,
        )),
    };
    let old = kill(11, now - 3 * DAY, "cargo test -p cairn-core");
    let new = kill(12, now, "bun run test:frontend");
    {
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 13_000_000_000,
                available_bytes: 9 * GIB,
            },
        );
        health.memory_record.standing_bytes = Some(GIB);
        health.memory_record.oom_kills = vec![old.clone(), new];
    }
    let selected = selected_executor(&entry);
    let context = selected.profile_context();
    pool.connections.lock().insert(id, entry);
    let suite_a = resource_profiles::suite_key(
        "p",
        None,
        cairn_common::executor_protocol::CellCommandClass::CargoTest,
    )
    .unwrap();
    resource_profiles::observe_suite_kill(
        db.clone(),
        &suite_a,
        &context,
        &old,
        Some(13_000_000_000),
        false,
    )
    .await;
    for _ in 0..3 {
        pool.learn_resident_kills(db.clone(), &selected.executor_id, &context)
            .await;
    }
    let counts = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT suite_key, oom_crowded_kill_count FROM suite_memory_evidence ORDER BY suite_key",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((row.get::<String>(0)?, row.get::<i64>(1)?));
                }
                Ok(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        counts,
        vec![
            ("p/class:cargoTest".to_string(), 1),
            ("p/class:vitest".to_string(), 1)
        ]
    );
    assert_eq!(
        pool.resident_command_misfit(db, &selected, "p", Some("cargo test -p cairn-core"))
            .await,
        None,
        "one kill below the fit line still fits"
    );
}

#[tokio::test]
async fn a_terminal_command_a_batch_measured_is_judged_on_that_measurement() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("resident-measured-by-batch.db").await);
    let pool = Fleet::default().open_admission_for_test();
    let (id, mut entry) = fleet_entry_at("fedora", "linux", 0, &[], unix_time_ms());
    {
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            unix_time_ms(),
            MachineMemory {
                total_bytes: 125 * GIB,
                available_bytes: 100 * GIB,
            },
        );
        health.memory_record.standing_bytes = Some(16 * GIB);
    }
    let selected = selected_executor(&entry);
    let context = selected.profile_context();
    pool.connections.lock().insert(id, entry);
    let request = provenance_request();
    let project = request.project_id.clone();
    let gate = "bun run typecheck && bun run typecheck:webclient";
    let class = CellCommandClass::classify(gate);
    assert_eq!(class, CellCommandClass::Typecheck);
    let peak = |bytes: u64| CellExecutionMeta {
        stop: None,
        peak_process: Some(cairn_common::executor_protocol::PeakProcess {
            bytes,
            name: Some("bun".into()),
        }),
        ..resource_profiles::oom_killed_for_test(bytes, None, 0, 1)
    };
    resource_profiles::observe_suite(
        db.clone(),
        resource_profiles::suite_key(&project, None, class).as_deref(),
        class,
        &context,
        &peak(93 * GIB + 3 * GIB / 10),
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    let refused = pool
        .resident_command_misfit(db.clone(), &selected, &project, Some(gate))
        .await
        .expect("an unmeasured gate stands on its class's 93.3 GiB");
    assert!(
        refused.contains("cannot run this terminal's command"),
        "{refused}"
    );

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
            args: vec![gate.into()],
            ..batch_item()
        }],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let plan = ReservationPlan::new(db.clone(), &request, Some(&batch));
    let identity = plan
        .known_batch_identities()
        .next()
        .cloned()
        .expect("a classified batch command is minted an identity");
    resource_profiles::observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &peak(2_760 * 1024 * 1024),
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::CompletedSource::default(),
    )
    .await;
    assert_eq!(
        pool.resident_command_misfit(db.clone(), &selected, &project, Some(gate))
            .await,
        None,
        "the gate's own 2.7 GiB speaks for it, not its class's 93.3 GiB"
    );
    assert!(
        pool.resident_command_misfit(db, &selected, &project, Some("bunx tsc -p other"))
            .await
            .is_some(),
        "a typecheck no batch has measured still stands on its class"
    );
}

pub(super) fn batch_item() -> ProcessBatchItem {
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
        env: Vec::new(),
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    }
}
