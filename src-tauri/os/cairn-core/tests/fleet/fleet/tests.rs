use super::serialize_process_batch;
use super::*;
use cairn_core::runs::batches::types::{ResolvedRunBatch, RunSpec};
use cairn_core_base::storage::RowExt;
use cairn_fleet::candidate::HostedWork;
use cairn_fleet::check_declaration::PureVerdictBatchItem;
use cairn_fleet::eligibility::capabilities_with_cores;
use cairn_fleet::placement;
use cairn_fleet::testing::executing;
pub(super) use cairn_fleet::testing::fleet_entry_at;
use cairn_fleet::testing::fleet_residency_request;
use cairn_fleet::testing::pipes_reading;
use cairn_fleet::testing::place;
pub(super) use cairn_fleet::testing::spillable_request;
use cairn_fleet::testing::{
    claim_entry, colocated_link_with_executing_leader, completed_for, enqueue_owned_entry,
    provenance_request, result_identity,
};
use cairn_fleet::testing::{materialization_read_cell, runtime_update_hold_fixture};
use tokio::sync::oneshot;

mod resolved_batches;

use cairn_common::executor_protocol::{MachineMemory, ResidencyFence};
use cairn_common::wire_vocabulary::{CellAdmissionKind, Measurement};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

pub(super) async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("build-slots.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    orch
}

fn routed_fleet(path: std::path::PathBuf) -> Fleet {
    let fleet = Fleet::with_residency_route_path(path);
    fleet.enter_test_admission();
    fleet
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

#[test]
fn an_operator_act_needs_no_gate_for_the_login_shell() {
    let act = cairn_core::operator_requests::fenced_command::OperatorAct::for_test(
        cairn_common::requests::FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "gh auth status".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        },
    );
    let (act_request, batch) =
        super::operator_act::operator_act_submission(&act, "runner-context".into());
    assert!(batch
        .items
        .iter()
        .all(|item| !item.environment.is_executor()));
    assert!(act_request.required_peer_features.is_empty());
    const { assert!(cairn_common::executor_protocol::MIN_SUPPORTED_EXECUTOR_PROTOCOL >= 190) };
}

#[tokio::test]
async fn an_elapsed_horizon_under_a_live_substrate_diagnoses_rather_than_panicking() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.declare_colocated_substrate(ExecutorSubstrateState::CapacityBusy);
    let mut request = targeted_request("linux");
    request.executor = None;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_sub(1);

    let outcome = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap_err();

    let CellOutcome::Unavailable { reason, diagnostic } = outcome else {
        panic!("an elapsed horizon leaves no executor to run on");
    };
    assert!(matches!(
        reason,
        CellUnavailableReason::NoMatchingExecutor { .. }
    ));
    assert!(
        diagnostic.contains("before this request's wait horizon"),
        "{diagnostic}"
    );
}

#[tokio::test]
async fn a_proved_narrow_ad_hoc_compile_is_charged_the_narrow_prior() {
    use cairn_fleet::check_declaration::CompileClosure;
    const GIB: u64 = 1 << 30;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("narrow-ad-hoc-charge.db").await);
    let mut capabilities = capabilities_with_cores(32);
    capabilities.memory_budget_bytes = Some(60 * GIB);
    let context = ReservationPlan::context_for("bbs-device", "bbs", &capabilities);
    let request = provenance_request();
    for (suite, peak) in [
        ("class:cargoTest", 24 * GIB),
        ("rust-tests:narrow", 4 * GIB),
    ] {
        resource_profiles::observe_suite(
            db.clone(),
            Some(&format!("{}/{suite}", request.project_id)),
            CellCommandClass::CargoTest,
            &context,
            &CellExecutionMeta {
                stop: None,
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: Some("rustc".into()),
                }),
                ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
            },
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }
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
    let charged_suite = |batch: &ProcessBatch, classes: Vec<CompileClosure>| {
        let (db, mut request, batch, capabilities) = (
            db.clone(),
            request.clone(),
            batch.clone(),
            capabilities.clone(),
        );
        async move {
            request.command = batch.items[0].classified_command();
            request.command_class = batch.items[0].command_class();
            assert_eq!(request.command_class, CellCommandClass::CargoTest);
            let plan = ReservationPlan::with_compile_closures(db, &request, Some(&batch), &classes);
            let resolved = plan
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
                .await;
            let charge = resolved
                .rationale
                .class_prior
                .clone()
                .expect("a class prior");
            (charge.suite, charge.process_bytes, resolved.memory_basis())
        }
    };
    let (suite, bytes, basis) = charged_suite(&batch, vec![CompileClosure::Narrow]).await;
    assert_eq!(suite.as_deref(), Some("rust-tests:narrow"));
    assert_eq!(bytes, 4 * GIB / 4 * 5);
    assert!(basis.contains("the narrow class prior"), "{basis}");
    let (suite, bytes, basis) = charged_suite(&batch, vec![]).await;
    assert_eq!(suite.as_deref(), Some("class:cargoTest"));
    assert_eq!(bytes, 24 * GIB / 4 * 5);
    assert!(basis.contains("the heavy class prior"), "{basis}");

    let fixture = cairn_core::execution::inputs::fixtures::real_workspace();
    let entries = fixture.entries();
    let snapshot = cairn_core::execution::inputs::TreeSnapshot::new(Some(&entries), &fixture);
    let declaration = cairn_core::config::project_settings::NarrowMemoryClass {
        excludes_crates: vec!["cairn-core".into(), "cairn".into()],
        excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
    };
    let mut batch = batch;
    for (command, expected_suite, peak) in [
        (
            r#"printf '%s' compiling > "$CAIRN_BATCH_PROGRESS"; cargo build -p cairn-common"#,
            "rust-tests:narrow",
            4 * GIB,
        ),
        ("cargo build -p cairn-core", "class:cargoTest", 24 * GIB),
        (
            "cargo build -p cairn-common && bun run build",
            "class:cargoTest",
            24 * GIB,
        ),
    ] {
        batch.items[0].args = vec![command.into()];
        let closures = super::narrow_compile::classify(&batch.items, &declaration, &snapshot);
        let (suite, bytes, _) = charged_suite(&batch, closures).await;
        assert_eq!(suite.as_deref(), Some(expected_suite), "{command}");
        assert_eq!(bytes, peak / 4 * 5, "{command}");
    }
}

#[tokio::test]
async fn proved_heavy_ad_hoc_compiles_wait_for_a_capable_machine() {
    use cairn_fleet::check_declaration::CompileClosure::{self, Narrow, Reaches, Unprovable};
    const SMALL: &str = "bgsrv-ub2";
    const LARGE: &str = "large";
    const TOTAL: u64 = 154 * GIB / 10;
    const BOUND: u64 = 45 * GIB / 4;
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("proved-heavy-placement.db").await);
    let mut request = spillable_request();
    request.command_class = CellCommandClass::CargoTest;

    let now = unix_time_ms();
    request.wait_horizon_unix_ms = now + 60_000;
    let make_machine = |name, total, available, bound: Option<u64>| {
        let (_, mut entry) = fleet_entry_at(name, "linux", 0, &[], now);
        let caps = &mut entry.advertisement.make_mut().capabilities;
        caps.memory_budget_bytes = Some(total * 85 / 100);
        caps.service_bounds = bound.map(|bytes| cairn_common::wire_vocabulary::ServiceBounds {
            memory_max_bytes: Some(bytes),
            ..Default::default()
        });
        measured_at(&mut entry, 0.01, available, 500 * GIB, now);
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: total,
                available_bytes: available,
            },
        );
        health.memory_record.standing_bytes = Some(2 * GIB);
        entry
    };
    let large = make_machine(LARGE, 62 * GIB, 0, None);
    let context = ReservationPlan::context_for(
        &large.identity.device_id,
        LARGE,
        &large.advertisement.capabilities,
    );
    for (suite, peak) in [
        ("class:cargoTest", 33 * GIB),
        ("class:cargoTest:narrow", 34 * GIB / 10),
    ] {
        resource_profiles::observe_suite(
            db.clone(),
            Some(&format!("{}/{suite}", request.project_id)),
            CellCommandClass::CargoTest,
            &context,
            &CellExecutionMeta {
                stop: None,
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: Some("rustc".into()),
                }),
                ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
            },
            resource_profiles::CompletionKind::Succeeded,
            resource_profiles::MachineAdmission::default(),
            resource_profiles::CompletedSource::default(),
        )
        .await;
    }

    let resources = "bun run test:rust -p cairn-resources --lib";
    let core = "cargo test -p cairn-core";
    let compound = "cargo test -p cairn-common && cargo test -p cairn-core";
    let opaque = "cargo test -p cairn-common && bash test-core.sh";
    let fixture = cairn_core::execution::inputs::fixtures::real_workspace();
    let entries = fixture.entries();
    let snapshot = cairn_core::execution::inputs::TreeSnapshot::new(Some(&entries), &fixture);
    let declaration = cairn_core::config::project_settings::NarrowMemoryClass {
        excludes_crates: vec!["cairn-core".into(), "cairn".into()],
        excludes_selected: vec!["cairn-sandbox".into(), "cairn-vcs".into()],
    };
    type Case<'a> = (&'a [&'a str], &'a [CompileClosure], bool, bool, bool);
    let cases: [Case<'_>; 7] = [
        (
            &[resources],
            &[Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (&[core], &[Reaches("cairn-core".into())], true, true, false),
        (
            &["bun run test:rust -p cairn-config --lib"],
            &[Narrow],
            true,
            false,
            false,
        ),
        (
            &[compound],
            &[Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (&[core], &[], true, false, true),
        (
            &[opaque, core],
            &[Unprovable, Reaches("cairn-core".into())],
            true,
            true,
            false,
        ),
        (
            &[opaque, core],
            &[Unprovable, Reaches("cairn-core".into())],
            false,
            true,
            false,
        ),
    ];
    for (commands, closures, sequential, refused, deferred) in cases {
        let pool = cairn_core::internal::fleet::open_test_fleet();
        *pool.lock_connections() = HashMap::from([
            (SMALL.into(), make_machine(SMALL, TOTAL, BOUND, Some(BOUND))),
            (LARGE.into(), make_machine(LARGE, 62 * GIB, 0, None)),
        ]);
        announce_posted_rooms(&pool);
        let batch = ProcessBatch {
            bucket_projection: None,
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential,
            stop_on_error: false,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: commands
                .iter()
                .map(|line| ProcessBatchItem {
                    args: vec![(*line).into()],
                    ..cache_batch_item(Vec::new())
                })
                .collect(),
            runner_context_id: None,
            execution_residency: None,
            containment: None,
            node_scratch: None,
        };
        if !closures.is_empty() {
            assert_eq!(
                super::narrow_compile::classify(&batch.items, &declaration, &snapshot),
                closures,
                "{commands:?}"
            );
        }
        let plan = Arc::new(ReservationPlan::with_compile_closures(
            db.clone(),
            &request,
            Some(&batch),
            closures,
        ));
        let (entry, _waiter) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let policy = ActivePlacementPolicy::default_profile();
        let deliveries = pool
            .join_dispatcher(&entry, &request, Some(plan.clone()), &policy)
            .await
            .expect("one machine can hold this work");
        let account = pool
            .placement_account(&entry, &HashMap::new(), None, now)
            .unwrap();
        let small_status = &account
            .machines
            .iter()
            .find(|machine| machine.executor_name == SMALL)
            .expect("small machine recorded")
            .status;
        if refused {
            assert!(
                matches!(
                    small_status,
                    CheckCandidateStatus::NotOffered(reason @ PlacementRejectionReason::ProcessTooLarge(_))
                        if reason.describe().contains("proved to compile cairn-core")
                ),
                "{commands:?}: {small_status:?}"
            );
            let large_status = &account
                .machines
                .iter()
                .find(|machine| machine.executor_name == LARGE)
                .expect("capable machine recorded")
                .status;
            assert!(
                matches!(large_status, CheckCandidateStatus::NoRoomFits { .. }),
                "{large_status:?}"
            );
        } else if deferred {
            assert!(
                !matches!(
                    small_status,
                    CheckCandidateStatus::NotOffered(PlacementRejectionReason::ProcessTooLarge(_))
                ),
                "{commands:?}: {small_status:?}"
            );
        }
        if refused || deferred {
            pool.announce_room_with_memory_for_test(LARGE, 1, Some((60 * GIB, 62 * GIB)));
        }

        let placement = tokio::time::timeout(
            Duration::from_secs(5),
            pool.await_assignment(
                &entry,
                &request,
                Some(&plan),
                &policy,
                &mut Some(deliveries),
            ),
        )
        .await
        .expect("a machine now has room")
        .expect("assigned");
        assert_eq!(
            placement.selected.executor_id,
            if refused || deferred { LARGE } else { SMALL },
            "{commands:?}"
        );
    }
}

#[test]
fn unplaced_wait_quotes_the_queued_account_until_claimed() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let key = ("parked-summary".to_string(), "attempt".to_string());
    let entry = enqueue_owned_entry(&pool, &key);
    pool.unplaced_wait(&key.0).unwrap();
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 2_000));
    pool.queue.decline(
        &entry,
        "fedora",
        3,
        DeclineReason::Pressure,
        Some("cpu 97%".into()),
        None,
        2_500,
    );
    pool.unplaced_wait(&key.0).unwrap();
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 3, 3_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 3, 3_100),
        queue::ClaimVerdict::Granted
    );
    assert!(pool.unplaced_wait(&key.0).is_none());
}

#[tokio::test]
async fn a_pinned_request_names_every_machine_its_selector_matches() {
    let policy = ActivePlacementPolicy::default_profile();
    let now = unix_time_ms();
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let mut connections = HashMap::new();
    for (id, os) in [
        ("local", "macos"),
        ("bginf-studio", "macos"),
        ("bgsrv-mac", "macos"),
        ("fedora", "linux"),
    ] {
        let (id, entry) = fleet_entry_at(id, os, 0, &[], now);
        connections.insert(id, entry);
    }
    *pool.lock_connections() = connections;
    pool.announce_room_with_memory_for_test("local", 1, Some((0, 512 << 30)));
    for id in ["bginf-studio", "bgsrv-mac", "fedora"] {
        pool.announce_room_with_memory_for_test(id, 1, None);
    }
    let mut request = spillable_request();
    request.request_id = "specimen".into();
    request.executor = Some(ExecutorSelector {
        os: Some("macos".into()),
        ..ExecutorSelector::default()
    });
    request.pinned_executor_id = Some("local".into());
    request.wait_horizon_unix_ms = now + 600_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let _deliveries = pool
        .join_dispatcher(&entry, &request, None, &policy)
        .await
        .unwrap_or_else(|outcome| panic!("waits for local's room rather than {outcome:?}"));
    let Some(CheckDispatchPhase::Placing {
        declines,
        placement: Some(account),
        turn,
        ..
    }) = pool.queued_request_account("specimen")
    else {
        panic!("a queued request in the dispatcher has an account");
    };
    assert_eq!(
        account.pinned,
        Some(PinnedPlacement {
            executor_name: "local".into(),
            passed_over: vec!["bginf-studio".into(), "bgsrv-mac".into()],
            binding: None,
            warmth: false,
        })
    );
    let held = cairn_fleet::placement_account::describe_queued_hold(
        &declines,
        Some(&account),
        turn.as_ref(),
    )
    .unwrap();
    for phrase in [
        "pinned to local, so not offered to bginf-studio, bgsrv-mac",
        "local: no announced room fits: needs ",
        "not offered to fedora (does not match ",
    ] {
        assert!(held.contains(phrase), "{phrase} in {held}");
    }
    for mac in ["bginf-studio", "bgsrv-mac"] {
        assert_eq!(
            cairn_fleet::placement_account::describe_machine_standing(&account, mac).as_deref(),
            Some("not offered it: the request is pinned to local")
        );
    }
    let local =
        cairn_fleet::placement_account::describe_machine_standing(&account, "local").unwrap();
    assert!(local.starts_with("no announced room fits"), "{local}");
}

fn status_kind(status: &CheckCandidateStatus) -> &'static str {
    match status {
        CheckCandidateStatus::Offered => "offered",
        CheckCandidateStatus::Declined(_) => "declined",
        CheckCandidateStatus::OfferUndelivered { .. } => "undelivered",
        CheckCandidateStatus::NoRoomFits { .. } => "no room fits",
        CheckCandidateStatus::RefusedTwice { .. } => "refused twice",
        CheckCandidateStatus::HoldingRoom { .. } => "holding room",
        CheckCandidateStatus::HoldLost { .. } => "hold lost",
        CheckCandidateStatus::RoomNotAnnounced { .. } => "not announced",
        CheckCandidateStatus::LinkStale { .. } => "link stale",
        CheckCandidateStatus::Away { .. } => "away",
        CheckCandidateStatus::Fits { .. } => "fits",
        CheckCandidateStatus::WaitsFor { .. } => "waits for",
        CheckCandidateStatus::NotOffered(_) => "not offered",
    }
}

fn account_fleet(now: u64) -> Fleet {
    const GIB: u64 = 1 << 30;
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let mut connections = HashMap::new();
    for id in ["refuser", "small", "silent", "stale", "private-away"] {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
        if id == "private-away" {
            entry.identity.display_name = "public-away".into();
        }
        connections.insert(id, entry);
    }
    *pool.lock_connections() = connections;
    for id in ["refuser", "small", "stale", "private-away"] {
        pool.announce_room_with_memory_for_test(id, 1, Some((0, 512 * GIB)));
    }
    pool.dispatcher_attached("silent", 1);
    pool
}

fn go_stale(pool: &Fleet, now: u64) {
    let mut connections = pool.lock_connections();
    connections.get_mut("stale").unwrap().last_progress_unix_ms = now - 10 * 60_000;
    let away = connections.get_mut("private-away").unwrap();
    away.drained = true;
    away.drain_blockers = vec![cairn_common::executor_protocol::DrainBlocker {
        refs: Vec::new(),
        owner: "operator".into(),
        reason: "storage repair".into(),
        generation: 3,
        incarnation: None,
        estimate: None,
        admission_effect: Default::default(),
    }];
}

#[tokio::test]
async fn one_account_says_why_a_pinned_or_spillable_request_waits_on_each_machine() {
    const REFUSAL: &str = "owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
    let policy = ActivePlacementPolicy::default_profile();
    let expected = [
        ("refuser", "declined"),
        ("small", "no room fits"),
        ("silent", "not announced"),
        ("stale", "link stale"),
        ("public-away", "away"),
    ];
    let phrases = [
        "declined by refuser (host pressure: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB; under its room #1)",
        "small: no announced room fits: needs ",
        "silent has not announced room (attached ",
        "stale: link stale since ",
        "away for now: public-away held from new admission: operator generation 3: storage repair",
    ];
    let pins: Vec<Option<&str>> = std::iter::once(None)
        .chain(
            ["refuser", "small", "silent", "stale", "private-away"]
                .into_iter()
                .map(Some),
        )
        .collect();
    for (case, pin) in pins.into_iter().enumerate() {
        let now = unix_time_ms();
        let pool = account_fleet(now);
        let mut request = spillable_request();
        request.request_id = format!("wait-{case}");
        request.pinned_executor_id = pin.map(str::to_string);
        request.wait_horizon_unix_ms = now + 600_000;
        let (entry, _waiter) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let _deliveries = pool
            .join_dispatcher(&entry, &request, None, &policy)
            .await
            .unwrap_or_else(|outcome| panic!("{pin:?} waits rather than {outcome:?}"));
        go_stale(&pool, now);
        if matches!(pin, None | Some("refuser")) {
            assert!(pool.queue.offer(&entry, "refuser", "refuser", 1, now));
            pool.queue.decline(
                &entry,
                "refuser",
                1,
                DeclineReason::Pressure,
                Some(REFUSAL.into()),
                None,
                now + 1,
            );
            pool.queue.note_decline_room(&entry, "refuser", 1);
            pool.dispatcher_declined(&entry, "refuser");
        }
        let Some(CheckDispatchPhase::Placing {
            declines,
            placement: Some(account),
            turn,
            ..
        }) = pool.queued_request_account(&request.request_id)
        else {
            panic!("{pin:?}: a queued request in the dispatcher has an account");
        };
        let kinds: HashMap<&str, &str> = account
            .machines
            .iter()
            .map(|machine| (machine.executor_name.as_str(), status_kind(&machine.status)))
            .collect();
        let held = cairn_fleet::placement_account::describe_queued_hold(
            &declines,
            Some(&account),
            turn.as_ref(),
        )
        .unwrap();
        for ((name, kind), phrase) in expected.iter().zip(phrases) {
            let named = pin.is_none_or(|pin| {
                pin == *name || (pin == "private-away" && *name == "public-away")
            });
            if named {
                assert_eq!(kinds.get(name), Some(kind), "{pin:?}: {held}");
                assert!(held.contains(phrase), "{pin:?}: {phrase} in {held}");
            } else {
                assert_eq!(kinds.get(name), None, "{pin:?}: {held}");
            }
        }
        assert!(!held.contains("private-away"), "{held}");
        let public = |name: &'static str| match name {
            "private-away" => "public-away",
            name => name,
        };
        match pin {
            None => assert_eq!(account.pinned, None, "{held}"),
            Some(pin) => {
                let pinned = account
                    .pinned
                    .as_ref()
                    .unwrap_or_else(|| panic!("{pin}: a pinned request names its pin"));
                assert_eq!(pinned.executor_name, public(pin), "{held}");
                let mut passed_over: Vec<&str> =
                    pinned.passed_over.iter().map(String::as_str).collect();
                passed_over.sort_unstable();
                let mut others: Vec<&str> = expected
                    .iter()
                    .map(|(name, _)| *name)
                    .filter(|name| *name != public(pin))
                    .collect();
                others.sort_unstable();
                assert_eq!(passed_over, others, "{held}");
                assert!(
                    held.contains(&format!("pinned to {}, so not offered to ", public(pin))),
                    "{held}"
                );
            }
        }
        if pin.is_none() {
            pool.announce_room_with_memory_for_test("refuser", 1, Some((0, 512 << 30)));
            let Some(CheckDispatchPhase::Placing {
                declines,
                placement: Some(account),
                ..
            }) = pool.queued_request_account(&request.request_id)
            else {
                panic!("still queued");
            };
            let refuser = account
                .machines
                .iter()
                .find(|machine| machine.executor_name == "refuser")
                .unwrap();
            assert_eq!(status_kind(&refuser.status), "declined");
            assert!(refuser.superseded.is_none());
            cairn_fleet::placement_account::describe_queued_hold(&declines, Some(&account), None)
                .unwrap();

            pool.announce_room_with_memory_for_test("refuser", 1, Some((0, 256 << 30)));
            let Some(CheckDispatchPhase::Placing {
                declines,
                placement: Some(account),
                ..
            }) = pool.queued_request_account(&request.request_id)
            else {
                panic!("still queued");
            };
            let refuser = account
                .machines
                .iter()
                .find(|machine| machine.executor_name == "refuser")
                .unwrap();
            assert_eq!(status_kind(&refuser.status), "no room fits");
            assert_eq!(
                refuser
                    .superseded
                    .as_ref()
                    .map(|old| (old.decline.room_seq, old.current_seq)),
                Some((Some(1), Some(3)))
            );
            cairn_fleet::placement_account::describe_queued_hold(&declines, Some(&account), None)
                .unwrap();
        }
    }
}

#[tokio::test]
async fn a_wait_on_a_machines_update_records_an_unknown_safe_bound_while_work_remains() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let now = unix_time_ms();
    let (executor_id, mut connection) = fleet_entry_at("bbs", "linux", 0, &[], now);
    connection.executor_build_id = Some("build-0759".into());
    Arc::make_mut(&mut connection.snapshot).granted_attempts =
        vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: "long-lane".into(),
            attempt_id: "a".into(),
        }];
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    pool.record_executor_artifact_build("x86_64-unknown-linux-gnu", Ok("build-1329".into()));
    pool.advance_self_update_rollout(now, |_| Ok(())).unwrap();
    assert!(pool.lock_connections()[&executor_id].update_hold);
    runtime_update_hold_fixture(pool.lock_connections().get_mut(&executor_id).unwrap(), true);

    let mut request = targeted_request("linux");
    request.repository = spillable_request().repository;
    request.executor = Some(ExecutorSelector {
        name: Some("bbs".into()),
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 400;
    let policy = ActivePlacementPolicy::default_profile();
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let mut deliveries = Some(
        pool.join_dispatcher(&entry, &request, None, &policy)
            .await
            .expect("work naming an updating machine waits for it"),
    );
    pool.unplaced_wait(&request.request_id).unwrap();
    assert_eq!(
        pool.self_update.lock().unwrap().returns_by(&executor_id),
        None
    );

    let _joined = cairn_fleet::placement_dispatch::JoinedDispatcher::new(&pool, entry.clone());
    pool.await_assignment(&entry, &request, None, &policy, &mut deliveries)
        .await
        .expect_err("the horizon arrives before the update ends");
    let bounds: Vec<Option<u64>> = pool
        .placements_naming("bbs")
        .into_iter()
        .flat_map(|decision| decision.rejected)
        .filter_map(|rejection| match rejection.reason {
            PlacementRejectionReason::UpdatePending { returns_by_unix_ms } => {
                Some(returns_by_unix_ms)
            }
            _ => None,
        })
        .collect();
    assert!(!bounds.is_empty(), "the refusal names the updating machine");
    assert!(bounds.iter().all(Option::is_none), "{bounds:?}");
}

const FULL_COMPILE_SLOT_REFUSAL: &str = "needs 1 compile slot, 0 of 1 free";

async fn place_interactive(
    pool: &Fleet,
    request: &CellRequest,
    policy: &ActivePlacementPolicy,
    decline_headroom_offer: bool,
) -> Result<String, Box<CellOutcome>> {
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();
    let _joined = cairn_fleet::placement_dispatch::JoinedDispatcher::new(pool, entry.clone());
    let mut deliveries = None;
    if decline_headroom_offer {
        let placement = pool
            .await_assignment(&entry, request, None, policy, &mut deliveries)
            .await
            .map_err(Box::new)?;
        assert_eq!(placement.selected.executor_id, COLOCATED_EXECUTOR_ID);
        assert!(placement.headroom.is_some());
        let executor = &placement.selected.executor_id;
        let now = unix_time_ms();
        assert!(pool.queue.offer(&entry, executor, executor, 1, now));
        pool.queue.decline(
            &entry,
            executor,
            1,
            DeclineReason::Capacity,
            Some(FULL_COMPILE_SLOT_REFUSAL.into()),
            None,
            now,
        );
        pool.queue.note_decline_room(&entry, executor, 1);
        pool.dispatcher_declined(&entry, executor);
    }
    pool.await_assignment(&entry, request, None, policy, &mut deliveries)
        .await
        .map(|placement| placement.selected.executor_id)
        .map_err(Box::new)
}

#[tokio::test]
async fn a_pinned_interactive_compile_behind_a_full_compile_slot_is_refused_naming_the_slot() {
    use cairn_common::executor_protocol::{
        Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, DiskRoom, MemoryRoom,
        StandingRoom,
    };
    const GIB: u64 = 1 << 30;
    const CATALOGUE: &str = "the operator credential operator_auth_secret in /Users/op/.cairn-dev-agent-cairn-1-builder-0";
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let now = unix_time_ms();
    let (local_id, mut local) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
    let capabilities = &mut local.advertisement.make_mut().capabilities;
    capabilities.concurrency_capacity = Some(14);
    capabilities.sandbox = Some(SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: false,
        nested_sandbox_write_detail: format!("outer profile inherited ({CATALOGUE})"),
        nested_sandbox_write_context: None,
        violation_recovery: None,
    });
    let (fedora_id, fedora) = fleet_entry_at("fedora", "linux", 0, &[], now);
    pool.lock_connections()
        .extend([(local_id.clone(), local), (fedora_id, fedora)]);
    pool.record_room(
        &local_id,
        1,
        1,
        AnnouncedRoom {
            standing: StandingRoom {
                cores: 6,
                memory_bytes: 0,
                disk_bytes: 0,
            },
            slots: CompileSlots::net(14, 6),
            compiling: 1,
            test_cores: 0,
            cores: Allowance {
                limit: 14,
                committed: 14,
            },
            memory: Some(MemoryRoom {
                available_bytes: 66 * GIB,
                owed_bytes: 0,
                total_bytes: 128 * GIB,
            }),
            memory_budget: None,
            disk: Some(DiskRoom {
                free_bytes: 2_800 * GIB,
                watermark_bytes: GIB,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        },
    );
    let pinned = |request_id: &str, command: &str, horizon_ms: u64| {
        let mut request = spillable_request();
        request.request_id = request_id.into();
        request.command = command.into();
        request.command_class = CellCommandClass::classify(command);
        request.priority = CellPriority::AgentInteractive;
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        request.executor = Some(ExecutorSelector {
            name: Some("local".into()),
            ..ExecutorSelector::default()
        });
        request.resource_reservation.concurrency_units = 1;
        request.wait_horizon_unix_ms = unix_time_ms() + horizon_ms;
        request
    };
    let policy = ActivePlacementPolicy::default_profile();

    let shell = pinned(
        "shell",
        "cd src-tauri && rustfmt --edition 2021 a.rs",
        5_000,
    );
    assert_eq!(
        place_interactive(&pool, &shell, &policy, false)
            .await
            .unwrap_or_else(|outcome| panic!("a shell runs beside a full machine: {outcome:?}")),
        COLOCATED_EXECUTOR_ID
    );

    let compile = pinned(
        "compile",
        "cd src-tauri && rustfmt --edition 2021 a.rs && cargo check -p cairn-core --tests",
        400,
    );
    assert_eq!(compile.command_class, CellCommandClass::CargoCheck);
    let Err(CellOutcome::Unavailable { diagnostic, .. }) =
        place_interactive(&pool, &compile, &policy, true)
            .await
            .map_err(|outcome| *outcome)
    else {
        panic!("the compile slot stays taken past the horizon");
    };
    assert!(
        diagnostic.contains(FULL_COMPILE_SLOT_REFUSAL),
        "{diagnostic}"
    );
    assert!(
        diagnostic.contains("cairn://executors/local"),
        "{diagnostic}"
    );
    for absent in ["operator_auth_secret", "Known executors", "fedora"] {
        assert!(!diagnostic.contains(absent), "{absent} in {diagnostic}");
    }
    let decision = pool
        .placements_naming(COLOCATED_EXECUTOR_ID)
        .into_iter()
        .find(|decision| decision.request_id == "compile")
        .expect("the pinned machine's placement view names the refused request");
    let row = decision
        .rejected
        .iter()
        .find(|row| row.executor_id == COLOCATED_EXECUTOR_ID)
        .expect("the decision has a row for the pinned machine");
    assert!(
        matches!(
            &row.reason,
            PlacementRejectionReason::Declined { reason: DeclineReason::Capacity, detail: Some(detail), .. }
                if detail == FULL_COMPILE_SLOT_REFUSAL
        ),
        "{:?}",
        row.reason
    );
}

#[tokio::test]
async fn detached_targeted_requests_wait_only_within_the_return_bound() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.declare_enrolled_remote("win", "windows-builder", "windows", "x86_64");
    let mut request = targeted_request("windows");
    request.repository = spillable_request().repository;
    let detached = pool.unattached_enrolled_remotes();
    let now = unix_time_ms();
    let attached = HashMap::new();
    let survey = survey_candidates(&attached, &detached, &request, now)
        .expect("a detached enrollment is a bounded wait, not no matching executor");
    let win = survey
        .rejected
        .iter()
        .find(|rejection| rejection.executor_id == "win")
        .unwrap_or_else(|| panic!("the enrollment is named: {:?}", survey.rejected));
    assert!(
        matches!(win.reason,
            PlacementRejectionReason::Reconnecting { returns_by_unix_ms }
                if returns_by_unix_ms > now
                    && returns_by_unix_ms <= now + ENVIRONMENT_LEASE_GRACE_MS
        ),
        "{:?}",
        survey.rejected
    );
    request.wait_horizon_unix_ms = now + 600_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let _deliveries = pool
        .join_dispatcher(
            &entry,
            &request,
            None,
            &ActivePlacementPolicy::default_profile(),
        )
        .await
        .expect("the reconnect is waited for");
    pool.unplaced_wait(&request.request_id).unwrap();

    for named in [false, true] {
        let pool = cairn_core::internal::fleet::open_test_fleet();
        pool.declare_enrolled_remote("win", "windows-builder", "windows", "x86_64");
        let mut pinned = request.clone();
        pinned.executor = None;
        if named {
            pinned.executor = Some(ExecutorSelector {
                name: Some("windows-builder".into()),
                ..Default::default()
            });
        } else {
            pinned.pinned_executor_id = Some("win".into());
        }
        assert!(
            survey_candidates(
                &HashMap::new(),
                &pool.unattached_enrolled_remotes(),
                &pinned,
                unix_time_ms()
            )
            .is_ok(),
            "named {named}: a detached enrollment within its grace is waited for"
        );
        pool.stage_link_absent("win", ENVIRONMENT_LEASE_GRACE_MS + 1_000);
        assert!(
            survey_candidates(
                &HashMap::new(),
                &pool.unattached_enrolled_remotes(),
                &pinned,
                unix_time_ms(),
            )
            .is_err(),
            "an expired detached pin must not wait forever"
        );
    }
}

#[tokio::test]
async fn an_unanswered_offer_behind_the_runners_backlog_charges_no_cooldown() {
    let (pool, generation, _, _, _, _, _executor) = colocated_link_with_executing_leader(0);
    let clock = pool.link_clock(COLOCATED_EXECUTOR_ID, generation).unwrap();
    clock.stage(0, 0);
    let sequence = clock.heartbeat_received();
    let now = unix_time_ms();
    assert_eq!(
        pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, 0, now),
        None
    );
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_none());

    clock.heartbeat_applied(sequence);
    let seen = pool
        .offer_answers(COLOCATED_EXECUTOR_ID, generation)
        .unwrap();
    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation);
    assert_eq!(
        pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, now),
        None,
        "a late answer clears the strike its timeout would charge"
    );

    let seen = pool
        .offer_answers(COLOCATED_EXECUTOR_ID, generation)
        .unwrap();
    let charged = pool
        .offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, now)
        .expect("a miss on a caught-up link is the machine's");
    assert_eq!(charged.strikes, 1);
    assert_eq!(
        pool.lock_connections()[COLOCATED_EXECUTOR_ID].offer_silence,
        Some(charged)
    );

    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation + 1);
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_some());
    pool.offer_answered(COLOCATED_EXECUTOR_ID, generation);
    assert!(pool.lock_connections()[COLOCATED_EXECUTOR_ID]
        .offer_silence
        .is_none());
}

#[tokio::test]
async fn a_request_waits_out_an_attaching_supervisor_within_its_horizon() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.declare_colocated_substrate(ExecutorSubstrateState::ProtocolAttaching);
    let attaching = pool.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        attaching.attach_executor(tx);
        announce_every_room(&attaching);
        attaching.clear_colocated_substrate();
    });
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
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
        command_resource_identity: None,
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
    };
    let config = ExecutorConfig {
        project_id: "p".into(),
        project_key: "p".into(),
        default_timeout_seconds: 1,
        setup_commands: Vec::new(),
        populate: Default::default(),
        population_source_root: None,
    };

    let sender = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap()
        .selected
        .sender;
    sender
        .send(ExecutorMessage::Granted {
            entry_id: "entry".into(),
            config,
            request,
            batch: None,
            object_routes: Vec::new(),
        })
        .unwrap();
    assert!(matches!(
        rx.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    assert!(matches!(
        rx.recv().await,
        Some(ExecutorMessage::Granted { .. })
    ));
}

#[tokio::test]
async fn wedged_submission_times_out_cancels_and_does_not_block_the_next_attempt() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(sender);

    let first_key = ("request-1".to_string(), "attempt-1".to_string());
    let first_rx = claim_entry(&pool, &first_key, COLOCATED_EXECUTOR_ID, generation, None);
    let first_guard = EntryDropGuard {
        runtime: &pool,
        host: &FleetHooks(&pool),
        request_id: first_key.0.clone(),
        attempt_id: first_key.1.clone(),
        entry_id: "entry-1".into(),
        granted_to: Some(COLOCATED_EXECUTOR_ID.into()),
        cause: None,
        armed: true,
    };
    tokio::time::timeout(Duration::from_millis(120), first_rx)
        .await
        .map(|result| result.unwrap())
        .unwrap_or_else(|_| executor_unavailable("executor request watchdog expired".into()));
    drop(first_guard);
    assert!(!pool.queue.holds(&first_key));
    let cancellation = loop {
        match executor.recv().await {
            Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
            other => break other,
        }
    };
    assert!(matches!(
        cancellation,
        Some(ExecutorMessage::Cancel { request_id, attempt_id })
            if request_id == first_key.0 && attempt_id == first_key.1
    ));

    let second_key = ("request-2".to_string(), "attempt-2".to_string());
    let second_rx = claim_entry(&pool, &second_key, COLOCATED_EXECUTOR_ID, generation, None);
    let completed = CellOutcome::Cancelled {
        request_id: second_key.0.clone(),
        attempt_id: second_key.1.clone(),
    };
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: second_key.0,
            attempt_id: second_key.1,
            outcome: completed.clone(),
        },
    );
    assert_eq!(second_rx.await.unwrap(), completed);
}

#[tokio::test]
async fn absent_executor_fails_fast_with_typed_unavailable() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 25,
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
        command_resource_identity: None,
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
    };
    let outcome = place_through_dispatcher(&pool, &request, None)
        .await
        .unwrap_err();
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable,
            ..
        }
    ));
}

fn fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, NOW)
}

pub(super) fn measured_at(
    entry: &mut ExecutorConnectionState,
    cpu_utilization: f64,
    available_memory_bytes: u64,
    free_volume_bytes: u64,
    measured_at_unix_ms: u64,
) {
    Arc::make_mut(&mut entry.health).machine = cairn_common::executor_protocol::MachineTelemetry {
        host_temp: None,
        cpu: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::CpuPressure {
                utilization: cpu_utilization,
                user: cpu_utilization,
                system: 0.0,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineMemory {
                total_bytes: 64 * 1024 * 1024 * 1024,
                available_bytes: available_memory_bytes,
            },
        ),
        volume: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1024 * 1024 * 1024 * 1024,
                free_bytes: free_volume_bytes,
            },
        ),
        ..Default::default()
    };
}

#[tokio::test]
async fn immobile_work_waits_out_its_homes_pipe_floor_and_places_on_recovery() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let now = unix_time_ms();
    let degraded_at = now - 10_000;
    let (local_id, mut local) = fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
    measured_at(&mut local, 0.01, 8_000_000_000, 8_000_000_000, now);
    pipes_reading(&mut local, degraded_at, 512);
    let mut connections = HashMap::from([(local_id, local)]);
    for id in ["bbs", "fedora"] {
        let (id, mut remote) = fleet_entry_at(id, "linux", 0, &[], now);
        measured_at(&mut remote, 0.01, 8_000_000_000, 8_000_000_000, now);
        connections.insert(id, remote);
    }
    *pool.lock_connections() = connections;
    announce_every_room(&pool);
    let mut request = spillable_request();
    request.placement_mobility = PlacementMobility::PinnedOrColocated;
    request.verdict_platforms = vec!["macos".into()];
    request.repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    };
    request.wait_horizon_unix_ms = now + 60_000;
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let placing = cairn_common::task::spawn({
        let pool = pool.clone();
        let request = request.clone();
        let entry = entry.clone();
        async move {
            assign(
                &pool,
                &entry,
                &request,
                &ActivePlacementPolicy::default_profile(),
                None,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        !placing.is_finished(),
        "a latched home is waited out, not refused"
    );

    {
        let mut connections = pool.lock_connections();
        let local = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        pipes_reading(local, degraded_at + 5_000, 65_536);
        pipes_reading(local, unix_time_ms(), 65_536);
    }
    pool.machine_facts_posted(COLOCATED_EXECUTOR_ID);
    let placed = tokio::time::timeout(Duration::from_secs(5), placing)
        .await
        .expect("recovery places the parked entry promptly")
        .unwrap()
        .unwrap_or_else(|refusal| panic!("refused after recovery: {refusal:?}"));
    assert_eq!(placed.selected.executor_id, COLOCATED_EXECUTOR_ID);
}

#[tokio::test]
async fn without_a_colocated_executor_home_bound_work_runs_on_an_enrolled_machine() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let pool = orch.fleet.clone();
    pool.run_without_colocated_executor();
    let now = unix_time_ms();
    let (id, mut remote) = fleet_entry_at("dev-exec", "linux", 0, &[], now);
    measured_at(&mut remote, 0.01, 8_000_000_000, 8_000_000_000, now);
    pool.lock_connections().insert(id, remote);
    announce_every_room(&pool);
    let mut request = spillable_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.mutation_policy = MutationPolicy::AllowDelta;
    request.placement_mobility = PlacementMobility::PinnedOrColocated;
    request.wait_horizon_unix_ms = now + 60_000;
    pool.prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let placed = tokio::time::timeout(
        Duration::from_secs(5),
        place_through_dispatcher(&pool, &request, None),
    )
    .await
    .expect("placement does not wait for a colocated executor")
    .unwrap_or_else(|refusal| panic!("refused: {refusal:?}"));
    assert_eq!(placed.selected.executor_id, "dev-exec");
}

#[tokio::test]
async fn without_a_colocated_executor_work_that_needs_it_is_refused_at_once() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.run_without_colocated_executor();
    let refused = |request: CellRequest| {
        let pool = pool.clone();
        async move {
            let outcome = tokio::time::timeout(
                Duration::from_secs(5),
                place_through_dispatcher(&pool, &request, None),
            )
            .await
            .expect("the refusal does not wait");
            match outcome {
                Err(CellOutcome::Unavailable { diagnostic, .. }) => diagnostic,
                Err(other) => panic!("unexpected outcome: {other:?}"),
                Ok(placed) => panic!("placed on {}", placed.selected.executor_id),
            }
        }
    };
    let mut unpinned = spillable_request();
    unpinned.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let said = refused(unpinned.clone()).await;
    assert!(said.contains("No machine is enrolled"), "{said}");
    assert!(
        said.contains(cairn_fleet::placement_dispatch::NO_COLOCATED_EXECUTOR),
        "{said}"
    );

    pool.declare_enrolled_remote("dev-id", "dev-exec", "linux", "x86_64");
    let mut pinned = unpinned.clone();
    pinned.attempt_id = "pinned".into();
    pinned.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    let mut named = unpinned;
    named.attempt_id = "named".into();
    named.executor = Some(ExecutorSelector {
        name: Some("local".into()),
        ..Default::default()
    });
    for request in [pinned, named.clone()] {
        let said = refused(request).await;
        assert!(said.contains("Enrolled machines: dev-exec"), "{said}");
    }
    assert!(pool
        .unplaceable_reason(named.executor.as_ref(), &[], &[])
        .is_some());
    let host = std::env::consts::OS.to_string();
    let toolchain = ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..Default::default()
    };
    let elsewhere = cairn_core::internal::fleet::open_test_fleet();
    elsewhere.run_without_colocated_executor();
    assert!(elsewhere
        .unplaceable_reason(Some(&toolchain), &[host], &[])
        .is_some());
    assert!(!elsewhere
        .unknown_executor_name_diagnostic("absent")
        .unwrap()
        .contains("local"));
    assert!(!tokio::time::timeout(
        Duration::from_secs(1),
        elsewhere.wait_for_first_colocated_attach(Duration::from_secs(60)),
    )
    .await
    .expect("an unnamed service launch does not wait"));
}

fn announce_every_room(pool: &Fleet) {
    let machines: Vec<(String, u64)> = pool
        .lock_connections()
        .iter()
        .map(|(id, entry)| (id.clone(), entry.generation))
        .collect();
    for (id, generation) in machines {
        pool.announce_room_for_test(&id, generation);
    }
}

fn announce_posted_rooms(pool: &Fleet) {
    type Posted = (String, u64, Option<(u64, u64)>);
    let machines: Vec<Posted> = pool
        .lock_connections()
        .iter()
        .map(|(id, entry)| {
            (
                id.clone(),
                entry.generation,
                entry
                    .health
                    .machine
                    .memory
                    .value()
                    .map(|memory| (memory.available_bytes, memory.total_bytes)),
            )
        })
        .collect();
    for (id, generation, memory) in machines {
        pool.announce_room_with_memory_for_test(&id, generation, memory);
    }
}

#[allow(clippy::result_large_err)]
async fn assign(
    pool: &Fleet,
    entry_id: &str,
    request: &CellRequest,
    policy: &ActivePlacementPolicy,
    plan: Option<Arc<ReservationPlan>>,
) -> Result<Placement, CellOutcome> {
    let _joined =
        cairn_fleet::placement_dispatch::JoinedDispatcher::new(pool, entry_id.to_string());
    pool.await_assignment(entry_id, request, plan.as_ref(), policy, &mut None)
        .await
}

#[allow(clippy::result_large_err)]
async fn place_through_dispatcher(
    pool: &Fleet,
    request: &CellRequest,
    plan: Option<Arc<ReservationPlan>>,
) -> Result<Placement, CellOutcome> {
    let (entry_id, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .expect("the request enqueues");
    assign(
        pool,
        &entry_id,
        request,
        &ActivePlacementPolicy::default_profile(),
        plan,
    )
    .await
}

const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn an_unplaced_retry_under_the_same_request_id_stays_suppressed() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let request_id = "residency-acquire:service:channel-imessage".to_string();
    let mut request = targeted_request("linux");
    request.request_id = request_id.clone();
    let rejection = |id: &str, reason| PlacementRejection {
        unreadable_memory: Vec::new(),
        drain_blockers: Vec::new(),
        prediction: None,
        executor_name: id.into(),
        executor_id: id.into(),
        reason,
    };
    let decision = cairn_fleet::placement_record::placement_decision(
        &request,
        NOW,
        None,
        None,
        PlacementOutcome::Waiting {
            diagnostic: "waiting".into(),
        },
        vec![
            rejection("mac-id", PlacementRejectionReason::Drained),
            rejection(
                "linux-id",
                PlacementRejectionReason::SelectorMismatch {
                    requested: "os=macos".into(),
                },
            ),
        ],
    );
    pool.as_ref().record_placement_decision(decision);
    // WHY: the reporter stamps with its own clock while recording, so `now`
    // must not be earlier than that stamp.
    let now = std::time::Instant::now();
    let hooks = FleetHooks(&pool);
    let guard = |granted_to: Option<&str>| EntryDropGuard {
        runtime: &pool,
        host: &hooks,
        request_id: request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        entry_id: "e".into(),
        granted_to: granted_to.map(Into::into),
        cause: None,
        armed: false,
    };
    let key = || (request_id.clone(), "mac-id".to_string());
    let note = |at, signature: &str| {
        pool.placement_rejection_log
            .lock()
            .unwrap()
            .note(at, key(), signature)
            .map(|due| due.line("x"))
    };

    drop(guard(None));
    assert_eq!(note(now + Duration::from_secs(2), "drained"), None);
    assert_eq!(
        note(now + PLACEMENT_REJECTION_REPORT_INTERVAL, "drained").as_deref(),
        Some("x (1 identical attempts suppressed)")
    );
    assert_eq!(
        note(
            now + PLACEMENT_REJECTION_REPORT_INTERVAL + Duration::from_secs(1),
            "connectionStale"
        )
        .as_deref(),
        Some("x")
    );

    // WHY: one second after the last note this signature would be suppressed
    // had the key survived, so it reports only if the placed drop forgot it.
    drop(guard(Some("mac-id")));
    assert_eq!(
        note(
            now + PLACEMENT_REJECTION_REPORT_INTERVAL + Duration::from_secs(2),
            "connectionStale"
        )
        .as_deref(),
        Some("x")
    );
}

#[test]
fn a_refusals_notices_name_only_machines_its_selector_names() {
    let mut connections = HashMap::from([
        fleet_entry("bglab-sp1", "linux", 0, &[]),
        fleet_entry("bgpub", "linux", 0, &[]),
    ]);
    connections.get_mut("bglab-sp1").unwrap().drained = true;
    connections.get_mut("bgpub").unwrap().machine_role =
        cairn_config::fleet::MachineRole::PublishOnly;
    let mut request = targeted_request("linux");
    request.executor = Some(ExecutorSelector {
        name: Some("bglab-sp1".into()),
        ..ExecutorSelector::default()
    });
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    *fleet.lock_connections() = connections;
    let outcome = fleet.as_ref().wait_horizon_outcome(&request, &[]);
    let CellOutcome::Unavailable {
        reason: CellUnavailableReason::NoMatchingExecutor { rejected },
        ..
    } = &outcome
    else {
        panic!("a drained target must refuse at the horizon: {outcome:?}");
    };
    let publisher = rejected
        .iter()
        .find(|row| row.executor_id == "bgpub")
        .expect("the publisher is refused too");
    assert!(
        !publisher.reason.excluded_by_request(),
        "{:?}",
        publisher.reason
    );
    assert!(publisher.outside_target);
    let target = rejected
        .iter()
        .find(|row| row.executor_id == "bglab-sp1")
        .unwrap();
    assert!(!target.outside_target);
    fleet.lock_connections().remove("bgpub");
    assert_eq!(
        cairn_core::resource_notices::notice_machines(&outcome),
        std::collections::BTreeSet::from([target.executor_name.clone()])
    );
}

fn model_resident(phase: &str, held_gib: u64) -> MachineModelResident {
    MachineModelResident {
        model: "deepseek-ai/DeepSeek-V4-Flash".into(),
        deployment: "dsv4f-tp2".into(),
        phase: phase.into(),
        held_bytes: Some(held_gib << 30),
        unified: true,
        pinned: false,
        leased: false,
        evictable_at_unix_ms: None,
        engine_names: vec!["cairn-dsv4f-tp2-r0".into()],
        live_usage: None,
    }
}

fn demand(gib: u64, source: ResourceReservationSource) -> ResourceReservation {
    ResourceReservation {
        memory_bytes: gib << 30,
        source,
        ..ResourceReservation::default()
    }
}

#[tokio::test]
async fn attach_and_hydrate_stamp_the_machine_role_in_either_order() {
    let attached_first = cairn_core::internal::fleet::open_test_fleet();
    let (sender, _executor) = mpsc::unbounded_channel();
    attached_first.attach_executor(sender);
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::General)
    );
    attached_first
        .hydrate_machine_roles([(COLOCATED_EXECUTOR_ID.to_string(), MachineRole::BuildsOnly)]);
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::BuildsOnly)
    );
    attached_first.hydrate_machine_roles(Vec::new());
    assert_eq!(
        attached_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::General),
        "adopting a config with no role clears the stamp"
    );

    let hydrated_first = cairn_core::internal::fleet::open_test_fleet();
    hydrated_first.hydrate_machine_roles([(
        COLOCATED_EXECUTOR_ID.to_string(),
        MachineRole::InferenceOnly,
    )]);
    let (sender, _executor) = mpsc::unbounded_channel();
    hydrated_first.attach_executor(sender);
    assert_eq!(
        hydrated_first.live_machine_role_for_test(COLOCATED_EXECUTOR_ID),
        Some(MachineRole::InferenceOnly)
    );
}

#[test]
fn a_beat_that_brings_a_stale_link_back_republishes_run_request_facts() {
    use cairn_core::operator_requests::republish::{signalled, FactsInput};
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let (executor_id, connection) = fleet_entry("came-back", "macos", 0, &[]);
    let advertisement = connection.advertisement.as_ref().clone();
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    let beat = |at: u64| {
        let mut advertisement = advertisement.clone();
        advertisement.observed_at_unix_ms = at;
        advertisement.liveness_observed_at_unix_ms = Some(at);
        ExecutorMessage::Heartbeat {
            advertisement,
            health: ExecutorSubstrateReport::default(),
            last_update: None,
            machine: None,
        }
    };
    let signals = || {
        signalled()
            .into_iter()
            .filter(|input| *input == FactsInput::Executor(executor_id.clone()))
            .count()
    };

    let now = unix_time_ms();
    assert!(pool.handle_executor_message(&executor_id, 1, beat(now - 120_000)));
    assert_eq!(
        pool.executor_health(unix_time_ms()).remove(0).status,
        ExecutorHealthStatus::Stale
    );
    assert_eq!(
        signals(),
        0,
        "a beat that leaves the link stale changes nothing a card shows"
    );

    assert!(pool.handle_executor_message(&executor_id, 1, beat(unix_time_ms())));
    assert_eq!(
        pool.executor_health(unix_time_ms()).remove(0).status,
        ExecutorHealthStatus::Online
    );
    assert_eq!(signals(), 1, "the recovery republishes the card");

    assert!(pool.handle_executor_message(&executor_id, 1, beat(unix_time_ms())));
    assert_eq!(signals(), 1, "an ordinary beat on a live link does not");
}

#[tokio::test]
async fn work_the_enrolled_list_could_place_waits_for_that_list_within_its_horizon() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.expect_enrolled_remotes();
    let mut request = targeted_request("linux");
    request.repository = spillable_request().repository;
    request.executor = Some(ExecutorSelector {
        name: Some("bbs".into()),
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 300;
    let Err(CellOutcome::Unavailable { reason, diagnostic }) =
        place_through_dispatcher(&pool, &request, None).await
    else {
        panic!("nothing can place this work");
    };
    assert!(
        matches!(reason, CellUnavailableReason::ExecutorUnavailable),
        "{reason:?}"
    );
    assert!(
        diagnostic.contains("load its list of enrolled machines"),
        "{diagnostic}"
    );
}

#[tokio::test]
async fn work_naming_a_machine_installing_its_update_waits_for_its_return() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.declare_enrolled_remote("bbs", "bbs", "linux", "x86_64");
    let now = unix_time_ms();
    let (executor_id, mut connection) = fleet_entry_at("bbs", "linux", 0, &[], now);
    let (sender, mut executor) = mpsc::unbounded_channel();
    connection.sender = sender;
    connection.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
    connection.executor_build_id = Some("build-0759".into());
    connection.snapshots_received = 0;
    pool.lock_connections()
        .insert(executor_id.clone(), connection);
    pool.record_executor_artifact_build("x86_64-unknown-linux-gnu", Ok("build-1329".into()));
    pool.advance_self_update_rollout(now, |_| Ok(())).unwrap();
    pool.lock_connections()
        .get_mut(&executor_id)
        .unwrap()
        .snapshots_received += 2;
    pool.advance_self_update_rollout(now + 30_000, |_| Ok(()))
        .unwrap();
    assert!(
        std::iter::from_fn(|| executor.try_recv().ok())
            .any(|message| matches!(message, ExecutorMessage::UpdateDirected { .. })),
        "the empty machine is directed"
    );
    pool.lock_connections().remove(&executor_id);

    let mut request = targeted_request("linux");
    request.repository = spillable_request().repository;
    request.executor = Some(ExecutorSelector {
        name: Some("bbs".into()),
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 400;
    let refusal = place_through_dispatcher(&pool, &request, None)
        .await
        .expect_err("bbs does not return inside the horizon");
    let CellOutcome::Unavailable { diagnostic, .. } = refusal else {
        panic!("expected a refusal at the horizon, got {refusal:?}");
    };
    assert!(
        diagnostic.contains("wait horizon"),
        "waited rather than refused at once: {diagnostic}"
    );
}

#[tokio::test]
async fn stored_fleet_suppression_rearms_on_telemetry_recovery_and_declared_repair() {
    use cairn_core::execution::cache::{
        get_suppressed_check_result,
        testing::{die_against_fleet, fleet_scopes},
    };
    const GIB: u64 = 1 << 30;
    let mut request = targeted_request("linux");
    request.executor = None;
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.placement_work_class = PlacementWorkClass::ReviewChecks;
    let scope = PlacementScope::of(&request);
    for repair in [false, true] {
        let db = cairn_core::execution::cache::testing::cache_db().await;
        let pool = cairn_core::internal::fleet::open_test_fleet();
        let now = unix_time_ms();
        let (id, mut entry) = fleet_entry_at("fedora", "linux", 0, &[], now);
        measured_at(
            &mut entry,
            0.05,
            48 * GIB,
            900 * GIB,
            if repair {
                now
            } else {
                now - EXECUTOR_TELEMETRY_STALE_AFTER_MS - 1_000
            },
        );
        pool.lock_connections().insert(id.clone(), entry);
        let old_digest = pool.capability_identity(scope, &HashMap::new());
        for commit in ["a", "b", "c"] {
            assert!(die_against_fleet(
                &db,
                "typecheck-ui",
                "unchanged-input",
                commit,
                &old_digest,
                false,
            ));
        }
        let suppressed = |digest: &str| {
            get_suppressed_check_result(
                db.clone(),
                "project-a",
                "typecheck-ui",
                "unchanged-input",
                &fleet_scopes("c", digest),
            )
            .unwrap()
            .is_some()
        };
        assert!(
            suppressed(&old_digest),
            "the unchanged-input lane is actually suppressed"
        );
        let epochs = if repair {
            super::repair::mark_repaired(&db, &id).await.unwrap();
            super::repair::repair_epochs(&db).await
        } else {
            measured_at(
                pool.lock_connections().get_mut(&id).unwrap(),
                0.05,
                48 * GIB,
                900 * GIB,
                unix_time_ms(),
            );
            HashMap::new()
        };
        let recovered_digest = pool.capability_identity(scope, &epochs);
        assert!(
            !suppressed(&recovered_digest),
            "recovery re-arms the same input on the same head"
        );
        assert!(
            suppressed(&old_digest),
            "recovery does not erase historical evidence"
        );
    }
}

use cairn_fleet::testing::dev_instance_request;

#[tokio::test]
async fn a_job_whose_machine_is_gone_acquires_again_on_a_live_one() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "stranded-by-a-departed-machine".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    orch.fleet.residency_routes.lock().unwrap().insert(
        ("departed".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: "departed".into(),
            pending: false,
        },
    );
    machine_left(&orch.fleet, "departed");

    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    assert!(matches!(
        executor.recv().await,
        Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    let mut cell = materialization_read_cell("rebuilt-cell", "stranded-by-a-departed-machine");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    let answering_fleet = orch.fleet.clone();
    let answered = cell.clone();
    let answer = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = executor.recv().await else {
            panic!("a rebuilt environment must first be offered to the live executor");
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim {
                entry_id: entry_id.clone(),
            },
        );
        let Some(ExecutorMessage::ResidencyRequest {
            correlation_id,
            operation: ResidencyOperation::Acquire { .. },
            ..
        }) = executor.recv().await
        else {
            panic!("a rebuilt environment must be acquired on the live executor");
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell: answered },
            },
        );
    });

    let mut request = fleet_residency_request(holder.clone());
    request.repository = repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();

    assert!(matches!(result, ResidencyResult::State { .. }));
    let routes = orch.fleet.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(
        routes.values().next().unwrap().executor_id,
        COLOCATED_EXECUTOR_ID
    );
    drop(routes);
    assert!(matches!(
        orch.fleet.take_environment_eviction(&holder),
        Some(EnvironmentEviction {
            executor,
            cause: EvictionCause::Disconnected { .. },
            ..
        }) if executor == "departed"
    ));
}

fn claiming_machine() -> (tempfile::TempDir, cairn_exec::Fleet) {
    let home = tempfile::tempdir().unwrap();
    let machine =
        cairn_exec::Fleet::new(cairn_exec::ExecutorRuntime::new(home.path().join("home")));
    (home, machine)
}

async fn machine_claims(
    machine: &cairn_exec::Fleet,
    entry_id: &str,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, entry_id, summary) = (machine.clone(), entry_id.to_owned(), summary.clone());
    cairn_exec::blocking::offload(move || {
        machine
            .try_claim(&entry_id, &summary)
            .expect("an idle machine claims the offer");
        assert!(machine.bind_request_identity(&summary.request_id));
    })
    .await;
}

async fn machine_hears(machine: &cairn_exec::Fleet, frame: ExecutorMessage) {
    let machine = machine.clone();
    cairn_exec::blocking::offload(move || match frame {
        ExecutorMessage::DrainModeRequest { enabled, .. } => {
            machine.set_drain_mode(enabled);
        }
        ExecutorMessage::Lost { entry_id } => {
            if let Some(request_id) = machine.release_claim(&entry_id) {
                machine.release_request_identity(&request_id);
            }
        }
        ExecutorMessage::Cancel { request_id, .. } => {
            machine.cancel_request(&request_id);
        }
        other => panic!("not a withdrawal: {other:?}"),
    })
    .await;
}

async fn granted_batch(
    orch: &Orchestrator,
    generation: u64,
    machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> ProcessBatch {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => {
                orch.fleet.handle_executor_message(
                    COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Claim { entry_id },
                );
            }
            Ok(Some(ExecutorMessage::Granted {
                batch: Some(batch), ..
            })) => return batch,
            Ok(Some(_)) => {}
            other => panic!("expected a granted batch, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn operator_act_batches_reach_the_colocated_machine_without_the_build_service_env() {
    let temp = tempfile::tempdir().unwrap();
    let state_dir = temp.path().join("sccache-state").display().to_string();
    std::fs::write(
        cairn_core::config::settings::get_settings_path(temp.path()),
        format!(
            "buildServices:\n  sccache:\n    enabled: true\n    stateDir: {state_dir:?}\n    start:\n      - /opt/sccache\n    env:\n      RUSTC_WRAPPER: \"{{cairnHome}}/bin/cache-wrapper.sh\"\n      SCCACHE_SERVER_PORT: \"4227\"\n"
        ),
    )
    .unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let repo = temp.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let repo = repo.display().to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', ?1, 1, 1)",
            [repo.clone()],
        )
        .await
        .unwrap();
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let colocated_request = |id: &str| {
        let mut request = provenance_request();
        request.request_id = id.into();
        request.repository = RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: repo.clone(),
        };
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        request
    };
    let target = temp.path().join("target").display().to_string();
    let batch = |sandbox_mode| ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(vec![(
            "CARGO_TARGET_DIR".to_string(),
            target.clone(),
        )])],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };

    let mut request = colocated_request("ordinary");
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("a colocated request prepares: {outcome:?}"));
    let ordinary = {
        let orch = orch.clone();
        let batch = batch(ProcessSandboxMode::Unconfined);
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let delivered = granted_batch(&orch, generation, &mut machine).await;
    assert!(
        delivered.items[0]
            .env
            .iter()
            .any(|(key, _)| key == "RUSTC_WRAPPER"),
        "{:?}",
        delivered.items[0].env
    );
    ordinary.abort();

    let only_its_own_env = |delivered: &ProcessBatch| {
        let env = &delivered.items[0].env;
        assert!(
            !env.iter().any(|(key, _)| {
                matches!(
                    key.as_str(),
                    "RUSTC_WRAPPER" | "CARGO_BUILD_RUSTC_WRAPPER" | "RUSTC_WORKSPACE_WRAPPER"
                ) || key.starts_with("SCCACHE_")
                    || key.starts_with("CAIRN_BUILD_SERVICE_")
            }),
            "{env:?}"
        );
        assert_eq!(env, &vec![("CARGO_TARGET_DIR".to_string(), target.clone())]);
    };
    let mut request = colocated_request("operator-act");
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .unwrap_or_else(|outcome| panic!("a colocated request prepares: {outcome:?}"));
    let act = cairn_core::operator_requests::fenced_command::OperatorAct::for_test(
        cairn_common::requests::FencedCommandAct {
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            device_id: "device".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "cargo build".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: Some(cairn_common::requests::FencedCommandSandbox::Unsandboxed),
            declaration: None,
        },
    );
    let runner_context_id = "operator-act-context".to_string();
    orch.fleet.runner_contexts.lock().unwrap().insert(
        runner_context_id.clone(),
        RunnerContextEntry::new(
            &runner_context_id,
            "operator-act",
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: None,
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    let (_, mut act_batch) = super::operator_act::operator_act_submission(&act, runner_context_id);
    act_batch.items[0]
        .env
        .push(("CARGO_TARGET_DIR".to_string(), target.clone()));
    let mut act = {
        let orch = orch.clone();
        let batch = act_batch;
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let delivered = tokio::select! {
        delivered = granted_batch(&orch, generation, &mut machine) => delivered,
        settled = &mut act => panic!("the act settled before a grant: {:?}", settled.map(|executed| executed.outcome)),
    };
    only_its_own_env(&delivered);
    act.abort();
}

async fn assert_machine_released(
    machine: &cairn_exec::Fleet,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, summary) = (machine.clone(), summary.clone());
    cairn_exec::blocking::offload(move || {
        assert!(
            machine.bind_request_identity(&summary.request_id),
            "the withdrawn claim's request identity is released"
        );
        machine.release_request_identity(&summary.request_id);
        let mut next = summary.clone();
        next.request_id = format!("{}-next", summary.request_id);
        machine
            .try_claim("next-entry", &next)
            .expect("the next offer for the same project claims without reconnecting");
    })
    .await;
}

#[test]
fn a_pending_route_binds_its_owner_only_while_that_executor_answers() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "linux", 10, &[]),
        answering_fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    pool.reserve_pending_residency_route(ResidencyRoute {
        holder: request.holder.clone(),
        repository: request.repository.clone(),
        executor_id: "first".into(),
        pending: true,
    })
    .unwrap();
    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "first"
    );

    pool.lock_connections().remove("first");
    machine_left(&pool, "first");
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
}

fn answering_fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, unix_time_ms())
}

fn machine_left(pool: &Fleet, executor_id: &str) {
    pool.stage_link_absent(executor_id, ENVIRONMENT_LEASE_GRACE_MS + 1);
}

#[test]
fn a_runners_own_sleep_is_not_charged_to_a_machine_whose_link_closed() {
    let (pool, mut request, inbox) = pool_with_a_silent_home(3_600_000);
    drop(inbox);
    pool.lock_connections()
        .get("bbs")
        .unwrap()
        .link_clock
        .stage(10_000, 10_000);

    assert!(!pool.machine_lost_past_grace("bbs"));
    assert!(pool.resolve_residency_acquire_route(&mut request).is_err());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    pool.lock_connections()
        .get("bbs")
        .unwrap()
        .link_clock
        .stage(ENVIRONMENT_LEASE_GRACE_MS + 1_000, 10_000);
    assert!(pool.machine_lost_past_grace("bbs"));
}

#[test]
fn an_absent_machine_is_lost_only_past_the_grace_and_until_it_returns() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.stage_link_absent("pi1", 10_000);
    machine_left(&pool, "pi1");
    assert!(pool.machine_lost_past_grace("pi1"));
    pool.lock_connections()
        .extend([answering_fleet_entry("pi1", "linux", 0, &[])]);
    assert!(!pool.machine_lost_past_grace("pi1"));
}

fn pool_with_a_silent_home(
    quiet_ms: u64,
) -> (
    Fleet,
    ResidencyAcquireRequest,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.declare_enrolled_remote("bbs", "bbs", "linux", "x86_64");
    let (sender, inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = fleet_entry("bbs", "linux", 0, &[]);
    entry.sender = sender;
    entry.last_progress_unix_ms = unix_time_ms().saturating_sub(quiet_ms);
    let mut cell = materialization_read_cell("bbs-home", "silent");
    cell.occupancy.processes.insert(
        "terminal:dev".into(),
        cairn_common::executor_protocol::ResidentProcess {
            recorded_descendants: Vec::new(),
            generation: 1,
            kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal {
                slug: "dev".into(),
            },
            spec: None,
            status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
            reservation: None,
            live_usage: None,
            charge: None,
        },
    );
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
    pool.lock_connections().insert(id, entry);
    pool.lock_connections()
        .extend([answering_fleet_entry("second", "linux", 0, &[])]);
    let request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "silent".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("bbs".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "bbs".into(),
            pending: false,
        },
    );
    (pool, request, inbox)
}

#[test]
fn a_link_that_dropped_is_not_yet_a_machine_that_left() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.lock_connections().extend([
        fleet_entry("first", "linux", 0, &[]),
        fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "flapping".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );

    assert!(pool.disconnect_advertised_executor("first", 1));
    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind, cell_outcome, ..
    } = &refusal
    else {
        panic!("a machine that may still answer must refuse with a classified failure");
    };
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    machine_left(&pool, "first");
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(pool.take_environment_eviction(&request.holder).is_some());
}

#[test]
fn runner_restart_does_not_bind_an_owner_to_a_machine_that_never_returns() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("lifetime-routes.json");
    let first = routed_fleet(route_path.clone());
    let request = dev_instance_request("lease-restart");
    first
        .reserve_pending_residency_route(ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: true,
        })
        .unwrap();
    drop(first);

    let replacement = routed_fleet(route_path.clone());
    replacement
        .lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let mut retry = request;
    machine_left(&replacement, "first");
    assert!(replacement
        .resolve_residency_acquire_route(&mut retry)
        .unwrap()
        .is_none());
    assert!(replacement.residency_routes.lock().unwrap().is_empty());
    assert!(routed_fleet(route_path)
        .residency_routes
        .lock()
        .unwrap()
        .is_empty());
}

#[test]
fn an_environment_whose_executor_is_gone_is_rebuilt_rather_than_refused() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "stranded".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );
    machine_left(&pool, "first");

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(matches!(
        pool.take_environment_eviction(&request.holder),
        Some(EnvironmentEviction {
            executor,
            cause: EvictionCause::Disconnected { .. },
            ..
        }) if executor == "first"
    ));
    assert!(pool.take_environment_eviction(&request.holder).is_none());
}

#[test]
fn an_environment_waits_out_a_colocated_link_the_runner_is_restoring() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let mut request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "bouncing".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    pool.declare_colocated_substrate(ExecutorSubstrateState::SupervisorRespawning);

    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind, cell_outcome, ..
    } = &refusal
    else {
        panic!("a restoring link must refuse with a classified residency failure");
    };
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());

    pool.clear_colocated_substrate();
    machine_left(&pool, COLOCATED_EXECUTOR_ID);
    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
}

#[test]
fn a_job_home_on_a_departed_machine_is_not_read_as_occupancy() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    pool.lock_connections()
        .extend([fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[])]);
    let holder = ResidencyHolder::Job {
        job_id: "departed".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "first".into(),
            pending: false,
        },
    );
    assert_eq!(
        pool.job_home_executor(&holder).as_deref(),
        Some(COLOCATED_EXECUTOR_ID)
    );
}

pub(super) use cairn_fleet::testing::targeted_request;

#[tokio::test]
async fn shared_publication_registration_allows_pending_retry_but_not_settled_movement() {
    let db = cairn_core_base::storage::migrated_test_db("publication-registration.db").await;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','pub','/unused',1,1);
             INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('pending','p',1,'smoke','requested','test','review_check','queued',1,1),('receipt','p',1,'smoke','requested','test','review_check','queued',1,1),('attached','p',1,'smoke','requested','test','review_check','queued',1,1);
             INSERT INTO check_result_observations(
               id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
               exit_code,verdict,complete,reusable,parser_version,result_schema_version,
               ran_at,duration_ms,cadence,output_tail)
             VALUES('source','p','commit','tree','suite','input','env',0,'passed',1,1,1,1,1,1,'review','ok');
             UPDATE check_requests SET publication_id='receipt-group' WHERE id='receipt';
             INSERT INTO check_request_payloads(request_id,slot,payload_json) VALUES('receipt','outcome','{}');
             UPDATE check_requests SET observation_id='source',publication_id='attached-group' WHERE id='attached';"
    ).await.unwrap();
    let first = PublicationCoordination::new();
    let retry = PublicationCoordination::new();
    for publication in [&first, &retry] {
        register_check_publications_for_test(
            &db,
            "p".into(),
            vec![("pending".into(), publication.id().into())],
        )
        .await
        .unwrap();
    }
    let registered = db
        .query_one(
            "SELECT publication_id FROM check_requests WHERE id='pending'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(registered, retry.id());
    for handle in ["receipt", "attached"] {
        assert!(register_check_publications_for_test(
            &db,
            "p".into(),
            vec![(handle.into(), retry.id().into())]
        )
        .await
        .is_err());
    }
    let bindings = db.query_all(
        "SELECT publication_id FROM check_requests WHERE id IN ('receipt','attached') ORDER BY id",
        (), |row| row.text(0),
    ).await.unwrap();
    assert_eq!(bindings, vec!["attached-group", "receipt-group"]);
    assert!(register_check_publications_for_test(
        &db,
        "p".into(),
        vec![
            ("pending".into(), first.id().into()),
            ("missing".into(), first.id().into()),
        ]
    )
    .await
    .is_err());
    assert_eq!(
        db.query_one(
            "SELECT publication_id FROM check_requests WHERE id='pending'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        retry.id()
    );
}

const RESIDENT_SECRET: &str = "resident-Qa9Zm2Xp7Lr4";

fn register_resident_secret(id: &str) -> cairn_core::security::SecretGuard<'static> {
    use cairn_core::security::{registry, SecretCategory, SecretId, SecretMaterial};
    registry()
        .register(
            SecretId::new(id),
            SecretCategory::CallbackCredential,
            "unit test",
            SecretMaterial::from_string(RESIDENT_SECRET.to_string()),
        )
        .expect("registerable")
}

#[test]
fn a_terminal_outcome_is_scrubbed_before_its_waiter_sees_it() {
    let _guard = register_resident_secret("resident-outcome");
    let mut completed = CellOutcome::Completed {
        request_id: "r".into(),
        attempt_id: "a".into(),
        exit_code: Some(0),
        output: format!("CAIRN_MCP_SECRET={RESIDENT_SECRET}"),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "executor".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "cell".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: None,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        },
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    scrub_cell_outcome(&mut completed);
    match &completed {
        CellOutcome::Completed { output, .. } => {
            assert_eq!(output, "CAIRN_MCP_SECRET=[REDACTED]");
        }
        other => panic!("unexpected outcome {other:?}"),
    }

    let mut unavailable = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Spawn,
        diagnostic: format!("spawn failed: {RESIDENT_SECRET}"),
    };
    scrub_cell_outcome(&mut unavailable);
    match &unavailable {
        CellOutcome::Unavailable { diagnostic, .. } => {
            assert_eq!(diagnostic, "spawn failed: [REDACTED]");
        }
        other => panic!("unexpected outcome {other:?}"),
    }
}

async fn residency_queue_scenario(future: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("residency queue scenario exceeded its bounded wait");
}

async fn residency_queue_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> ExecutorMessage {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match receiver.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(frame) => return frame,
                None => panic!("executor channel closed before expected residency frame"),
            }
        }
    })
    .await
    .expect("runner did not send the expected residency frame")
}

fn residency_queue_attach(
    pool: &Fleet,
    id: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    residency_queue_attach_on(pool, id, "linux")
}

fn residency_queue_attach_on(
    pool: &Fleet,
    id: &str,
    os: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry(id, os, 0, &[]);
    let generation = pool
        .attach_advertised_executor(
            ExecutorHello::simulated(advertised.advertisement.into_inner()),
            sender,
            id == COLOCATED_EXECUTOR_ID,
        )
        .unwrap();
    measured_at(
        pool.lock_connections().get_mut(id).unwrap(),
        0.0,
        32 * 1024 * 1024 * 1024,
        512 * 1024 * 1024 * 1024,
        unix_time_ms(),
    );
    pool.announce_room_for_test(id, generation);
    (generation, receiver)
}

fn residency_queue_request(job: &str) -> ResidencyAcquireRequest {
    let mut request = fleet_residency_request(ResidencyHolder::Job { job_id: job.into() });
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: "p".into(),
    };
    request.waiting_since_unix_ms = unix_time_ms();
    request.wait_horizon_unix_ms = unix_time_ms() + 10_000;
    request.executor = Some(ExecutorSelector {
        name: Some("remote".into()),
        ..Default::default()
    });
    request
}

fn residency_queue_reply(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    correlation_id: String,
    request: &ResidencyAcquireRequest,
) {
    let mut cell = materialization_read_cell("queue-cell", "queue-job");
    cell.executor_id = executor.into();
    let residency = cell.residency.as_mut().unwrap();
    residency.holder = request.holder.clone();
    residency.repository = request.repository.clone();
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id,
            result: ResidencyResult::State { cell },
        },
    );
}

async fn residency_queue_offer(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> String {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::Offer { entry_id, summary } => {
            assert_eq!(summary.admission_kind, CellAdmissionKind::Residency);
            assert_eq!(summary.attempt_id, RESIDENCY_ACQUIRE_ATTEMPT_ID);
            entry_id
        }
        other => panic!("fresh acquisition must offer before granting: {other:?}"),
    }
}

async fn residency_queue_grant(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    entry: Option<&str>,
) -> (String, ResidencyAcquireRequest) {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::ResidencyRequest {
            correlation_id,
            granted_entry_id,
            config: ResidencyRuntimeConfig::Install(_),
            operation: ResidencyOperation::Acquire { request },
            object_routes: _,
        } => {
            assert_eq!(granted_entry_id.as_deref(), entry);
            (correlation_id, *request)
        }
        other => panic!("expected acquisition with exact grant/config, got {other:?}"),
    }
}

async fn residency_grant_on_remote(
    orch: &Orchestrator,
    remote: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    generation: u64,
    job: &str,
) -> PersistentCellState {
    let request = residency_queue_request(job);
    let (result, ()) = tokio::join!(
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request.clone())
            }
        ),
        async {
            let entry = residency_queue_offer(remote).await;
            orch.fleet.handle_executor_message(
                "remote",
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry.clone(),
                },
            );
            let (correlation, granted) = residency_queue_grant(remote, Some(&entry)).await;
            residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
        }
    );
    let ResidencyResult::State { cell } = result else {
        panic!("the acquisition is granted: {result:?}");
    };
    cell
}

fn residency_fence_of(cell: &PersistentCellState) -> ResidencyFence {
    let residency = cell.residency.as_ref().unwrap();
    ResidencyFence {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: cell.cell_epoch,
    }
}

async fn next_work_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> Option<ExecutorMessage> {
    loop {
        match receiver.recv().await {
            Some(
                ExecutorMessage::DrainModeRequest { .. } | ExecutorMessage::WaitingRequests { .. },
            ) => continue,
            other => return other,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_review_joining_a_fresh_main_cadence_run_lifts_it_out_of_yielding() {
    use cairn_fleet::seat::{CheckSeat, Seat};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (journal_sender, mut journal) = mpsc::unbounded_channel();
    orch.fleet.queue.attach_journal(journal_sender);
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let queued_at = unix_time_ms() - 100;
    let check = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request.waiting_since_unix_ms = queued_at;
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: result_identity(),
            process: cache_batch_item(Vec::new()),
        };
        (request, item)
    };
    let ceiling = unix_time_ms() + 3_600_000;
    let cadence_orch = orch.clone();
    let (request, item) = check("cadence");
    let _cadence = cairn_common::task::spawn(async move {
        cadence_orch
            .fleet
            .submit_pure_verdict_check(
                &cadence_orch,
                request,
                item,
                None,
                None,
                CheckSeat::Cadence {
                    purpose: cairn_fleet::purpose::PurposeKey::main_cadence("p", "smoke", "linux"),
                    standing_from_unix_ms: ceiling,
                },
            )
            .await
    });
    let Some(ExecutorMessage::Offer { entry_id, summary }) = next_work_frame(&mut executor).await
    else {
        panic!("the cadence run is offered");
    };
    let seats = |orch: &cairn_core::internal::orchestrator::Orchestrator| {
        (
            orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
            orch.fleet
                .with_dispatcher_for_test(|core| core.seat_of(&entry_id)),
        )
    };
    let (queued, placed) = seats(&orch);
    assert_eq!(queued, Some(Seat::cadence(ceiling)));
    assert_eq!(placed, Some((Seat::cadence(ceiling), ceiling)));
    assert!(
        Seat::cadence(ceiling).yields(unix_time_ms()),
        "alone, it yields"
    );

    let review_orch = orch.clone();
    let (request, item) = check("review");
    let review_subscriber = cairn_fleet::coalescing::check_subscriber(&request);
    let _review = cairn_common::task::spawn(async move {
        review_orch
            .fleet
            .submit_pure_verdict_check(&review_orch, request, item, None, None, CheckSeat::Ordinary)
            .await
    });
    let shared = Seat::Cadence {
        standing_from_unix_ms: ceiling,
        answers_ordinary: true,
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while seats(&orch).1.map(|(seat, _)| seat) != Some(shared) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the review's join reseats the run it joined");
    let (queued, placed) = seats(&orch);
    assert_eq!(queued, Some(shared), "the queue's lines agree");
    let (_, reserve_from) = placed.unwrap();
    assert!(reserve_from <= ceiling, "its ceiling still entitles it");
    let now = unix_time_ms();
    assert_eq!(shared.tier(now), Seat::Ordinary.tier(now));
    assert!(!shared.yields(now) && shared.stands(ceiling));

    orch.fleet
        .detach_coalesced_subscriber(&review_subscriber, None);
    assert_eq!(seats(&orch).0, Some(Seat::cadence(ceiling)));
    assert_eq!(
        seats(&orch).1.map(|(seat, _)| seat),
        Some(Seat::cadence(ceiling))
    );

    let captured_charge = summary.reservation.memory_charge_bytes();
    let claim_at = unix_time_ms();
    assert!(matches!(
        orch.fleet
            .queue
            .claim(&entry_id, COLOCATED_EXECUTOR_ID, generation, claim_at),
        queue::ClaimVerdict::Granted
    ));

    orch.db.local.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','p','/unused',1,1);
         INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms)
             VALUES('manual-request','p',1,'smoke','requested','test','review_check','queued',1,1);"
    ).await.unwrap();
    let (request, mut item) = check("manual");
    item.manual_request_id = Some("manual-request".into());
    item.result_identity.input_hash = "manual-only-input".into();
    let manual_orch = orch.clone();
    let _manual = cairn_common::task::spawn(async move {
        manual_orch
            .fleet
            .submit_pure_verdict_check(&manual_orch, request, item, None, None, CheckSeat::Deferred)
            .await
    });

    let mut rows = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !rows
            .iter()
            .any(|row: &queue::QueueJournalRow| row.request_id == "manual")
        {
            rows.extend(
                journal
                    .recv()
                    .await
                    .expect("placement journal remains attached"),
            );
        }
    })
    .await
    .expect("deferred manual check is journaled");

    let scoring = |row: &queue::QueueJournalRow| {
        serde_json::from_str::<serde_json::Value>(&row.scoring_json).unwrap()
    };
    let mut cadence = rows
        .iter()
        .filter(|row| row.entry_id == entry_id)
        .collect::<Vec<_>>();
    cadence.sort_by_key(|row| row.sequence);
    for (index, row) in cadence.iter().enumerate() {
        assert_eq!(row.sequence, index as u64);
        let input = scoring(row);
        assert_eq!(input["placement_replay_schema_version"], 3);
        assert_eq!(
            input["peer_protocol_basis"],
            cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION
        );
        assert_eq!(input["waitingSinceUnixMs"], queued_at);
    }
    let initial = scoring(cadence[0]);
    assert_eq!(
        initial["structuredSeat"],
        serde_json::json!(Seat::cadence(ceiling))
    );
    assert_eq!(
        initial["seatSubscribers"][0]["checkSeat"]["purpose"],
        "main-cadence:p:smoke:linux"
    );
    assert_eq!(
        initial["seatSubscribers"][0]["checkSeat"]["standing_from_unix_ms"],
        ceiling
    );
    let reseat = cadence
        .iter()
        .find(|row| scoring(row)["journalEvent"] == "seatChanged")
        .unwrap();
    let new = scoring(reseat);
    assert!(reseat.created_at >= cadence[0].created_at && reseat.created_at <= claim_at);
    assert_eq!(new["seatSubscribers"][1]["requestId"], "review:check");
    assert_eq!(
        new["seatSubscribers"][1]["checkSeat"]["variant"],
        "Ordinary"
    );
    let replayed: Seat = serde_json::from_value(new["structuredSeat"].clone()).unwrap();
    assert_eq!(replayed, shared);
    assert!(!replayed.stands(ceiling - 1));
    assert!(replayed.stands(ceiling));
    assert_eq!(new["standing"], replayed.stands(reseat.created_at));
    assert!(cadence.iter().any(|row| {
        scoring(row)["memoryChargeBytesByExecutor"][COLOCATED_EXECUTOR_ID] == captured_charge
    }));
    let drop_row = cadence
        .iter()
        .rev()
        .find(|row| scoring(row)["journalEvent"] == "seatChanged")
        .unwrap();
    assert!(reseat.sequence < drop_row.sequence);
    assert_eq!(
        scoring(drop_row)["structuredSeat"],
        serde_json::json!(Seat::cadence(ceiling))
    );
    assert_eq!(
        scoring(drop_row)["seatSubscribers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let claimed = cadence.iter().find(|row| row.state == "claimed").unwrap();
    assert!(drop_row.sequence < claimed.sequence);
    assert_eq!(scoring(claimed)["boundMemoryChargeBytes"], captured_charge);
    let deferred = rows
        .iter()
        .find(|row| row.request_id == "manual" && row.sequence == 0)
        .unwrap();
    assert_eq!(
        scoring(deferred)["structuredSeat"],
        serde_json::json!(Seat::Deferred)
    );
    assert_eq!(
        scoring(deferred)["seatSubscribers"][0]["manualRequestId"],
        "manual-request"
    );
    assert_eq!(
        scoring(deferred)["seatSubscribers"][0]["checkSeat"]["variant"],
        "Deferred"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reseat_waiting_on_placement_reads_the_joins_that_arrived_meanwhile() {
    use cairn_fleet::seat::{CheckSeat, Seat};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.request_id = "cadence".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let leader = (request.request_id.clone(), request.attempt_id.clone());
    let item = PureVerdictBatchItem {
        manual_request_id: None,
        result_identity: result_identity(),
        process: cache_batch_item(Vec::new()),
    };
    let ceiling = unix_time_ms() + 3_600_000;
    let cadence_orch = orch.clone();
    let _cadence = cairn_common::task::spawn(async move {
        cadence_orch
            .fleet
            .submit_pure_verdict_check(
                &cadence_orch,
                request,
                item,
                None,
                None,
                CheckSeat::Cadence {
                    purpose: cairn_fleet::purpose::PurposeKey::main_cadence("p", "smoke", "linux"),
                    standing_from_unix_ms: ceiling,
                },
            )
            .await
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the cadence run is offered");
    };
    let joined_leader = leader.clone();
    let join = move |fleet: &Fleet, name: &str, seat: Seat| {
        let mut registry = fleet.in_flight.lock().unwrap();
        let key = registry
            .by_key
            .keys()
            .find(|key| key.leader == joined_leader)
            .cloned()
            .expect("the cadence run leads an execution");
        let (waiter, _) = oneshot::channel();
        registry.by_key.get_mut(&key).unwrap().subscribers.insert(
            (name.to_string(), format!("{name}-attempt")),
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: None,
                seat,
            },
        );
    };

    // WHY: while placement is held, the fleet's placement tasks can block
    // every runtime worker on it, so the sequence runs on plain OS threads;
    // the reseat hook fires before it takes either lock.
    let fleet = orch.fleet.clone();
    let reseat_leader = leader.clone();
    tokio::task::spawn_blocking(move || {
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (arrived_tx, arrived_rx) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let holder_fleet = &fleet;
            scope.spawn(move || {
                holder_fleet.with_placement_held_for_test(|| {
                    held_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
            });
            held_rx.recv().unwrap();
            join(&fleet, "manual", Seat::Deferred);
            fleet.on_reseat_waiting_for_test(arrived_tx);
            scope.spawn(|| fleet.reseat_leader(&reseat_leader));
            arrived_rx.recv().unwrap();
            join(&fleet, "review", Seat::Ordinary);
            release_tx.send(()).unwrap();
        });
    })
    .await
    .unwrap();

    let shared = Seat::Cadence {
        standing_from_unix_ms: ceiling,
        answers_ordinary: true,
    };
    assert_eq!(
        orch.fleet
            .with_dispatcher_for_test(|core| core.seat_of(&entry_id))
            .map(|(seat, _)| seat),
        Some(shared),
        "the waiting reseat read the review that joined meanwhile"
    );
    assert_eq!(
        orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
        Some(shared)
    );
    orch.fleet
        .queue
        .set_seat(&entry_id, Seat::cadence(ceiling).into(), 0, unix_time_ms());
    assert_eq!(
        orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
        Some(shared)
    );
}

fn passed_check_batch(request: &CellRequest, generation: u64) -> CellOutcome {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    let mut outcome = completed_for(request, COLOCATED_EXECUTOR_ID, generation);
    if let CellOutcome::Completed { output, .. } = &mut outcome {
        *output = serde_json::to_string(&[ProcessBatchItemOutcome {
            teardown: None,
            header: "item".into(),
            body: "ok".into(),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_process: None,
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        }])
        .unwrap();
    }
    outcome
}

async fn claim_until_granted(
    fleet: &Fleet,
    generation: u64,
    entry_id: &str,
    executor: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> CellRequest {
    fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim {
            entry_id: entry_id.to_string(),
        },
    );
    loop {
        match tokio::time::timeout(Duration::from_secs(10), next_work_frame(executor)).await {
            Ok(Some(ExecutorMessage::Granted { request, .. })) => return request,
            Ok(Some(_)) => {}
            other => panic!("the lane is granted; got {other:?}"),
        }
    }
}

fn spawn_requested_check(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request_id: &str,
) -> tokio::task::JoinHandle<CoalescedDelivery> {
    let mut request = provenance_request();
    request.request_id = request_id.into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let item = PureVerdictBatchItem {
        manual_request_id: None,
        result_identity: result_identity(),
        process: cache_batch_item(Vec::new()),
    };
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        orch.fleet
            .submit_pure_verdict_check(
                &orch,
                request,
                item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_check_request_leaves_the_requests_that_joined_its_lane_their_answer() {
    for placed in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, mut executor) = mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let stale = spawn_requested_check(&orch, "stale");
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the stale request's lane is offered");
        };
        let fresh = spawn_requested_check(&orch, "fresh");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !orch
                .fleet
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .values()
                .any(|execution| execution.subscribers.len() == 2)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the fresh request joins the stale one's lane");

        let granted = if placed {
            Some(claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await)
        } else {
            None
        };

        assert_eq!(
            orch.fleet.cancel_request("stale"),
            CancelOutcome::Released { remaining: 1 },
            "placed: {placed}"
        );
        let cancelled = tokio::time::timeout(Duration::from_secs(5), stale)
            .await
            .expect("the cancelled request is answered at once")
            .unwrap();
        assert!(
            matches!(
                cancelled,
                Err(CoalescedWaitError::Cancelled(
                    CancelCause::OperatorRetracted
                ))
            ),
            "placed: {placed}"
        );
        while let Ok(frame) = executor.try_recv() {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::Cancel { .. } | ExecutorMessage::Lost { .. }
                ),
                "the lane another request still waits on was stopped (placed: {placed}): {frame:?}"
            );
        }
        assert!(!fresh.is_finished(), "placed: {placed}");
        assert_eq!(
            orch.fleet.queue.len(),
            1,
            "the shared lane keeps its place (placed: {placed})"
        );

        let request = match granted {
            Some(request) => request,
            None => claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await,
        };
        orch.fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome: passed_check_batch(&request, generation),
            },
        );
        let delivered = tokio::time::timeout(Duration::from_secs(10), fresh)
            .await
            .expect("the fresh request is answered")
            .unwrap();
        assert!(
            matches!(
                &delivered,
                Ok(CoalescedCellOutcome {
                    outcome: CellOutcome::Completed {
                        exit_code: Some(0),
                        ..
                    },
                    ..
                })
            ),
            "the fresh request gets the machine's verdict (placed: {placed}): {:?}",
            delivered.as_ref().map(|delivered| &delivered.outcome)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_the_only_request_on_a_queued_check_lane_withdraws_the_lane() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    orch.fleet.attach_announced_executor(sender);
    let only = spawn_requested_check(&orch, "only");
    let Some(ExecutorMessage::Offer { .. }) = next_work_frame(&mut executor).await else {
        panic!("the request's lane is offered");
    };
    assert_eq!(orch.fleet.cancel_request("only"), CancelOutcome::Stopping);
    let cancelled = tokio::time::timeout(Duration::from_secs(5), only)
        .await
        .expect("the cancelled request is answered at once")
        .unwrap();
    assert!(matches!(
        cancelled,
        Err(CoalescedWaitError::Cancelled(
            CancelCause::OperatorRetracted
        ))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !orch.fleet.queue.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a lane nobody waits on is withdrawn before any machine claims it");
}

async fn wait_for_open_runs(fleet: &Fleet, runs: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while fleet.in_flight.lock().unwrap().by_key.len() != runs {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{runs} runs are registered"));
}

async fn assert_nothing_offered(executor: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    let offered = tokio::time::timeout(Duration::from_millis(200), async {
        loop {
            match executor.recv().await {
                Some(ExecutorMessage::Offer { summary, .. }) => return summary.request_id,
                Some(_) => {}
                None => panic!("the executor stays attached"),
            }
        }
    })
    .await;
    assert!(
        offered.is_err(),
        "a second copy was offered while the withdrawn run was still alive: {offered:?}"
    );
}

fn report_result(fleet: &Fleet, generation: u64, request: &CellRequest, outcome: CellOutcome) {
    fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome,
        },
    );
}

fn cancelled_on_machine(request: &CellRequest) -> CellOutcome {
    CellOutcome::Cancelled {
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
    }
}

async fn assert_passes_on_its_own_run(
    fleet: &Fleet,
    generation: u64,
    executor: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    check: tokio::task::JoinHandle<CoalescedDelivery>,
    request_id: &str,
) {
    let entry_id = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match next_work_frame(executor).await {
                Some(ExecutorMessage::Offer { entry_id, .. }) => return entry_id,
                Some(_) => {}
                None => panic!("the executor stays attached"),
            }
        }
    })
    .await
    .expect("the late request's own run is offered");
    let request = claim_until_granted(fleet, generation, &entry_id, executor).await;
    assert_eq!(request.request_id, request_id);
    report_result(
        fleet,
        generation,
        &request,
        passed_check_batch(&request, generation),
    );
    let delivered = tokio::time::timeout(Duration::from_secs(10), check)
        .await
        .expect("the late request is answered")
        .unwrap();
    assert!(
        matches!(
            &delivered,
            Ok(CoalescedCellOutcome {
                outcome: CellOutcome::Completed {
                    exit_code: Some(0),
                    ..
                },
                ..
            })
        ),
        "the late request gets a verdict: {:?}",
        delivered.as_ref().map(|delivered| &delivered.outcome)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_filed_after_an_identical_cancel_gets_its_own_verdict() {
    for retired in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, mut executor) = mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let withdrawn = spawn_requested_check(&orch, "withdrawn");
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the first request's lane is offered");
        };
        let running = claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await;
        if retired {
            orch.fleet.retire_item(
                &(running.request_id.clone(), running.attempt_id.clone()),
                CancelCause::Superseded,
            );
        } else {
            assert_eq!(
                orch.fleet.cancel_request("withdrawn"),
                CancelOutcome::Stopping
            );
        }

        let late = spawn_requested_check(&orch, "late");
        wait_for_open_runs(&orch.fleet, 2).await;
        assert_nothing_offered(&mut executor).await;
        assert!(!late.is_finished(), "retired: {retired}");
        let waiting = orch
            .fleet
            .check_dispatch_phase(&("late:check".into(), format!("{}:check", running.attempt_id)))
            .map(|dispatch| dispatch.phase);
        assert!(
            matches!(
                waiting,
                Some(CheckDispatchPhase::AwaitingWithdrawnRun {
                    executor_name: Some(_),
                    ..
                })
            ),
            "{waiting:?}"
        );

        report_result(
            &orch.fleet,
            generation,
            &running,
            cancelled_on_machine(&running),
        );
        assert_passes_on_its_own_run(&orch.fleet, generation, &mut executor, late, "late").await;
        let told = if retired {
            CancelCause::Superseded
        } else {
            CancelCause::OperatorRetracted
        };
        let answer = match withdrawn.await.unwrap() {
            Ok(delivered) => {
                assert!(matches!(delivered.outcome, CellOutcome::Cancelled { .. }));
                delivered.account.cancel_cause
            }
            Err(CoalescedWaitError::Cancelled(cause)) => Some(cause),
            Err(other) => panic!("the withdrawn request is cancelled: {other:?}"),
        };
        assert_eq!(answer, Some(told));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withdrawn_run_whose_machine_drops_releases_the_check_waiting_for_it() {
    for returns in [false, true] {
        withdrawn_run_loses_its_machine(returns).await;
    }
}

async fn withdrawn_run_loses_its_machine(returns: bool) {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    if !returns {
        orch.fleet
            .claimed_attempt_silence
            .0
            .store(500, std::sync::atomic::Ordering::Relaxed);
    }
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let withdrawn = spawn_requested_check(&orch, "withdrawn");
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the first request's lane is offered");
    };
    let running = claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await;
    let held: cairn_fleet::RequestIdentity =
        (running.request_id.clone(), running.attempt_id.clone());
    orch.fleet.cancel_request("withdrawn");
    let _ = withdrawn.await.unwrap();
    let late = spawn_requested_check(&orch, "late");
    wait_for_open_runs(&orch.fleet, 2).await;

    assert!(orch.fleet.disconnect_executor_observed(
        COLOCATED_EXECUTOR_ID,
        generation,
        cairn_fleet::enrollment::ExecutorDisconnectOrigin::PeerOrIo,
        || {},
    ));
    if !returns {
        let answered = tokio::time::timeout(Duration::from_secs(10), late)
            .await
            .expect("a machine that stays gone does not hold the late check")
            .unwrap();
        assert!(!orch.fleet.in_flight.lock().unwrap().holds_leader(&held));
        let withdrawn_too = match &answered {
            Ok(delivered) => matches!(delivered.outcome, CellOutcome::Cancelled { .. }),
            Err(error) => matches!(error, CoalescedWaitError::Cancelled(_)),
        };
        assert!(!withdrawn_too, "the late check inherited the cancel");
        return;
    }

    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    orch.fleet.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                request_id: held.0.clone(),
                attempt_id: held.1.clone(),
            }],
            ..FleetSnapshot::default()
        },
        Default::default(),
        true,
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match executor.recv().await {
                Some(ExecutorMessage::Cancel { request_id, .. }) if request_id == held.0 => return,
                Some(ExecutorMessage::Offer { .. }) => {
                    panic!("a second copy was offered beside the returned run")
                }
                Some(_) => {}
                None => panic!("the executor stays attached"),
            }
        }
    })
    .await
    .expect("the returned machine is told again to stop the withdrawn run");
    report_result(
        &orch.fleet,
        generation,
        &running,
        cancelled_on_machine(&running),
    );
    assert_passes_on_its_own_run(&orch.fleet, generation, &mut executor, late, "late").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_filed_after_a_queued_identical_cancel_gets_its_own_verdict() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let withdrawn = spawn_requested_check(&orch, "withdrawn");
    let Some(ExecutorMessage::Offer { .. }) = next_work_frame(&mut executor).await else {
        panic!("the first request's lane is offered");
    };
    assert_eq!(
        orch.fleet.cancel_request("withdrawn"),
        CancelOutcome::Stopping
    );
    let late = spawn_requested_check(&orch, "late");
    assert!(matches!(
        withdrawn.await.unwrap(),
        Err(CoalescedWaitError::Cancelled(
            CancelCause::OperatorRetracted
        ))
    ));
    assert_passes_on_its_own_run(&orch.fleet, generation, &mut executor, late, "late").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_verdict_check_is_prepared_only_after_the_withdrawn_run_ends() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let withdrawn = spawn_requested_check(&orch, "withdrawn");
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the first request's lane is offered");
    };
    let running = claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await;
    orch.fleet.cancel_request("withdrawn");
    let _ = withdrawn.await.unwrap();

    let mut unpreparable = provenance_request();
    unpreparable.request_id = "late".into();
    unpreparable.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let late = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            orch.fleet
                .submit_pure_verdict(&orch, result_identity(), unpreparable)
                .await
        }
    });
    wait_for_open_runs(&orch.fleet, 2).await;
    assert_nothing_offered(&mut executor).await;
    assert!(
        !late.is_finished(),
        "preparation was tried, and refused, beside the withdrawn run"
    );

    report_result(
        &orch.fleet,
        generation,
        &running,
        cancelled_on_machine(&running),
    );
    let delivered = tokio::time::timeout(Duration::from_secs(10), late)
        .await
        .expect("the held check goes on once the withdrawn run ends")
        .unwrap();
    assert!(
        matches!(
            &delivered,
            Ok(CoalescedCellOutcome {
                outcome: CellOutcome::Unavailable { .. },
                ..
            })
        ),
        "{:?}",
        delivered.as_ref().map(|delivered| &delivered.outcome)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_cancelled_while_it_waits_for_a_withdrawn_run_never_dispatches() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let withdrawn = spawn_requested_check(&orch, "withdrawn");
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the first request's lane is offered");
    };
    let running = claim_until_granted(&orch.fleet, generation, &entry_id, &mut executor).await;
    orch.fleet.cancel_request("withdrawn");
    let _ = withdrawn.await.unwrap();

    let second = spawn_requested_check(&orch, "second");
    wait_for_open_runs(&orch.fleet, 2).await;
    assert_eq!(orch.fleet.cancel_request("second"), CancelOutcome::Stopping);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("a waiting request is cancelled at once")
            .unwrap(),
        Err(CoalescedWaitError::Cancelled(
            CancelCause::OperatorRetracted
        ))
    ));
    wait_for_open_runs(&orch.fleet, 1).await;

    let third = spawn_requested_check(&orch, "third");
    wait_for_open_runs(&orch.fleet, 2).await;
    assert_nothing_offered(&mut executor).await;
    report_result(
        &orch.fleet,
        generation,
        &running,
        cancelled_on_machine(&running),
    );
    assert_passes_on_its_own_run(&orch.fleet, generation, &mut executor, third, "third").await;
}

#[tokio::test]
async fn a_success_callback_waits_for_the_enclosing_storage_outcome() {
    use cairn_common::executor_protocol::{StorageFailureKind, StorageFailureStage};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let mut process = cache_batch_item(Vec::new());
    process.stream_id = "turn-checks:storage:check-0".into();
    let board = cairn_checks::board::CheckStatusBoard::observed("storage", Arc::new(|_| {}));
    let check = cairn_common::task::spawn({
        let orch = orch.clone();
        let board = board.clone();
        async move {
            orch.fleet
                .submit_pure_verdict_check(
                    &orch,
                    request,
                    PureVerdictBatchItem {
                        manual_request_id: None,
                        result_identity: result_identity(),
                        process,
                    },
                    None,
                    Some(Arc::new(board)),
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await
        }
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the check is offered");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let Some(ExecutorMessage::Granted {
        request,
        batch: Some(batch),
        ..
    }) = next_work_frame(&mut executor).await
    else {
        panic!("the check is granted");
    };
    let context = batch.runner_context_id.unwrap();
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: context.clone(),
                stream_id: batch.items[0].stream_id.clone(),
            },
        )
        .await;
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: context,
                stream_id: batch.items[0].stream_id.clone(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1,
            },
        )
        .await;
    assert_eq!(board.snapshot()[0].state, "finished");
    assert!(board.snapshot()[0]
        .annotation
        .as_ref()
        .unwrap()
        .contains("awaiting recording"));
    assert!(
        !check.is_finished(),
        "raw success cannot be delivered for verdict recording"
    );
    assert_eq!(
        orch.fleet.in_flight.lock().unwrap().by_key.len(),
        1,
        "the subscriber remains attached until authoritative settlement"
    );
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::StorageFailure {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                stage: StorageFailureStage::RuntimeGuard,
                kind: StorageFailureKind::RuntimeFloor,
                diagnostic: "protective stop during cleanup".into(),
                slot_retired: false,
                evidence: None,
            },
        },
    );
    let delivered = tokio::time::timeout(Duration::from_secs(10), check)
        .await
        .expect("the authoritative failure settles the check")
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            delivered.outcome,
            CellOutcome::StorageFailure {
                stage: StorageFailureStage::RuntimeGuard,
                kind: StorageFailureKind::RuntimeFloor,
                ..
            }
        ),
        "the only recordable delivery is an infrastructure storage failure"
    );
    let result = cairn_checks::run::delivery::check_result_from_cell_outcome(
        delivered.outcome,
        &delivered.account,
        None,
    );
    assert!(
        matches!(
            result,
            Err(cairn_checks::failure::CheckExecutionFailure::Substrate(ref failure))
                if failure.shape() == cairn_checks::failure::SubstrateFailureShape::Storage
        ),
        "no reusable check result may be produced from the only delivery"
    );
    assert_ne!(board.snapshot()[0].state, "passed");
    assert!(orch.fleet.in_flight.lock().unwrap().by_key.is_empty());
}

#[tokio::test]
async fn work_refused_a_model_s_room_waits_reports_the_refusal_and_places_when_it_returns() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let (sender, _colocated) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let (generation, _remote) = residency_queue_attach(&pool, "remote");
    pool.announce_room_for_test("remote", generation);
    let remote_name = pool.executor_public_name("remote").unwrap();
    let mut request = spillable_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.resource_reservation = demand(20, ResourceReservationSource::Declared);
    let mut policy = ActivePlacementPolicy::default_profile();
    policy
        .profile
        .routes
        .insert(request.placement_work_class, PlacementStance::RemoteOnly);
    measured_at(
        pool.lock_connections().get_mut("remote").unwrap(),
        0.1,
        110 << 30,
        500 << 30,
        unix_time_ms(),
    );
    pool.set_model_residents(HashMap::from([(
        remote_name.clone(),
        vec![model_resident("reserving", 100)],
    )]));
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let waiting = pool.clone();
    let placing = cairn_common::task::spawn({
        let request = request.clone();
        let entry = entry.clone();
        async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                assign(&waiting, &entry, &request, &policy, None),
            )
            .await
        }
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while pool.models.refusal_snapshot().is_empty() {
        assert!(
            Instant::now() < deadline,
            "work refused the model's room is reported for eviction"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!placing.is_finished(), "waiting, not refused");
    assert_eq!(
        pool.models.refusal_snapshot(),
        std::collections::BTreeSet::from([remote_name.clone()]),
        "only the machine that refused it"
    );

    pool.set_model_residents(HashMap::new());
    let placement = placing
        .await
        .unwrap()
        .expect("the room returning wakes the wait")
        .expect("the machine takes the work");
    assert_eq!(placement.selected.executor_id, "remote");
}

#[tokio::test]
async fn unmeasured_work_waits_out_a_loading_model_and_places_once_it_is_healthy() {
    let pool = cairn_core::internal::fleet::open_test_fleet();
    let (sender, _colocated) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let (generation, _remote) = residency_queue_attach(&pool, "remote");
    pool.announce_room_for_test("remote", generation);
    let remote_name = pool.executor_public_name("remote").unwrap();
    let mut request = spillable_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.resource_reservation = demand(0, ResourceReservationSource::Unmeasured);
    let mut policy = ActivePlacementPolicy::default_profile();
    policy
        .profile
        .routes
        .insert(request.placement_work_class, PlacementStance::RemoteOnly);
    measured_at(
        pool.lock_connections().get_mut("remote").unwrap(),
        0.1,
        110 << 30,
        500 << 30,
        unix_time_ms(),
    );
    pool.set_model_residents(HashMap::from([(
        remote_name.clone(),
        vec![model_resident("reserving", 100)],
    )]));
    let (entry, _waiter) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let waiting = pool.clone();
    let placing = cairn_common::task::spawn({
        let request = request.clone();
        let entry = entry.clone();
        async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                assign(&waiting, &entry, &request, &policy, None),
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!placing.is_finished(), "waiting on the model, not placed");
    assert!(
        pool.models.refusal_snapshot().is_empty(),
        "a guess never asks for the model to be evicted"
    );

    pool.set_model_residents(HashMap::from([(
        remote_name,
        vec![model_resident("healthy", 100)],
    )]));
    let placement = placing
        .await
        .unwrap()
        .expect("the model turning healthy wakes the wait")
        .expect("the machine takes the work beside it");
    assert_eq!(placement.selected.executor_id, "remote");
}

fn windows_check_fleet() -> Fleet {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let mut connections = fleet.lock_connections();
    connections.extend([
        fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
        fleet_entry("bgsrv-ub", "linux", 0, &[]),
    ]);
    drop(connections);
    fleet
}

#[test]
fn main_check_capacity_defers_only_when_every_candidate_is_operator_drained() {
    let fleet = windows_check_fleet();
    let selector = rust_selector();
    let platforms = vec!["windows".to_string()];
    let deferred = || fleet.check_candidates_intentionally_held(Some(&selector), &platforms, &[]);
    assert!(!deferred(), "no candidates is not an operator drain");
    let (id, windows) = fleet_entry("bgsrv-win", "windows", 0, &[]);
    fleet.lock_connections().insert(id, windows);
    assert!(
        !deferred(),
        "an undrained machine must retain ordinary loss handling"
    );
    let mut config = FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("bgsrv-win", &principal, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(deferred(), "the only capable machine is operator-drained");
    fleet.declare_enrolled_remote("other-win", "other-win", "windows", "x86_64");
    assert!(
        !deferred(),
        "a dark but undrained candidate is not a deliberate drain"
    );
    config
        .drains
        .impose_operator("other-win", &principal, "taken home", &[], 2)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(deferred(), "detached drained candidates are deferred too");
    fleet.publish_drain_projection(&FleetConfig::default());
    assert!(!deferred(), "undrain makes the next wave eligible");
}

fn test_lease(
    id: &str,
    executor_id: &str,
    holder_job_id: &str,
) -> cairn_db::storage::executor_leases::ExecutorLease {
    use cairn_db::storage::executor_leases::{ExecutorLease, LeaseState};
    ExecutorLease {
        scope: cairn_db::storage::executor_leases::LeaseScope::Whole,
        capacity_appearance: None,
        id: id.into(),
        executor_id: executor_id.into(),
        executor_name: executor_id.into(),
        holder_job_id: holder_job_id.into(),
        holder_node_uri: "cairn://p/omlx/3/1/builder".into(),
        holder_project_id: "omlx".into(),
        holder_issue_number: Some(3),
        holder_thread_id: None,
        reason: "benchmark".into(),
        state: LeaseState::Quiescing,
        authorized_by_grant_id: Some("grant".into()),
        acquired_by_principal: "cairn://p/omlx/3/1/builder".into(),
        acquired_at_ms: 1,
        quiesced_at_ms: None,
        renewed_at_ms: 1,
        expires_at_ms: i64::MAX / 2,
        released_at_ms: None,
        release_cause: None,
        released_by_principal: None,
    }
}

#[test]
fn a_leased_machine_admits_only_its_holders_non_check_work() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let (id, entry) = fleet_entry("leased", "linux", 0, &[]);
    fleet.lock_connections().insert(id.clone(), entry);
    let decide = |request: &CellRequest| {
        let connections = fleet.lock_connections();
        cairn_fleet::connection::candidate_rejection(
            connections.get("leased").unwrap(),
            PlacementScope::of(request),
            NOW,
        )
    };
    let mut holder = spillable_request();
    holder.requesting_job_id = Some("holder-job".into());
    let mut task = spillable_request();
    task.owner = Some(cairn_common::executor_protocol::CellOwnerRef {
        project_id: task.project_id.clone(),
        job_id: Some("holder-task".into()),
        ..Default::default()
    });
    let mut other = spillable_request();
    other.requesting_job_id = Some("someone-else".into());
    let mut resident = other.clone();
    resident.pinned_executor_id = Some("leased".into());
    let mut holder_check = holder.clone();
    holder_check.placement_work_class = PlacementWorkClass::ReviewChecks;
    for request in [&holder, &task, &other, &resident, &holder_check] {
        assert_eq!(
            decide(request),
            None,
            "unleased, the machine takes {request:?}"
        );
    }

    fleet.publish_lease_for_test(
        test_lease("l1", "leased", "holder-job"),
        &["holder-job", "holder-task"],
    );
    assert_eq!(decide(&holder), None, "the holder's own batch admits");
    assert_eq!(decide(&task), None, "a descendant task's batch admits");
    for (request, what) in [
        (&other, "another caller's work"),
        (&resident, "another caller's resident-pinned work"),
        (&holder_check, "the holder's own check lane"),
    ] {
        let reason = decide(request);
        assert!(
            matches!(&reason, Some(PlacementRejectionReason::Leased { lease_id, .. }) if lease_id == "l1"),
            "{what} waits on the lease: {reason:?}"
        );
        assert!(cairn_fleet::eligibility::waits_on_machine(
            reason.as_ref().unwrap()
        ));
    }
    assert!(fleet.withdraw_lease("leased", "l1"));
    assert_eq!(
        decide(&other),
        None,
        "released, the machine takes anyone's work"
    );
}

#[tokio::test]
async fn merge_revocation_spares_a_granted_fenced_command_attributed_to_the_filing_job() {
    use super::operator_act::{attribute_operator_act_request, operator_act_submission};
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_common::requests::fenced_command_cell_request_id;
    use cairn_core::internal::orchestrator::lifecycle::revoke_descendants_for_test;
    use cairn_core::operator_requests::fenced_command::OperatorAct;
    use cairn_fleet::drain_projection::{admits, LeaseView};
    use cairn_fleet::leases::family_of;
    use cairn_fleet::testing::{claim_queued_entry, enqueue_request};

    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project','default','P','project','/repo',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES('issue','project',1,'Request','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
             VALUES('execution','recipe','issue','project','running',1,1);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment)
             VALUES('job','execution','issue','project','Builder','running',1,1,'builder');",
    )
    .await
    .unwrap();
    let frozen = cairn_common::requests::FencedCommandAct {
        executor_id: "exec-1".into(),
        device_id: "device-1".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: "printf test".into(),
        timeout_ms: 60_000,
        node: "cairn://p/project/1/1/builder".into(),
        sandbox: None,
        declaration: None,
    };
    let executor_id = frozen.executor_id.clone();
    let attempt_id = "operator-attempt";
    let request_id = fenced_command_cell_request_id(attempt_id);
    let operator_act = OperatorAct::for_test_cell(frozen, &request_id, attempt_id);
    let (mut request, _) = operator_act_submission(&operator_act, "runner-context".into());
    attribute_operator_act_request(db, &operator_act, &mut request).await;
    let scope = PlacementScope::of(&request);
    assert_eq!(scope.caller_jobs, [Some("job"), Some("job")]);
    assert!(admits(
        &LeaseView {
            lease: test_lease("lease", &executor_id, "job"),
            family: family_of(db, "job").await.unwrap(),
            warned: false,
            baseline: None,
        },
        scope.work_class,
        scope.caller_jobs,
    ));

    let mut frames = orch.fleet.attach_unreported_machine_for_test(&executor_id);
    let generation = orch.fleet.link_generation(&executor_id).unwrap();
    let (entry, _result) = enqueue_request(&orch.fleet, request);
    claim_queued_entry(&orch.fleet, &entry, &executor_id, generation);

    let revoked = revoke_descendants_for_test(
        &orch,
        db,
        &["job".into()],
        cairn_core::transitions::Resolution::Merged,
    )
    .await
    .unwrap();
    assert!(revoked.iter().any(|job| job == "job"));
    assert!(!std::iter::from_fn(|| frames.try_recv().ok()).any(
        |frame| matches!(frame, ExecutorMessage::Cancel { request_id: cancelled, .. } if cancelled == request_id)
    ));

    orch.fleet.cancel_request(&request_id);
    assert!(
        std::iter::from_fn(|| frames.try_recv().ok()).any(|frame| matches!(
            frame,
            ExecutorMessage::Cancel { request_id: cancelled, attempt_id: attempt }
                if cancelled == request_id && attempt == attempt_id
        ))
    );
}

#[tokio::test]
async fn a_leased_machine_admits_fenced_commands_from_thread_job_families() {
    use super::operator_act::{attribute_operator_act_request, operator_act_submission};
    use cairn_common::executor_protocol::PeerProtocol;
    use cairn_common::requests::FencedCommandAct;
    use cairn_core::operator_requests::fenced_command::OperatorAct;
    use cairn_fleet::leases::{family_of, holder_runs};

    let db = cairn_core_base::storage::migrated_test_db("thread-act-lease.db").await;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,parent_thread_id,created_at,updated_at)
               VALUES('top','p','roadmap',NULL,1,1), ('child','p','probe','top',1,1);
             INSERT INTO jobs(id,thread_id,project_id,parent_job_id,status,uri_segment,node_name,created_at,updated_at)
               VALUES('top-job','top','p',NULL,'idle','thread','thread',1,1),
                     ('child-job','child','p',NULL,'idle','thread','thread',1,1),
                     ('top-task','top','p','top-job','idle','scan','scan',1,1),
                     ('child-task','child','p','child-job','idle','scan','scan',1,1),
                     ('top-nested','top','p','top-task','idle','deep','deep',1,1),
                     ('child-nested','child','p','child-task','idle','deep','deep',1,1);
             UPDATE threads SET session_job_id = 'top-job' WHERE id = 'top';
             UPDATE threads SET session_job_id = 'child-job' WHERE id = 'child';",
    )
    .await
    .unwrap();

    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let (id, mut entry) = fleet_entry("leased", "macos", 0, &[]);
    entry.colocated = true;
    fleet.lock_connections().insert(id.clone(), entry);
    let decide = |request: &CellRequest| {
        let connections = fleet.lock_connections();
        cairn_fleet::connection::candidate_rejection(
            connections.get(&id).unwrap(),
            PlacementScope::of(request),
            NOW,
        )
    };

    let mut requests = Vec::new();
    for (path, expected) in [
        ("roadmap", Some("top-job")),
        ("roadmap/task/scan/task/deep", Some("top-nested")),
        ("roadmap/probe", Some("child-job")),
        ("roadmap/probe/task/scan/task/deep", Some("child-nested")),
        ("roadmap/probe/task/scan/task/missing", None),
    ] {
        let act = OperatorAct::for_test(FencedCommandAct {
            executor_id: id.clone(),
            device_id: "device-leased".into(),
            project_id: "p".into(),
            branch: "main".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "printf test".into(),
            timeout_ms: 60_000,
            node: format!("cairn://p/proj/{path}"),
            sandbox: None,
            declaration: None,
        });
        let (mut request, _) = operator_act_submission(&act, "runner-context".into());
        attribute_operator_act_request(&db, &act, &mut request).await;
        assert_eq!(request.requesting_job_id.as_deref(), expected, "{path}");
        assert_eq!(
            request
                .owner
                .as_ref()
                .and_then(|owner| owner.job_id.as_deref()),
            expected,
            "{path}"
        );
        assert_eq!(request.pinned_executor_id.as_deref(), Some(id.as_str()));
        assert!(
            decide(&request).is_some(),
            "the floor has not been measured"
        );
        requests.push((request, expected));
    }

    fleet.set_test_filing_floor(&id, PeerProtocol::CURRENT);
    for (request, _) in &requests {
        assert_eq!(decide(request), None, "eligible without a lease");
    }
    for (holder, nested) in [("top-job", "top-nested"), ("child-job", "child-nested")] {
        fleet.publish_lease(cairn_fleet::drain_projection::LeaseView {
            lease: test_lease("l1", &id, holder),
            family: family_of(&db, holder).await.unwrap(),
            warned: false,
            baseline: None,
        });
        let view = fleet.active_lease(&id).unwrap();
        for (request, job) in &requests {
            let belongs = *job == Some(holder) || *job == Some(nested);
            let rejection = decide(request);
            if belongs {
                assert_eq!(rejection, None);
            } else {
                assert!(
                    matches!(rejection, Some(PlacementRejectionReason::Leased { .. })),
                    "{job:?}: {rejection:?}"
                );
            }
            let mut live = executing(&request.command, 1_000);
            live.owner.clone_from(&request.owner);
            live.priority = Some(request.priority);
            assert_eq!(
                holder_runs(&view, &live, || Some(request.placement_work_class)),
                belongs,
                "{job:?}"
            );
        }
        assert!(fleet.withdraw_lease(&id, "l1"));
    }
}

#[test]
fn a_lease_is_quiet_only_on_reports_made_after_its_hold() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let view = |baseline| cairn_fleet::drain_projection::LeaseView {
        lease: test_lease("l1", "quiet-box", "holder-job"),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline,
    };
    let detached = fleet.foreign_work(&view(None), NOW);
    assert!(
        detached.iter().any(|line| line.contains("not attached")),
        "{detached:?}"
    );
    let (id, entry) = fleet_entry("quiet-box", "linux", 0, &[]);
    fleet.lock_connections().insert(id, entry);
    let baseline = fleet.snapshot_receipt("quiet-box");
    let unreported = fleet.foreign_work(&view(baseline), NOW);
    assert!(
        unreported
            .iter()
            .any(|line| line.contains("waiting for the machine to report")),
        "{unreported:?}"
    );
    fleet
        .lock_connections()
        .get_mut("quiet-box")
        .unwrap()
        .snapshots_received += 1;
    assert!(
        !fleet.foreign_work(&view(baseline), NOW).is_empty(),
        "one report may predate an admission"
    );
    fleet
        .lock_connections()
        .get_mut("quiet-box")
        .unwrap()
        .snapshots_received += 1;
    assert_eq!(
        fleet.foreign_work(&view(baseline), NOW),
        Vec::<String>::new()
    );
}

#[test]
fn a_holders_running_check_keeps_its_lease_from_quiet() {
    use cairn_common::wire_vocabulary::CellPriority;
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let view = cairn_fleet::drain_projection::LeaseView {
        lease: test_lease("l1", "busy-box", "holder-job"),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline: None,
    };
    let owner = cairn_common::executor_protocol::CellOwnerRef {
        project_id: "p".into(),
        job_id: Some("holder-job".into()),
        ..Default::default()
    };
    let mut batch = executing("holder-batch", 1_000);
    batch.owner = Some(owner.clone());
    let mut check = executing("holder-check", 1_000);
    check.owner = Some(owner);
    check.priority = Some(CellPriority::WriteCheck);
    let (id, mut entry) = fleet_entry("busy-box", "linux", 0, &[]);
    entry.snapshots_received = 1;
    Arc::make_mut(&mut entry.snapshot).executing_requests = vec![batch.clone()];
    fleet.lock_connections().insert(id, entry);
    assert_eq!(
        fleet.foreign_work(&view, NOW),
        Vec::<String>::new(),
        "the holder's own batch is its work"
    );
    Arc::make_mut(
        &mut fleet
            .lock_connections()
            .get_mut("busy-box")
            .unwrap()
            .snapshot,
    )
    .executing_requests = vec![batch, check];
    let still = fleet.foreign_work(&view, NOW);
    assert!(
        still.iter().any(|line| line.contains("holder-check")),
        "{still:?}"
    );
    assert_eq!(still.len(), 1, "only the check is foreign: {still:?}");
    assert!(
        fleet.holder_active_before_deadline(&view),
        "the holder's batch, not its check, is what renews the lease"
    );
}

#[test]
fn holder_work_admitted_before_the_deadline_renews_a_lease_ticked_after_it() {
    use cairn_fleet::leases::{expiry_step, ExpiryStep};
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let mut lease = test_lease("l1", "edge-box", "holder-job");
    lease.renewed_at_ms = 1_000;
    lease.expires_at_ms = 10_000;
    let view = cairn_fleet::drain_projection::LeaseView {
        lease: lease.clone(),
        family: ["holder-job".to_string()].into_iter().collect(),
        warned: false,
        baseline: None,
    };
    let admitted_at = |at: u64| {
        fleet
            .drain_projection
            .lock()
            .unwrap()
            .lease_admissions
            .insert("l1".into(), at);
    };
    assert!(!fleet.holder_active_before_deadline(&view));
    assert_eq!(
        expiry_step(false, 10_500, &lease),
        ExpiryStep::Expire,
        "idle past its deadline, the lease expires"
    );
    admitted_at(9_999);
    assert!(fleet.holder_active_before_deadline(&view));
    assert_eq!(
        expiry_step(true, 10_500, &lease),
        ExpiryStep::Renew,
        "an admission just before the deadline renews at the late tick"
    );
    let send = |at: u64| {
        fleet.drain_projection.lock().unwrap().note_lease_admission(
            "l1".into(),
            view.expires_at_ms(),
            at,
        );
    };
    fleet
        .drain_projection
        .lock()
        .unwrap()
        .lease_admissions
        .clear();
    send(9_999);
    send(10_001);
    assert!(
        fleet.holder_active_before_deadline(&view),
        "a send after the deadline keeps the one before it"
    );
    fleet
        .drain_projection
        .lock()
        .unwrap()
        .lease_admissions
        .clear();
    send(10_000);
    assert!(
        !fleet.holder_active_before_deadline(&view),
        "an admission at the deadline is too late"
    );
    assert_eq!(
        expiry_step(true, 1_001, &lease),
        ExpiryStep::Keep,
        "before the deadline, activity renews at most once per renewal interval"
    );
}

#[tokio::test]
async fn a_resident_start_is_attributed_to_its_caller_not_its_residency() {
    assert_eq!(
        cairn_fleet::handle::current_caller(),
        None,
        "no caller outside a start"
    );
    let seen = cairn_fleet::handle::CALLER_JOB
        .scope(Some("holder-task".to_string()), async {
            cairn_fleet::handle::current_caller()
        })
        .await;
    assert_eq!(seen.as_deref(), Some("holder-task"));
}

#[test]
fn main_check_capacity_defers_when_every_candidate_is_leased_or_operator_drained() {
    let fleet = windows_check_fleet();
    let selector = rust_selector();
    let platforms = vec!["windows".to_string()];
    let deferred = || fleet.check_candidates_intentionally_held(Some(&selector), &platforms, &[]);
    for id in ["win-a", "win-b"] {
        let (id, windows) = fleet_entry(id, "windows", 0, &[]);
        fleet.lock_connections().insert(id, windows);
    }
    assert!(!deferred());
    fleet.publish_lease_for_test(test_lease("l-a", "win-a", "job"), &["job"]);
    assert!(!deferred(), "one free capable machine still runs the lane");
    let mut config = FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("win-b", &principal, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(
        deferred(),
        "one leased and one operator-drained defers the lane"
    );
    fleet.publish_drain_projection(&FleetConfig::default());
    fleet.publish_lease_for_test(test_lease("l-b", "win-b", "job"), &["job"]);
    assert!(deferred(), "every candidate leased defers the lane");
    fleet.withdraw_lease("win-a", "l-a");
    assert!(
        !deferred(),
        "a released lease makes the machine a candidate again"
    );
}

#[test]
fn executor_pins_use_enrolled_names_and_remember_advertised_labels() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    fleet.declare_enrolled_remote("halo-id", "bginf-halo", "linux", "x86_64");
    fleet.declare_enrolled_remote("bbs-id", "bbs", "linux", "x86_64");
    let (_, mut entry) = fleet_entry("halo-id", "linux", 0, &[]);
    entry.advertisement.make_mut().identity.display_name = "fedora".into();
    let generation = fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(entry.advertisement.into_inner()),
            entry.sender,
            false,
        )
        .unwrap();

    let pin = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..Default::default()
    };
    let reason = |name: &str| fleet.unplaceable_reason(Some(&pin(name)), &[], &[]);
    let expected = UnplaceableReason::UnknownExecutorName {
        requested: "fedora".into(),
        enrolled: vec!["bbs".into(), "bginf-halo".into(), "local".into()],
        reporting: vec!["bginf-halo".into()],
    };
    assert_eq!(reason("fedora"), Some(expected));
    assert_eq!(
        fleet.unknown_executor_name_diagnostic("fedora").as_deref(),
        Some(
            "Unknown executor.name 'fedora'. Enrolled names: bbs, bginf-halo, local. 'fedora' is advertised by 'bginf-halo'; use the enrolled name."
        )
    );
    assert!(matches!(
        reason("bbs-id"),
        Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting.is_empty()
    ));
    assert_eq!(reason("BGINF-HALO"), None);
    assert_eq!(reason("bbs"), None);
    assert_eq!(fleet.unknown_executor_name_diagnostic("local"), None);
    assert!(matches!(
        fleet.unplaceable_reason(Some(&pin("bginf-halo")), &["windows".into()], &[]),
        Some(UnplaceableReason::NoCapableMachine(_))
    ));
    let mut config = FleetConfig::default();
    let operator = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("halo-id", &operator, "maintenance", &[], 1)
        .unwrap();
    fleet.publish_drain_projection(&config);
    assert!(fleet.check_candidates_intentionally_held(Some(&pin("bginf-halo")), &[], &[]));
    assert_eq!(reason("bginf-halo"), None, "drains do not erase a name");
    assert!(
        !matches_selector(
            fleet.lock_connections().get("halo-id").unwrap(),
            &pin("fedora"),
        ),
        "the advertised name is not a placement alias"
    );

    let mut update = fleet
        .lock_connections()
        .get("halo-id")
        .unwrap()
        .advertisement
        .as_ref()
        .clone();
    update.identity.display_name = "new-fedora".into();
    assert!(fleet.update_advertisement_with("halo-id", generation, update, |_| {}));
    assert!(
        matches!(reason("fedora"), Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting.is_empty())
    );
    let before_detach = reason("new-fedora");
    assert!(
        matches!(&before_detach, Some(UnplaceableReason::UnknownExecutorName { reporting, .. }) if reporting == &["bginf-halo"])
    );
    assert!(fleet.disconnect_advertised_executor("halo-id", generation));
    assert_eq!(reason("new-fedora"), before_detach);
    assert_eq!(reason("bginf-halo"), None);
}

fn rust_selector() -> ExecutorSelector {
    ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    }
}

async fn residency_queue_claimed(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> (String, ResidencyAcquireRequest) {
    let entry = residency_queue_offer(receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::Claim {
            entry_id: entry.clone(),
        },
    );
    residency_queue_grant(receiver, Some(&entry)).await
}

async fn residency_queue_accepts(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (correlation, granted) =
        residency_queue_claimed(pool, executor, generation, receiver).await;
    residency_queue_reply(pool, executor, generation, correlation, &granted);
}

async fn residency_queue_refuses(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    kind: ResidencyFailureKind,
    refusal: &str,
) {
    let (correlation, _) = residency_queue_claimed(pool, executor, generation, receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id: correlation,
            result: residency_core_failure(kind, refusal, None),
        },
    );
}

fn assert_never_offered(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>, machine: &str) {
    while let Ok(frame) = receiver.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
            ),
            "{machine} must not be offered this acquisition: {frame:?}"
        );
    }
}

fn residency_queue_untargeted(job: &str) -> ResidencyAcquireRequest {
    let mut request = residency_queue_request(job);
    request.executor = None;
    request
}

fn announce_standing_full_room(pool: &Fleet, id: &str, generation: u64) {
    let (seq, mut room) = {
        let connections = pool.lock_connections();
        let held = connections[id].room.as_ref().expect("room announced");
        (held.seq, held.room.clone())
    };
    let budget = u32::try_from(room.cores.limit).unwrap();
    room.standing.cores = budget;
    room.cores.committed = u64::from(budget);
    room.slots = cairn_common::executor_protocol::CompileSlots::net(budget, budget);
    pool.record_room(id, generation, seq + 1, room);
}

#[test]
fn a_fresh_home_hosts_at_least_a_unit_and_is_charged_none() {
    let request = residency_queue_untargeted("thread");
    let placement = residency_placement_request_for_test(&request);
    assert_eq!(placement.resource_reservation.concurrency_units, 0);
    let hosted = HostedWork::of_acquisition(None, &placement).expect("a job's home may spill");
    assert_eq!(hosted, HostedWork::floor());
    let mut pinned = placement.clone();
    pinned.placement_mobility = PlacementMobility::PinnedOrColocated;
    assert_eq!(HostedWork::of_acquisition(None, &pinned), None);

    let stated = cairn_common::executor_protocol::StatedAdmission {
        class: None,
        memory_bytes: Some(18 * GIB),
        exclusive: true,
    };
    let batch = HostedWork::of_batch(CellCommandClass::CargoTest, Some(&stated));
    assert_eq!(batch.command_class, CellCommandClass::CargoTest);
    assert_eq!(batch.reservation.memory_bytes, 18 * GIB);
    assert_eq!(batch.reservation.concurrency_units, 1);
    assert!(batch.reservation.stated_exclusive());
    let prices = HomePrices {
        hosted_work: Some(batch.clone()),
        ..HomePrices::default()
    };
    assert_eq!(
        HostedWork::of_acquisition(prices.hosted_work.as_ref(), &placement),
        Some(batch)
    );
    assert_eq!(
        prices
            .placement(&request)
            .resource_reservation
            .concurrency_units,
        0,
        "the home itself is never charged what it hosts"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_home_is_never_acquired_where_standing_residents_fill_the_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (remote_generation, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        orch.fleet.announce_room_with_memory_for_test(
            "z-remote",
            remote_generation,
            Some((64 * GIB, 64 * GIB)),
        );
        let request = residency_queue_untargeted("thread");
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-remote", remote_generation, &mut remote)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the remote takes the home: {placed:?}"
        );
        assert_never_offered(&mut full, "the machine its standing residents fill");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-remote".to_string())
        );
        let decision = orch
            .fleet
            .placements_naming("a-full")
            .into_iter()
            .find(|decision| decision.request_id == residency_queue_entry_id(&request.holder))
            .expect("the acquisition's decision names the machine it passed over");
        let row = decision
            .rejected
            .iter()
            .find(|row| row.executor_id == "a-full")
            .expect("a row for the full machine");
        assert!(
            matches!(
                &row.reason,
                PlacementRejectionReason::WaitingForRoom { account }
                    if account.contains("can never fit here while standing residents remain")
            ),
            "{:?}",
            row.reason
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guess_does_not_send_a_job_back_to_the_machine_that_refused_its_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (broken_generation, mut broken) = residency_queue_attach(&orch.fleet, "a-broken");
        let request = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "a-broken",
                broken_generation,
                &mut broken,
                ResidencyFailureKind::Persistence,
                "provision residency checkout: Access is denied",
            )
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        let (_holder_generation, _holder) = residency_queue_attach(&orch.fleet, "b-holder");

        let holder_on =
            |executor_id: &str| cairn_core::internal::node_scratch::holders::ScratchHolder {
                process: format!("terminal on {executor_id}"),
                executor_id: executor_id.into(),
                job_id: "thread".into(),
            };
        let machines = vec![
            ("a-broken".to_string(), vec![holder_on("a-broken")]),
            ("b-holder".to_string(), vec![holder_on("b-holder")]),
        ];
        let price = |executor_id: &str| match executor_id {
            "a-broken" => 0,
            _ => 900,
        };
        let name = |executor_id: &str| executor_id.to_string();
        let can_take = |executor_id: &str| {
            orch.fleet
                .scratch_holder_can_take(executor_id, &request.holder)
        };
        let chosen = cairn_core::internal::node_scratch::holders::affinity_among(
            &machines, can_take, price, None, name,
        )
        .unwrap();
        assert_eq!(
            chosen.executor_id.as_deref(),
            Some("b-holder"),
            "the warmer machine refused this job's home, so the guess passes it over"
        );
        let chosen = cairn_core::internal::node_scratch::holders::affinity_among(
            &machines[..1],
            can_take,
            price,
            None,
            name,
        )
        .unwrap();
        assert_eq!(chosen.executor_id, None);
        assert!(
            orch.fleet.scratch_holder_can_take(
                "a-broken",
                &ResidencyHolder::Job {
                    job_id: "another-job".into()
                }
            ),
            "the withdrawal is about that job's home, not the machine"
        );
    })
    .await;
}

#[tokio::test]
async fn residency_queue_claim_then_route_persistence_failure_has_no_object_authority() {
    residency_queue_scenario(async {
            let temp = tempfile::tempdir().unwrap();
            let mut orch = test_orchestrator(temp.path()).await;
            let route_parent = temp.path().join("route-parent");
            let route_path = route_parent.join("routes.json");
            orch.replace_fleet_for_test(routed_fleet(route_path));
            let repository_path = temp.path().join("repository");
            std::fs::create_dir_all(&repository_path).unwrap();
            orch.db.local.execute_script(format!(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
                repository_path.to_string_lossy()
            )).await.unwrap();
            let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
            let mut request = residency_queue_request("authority");
            request.repository = RepositoryLocator::ColocatedPath {
                project_id: "p".into(), repository_id: "p".into(),
                absolute_path: repository_path.to_string_lossy().into_owned(),
            };
            let coordinate = ObjectTransferCoordinate {
                repository: request.repository.identity(),
                request_id: residency_queue_entry_id(&request.holder),
                attempt_id: RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
                executor_id: "remote".into(), connection_generation: generation,
            };
            let probe = residency_placement_request(&request);
            orch.object_plane.authorize_request(&probe, "remote", generation);
            assert!(orch.object_plane.authorizes(&coordinate, "base"), "the exact coordinate must detect authorization");
            orch.object_plane.revoke_request(&coordinate.request_id, &coordinate.attempt_id, "remote", generation);
            let (_machine_home, machine) = claiming_machine();
            let (result, (entry, summary)) = tokio::join!(
                orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(request) }),
                async {
                    let (entry, summary) = match residency_queue_frame(&mut remote).await {
                        ExecutorMessage::Offer { entry_id, summary } => (entry_id, summary),
                        other => panic!("fresh acquisition must offer before granting: {other:?}"),
                    };
                    assert!(!orch.object_plane.authorizes(&coordinate, "base"));
                    machine_claims(&machine, &entry, &summary).await;
                    std::fs::write(&route_parent, "not a directory").unwrap();
                    orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::Claim { entry_id: entry.clone() });
                    assert!(matches!(orch.fleet.queue.state_of(&entry), Some(queue::EntryState::Claimed { .. })));
                    (entry, summary)
                }
            );
            assert!(matches!(result, ResidencyResult::Failed { kind: ResidencyFailureKind::Persistence, ref diagnostic, .. } if diagnostic.contains("persist pending residency route authority")), "failure must be after a real claim: {result:?}");
            assert!(!orch.object_plane.authorizes(&coordinate, "base"), "a claim whose route cannot persist grants no object authority");
            assert_eq!(orch.fleet.queue.len(), 0);
            assert!(orch.fleet.pending_residency.lock().unwrap().is_empty());
            let mut withdrawn = false;
            while let Ok(frame) = remote.try_recv() {
                assert!(!matches!(frame, ExecutorMessage::ResidencyRequest { .. }), "failed persistence must not grant: {frame:?}");
                assert!(!matches!(frame, ExecutorMessage::Cancel { .. }), "an ungranted claim is withdrawn, not cancelled: {frame:?}");
                if matches!(&frame, ExecutorMessage::Lost { entry_id } if *entry_id == entry) {
                    machine_hears(&machine, frame).await;
                    withdrawn = true;
                }
            }
            assert!(withdrawn, "the machine is told its claim is withdrawn with Lost");
            assert_machine_released(&machine, &summary).await;
        }).await;
}

#[tokio::test]
async fn resolved_environment_retries_after_response_guard_and_resident_exit() {
    use cairn_common::executor_protocol::{
        ResidentProcess, ResidentProcessKind, ResidentProcessStatus,
    };
    use cairn_core::execution::teardown::{
        reconcile_resolved_resources, release_settled_job_environments,
    };
    use cairn_core::issues::status::SettlementOutcome;
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        orch.db.local.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,completed_at,created_at,updated_at)
               VALUES('i','p',1,'I','merged',10,1,10);
             INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES('job','p','i','complete',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('response','p','job','exited',1,1);"
        ).await.unwrap();
        orch.db.local.write(|conn| Box::pin(async move {
            cairn_core::execution::resolution_cleanups::record_acquisition_for_test(
                conn, "i", cairn_core::transitions::Resolution::Merged,
            ).await
        })).await.unwrap();
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let mut cell = residency_grant_on_remote(&orch, &mut remote, generation, "job").await;
        let holder = cell.residency.as_ref().unwrap().holder.clone();
        orch.resolution_responses.lock().unwrap().insert("response".into(), Some(cairn_core::transitions::Resolution::Merged));
        let pending = release_settled_job_environments(&orch, &orch.db.local, &["job".into()], "cairn://").await;
        assert_eq!(pending[0].outcome, SettlementOutcome::CleanupPending);
        assert!(pending[0].diagnostic.as_deref().unwrap().contains("response transport"));
        orch.resolution_responses.lock().unwrap().remove("response");
        cell.occupancy.processes.insert("terminal:watch".into(), ResidentProcess {
            generation: 1,
            kind: ResidentProcessKind::Terminal { slug: "watch".into() },
            spec: None,
            recorded_descendants: Vec::new(),
            status: ResidentProcessStatus::Starting,
            reservation: None,
            live_usage: None,
            charge: None,
        });
        let report = |cell: PersistentCellState| {
            orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot { cells: vec![cell], ..Default::default() },
                health: ExecutorSubstrateReport::default(),
            });
        };
        report(cell.clone());
        let pending = release_settled_job_environments(&orch, &orch.db.local, &["job".into()], "cairn://").await;
        assert_eq!(pending[0].outcome, SettlementOutcome::CleanupPending);
        assert!(pending[0].diagnostic.as_deref().unwrap().contains("resident processes"));
        cell.occupancy.processes.get_mut("terminal:watch").unwrap().status = ResidentProcessStatus::Exited { exit_signal: None,
            finished_at_unix_ms: 20, exit_code: Some(0), restartable: false, executor_lost: false,
 evidence: None,
        };
        assert!(!cell.occupancy.is_empty());
        assert!(cell.occupancy.is_quiet());
        report(cell.clone());
        let ((), ()) = tokio::join!(
            reconcile_resolved_resources(&orch),
            async {
                let correlation_id = match residency_queue_frame(&mut remote).await {
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        operation: ResidencyOperation::Release { fence },
                        ..
                    } => {
                        assert_eq!(fence, residency_fence_of(&cell));
                        correlation_id
                    }
                    other => panic!("expected deferred release, got {other:?}"),
                };
                orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::Released { holder: holder.clone(), cell_epoch: cell.cell_epoch },
                });
            }
        );
        assert!(orch.fleet.residency_fence(&holder).is_none());
    }).await;
}

#[test]
fn shared_settlement_prefix_is_acknowledged_without_opening_warming_admission() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    fleet.hydrate_host_memory_groups(std::collections::BTreeMap::from([(
        "host".into(),
        cairn_config::fleet::HostMemoryGroup {
            member_executor_ids: vec!["general".into(), "publisher".into()],
            this_runner_is_admission_authority: true,
        },
    )]));
    let now = unix_time_ms();
    let (_, mut general) = fleet_entry("general", "linux", 0, &[]);
    let health = Arc::make_mut(&mut general.health);
    health.host.shared_memory = Some(
        serde_json::from_value(serde_json::json!({
            "sequence": 1, "startBootMs": 0, "endBootMs": 1,
            "domain": { "version": 1, "hostIdHash": "0".repeat(64), "bootId": "boot",
                "kind": "linux-host-memavailable", "incarnation": "daemon" },
            "accountUid": 1000, "totalBytes": 128_u64 << 30, "usedBytes": 10_u64 << 30,
            "attributedBytes": 0, "daemonBytes": 0, "complete": false,
            "basis": "linux-private-anonymous-resident-v1", "gap": "collector budget"
        }))
        .unwrap(),
    );
    health.shared_memory_commitments = Some(
        serde_json::from_value(serde_json::json!({
            "version": 1, "incarnation": "daemon", "sequence": 1,
            "observedAtUnixMs": now, "complete": false, "rows": [],
            "gap": "cannot append next receipt", "settlementTrackingEnabled": true,
            "settledKeys": ["verified-ended-generation"], "adoptedKeys": [],
            "settlementJournalId": "journal", "settlementSequence": 1
        }))
        .unwrap(),
    );
    fleet.lock_connections().insert("general".into(), general);
    assert!(fleet.apply_machine_sample("general", 1, MachineSample::default()));
    let ack = fleet
        .shared_memory_settlement_ack("general", 1)
        .expect("valid durable prefix must progress independently");
    assert_eq!(ack.journal_id, "journal");
    assert_eq!(ack.through_sequence, 1);
    assert_eq!(
        fleet
            .host_memory_history
            .lock()
            .unwrap()
            .projection("general", super::host_memory::elapsed_ms())
            .unwrap()
            .standing_bytes,
        None
    );
    assert!(fleet.shared_memory_tracking("general"));
}

mod run_batch_stop {
    use super::*;
    use cairn_common::wire_vocabulary::CellAdmissionKind;

    const REQUEST: &str = "run-batch-request";
    const ATTEMPT: &str = "run-batch-attempt";

    struct Granted<'a> {
        guard: EntryDropGuard<'a>,
        machine: mpsc::UnboundedReceiver<ExecutorMessage>,
        _waiter: tokio::sync::oneshot::Receiver<CellOutcome>,
    }

    fn granted<'a>(hooks: &'a FleetHooks<'a>, executor_id: &str) -> Granted<'a> {
        let fleet = hooks.0;
        let machine = fleet.attach_unreported_machine_for_test(executor_id);
        let generation = fleet.link_generation(executor_id).unwrap();
        let mut request = fleet.cell_request_for_test(REQUEST);
        request.attempt_id = ATTEMPT.into();
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let (entry_id, waiter) = fleet
            .queue
            .enqueue(
                queue::NewEntry {
                    request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            )
            .unwrap();
        assert!(fleet.queue.offer(
            &entry_id,
            executor_id,
            executor_id,
            generation,
            unix_time_ms()
        ));
        assert_eq!(
            fleet
                .queue
                .claim(&entry_id, executor_id, generation, unix_time_ms()),
            queue::ClaimVerdict::Granted
        );
        Granted {
            guard: EntryDropGuard {
                runtime: fleet,
                host: hooks,
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                entry_id,
                granted_to: Some(executor_id.into()),
                cause: None,
                armed: true,
            },
            machine,
            _waiter: waiter,
        }
    }

    fn stop_and_drop(fleet: &Fleet, mut guard: EntryDropGuard<'_>) {
        fleet.runner_stop.begin(50);
        guard.cause = Some(WithdrawalCause::RunnerStopped(50));
        drop(guard);
    }

    fn told(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> (bool, bool) {
        let mut told = (false, false);
        while let Ok(frame) = machine.try_recv() {
            match frame {
                ExecutorMessage::Cancel { .. } => told.0 = true,
                ExecutorMessage::Lost { .. } => told.1 = true,
                _ => {}
            }
        }
        told
    }

    #[tokio::test]
    async fn an_orderly_stop_withholds_cancel_from_a_remote_run_batch_a_durable_row_claims() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let _hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        let key = (REQUEST.to_owned(), ATTEMPT.to_owned());
        assert!(
            fleet.queue.binding_of(&key).is_none(),
            "the entry is withdrawn"
        );
        assert!(fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_caller_that_goes_away_still_cancels_a_held_run_batch() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let _hold = fleet.hold_run_batch(REQUEST);
        drop(guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn an_orderly_stop_cancels_a_remote_run_batch_nothing_claims() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn an_orderly_stop_cancels_a_colocated_run_batch_even_when_held() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, COLOCATED_EXECUTOR_ID);
        let _hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_hold_whose_row_was_never_written_cancels_the_batch_the_stop_kept() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let hold = fleet.hold_run_batch(REQUEST);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        hold.withdraw_unrecorded();
        assert_eq!(told(&mut machine), (true, false));
        assert!(!fleet.left_running_at_stop(REQUEST));
    }

    #[tokio::test]
    async fn a_hold_dropped_after_the_stop_began_still_counts() {
        let fleet = cairn_core::internal::fleet::open_test_fleet();
        let hooks = FleetHooks(&fleet);
        let Granted {
            guard, mut machine, ..
        } = granted(&hooks, "remote-run");
        let hold = fleet.hold_run_batch(REQUEST);
        fleet.runner_stop.begin(50);
        drop(hold);
        stop_and_drop(&fleet, guard);
        assert_eq!(told(&mut machine), (false, false));
        assert!(fleet.left_running_at_stop(REQUEST));
    }
}

#[tokio::test]
async fn capacity_policy_waits_for_current_revision_after_resize_and_reconnect() {
    use cairn_common::executor_protocol::WorkPolicyStatus;

    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let (id, entry) = fleet_entry_at("policy-host", "linux", 0, &[], 1);
    let advertisement = (*entry.advertisement).clone();
    let total = advertisement.capabilities.logical_cores as u32;
    let attach = || {
        let (sender, receiver) = mpsc::unbounded_channel();
        let generation = fleet
            .attach_advertised_executor(
                super::ExecutorHello::current(advertisement.clone()),
                sender,
                false,
            )
            .unwrap();
        (generation, receiver)
    };
    let next_policy = |receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>| loop {
        if let ExecutorMessage::SetWorkPolicy {
            generation,
            revision,
            max_cpu_cores,
            lower_priority,
        } = receiver.try_recv().expect("policy frame")
        {
            break (generation, revision, max_cpu_cores, lower_priority);
        }
    };
    let ack = |generation, revision, max_cpu_cores| {
        fleet.handle_executor_message(
            &id,
            generation,
            ExecutorMessage::WorkPolicyApplied {
                generation,
                revision,
                status: WorkPolicyStatus::Applied {
                    max_cpu_cores,
                    priority_pending: false,
                },
            },
        )
    };
    let publish = |cores| {
        let mut projection = fleet.drain_projection.lock().unwrap();
        projection.set_capacity_reservation(&id, cores, 0);
        fleet.stamp_drain_projection(&projection);
    };

    publish(2);
    let (generation, mut receiver) = attach();
    let (_, original, _, _) = next_policy(&mut receiver);
    publish(1);
    let (_, resized, cores, lower) = next_policy(&mut receiver);
    assert_eq!((cores, lower), (Some(total - 1), true));
    assert!(!ack(generation, original, Some(total - 2)));
    assert_eq!(
        fleet.executor_work_policy(&id),
        Some(WorkPolicyStatus::Pending)
    );
    assert!(ack(generation, resized, cores));

    assert!(fleet.disconnect_advertised_executor(&id, generation));
    publish(0);
    let (new_generation, mut receiver) = attach();
    assert_ne!(new_generation, generation);
    let (_, clear, cores, lower) = next_policy(&mut receiver);
    assert_eq!((cores, lower), (None, false));
    assert!(!ack(generation, clear, None));
    assert_eq!(
        fleet.executor_work_policy(&id),
        Some(WorkPolicyStatus::Pending)
    );
    assert!(ack(new_generation, clear, None));
}

#[tokio::test]
async fn a_placed_batch_hands_its_env_to_every_command_and_exempts_only_declared_checks() {
    use cairn_core::runs::batches::process_env::placed_process_env;

    let env = placed_process_env(
        Some("run-7"),
        Some("cairn:~"),
        Some("agent/cairn-3381-builder-0"),
        None,
        None,
    );
    let project = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(project.path().join(".cairn")).unwrap();
    std::fs::write(
        project.path().join(".cairn/config.yaml"),
        "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n",
    )
    .unwrap();
    cairn_core::config::trust_for_test(project.path(), "project");
    let declared = cairn_core::runs::batches::sandbox_policy::DeclaredChecks::read(project.path());
    let check = "bun run test:rust src-tauri/os/cairn-core/tests/main/node_scratch_acceptance.rs";
    let shell = |command: &str, args: Vec<String>| {
        (
            command.to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: command.to_string(),
                timeout: None,
                args,
            }),
        )
    };
    let direct = |program: &str, args: &[&str]| {
        (
            program.to_string(),
            Ok(RunSpec::Script {
                admission: None,
                program: program.to_string(),
                args: args.iter().map(|arg| arg.to_string()).collect(),
                timeout: None,
                stdin: None,
            }),
        )
    };
    let serialize = |declared| {
        serialize_process_batch(
            ResolvedRunBatch {
                runs_unfenced: false,
                bucket_projection: None,
                scoped_tools: Vec::new(),
                output_owners: Vec::new(),
                grant_widening: None,
                request: Default::default(),
                run_context: None,
                resolved: vec![
                    shell(check, Vec::new()),
                    direct("python3", &["-c", "open('fixture', 'w').write('x')"]),
                    shell(&format!("{check}; curl https://example.com"), Vec::new()),
                    direct("bun", &["run", "test:rust", "x.rs"]),
                    shell(check, vec!["extra".to_string()]),
                    shell("cargo clippy --workspace --all-targets", Vec::new()),
                    direct("cargo", &["test", "--workspace"]),
                    direct("cargo", &["clippy", "--workspace"]),
                    shell(
                        "bun run test:rust --workspace 2>&1 | tail -80; exit ${PIPESTATUS[0]}",
                        Vec::new(),
                    ),
                    shell("bun run test:rust --workspace 2>&1 | tail -80", Vec::new()),
                ],
                tool_use_id: "tool-use".to_string(),
                stop_on_error: true,
                originally_sequential: true,
                execution_residency: None,
                node_scratch: None,
            },
            &env,
            "runner-context".to_string(),
            ProcessSandboxMode::Confined,
            declared,
            None,
        )
        .expect("a mixed batch serializes")
    };
    let modes = |batch: &ProcessBatch| {
        batch
            .items
            .iter()
            .map(|item| item.effective_sandbox_mode(batch.sandbox_mode).unwrap())
            .collect::<Vec<_>>()
    };

    let batch = serialize(Some(&declared));
    for item in &batch.items {
        assert_eq!(
            item.env, env,
            "every command in a placed batch runs with the batch's env"
        );
    }
    assert_eq!(batch.sandbox_mode, ProcessSandboxMode::Confined);
    assert_eq!(
        modes(&batch),
        [
            ProcessSandboxMode::BranchCode,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
            ProcessSandboxMode::Confined,
        ],
        "only the declared check leaves the batch's fence"
    );

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("placed-batch-env.db").await);
    let request = provenance_request();
    let plan = ReservationPlan::new(db.clone(), &request, Some(&batch));
    assert!(plan.batch_suites[5].is_representative_class_compile());
    assert!(plan.batch_suites[6].is_representative_class_compile());
    assert!(!plan.batch_suites[7].is_representative_class_compile());
    assert!(plan.batch_suites[8].is_representative_class_compile());
    assert!(!plan.batch_suites[9].is_representative_class_compile());

    let mut batch = serialize(None);
    assert!(batch.items.iter().all(|item| item.sandbox_mode.is_none()));
    batch.items[5]
        .env
        .push(("RUSTFLAGS".into(), "-C debuginfo=0".into()));
    let plan = ReservationPlan::new(db, &request, Some(&batch));
    assert!(!plan.batch_suites[5].is_representative_class_compile());
}

#[test]
fn a_fenced_batch_with_a_declared_check_places_on_the_oldest_accepted_executor() {
    use cairn_common::executor_protocol::{PeerProtocol, MIN_SUPPORTED_EXECUTOR_PROTOCOL};
    let project = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(project.path().join(".cairn")).unwrap();
    std::fs::write(
        project.path().join(".cairn/config.yaml"),
        "checks:\n  rust-tests:\n    command: bun run test:rust {changedFiles}\n",
    )
    .unwrap();
    cairn_core::config::trust_for_test(project.path(), "project");
    let declared = cairn_core::runs::batches::sandbox_policy::DeclaredChecks::read(project.path());
    let serialize = |mode| {
        serialize_process_batch(
            ResolvedRunBatch {
                runs_unfenced: false,
                bucket_projection: None,
                scoped_tools: Vec::new(),
                output_owners: Vec::new(),
                grant_widening: None,
                request: Default::default(),
                run_context: None,
                resolved: vec![(
                    "check".to_string(),
                    Ok(RunSpec::Shell {
                        admission: None,
                        command: "bun run test:rust a.rs".to_string(),
                        timeout: None,
                        args: Vec::new(),
                    }),
                )],
                tool_use_id: "tool-use".to_string(),
                stop_on_error: true,
                originally_sequential: true,
                execution_residency: None,
                node_scratch: None,
            },
            &[],
            "runner-context".to_string(),
            mode,
            Some(&declared),
            None,
        )
        .expect("the batch serializes")
    };
    let oldest = PeerProtocol::accept(MIN_SUPPORTED_EXECUTOR_PROTOCOL).unwrap();
    let (id, mut entry) = fleet_entry("bgsrv-ub", "linux", 0, &[]);
    entry.peer_protocol = oldest;
    let connections = HashMap::from([(id, entry)]);

    let batch = serialize(ProcessSandboxMode::Confined);
    assert!(batch.items.iter().any(|item| item.sandbox_mode.is_some()));
    assert!(!batch.spawns_fenced());
    let request = targeted_request("linux");
    assert!(place(&connections, &request).unwrap().selected.is_some());
}

#[test]
fn an_unfenced_batch_drops_only_the_plain_worktree_fence() {
    let contained = |runs_unfenced, asked, containment| {
        serialize_process_batch(
            ResolvedRunBatch {
                runs_unfenced,
                bucket_projection: None,
                scoped_tools: Vec::new(),
                output_owners: Vec::new(),
                grant_widening: None,
                request: Default::default(),
                run_context: None,
                resolved: Vec::new(),
                tool_use_id: "tool-use".into(),
                stop_on_error: true,
                originally_sequential: true,
                execution_residency: None,
                node_scratch: None,
            },
            &[],
            "runner-context".into(),
            asked,
            None,
            containment,
        )
        .unwrap()
        .sandbox_mode
    };
    let mode = |runs_unfenced, asked| contained(runs_unfenced, asked, None);
    use ProcessSandboxMode::{Confined, CredentialFloor, PageCall, ReadOnlyCheckout};
    let relay_only = cairn_common::executor_protocol::WorkloadEnvelope::relay_only();
    assert_eq!(contained(true, Confined, Some(relay_only)), Confined);
    assert_eq!(mode(true, Confined), CredentialFloor);
    assert_eq!(mode(false, Confined), Confined);
    assert_eq!(mode(true, ReadOnlyCheckout), ReadOnlyCheckout);
    assert_eq!(mode(true, PageCall), PageCall);
}
