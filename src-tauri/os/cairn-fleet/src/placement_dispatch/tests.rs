use crate::dispatcher::Candidate;
use crate::placement_state::Delivery;
use crate::runtime::FleetRuntime;
use crate::testing::{fleet_entry, place, targeted_request};
use crate::{queue, unix_time_ms};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, Need, PlacementRejection,
    PlacementRejectionReason,
};
use cairn_common::wire_vocabulary::CellAdmissionKind;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::collections::HashMap;
use std::sync::Arc;

#[test]
fn horizon_refusals_report_the_budget_in_each_placement_branch() {
    use super::*;
    use crate::placement_record::WaitHorizon;

    let mut request = targeted_request("linux");
    request.waiting_since_unix_ms = 10_000;
    request.wait_horizon_unix_ms = 73_600;
    request.timeout_ms = 500;
    let decline = PlacementRejection {
        executor_id: "local".into(),
        executor_name: "local".into(),
        reason: PlacementRejectionReason::WaitingForRoom {
            account: "the room was occupied".into(),
        },
        unreadable_memory: Vec::new(),
        drain_blockers: Vec::new(),
        prediction: None,
    };
    for (targeted, verdict, declines, branch) in [
        (true, false, false, "satisfying"),
        (false, true, false, "platform(s)"),
        (false, false, true, "Waited on:"),
        (false, false, false, "no executor became usable"),
    ] {
        request.pinned_executor_id = targeted.then(|| "local".into());
        request.executor = None;
        request.verdict_platforms = if verdict {
            vec!["linux".into()]
        } else {
            Vec::new()
        };
        let rejected = if declines {
            std::slice::from_ref(&decline)
        } else {
            &[]
        };
        for (ms, duration) in [(3_600, "3.6s"), (900, "900ms")] {
            let CellOutcome::Unavailable { diagnostic, .. } = horizon_outcome_with_budget(
                &HashMap::new(),
                &[],
                &request,
                rejected,
                Some(WaitHorizon::DeclaredTimeout(ms)),
            ) else {
                panic!("expected a placement refusal");
            };
            assert!(diagnostic.contains(branch), "{diagnostic}");
            assert!(diagnostic.contains(duration), "{diagnostic}");
            assert!(
                diagnostic.contains(&format!("timeout: {ms} ms")),
                "{diagnostic}"
            );
        }
    }
}

#[test]
fn horizon_refusals_only_infer_finite_budgets_and_never_use_the_process_timeout() {
    use super::*;

    let mut request = targeted_request("linux");
    request.timeout_ms = 900;
    for (since, deadline, duration) in [
        (100, 30_100, Some("30s")),
        (100, 900_100, Some("15m")),
        (100, 21_600_100, Some("6h")),
        (0, 30_000, None),
        (100, u64::MAX, None),
        (100, 99, None),
    ] {
        request.waiting_since_unix_ms = since;
        request.wait_horizon_unix_ms = deadline;
        let CellOutcome::Unavailable { diagnostic, .. } =
            horizon_outcome(&HashMap::new(), &[], &request, &[])
        else {
            panic!("expected a placement refusal");
        };
        assert!(!diagnostic.contains("timeout"), "{diagnostic}");
        assert!(!diagnostic.contains("900ms"), "{diagnostic}");
        if let Some(duration) = duration {
            assert!(
                diagnostic.contains(&format!("wait horizon ({duration})")),
                "{diagnostic}"
            );
        } else {
            assert!(
                diagnostic.contains("before this request's wait horizon."),
                "{diagnostic}"
            );
        }
    }
}

#[tokio::test]
async fn an_assignment_delivered_before_a_strike_is_not_offered_into_its_cooldown() {
    let pool = FleetRuntime::<()>::default();
    let now = unix_time_ms();
    let (executor_id, connection) =
        crate::testing::fleet_entry_at(COLOCATED_EXECUTOR_ID, "macos", 0, &[], now);
    let generation = connection.generation;
    connection.link_clock.stage(0, 0);
    pool.connections.lock().insert(executor_id, connection);
    let strike = |at| {
        let seen = pool
            .offer_answers(COLOCATED_EXECUTOR_ID, generation)
            .unwrap();
        pool.offer_went_unanswered(COLOCATED_EXECUTOR_ID, generation, seen, at)
            .expect("the miss is the machine's")
    };
    let take = |entry: &str, pinned, at| {
        pool.take_offer_probe(COLOCATED_EXECUTOR_ID, generation, entry, pinned, at, |_| {})
    };

    assert!(
        matches!(take("before", false, now), Ok(None)),
        "no cooldown, no probe"
    );
    let first = strike(now);
    assert!(take("delivered-earlier", false, now + 1).is_err());
    assert!(matches!(take("pinned", true, now + 1), Ok(None)));

    let after = first.until_unix_ms;
    let probe = take("probe", false, after).expect("an expired cooldown issues a probe");
    assert!(probe.is_some());
    assert!(take("second", false, after).is_err(), "one probe at a time");
    let second = strike(after + 1);
    drop(probe);
    assert_eq!(second.strikes, 2);
    assert!(
        take("second", false, after + 2).is_err(),
        "a failed probe's longer cooldown binds at the offer too"
    );
    assert!(matches!(
        take("second", false, second.until_unix_ms),
        Ok(Some(_))
    ));
}

#[test]
fn placement_passes_over_a_drained_machine_without_asking_it() {
    let mut connections = HashMap::from([
        fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
        fleet_entry("bglab-sp1", "linux", 0, &[]),
    ]);
    connections
        .get_mut(COLOCATED_EXECUTOR_ID)
        .unwrap()
        .colocated = true;
    connections.get_mut("bglab-sp1").unwrap().drained = true;
    connections.get_mut("bglab-sp1").unwrap().drain_blockers =
        vec![cairn_common::executor_protocol::DrainBlocker {
            owner: "thread:maintenance".into(),
            reason: "repair storage".into(),
            refs: vec!["cairn://p/cairn/6226".into()],
            generation: 1,
            incarnation: None,
            estimate: None,
            admission_effect: Default::default(),
        }];
    let mut request = targeted_request("linux");
    request.executor = Some(ExecutorSelector {
        name: Some("bglab-sp1".into()),
        ..ExecutorSelector::default()
    });

    let refusal = place(&connections, &request)
        .expect_err("a fleet whose only matching machine is drained refuses");
    assert!(refusal.contains("repair storage"), "{refusal}");
    assert!(refusal.contains("cairn://p/cairn/6226"), "{refusal}");
    request.pinned_executor_id = Some("bglab-sp1".into());
    let pinned = place(&connections, &request).unwrap_err();
    assert!(
        pinned.contains("repair storage") && pinned.contains("cairn://p/cairn/6226"),
        "{pinned}"
    );
    request.pinned_executor_id = None;
    let rejected = horizon_rows(&connections, &[], &request, &[], crate::testing::NOW);
    let CellOutcome::Unavailable {
        diagnostic,
        reason: CellUnavailableReason::NoMatchingExecutor { rejected },
    } = horizon_outcome(&connections, &[], &request, &rejected)
    else {
        panic!("a drained target must refuse at the horizon");
    };
    assert!(
        diagnostic.contains("repair storage") && diagnostic.contains("cairn://p/cairn/6226"),
        "{diagnostic}"
    );
    let drained = rejected
        .iter()
        .find(|row| row.executor_id == "bglab-sp1")
        .unwrap();
    assert_eq!(drained.drain_blockers[0].reason, "repair storage");
    assert_eq!(drained.drain_blockers[0].refs, ["cairn://p/cairn/6226"]);
    let decoded: cairn_common::executor_protocol::PlacementRefusal =
        serde_json::from_value(serde_json::to_value(drained).unwrap()).unwrap();
    assert_eq!(&decoded, drained);

    connections.get_mut("bglab-sp1").unwrap().drained = false;
    assert_eq!(
        place(&connections, &request)
            .unwrap()
            .selected
            .expect("clearing the drain re-admits it")
            .0
            .executor_id,
        "bglab-sp1"
    );
}

use super::*;
use cairn_common::executor_protocol::{
    CellCommandClass, ExecutorSelector, PinBasis, PlacementMobility,
};

#[test]
fn a_deferred_home_release_names_the_class_prior_against_the_home_capacity() {
    use cairn_common::executor_protocol::{HomeShortfall, ProcessDemandBasis, ProcessMisfit};
    const GIB: u64 = 1 << 30;
    let misfit = ProcessMisfit {
        process_bytes: 33 * GIB,
        measured_bytes: Some(26 * GIB),
        process_name: Some("rustc".into()),
        suite: Some("class:cargoCheck".into()),
        measured_on: Some("bbs".into()),
        measured_here: false,
        capacity_bytes: 6 * GIB,
        total_bytes: 12 * GIB,
        standing_bytes: Some(6 * GIB),
        bound_bytes: None,
        crowded_kills: None,
        basis: ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None,
        },
    };
    use crate::dispatcher::tests::{need, room};
    let work = need(1, 4);
    let fits = room(8, 64);
    let sentence = home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), Some(&fits));
    assert_eq!(
        sentence,
        format!(
            "bgsrv-ub is too small for this work's class prior, so it takes the work only when no larger machine can: the work {}",
            misfit.describe()
        )
    );
    assert_eq!(
        home_room_sentence("bgsrv-ub", Some(&work), None, Some(&fits)),
        "bgsrv-ub turned it away on this pass"
    );
    assert!(
        home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), Some(&room(8, 2)))
            .starts_with("no room on bgsrv-ub fits it")
    );
    assert_eq!(
        home_room_sentence("bgsrv-ub", Some(&work), Some(&misfit), None),
        "bgsrv-ub has announced no room since it attached"
    );
    let note = HomeShortfall::Unavailable(sentence.clone());
    assert_eq!(note.label(), "unavailable");
    assert_eq!(note.describe(), sentence);
}

#[tokio::test(start_paused = true)]
async fn a_pinned_interactive_batch_requests_headroom_on_its_deadline_without_a_room_update() {
    use crate::dispatcher::tests::{need, room};
    use cairn_common::executor_protocol::{HeadroomRoomHold, StatedReservation};
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::CellPriority;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::{sleep, timeout, Instant};

    const GIB: u64 = 1 << 30;
    const WAIT_MS: u64 = 15 * 60_000;
    let start = Instant::now();
    let now = unix_time_ms();
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let machine = "memory-host";
    pool.connections
        .lock()
        .extend([crate::testing::fleet_entry_at(
            machine,
            "linux",
            0,
            &[],
            now,
        )]);
    let mut busy = room(16, 128);
    assert_eq!(busy.slots.slots, 2);
    busy.memory.as_mut().unwrap().owed_bytes = 65 * GIB;
    let mut yes = |_: &str, _: &str| true;
    {
        let mut placing = pool.lock_placing();
        placing.core.attach(machine, 1);
        placing
            .core
            .set_room(machine, 1, 1, busy.clone(), now, &mut yes);
    }

    let mut request = targeted_request("linux");
    request.pinned_executor_id = Some(machine.into());
    request.priority = CellPriority::AgentInteractive;
    request.waiting_since_unix_ms = now;
    request.timeout_ms = 6 * 60 * 60_000;
    request.wait_horizon_unix_ms = now + request.timeout_ms;
    request.resource_reservation.memory_bytes = 78 * GIB;
    request.resource_reservation.stated = Some(StatedReservation {
        floor_bytes: Some(78 * GIB),
        exclusive: false,
    });
    let (entry_id, _outcome) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                seat: crate::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let senior = Need::of(
        &request.resource_reservation,
        request.command_class,
        CellAdmissionKind::Command,
        true,
        PipeFloorWork::Process,
        false,
        None,
        busy.slots,
    );
    let candidate = |need| Candidate {
        need,
        os: String::new(),
        warm: false,
        preference: Default::default(),
        key: Default::default(),
        away: false,
        idle_fallback: Default::default(),
        hosted: None,
    };
    let seen = {
        let connections = pool.connections.lock();
        let placing = pool.lock_placing();
        epoch(&connections, &placing.facts, machine).unwrap()
    };
    let JoinedPlacement::Joined(mut deliveries) = pool.join_figured(
        PlacementJoin {
            entry_id: &entry_id,
            request: &request,
            plan: None,
            figured: Figured {
                memory_charges: Default::default(),
                restart_dependent: false,
                restart: None,
                return_candidate: None,
                candidates: [(machine.into(), candidate(senior.clone()))].into(),
                resolved: HashMap::new(),
                excluded: Vec::new(),
                away: Vec::new(),
                seen: [(machine.into(), seen)].into(),
            },
            refusal: None,
            stamp: None,
            interactive: true,
            execution_residency: None,
            hosted_work: None,
            queued_at: now,
            sequence: 0,
            now,
        },
        || crate::seat::Seat::Ordinary.into(),
        |_| {},
    ) else {
        panic!("the interactive batch should join");
    };
    assert!(deliveries.try_recv().is_err());

    let actor = {
        let pool = Arc::clone(&pool);
        tokio::spawn(async move {
            let clock = || now + start.elapsed().as_millis() as u64;
            pool.run_placing_deadlines(
                clock,
                || {
                    pool.connections
                        .lock()
                        .get_mut(machine)
                        .unwrap()
                        .last_progress_unix_ms = clock();
                },
                |_| {},
            )
            .await;
        })
    };
    sleep(Duration::from_millis(WAIT_MS - 1)).await;
    assert!(deliveries.try_recv().is_err(), "must not hold room early");
    assert_eq!(
        pool.lock_placing().core.next_deadline(),
        Some(now + WAIT_MS)
    );
    let Some(Delivery::Assigned(assignment)) =
        timeout(Duration::from_millis(20), deliveries.recv())
            .await
            .expect("reservation deadline must wake placement")
    else {
        panic!("expected a headroom assignment");
    };
    assert!(assignment.reserve);
    assert_eq!(assignment.executor_id, machine);
    assert_eq!(assignment.authorized_from_unix_ms, Some(now + WAIT_MS));
    actor.abort();

    let mut placing = pool.lock_placing();
    let core = &mut placing.core;
    let at = now + WAIT_MS;
    core.decline(&entry_id, machine, 1, at, &mut yes);
    let junior = need(1, 4);
    assert!(cairn_common::executor_protocol::fits(&busy, &junior).is_ok());
    busy.charge(&senior);
    busy.holds.push(HeadroomRoomHold {
        entry_id: entry_id.clone(),
        request_id: request.request_id,
        memory_bytes: senior.memory_bytes,
        cores: senior.cores,
        disk_bytes: senior.disk_bytes,
        protected: true,
    });
    core.set_room(machine, 1, 2, busy.clone(), at, &mut yes);
    assert_eq!(core.reserved_on(&entry_id), Some(machine));
    let latecomer = core.enqueue(
        crate::dispatcher::Waiting {
            entry_id: "late-check".into(),
            seat: crate::seat::Seat::Ordinary,
            priority: CellPriority::ReviewCheck,
            queued_at_unix_ms: at + 1,
            sequence: 1,
            horizon_unix_ms: at + 60_000,
            reserve_from_unix_ms: at + 60_000,
            pinned_interactive_compile: None,
            candidates: [(machine.into(), candidate(junior))].into(),
            warm_home: None,
            may_spill: false,
        },
        at + 1,
        &mut yes,
    );
    assert!(
        latecomer.assigned.is_empty(),
        "the protected hold blocks backfill that would consume it"
    );
    busy.memory.as_mut().unwrap().owed_bytes = 48 * GIB + senior.memory_bytes;
    let opening = core.set_room(machine, 1, 3, busy, at + 2, &mut yes);
    assert_eq!(opening.assigned.len(), 1);
    assert_eq!(opening.assigned[0].entry_id, entry_id);
    assert!(!opening.assigned[0].reserve);
}

#[tokio::test]
async fn queued_review_hold_releases_placement_and_fences_a_late_join() {
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let mut request = crate::testing::provenance_request();
    let now = unix_time_ms();
    request.wait_horizon_unix_ms = now + 60_000;
    let physical = (request.request_id.clone(), request.attempt_id.clone());
    let subscriber = crate::coalescing::check_subscriber(&request);
    let (send, mut receive) = tokio::sync::oneshot::channel();
    crate::testing::register_coalesced(&pool, &physical, vec![(subscriber.clone(), send, "job")]);
    pool.bind_check_subscriber(subscriber, physical, "suite", "turn_end", "review");
    let (entry_id, _outcome) = pool
        .queue
        .enqueue(
            queue::NewEntry {
                request: request.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: crate::seat::Seat::Ordinary,
            },
            now,
        )
        .unwrap();
    let join = || {
        pool.join_figured(
            PlacementJoin {
                entry_id: &entry_id,
                request: &request,
                plan: None,
                figured: Figured {
                    memory_charges: Default::default(),
                    restart_dependent: false,
                    restart: None,
                    return_candidate: None,
                    candidates: HashMap::new(),
                    resolved: HashMap::new(),
                    excluded: Vec::new(),
                    away: Vec::new(),
                    seen: HashMap::new(),
                },
                refusal: None,
                stamp: None,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                queued_at: now,
                sequence: 0,
                now,
            },
            || crate::seat::Seat::Ordinary.into(),
            |_| {},
        )
    };
    let JoinedPlacement::Joined(mut deliveries) = join() else {
        panic!("queue entry did not join placement");
    };
    {
        let mut placing = pool.lock_placing();
        assert!(placing.pending.contains_key(&entry_id));
        assert!(placing.core.candidates(&entry_id).is_some());
        placing
            .warm_handoffs
            .insert(request.request_id.clone(), entry_id.clone());
    }
    assert_eq!(
        pool.hold_queued_check("turn_end", "review", "suite", "held".into(), async {
            Ok(true)
        })
        .await,
        Ok(true)
    );
    assert!(matches!(
        receive.try_recv(),
        Ok(Err(crate::coalescing::CoalescedWaitError::Held(_)))
    ));
    assert!(pool.queue.state_of(&entry_id).is_none());
    assert!(matches!(
        deliveries.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
    ));
    assert!(matches!(join(), JoinedPlacement::Withdrawn));
    let placing = pool.lock_placing();
    assert!(!placing.pending.contains_key(&entry_id));
    assert!(placing.core.candidates(&entry_id).is_none());
    assert!(!placing.warm_handoffs.contains_key(&request.request_id));
}

#[test]
fn preview_shaped_request_requires_a_binding_compile_pin() {
    let request: CellRequest = serde_json::from_value(serde_json::json!({
        "requestId": "preview", "attemptId": "preview:1", "projectId": "project",
        "repository": {"kind": "colocatedPath", "projectId": "project", "repositoryId": "project", "absolutePath": "/project"},
        "baseCommit": "base", "command": "preview compile", "commandClass": "releaseBuild",
        "placementWorkClass": "devInstances", "priority": "agentInteractive",
        "waitHorizonUnixMs": 1_000, "timeoutMs": 2_000, "mutationPolicy": "pureVerdict",
        "pinnedExecutorId": "local"
    })).unwrap();
    for (kind, expected) in [
        ("preview", Some("local")),
        ("noncompile", None),
        ("warmth", None),
        ("spill", None),
        ("platform", None),
        ("named", Some(cairn_config::fleet::COLOCATED_EXECUTOR_ID)),
    ] {
        let mut request = request.clone();
        match kind {
            "noncompile" => request.command_class = CellCommandClass::Other,
            "warmth" => request.pin_basis = Some(PinBasis::Warmth),
            "spill" | "platform" | "named" => {
                request.pinned_executor_id = None;
                request.placement_mobility = PlacementMobility::SpillEligible;
                if kind == "platform" {
                    request.executor = Some(ExecutorSelector {
                        os: Some("linux".into()),
                        ..Default::default()
                    });
                } else if kind != "spill" {
                    request.executor = Some(ExecutorSelector {
                        name: Some(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.into()),
                        ..Default::default()
                    });
                }
            }
            _ => {}
        }
        let pool = FleetRuntime::<()>::default();
        let now = unix_time_ms();
        request.wait_horizon_unix_ms = now + 1_000;
        let figured = Figured {
            memory_charges: Default::default(),
            restart_dependent: false,
            restart: None,
            return_candidate: None,
            candidates: HashMap::new(),
            resolved: HashMap::new(),
            excluded: Vec::new(),
            away: Vec::new(),
            seen: HashMap::new(),
        };
        let (entry_id, _outcome) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: true,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let joined = pool.join_figured(
            PlacementJoin {
                entry_id: &entry_id,
                request: &request,
                plan: None,
                figured,
                refusal: None,
                stamp: None,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                queued_at: now,
                sequence: 0,
                now,
            },
            || crate::seat::Seat::Ordinary.into(),
            |_| {},
        );
        assert!(matches!(joined, JoinedPlacement::Joined(_)));
        assert_eq!(
            pool.lock_placing().core.compile_pin(&entry_id),
            expected,
            "{kind}"
        );
        if kind == "named" {
            assert_eq!(
                pinned_interactive_compile(&request, |_| vec!["local".into(), "another".into()]),
                None
            );
        }
    }
}
