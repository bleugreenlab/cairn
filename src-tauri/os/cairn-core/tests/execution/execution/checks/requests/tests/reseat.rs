use super::*;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_core::execution::checks::handoff::{arm_on_pr_artifact, HANDOFF};
use cairn_core::execution::checks::requests::reseat::judge_waiting_on_node;
use cairn_fleet::handle::AssignmentsFleetInternal2 as _;
use cairn_fleet::seat::Seat;
use std::time::Duration;

type Machine = tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>;

const PROMOTED: (&str, &str) = ("ordinary", "missing-verdict-on-handed-off-head");
const NOT_HANDED_OFF: (&str, &str) = ("deferred", "node-not-handed-off");

async fn offered(machine: &mut Machine) -> String {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(ExecutorMessage::Offer { entry_id, .. }) = machine.recv().await {
                return entry_id;
            }
        }
    })
    .await
    .expect("the request is offered to a machine")
}

async fn until(orch: &Orchestrator, id: &str, what: &str, met: impl Fn(&CheckRequestRow) -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !met(&row(orch, id).await) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn seated_as(row: &CheckRequestRow) -> Option<(&str, &str)> {
    row.seat.as_deref().zip(row.seat_reason.as_deref())
}

fn live_seat(orch: &Orchestrator, entry_id: &str) -> Seat {
    let entry_id = entry_id.to_string();
    let queued = orch
        .fleet
        .queue
        .with_entry(&entry_id, |entry| entry.seat())
        .expect("the entry is still queued");
    let (placed, _) = orch
        .fleet
        .with_dispatcher_for_test(|core| core.seat_of(&entry_id))
        .expect("the entry still waits for room");
    assert_eq!(queued, placed, "the queue and the dispatcher agree");
    queued
}

async fn suites_fixture(bin: &str) -> BranchFixture {
    let os = std::env::consts::OS;
    let other = if os == "linux" { "macos" } else { "linux" };
    branch_fixture_from(bin, |repo| declare_suites(repo, os, other), |_| {}, "").await
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum HandsOff {
    BeforeItsSeatIsJudged,
    BeforeItsSeatIsStored,
    BeforeItIsQueued,
    WhileItIsQueued,
}

#[test]
#[serial_test::serial(jj)]
fn a_handoff_reseats_a_request_that_waits_as_not_handed_off() {
    for when in [
        HandsOff::WhileItIsQueued,
        HandsOff::BeforeItIsQueued,
        HandsOff::BeforeItsSeatIsStored,
        HandsOff::BeforeItsSeatIsJudged,
    ] {
        handoff_reseats(when);
    }
}

fn handoff_reseats(when: HandsOff) {
    use cairn_checks::run::submit::SUBMISSION_GATES;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "reseat a check request at handoff",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            if when == HandsOff::BeforeItIsQueued {
                SUBMISSION_GATES
                    .lock()
                    .unwrap()
                    .insert(orch.config_dir.clone(), gate.clone());
            }
            let pause = match when {
                HandsOff::BeforeItsSeatIsJudged => Some(race_pause(orch, "captured")),
                HandsOff::BeforeItsSeatIsStored => Some(race_pause(orch, "judged")),
                _ => None,
            };
            let tips = fixture.tips().await;
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();

            let mut queued = None;
            match when {
                HandsOff::WhileItIsQueued => {
                    let entry_id = offered(&mut machine).await;
                    assert_eq!(live_seat(orch, &entry_id), Seat::Deferred);
                    let waiting_since = orch
                        .fleet
                        .queue
                        .with_entry(&entry_id, |entry| entry.queued_at_unix_ms())
                        .unwrap();
                    queued = Some((entry_id, waiting_since));
                }
                HandsOff::BeforeItIsQueued => {
                    until(orch, &filed.id, "it reaches submission", |row| {
                        row.request_id.is_some()
                    })
                    .await;
                }
                _ => reached(pause.as_ref().unwrap()).await,
            }
            let before = row(orch, &filed.id).await;
            assert_eq!(
                seated_as(&before),
                pause.is_none().then_some(NOT_HANDED_OFF),
                "{when:?}"
            );

            hand_off(orch).await;
            arm_on_pr_artifact(orch, SUBJECT_JOB).await.unwrap();
            if let Some(pause) = &pause {
                pause.resume.add_permits(1);
            }
            until(orch, &filed.id, "the handoff reseats its row", |row| {
                seated_as(row) == Some(PROMOTED)
            })
            .await;

            gate.add_permits(1);
            SUBMISSION_GATES.lock().unwrap().remove(&orch.config_dir);
            match queued {
                Some((entry_id, waiting_since)) => {
                    assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
                    assert_eq!(
                        orch.fleet
                            .queue
                            .with_entry(&entry_id, |entry| entry.queued_at_unix_ms()),
                        Some(waiting_since),
                        "it keeps its time in line"
                    );
                    let after = row(orch, &filed.id).await;
                    assert_eq!(
                        (after.queued_at_ms, after.request_id, after.commit_sha),
                        (before.queued_at_ms, before.request_id, before.commit_sha),
                    );
                }
                None => {
                    let entry_id = offered(&mut machine).await;
                    assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary, "{when:?}");
                }
            }
            assert!(row(orch, &filed.id).await.is_open());
            assert_eq!(fixture.tips().await, tips, "no branch moved");
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_waiting_request_yields_to_the_handoffs_own_lane_until_that_lane_is_lost() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "reseat a check request when a handoff lane is lost",
        move || async move {
            let fixture = submission_suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let mut filed = Vec::new();
            for requester in ["first", "second"] {
                let mut request = spec("late", Some(&fixture.agent));
                request.requester_ref = requester.into();
                let request = file_check_request(orch, request).await.unwrap();
                assert!(!request.joined, "{requester}");
                until(orch, &request.id, "it joins the queue", |row| {
                    row.publication_id.is_some()
                })
                .await;
                assert_eq!(
                    seated_as(&row(orch, &request.id).await),
                    Some(NOT_HANDED_OFF)
                );
                filed.push(request.id);
            }
            let entry_id = offered(&mut machine).await;

            let lane = filed_at(orch, "late", HANDOFF, "handoff:lane", &fixture.agent).await;
            hand_off(orch).await;
            judge_waiting_on_node(orch, SUBJECT_JOB).await;
            for id in &filed {
                assert_eq!(
                    seated_as(&row(orch, id).await),
                    Some(("deferred", "answer-in-flight"))
                );
            }
            assert_eq!(live_seat(orch, &entry_id), Seat::Deferred);

            let lost = CheckRequestAnswer::Lost {
                evidence: "its machine went away".into(),
            };
            assert!(settle_row(orch, &orch.db.local, &lane, lost).await);
            until(orch, &filed[0], "the lost lane's place is taken", |row| {
                seated_as(row) == Some(PROMOTED)
            })
            .await;
            judge_waiting_on_node(orch, SUBJECT_JOB).await;
            assert_eq!(seated_as(&row(orch, &filed[0]).await), Some(PROMOTED));
            assert_eq!(
                seated_as(&row(orch, &filed[1]).await),
                Some(("deferred", "answer-in-flight")),
                "only the earlier request takes it"
            );
            assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
            for id in &filed {
                forget_driver_for_test(id);
            }
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_waiting_request_is_reseated_for_the_reason_that_holds_now() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "reseat a check request for its current reason",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            let entry_id = offered(&mut machine).await;
            hand_off(orch).await;

            let cancelled = "suite='unit', cancel_requested_by='someone', paced_origin=1";
            for (change, expected) in [
                ("paced_origin=1", ("deferred", "paced-requester")),
                (
                    "paced_origin=0, suite='main-only'",
                    ("deferred", "not-a-branch-review-suite"),
                ),
                ("suite='outside-impact'", ("deferred", "not-applicable")),
                ("suite='unit'", PROMOTED),
                (cancelled, PROMOTED),
            ] {
                set_request(orch, &filed.id, change).await;
                judge_waiting_on_node(orch, SUBJECT_JOB).await;
                assert_eq!(
                    seated_as(&row(orch, &filed.id).await),
                    Some(expected),
                    "{change}"
                );
                let live = match expected.0 {
                    "ordinary" => Seat::Ordinary,
                    _ => Seat::Deferred,
                };
                assert_eq!(live_seat(orch, &entry_id), live, "{change}");
            }

            set_request(orch, &filed.id, "cancel_requested_by=NULL, paced_origin=0").await;
            let moved = std::process::Command::new(&bin)
                .args(["--ignore-working-copy", "bookmark", "set", AGENT_BRANCH])
                .args(["-r", fixture.main.as_str(), "--allow-backwards", "-R"])
                .arg(&fixture.store)
                .env("JJ_CONFIG", fixture.store.join("no-such-config.toml"))
                .output()
                .unwrap();
            assert!(moved.status.success(), "{moved:?}");
            judge_waiting_on_node(orch, SUBJECT_JOB).await;
            assert_eq!(
                seated_as(&row(orch, &filed.id).await),
                Some(("deferred", "not-a-node-head"))
            );
            assert_eq!(live_seat(orch, &entry_id), Seat::Deferred);
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_lane_lost_while_a_request_is_being_seated_still_frees_its_place() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "lose a handoff lane while a check request is being seated",
        move || async move {
            let fixture = submission_suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let lane = filed_at(orch, "late", HANDOFF, "handoff:lane", &fixture.agent).await;
            hand_off(orch).await;
            let judged = race_pause(orch, "judged");
            let filed = file_check_request(orch, spec("late", Some(&fixture.agent)))
                .await
                .unwrap();
            reached(&judged).await;
            assert_eq!(seated_as(&row(orch, &filed.id).await), None);

            let lost = CheckRequestAnswer::Lost {
                evidence: "its machine went away".into(),
            };
            assert!(settle_row(orch, &orch.db.local, &lane, lost).await);
            // WHY: Let the settlement choose whom to judge before this request stores its seat.
            tokio::time::sleep(Duration::from_millis(500)).await;
            judged.resume.add_permits(1);
            until(orch, &filed.id, "it takes the lost lane's place", |row| {
                seated_as(row) == Some(PROMOTED)
            })
            .await;
            let entry_id = offered(&mut machine).await;
            assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_claim_that_beats_the_reseat_keeps_the_seat_it_was_claimed_in() {
    use cairn_fleet::handle::AssignmentsFleetInternal as _;
    use cairn_fleet::seat::CheckSeat;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "claim a check request while it is reseated",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            let entry_id = offered(&mut machine).await;

            let fleet = orch.fleet.clone();
            let (id, entry) = (filed.id.clone(), entry_id.clone());
            // WHY: Plain threads, because tasks that need placement block their workers while it is
            // held.
            let reseat = tokio::task::spawn_blocking(move || {
                let (held_tx, held) = std::sync::mpsc::channel::<()>();
                let (release, released) = std::sync::mpsc::channel::<()>();
                let (arrived_tx, arrived) = std::sync::mpsc::channel::<()>();
                std::thread::scope(|scope| {
                    let holder = &fleet;
                    scope.spawn(move || {
                        holder.with_placement_held_for_test(|| {
                            held_tx.send(()).unwrap();
                            released.recv().unwrap();
                        })
                    });
                    held.recv().unwrap();
                    fleet.on_reseat_waiting_for_test(arrived_tx);
                    let reseat =
                        scope.spawn(|| fleet.reseat_check_request(&id, &CheckSeat::Ordinary));
                    arrived.recv().unwrap();
                    assert!(matches!(
                        fleet.queue.claim(
                            &entry,
                            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                            generation,
                            1,
                        ),
                        cairn_fleet::queue::ClaimVerdict::Granted
                    ));
                    release.send(()).unwrap();
                    reseat.join().unwrap()
                })
            })
            .await
            .unwrap();
            assert!(!reseat, "the claim came first");
            assert_eq!(
                orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
                Some(Seat::Deferred)
            );
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_request_reseated_between_admission_and_the_queue_records_the_seat_it_starts_in() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "reseat a check request before it is queued",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let admitted = race_pause(orch, "admitted");
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            reached(&admitted).await;
            assert_eq!(seated_as(&row(orch, &filed.id).await), Some(NOT_HANDED_OFF));

            hand_off(orch).await;
            let reseated = race_pause(orch, "reseated");
            let start_it = async {
                reached(&reseated).await;
                admitted.resume.add_permits(1);
                let entry_id = offered(&mut machine).await;
                assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
                orch.fleet.handle_executor_message(
                    cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Claim { entry_id },
                );
                until(orch, &filed.id, "it starts", |row| row.state == "running").await;
                reseated.resume.add_permits(1);
            };
            tokio::join!(judge_waiting_on_node(orch, SUBJECT_JOB), start_it);
            assert_eq!(seated_as(&row(orch, &filed.id).await), Some(PROMOTED));
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_request_claimed_in_its_new_seat_before_the_reseat_decides_counts_as_reseated() {
    use cairn_fleet::handle::AssignmentsFleetInternal as _;
    use cairn_fleet::seat::CheckSeat;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "claim a check request before its reseat decides",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let admitted = race_pause(orch, "admitted");
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            reached(&admitted).await;

            let (arrived_tx, arrived) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel();
            orch.fleet.on_reseat_decision_for_test(arrived_tx, released);
            let (fleet, id) = (orch.fleet.clone(), filed.id.clone());
            let reseat = tokio::task::spawn_blocking(move || {
                fleet.reseat_check_request(&id, &CheckSeat::Ordinary)
            });
            tokio::task::spawn_blocking(move || arrived.recv().unwrap())
                .await
                .unwrap();

            admitted.resume.add_permits(1);
            let entry_id = offered(&mut machine).await;
            assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
            orch.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry_id.clone(),
                },
            );
            until(orch, &filed.id, "it starts", |row| row.state == "running").await;
            release.send(()).unwrap();
            assert!(reseat.await.unwrap(), "it was claimed in the new seat");
            assert_eq!(
                orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
                Some(Seat::Ordinary)
            );
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_reseat_that_beats_the_claim_is_recorded_on_a_request_that_has_started() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "record a reseat after its check request starts",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            orch.fleet.attach_announced_executor(sender);
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            let entry_id = offered(&mut machine).await;
            hand_off(orch).await;
            let reseated = race_pause(orch, "reseated");
            let start_it = async {
                reached(&reseated).await;
                assert_eq!(live_seat(orch, &entry_id), Seat::Ordinary);
                set_request(orch, &filed.id, "state='running'").await;
                reseated.resume.add_permits(1);
            };
            tokio::join!(judge_waiting_on_node(orch, SUBJECT_JOB), start_it);
            assert_eq!(seated_as(&row(orch, &filed.id).await), Some(PROMOTED));
            forget_driver_for_test(&filed.id);
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_handoff_leaves_a_started_request_in_its_seat() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget(
        "leave a started check request in its seat",
        move || async move {
            let fixture = suites_fixture(&bin).await;
            let orch = &fixture.orch;
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let filed = file_check_request(orch, spec("unit", None)).await.unwrap();
            let entry_id = offered(&mut machine).await;
            orch.fleet.handle_executor_message(
                cairn_config::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry_id.clone(),
                },
            );
            tokio::time::timeout(Duration::from_secs(30), async {
                while !matches!(machine.recv().await, Some(ExecutorMessage::Granted { .. })) {}
            })
            .await
            .expect("the claimed request is granted");

            hand_off(orch).await;
            judge_waiting_on_node(orch, SUBJECT_JOB).await;
            assert_eq!(seated_as(&row(orch, &filed.id).await), Some(NOT_HANDED_OFF));
            assert_eq!(
                orch.fleet.queue.with_entry(&entry_id, |entry| entry.seat()),
                Some(Seat::Deferred)
            );
            forget_driver_for_test(&filed.id);
        },
    );
}
