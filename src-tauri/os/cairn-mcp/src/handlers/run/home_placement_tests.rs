use super::attempts::{
    detached_placement_can_reconsider_home, reacquire_after_superseded, released_away_from_home,
};
use super::durable::{record_detached, spawn_detached_resolver, DetachedRecord, NO_RESUMABLE_CALL};
use super::placement::{home_bound_pin, home_reattachment_wait, home_wait_sentence, HomeExecutor};
use super::provisional::BatchCoordinate;
use super::testing::{busy_home, named, test_placement};
use super::{host_batch_testing, testing};
use cairn_common::executor_protocol::{CellOutcome, ExecutorSelector, MutationPolicy, PinBasis};
use cairn_core::internal::fleet::{
    CoreFleetExt2 as _, DispatchFleetExt as _, TestingFleetExt as _,
};
use cairn_core::internal::runs::batches::records::{BatchResidence, RUN_NOT_EXECUTED};
use cairn_core::internal::runs::batches::residence::{
    outdated_home_note, outdated_home_wait, pin_basis, update_gap, CannotPlace, HomeFacts,
    OutdatedHome, UpdateGap,
};
use cairn_core::internal::runs::batches::settlement::{
    failure_without_result, BatchAnswer, PlacementNotes,
};
use cairn_core::internal::runs::batches::{detached, occupancy, BatchControl};

#[test]
fn a_superseded_residency_refusal_settles_as_not_run_once_it_stops_progressing() {
    use cairn_common::executor_protocol::{CellUnavailableReason, ResidencyFence, ResidencyHolder};
    let refusal = CellOutcome::Unavailable {
        reason: CellUnavailableReason::ResidencySuperseded,
        diagnostic: "this job's execution environment was replaced".into(),
    };
    let fence = |incarnation: &str| ResidencyFence {
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        incarnation_id: incarnation.into(),
        cell_epoch: 1,
    };
    let mut last = None;
    assert!(reacquire_after_superseded(
        &refusal,
        Some(&fence("a")),
        &mut last
    ));
    assert!(reacquire_after_superseded(
        &refusal,
        Some(&fence("b")),
        &mut last
    ));
    assert!(!reacquire_after_superseded(
        &refusal,
        Some(&fence("b")),
        &mut last
    ));
    assert!(!reacquire_after_superseded(&refusal, None, &mut None));
    let provisioning = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Provisioning,
        diagnostic: "provisioning".into(),
    };
    assert!(!reacquire_after_superseded(
        &provisioning,
        Some(&fence("c")),
        &mut None
    ));

    use cairn_core::internal::runs::batches::settlement::testing::{
        grant_left_without_result, residency_refusal,
    };
    let (text, grant_left) = residency_refusal(&refusal);
    assert!(text.starts_with(RUN_NOT_EXECUTED), "{text}");
    assert!(text.contains("It is safe to run it again."), "{text}");
    assert!(text.contains("No commands ran."), "{text}");
    assert!(
        !grant_left,
        "a granted batch refused this way still ran nothing"
    );
    assert!(grant_left_without_result(&provisioning));
}

#[test]
fn a_rejoining_batch_names_what_it_waits_behind_and_is_answered_past_its_bound() {
    let since = 1_765_234_480_000;
    let blocked = cairn_fleet::residency_store::HomeReattachment {
            executor_name: "bginf-studio".into(),
            since_unix_ms: since,
            phase: Some(
                "waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2"
                    .into(),
            ),
        };
    let ten_minutes = Some(std::time::Duration::from_secs(600));
    let early = home_reattachment_wait(&blocked, ten_minutes, since + 60_000);
    assert_eq!(
            early.waiting,
            "acquiring the job's execution environment on bginf-studio: waiting for this execution environment's operation lock, held by the dependency catalog publication after batch 0b1961b2 (since 22:54:40Z)"
        );
    assert_eq!(early.refusal, None);
    let late = home_reattachment_wait(&blocked, ten_minutes, since + 600_001);
    assert_eq!(late.waiting, early.waiting, "the line does not churn");
    let refusal = late.refusal.expect("past its declared bound");
    assert!(refusal.contains("declared 10m timeout"), "{refusal}");
    assert!(
        refusal.contains("dependency catalog publication after batch 0b1961b2"),
        "{refusal}"
    );
    assert_eq!(
        home_reattachment_wait(&blocked, None, since + 6 * 3_600_000).refusal,
        None,
        "a batch that declared nothing waits on the ceiling"
    );
    let silent = cairn_fleet::residency_store::HomeReattachment {
        phase: None,
        ..blocked
    };
    assert!(home_reattachment_wait(&silent, None, since)
        .waiting
        .contains("bginf-studio has not answered yet"));
}

#[tokio::test]
async fn an_orderly_stop_leaves_a_detached_remote_batch_for_the_next_runner_to_deliver_once() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, ExecutorMessage, ProcessBatchItemOutcome,
    };
    use cairn_core::internal::runs::durable_suspend::testing::start_adopted_batch_polling;

    async fn row(
        db: &cairn_core_base::storage::LocalDb,
        request_id: &str,
    ) -> detached::DetachedBatch {
        detached::load(db, request_id).await.unwrap().unwrap()
    }
    async fn next_ack(frames: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>) {
        loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(10), frames.recv())
                .await
                .expect("the next runner acknowledges the result")
                .expect("the machine's link is open");
            if matches!(frame, ExecutorMessage::ResultAck { .. }) {
                return;
            }
        }
    }

    for held in [true, false] {
        let first = cairn_core::internal::runs::batches::testing::env().await;
        let db = first.db.local.clone();
        let request_id = format!("stopped-batch-{held}");
        let control = BatchControl::with_request_id(&request_id, false);
        if held {
            let request = host_batch_testing::call_request(host_batch_testing::declared_payload());
            record_detached(&first, &request, &control, NO_RESUMABLE_CALL)
                .await
                .unwrap();
        } else {
            detached::insert(
                &db,
                &detached::DetachedBatch {
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    holds_branch: false,
                    ..detached::testing::running(&request_id)
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(
            row(&db, &request_id).await.state,
            detached::DetachedState::Running
        );
        let _first_link = first.fleet.attach_reported_machine_for_test("exec-a", &[]);
        assert_eq!(
            first
                .fleet
                .stop_with_run_batch_granted_for_test(&request_id, "attempt-1", "exec-a"),
            held,
            "the stop keeps the batch exactly when its row holds it"
        );

        let stopped = CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping {
                stopped_at_unix_ms: 1,
            },
            diagnostic: "withdrawn: this runner began shutting down".into(),
        };
        let failure = failure_without_result("handle", &stopped, None, false, None)
            .expect("the stop ends the batch without a result");
        let (tx, rx) = tokio::sync::oneshot::channel();
        spawn_detached_resolver(
            &first,
            control.clone(),
            DetachedRecord { db: db.clone() },
            rx,
        );
        assert!(tx
            .send(BatchAnswer::from_envelope(failure.envelope()))
            .is_ok());
        let mut state = detached::DetachedState::Running;
        for _ in 0..40 {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            state = row(&db, &request_id).await.state;
            if state != detached::DetachedState::Running {
                break;
            }
        }
        if held {
            assert_eq!(
                state,
                detached::DetachedState::Running,
                "the stop settles nothing"
            );
        } else {
            assert_eq!(state, detached::DetachedState::Settled);
        }

        let second = detached::testing::orch_with_db(db.clone());
        let mut frames = second
            .fleet
            .attach_reported_machine_for_test("exec-a", &[(request_id.as_str(), "attempt-1")]);
        start_adopted_batch_polling(&second);
        let items: Vec<ProcessBatchItemOutcome> = serde_json::from_value(serde_json::json!([{
            "header": "$ cargo test",
            "body": "hello from exec-a",
            "succeeded": true,
            "suspended": false,
            "exitCode": 0,
            "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2,
            "durationMs": 1
        }]))
        .unwrap();
        let result = ExecutorMessage::Result {
            request_id: request_id.clone(),
            attempt_id: "attempt-1".into(),
            outcome: CellOutcome::Completed {
                request_id: request_id.clone(),
                attempt_id: "attempt-1".into(),
                exit_code: Some(0),
                output: serde_json::to_string(&items).unwrap(),
                timed_out: false,
                metadata: second.fleet.execution_meta_for_test(),
                mutation_delta: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        };
        let generation = second.fleet.link_generation("exec-a").unwrap();
        second
            .fleet
            .handle_executor_message("exec-a", generation, result.clone());
        next_ack(&mut frames).await;
        let mut settled = row(&db, &request_id).await;
        for _ in 0..400 {
            if settled.state != detached::DetachedState::Running {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            settled = row(&db, &request_id).await;
        }
        assert_eq!(settled.state, detached::DetachedState::Settled);
        let output = settled.output.clone().unwrap_or_default();
        assert_eq!(
            output.contains("hello from exec-a"),
            held,
            "only a kept batch delivers the resent result: {output}"
        );

        second
            .fleet
            .handle_executor_message("exec-a", generation, result);
        next_ack(&mut frames).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let again = row(&db, &request_id).await;
        assert_eq!(
            again.output, settled.output,
            "the resend delivers nothing new"
        );
        assert_eq!(again.notified_ms, settled.notified_ms);
    }
}

#[test]
fn a_home_wait_behind_an_unstarted_occupant_says_it_has_not_started() {
    let acquiring = occupancy::Occupant {
        executor_id: None,
        ..testing::busy_home()
    };
    let waiting = home_wait_sentence(&acquiring, None);
    assert!(waiting.contains("has not started"), "{waiting}");
    assert!(!waiting.contains("running"), "{waiting}");
}

#[test]
fn a_service_default_branch_applies_only_to_a_tree_bound_batch() {
    let main = || Some("main".to_string());
    assert_eq!(
        BatchCoordinate::decide(None, main(), true),
        Ok(BatchCoordinate {
            branch: main(),
            verdict_only: true,
            own_coordinate: false,
        }),
        "a service's code or shell batch runs on the default branch, verdict-only"
    );
    assert_eq!(
        BatchCoordinate::decide(None, main(), false),
        Ok(BatchCoordinate {
            branch: None,
            verdict_only: true,
            own_coordinate: false,
        }),
        "a service's host batch carries no branch and still publishes nothing"
    );
    assert_eq!(
        BatchCoordinate::decide(Some("agent/x".into()), main(), true),
        Ok(BatchCoordinate {
            branch: Some("agent/x".into()),
            verdict_only: true,
            own_coordinate: false,
        }),
        "a branch the service names wins over its default"
    );
    let refusal = BatchCoordinate::decide(Some("main".into()), main(), false).unwrap_err();
    assert_eq!(
        BatchCoordinate::decide(Some("main".into()), None, false),
        Err(refusal),
        "an explicit branch on a host batch is refused for anyone"
    );
    assert_eq!(
        BatchCoordinate::decide(None, None, false),
        Ok(BatchCoordinate {
            branch: None,
            verdict_only: false,
            own_coordinate: true,
        }),
        "an agent's host batch settles against its own coordinate, as before"
    );
    assert_eq!(
        BatchCoordinate::decide(Some("main".into()), None, true),
        Ok(BatchCoordinate {
            branch: Some("main".into()),
            verdict_only: true,
            own_coordinate: false,
        })
    );
}

#[test]
fn captured_branch_attempts_spill_unless_machine_pinned() {
    use cairn_common::executor_protocol::PlacementMobility;

    assert_eq!(
        BatchCoordinate::decide(None, None, true)
            .unwrap()
            .detached_residence(false),
        None
    );
    for (explicit, service) in [(Some("main".into()), None), (None, Some("main".into()))] {
        let coordinate = BatchCoordinate::decide(explicit, service, true).unwrap();
        let mut placement = test_placement(false);
        placement.residence = coordinate.detached_residence(false).unwrap();
        assert_eq!(placement.residence, BatchResidence::Detached);
        for (selector, expected) in [
            (None, PlacementMobility::SpillEligible),
            (
                Some(ExecutorSelector {
                    os: Some("linux".into()),
                    ..ExecutorSelector::default()
                }),
                PlacementMobility::SpillEligible,
            ),
            (
                Some(named_selector("local")),
                PlacementMobility::PinnedOrColocated,
            ),
        ] {
            placement.template.executor = selector.clone();
            let request = placement.attempt(None, false, placement.residence, PinBasis::Warmth);
            assert_eq!(request.placement_mobility, expected);
            assert_eq!(request.executor, selector);
            assert_eq!(request.pinned_executor_id, None);
            assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);
        }
    }
}

fn local_home() -> HomeExecutor {
    HomeExecutor {
        executor_id: "colocated".into(),
    }
}

#[test]
fn only_home_batches_receive_the_home_pin() {
    assert_eq!(home_bound_pin(None), None);
    assert_eq!(
        home_bound_pin(Some(&local_home())),
        Some("colocated".to_string())
    );
}

fn home_elsewhere(resident_processes: &[&str]) -> HomeFacts {
    HomeFacts::for_test("bglab-mac", Some(false), resident_processes)
}

#[test]
fn uncertainty_about_an_absent_home_is_never_a_refusal() {
    let unknown = home_elsewhere(&["terminal `dev`"]).with_selector_match_for_test(None);
    let toolchains = ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    };
    assert_eq!(
        BatchResidence::decide(Some(&toolchains), Some(&unknown), false),
        Ok(BatchResidence::Detached)
    );
    assert_eq!(
        BatchResidence::decide(Some(&toolchains), Some(&unknown), true),
        Ok(BatchResidence::Home)
    );
}

#[test]
fn no_selector_or_a_matching_home_keeps_the_batch_home() {
    let home = home_elsewhere(&["terminal `dev`"]);
    assert_eq!(
        BatchResidence::decide(None, Some(&home), true),
        Ok(BatchResidence::Home)
    );
    assert_eq!(
        BatchResidence::decide(Some(&ExecutorSelector::default()), Some(&home), true),
        Ok(BatchResidence::Home)
    );
    let matching = home_elsewhere(&["terminal `dev`"]).with_selector_match_for_test(Some(true));
    assert_eq!(
        BatchResidence::decide(Some(&named("bglab-mac")), Some(&matching), true),
        Ok(BatchResidence::Home)
    );
    assert_eq!(
        BatchResidence::decide(Some(&named("local")), None, true),
        Ok(BatchResidence::Detached)
    );
}

fn home_too_small(resident_processes: &[&str]) -> HomeFacts {
    HomeFacts::for_test("bgsrv-ub", Some(true), resident_processes).with_capacity_limit_for_test(
        cairn_common::executor_protocol::MemoryCeiling {
            estimate_bytes: 10_307_921_510,
            ceiling_bytes: 8_282_086_656,
            killed_here: None,
        },
        "exec-bglab-mac",
        "bglab-mac",
    )
}

fn home_updating(resident_processes: &[&str]) -> HomeFacts {
    let mut home = HomeFacts::for_test("fedora", Some(true), resident_processes);
    home.outdated_protocol = Some(OutdatedHome {
        detail: "speaks v186; this needs v187 for bounded preparation".into(),
        alternative_executor_id: Some("bbs".into()),
    });
    home
}

#[test]
fn a_batch_leaves_a_home_too_old_for_it_unless_bound_and_then_waits_saying_why() {
    for (commit, live) in [(false, &["terminal `dev`"][..]), (true, &[][..])] {
        let home = home_updating(live);
        assert_eq!(
            BatchResidence::decide(None, Some(&home), commit),
            Ok(BatchResidence::Detached)
        );
        assert_eq!(
            update_gap(None, &home, BatchResidence::Detached, commit),
            Some(UpdateGap::LeavesFor {
                executor_id: "bbs".into(),
                detail: "speaks v186; this needs v187 for bounded preparation".into(),
            })
        );
    }
    let mut alone = home_updating(&[]);
    alone
        .outdated_protocol
        .as_mut()
        .unwrap()
        .alternative_executor_id = None;
    assert_eq!(
        BatchResidence::decide(None, Some(&alone), true),
        Ok(BatchResidence::Home)
    );
    let Some(UpdateGap::Waits(wait)) = update_gap(None, &alone, BatchResidence::Home, true) else {
        panic!("the batch says what it waits for");
    };
    assert!(
        wait.ends_with("because no other connected machine can run it now"),
        "{wait}"
    );
    let bound = home_updating(&["terminal `dev`"]);
    assert_eq!(
        BatchResidence::decide(None, Some(&bound), true),
        Ok(BatchResidence::Home)
    );
    let wait = outdated_home_wait(None, &bound, true).unwrap();
    assert!(
        wait.starts_with("fedora holds this job's execution environment and speaks v186")
            && wait.ends_with("terminal `dev` is running in this job's working tree there"),
        "{wait}"
    );
    let fedora = named("fedora");
    let unbound = home_updating(&[]);
    assert_eq!(
        BatchResidence::decide(Some(&fedora), Some(&unbound), false),
        Ok(BatchResidence::Home)
    );
    let wait = outdated_home_wait(Some(&fedora), &unbound, false).unwrap();
    assert!(wait.ends_with("`executor` names that machine"), "{wait}");
    let note = outdated_home_note("fedora", "bbs", "speaks v186; this needs v187");
    assert!(
        note.starts_with("It ran on **bbs** because fedora's executor speaks v186")
            && note.contains("environment there is unchanged"),
        "{note}"
    );
}

#[test]
fn a_batch_its_home_cannot_hold_detaches_unless_it_would_strand_a_live_process() {
    assert_eq!(
        BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), false),
        Ok(BatchResidence::Detached)
    );
    assert_eq!(
        BatchResidence::decide(None, Some(&home_too_small(&[])), true),
        Ok(BatchResidence::Detached)
    );
}

#[test]
fn a_committing_batch_its_home_cannot_hold_beside_a_live_process_is_refused_by_name() {
    let refusal = BatchResidence::decide(None, Some(&home_too_small(&["terminal `dev`"])), true)
        .expect_err("a commit elsewhere would strand the terminal's tree");
    assert!(refusal.contains("terminal `dev` is running"), "{refusal}");
}

#[test]
fn a_commitless_batch_beside_a_busy_home_runs_on_a_cell_of_its_own() {
    let mut placement = test_placement(false);
    placement.template.executor = None;
    let note = placement.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), Some("bgsrv-mac"));
    assert!(placement.environment.is_none(), "nothing waits on the home");
    assert_eq!(placement.residence, BatchResidence::Detached);
    let request = placement.attempt(None, false, placement.residence, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id.as_deref(), Some("bgsrv-mac"));
    assert_eq!(
        request.pin_basis,
        Some(PinBasis::Warmth),
        "a cell beside the home only prefers the home's machine"
    );
    assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);
    assert_eq!(
            note,
            "It ran on a cell of its own at the branch's committed tip; its edits were discarded. The job's working tree on bgsrv-mac was running batch `cairn:~/batches/1`."
        );
    let notes = PlacementNotes {
        hermetic: Some(note.clone()),
        ..PlacementNotes::default()
    };
    assert_eq!(notes.executed().as_deref(), Some(note.as_str()));
    assert_eq!(notes.claimed().as_deref(), Some(note.as_str()));

    let mut named = test_placement(false);
    named.go_hermetic(&busy_home(), Some("bgsrv-mac".into()), None);
    let request = named.attempt(None, false, named.residence, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id, None);
    assert_eq!(request.executor.as_ref(), Some(&named_selector("local")));
}

fn named_selector(name: &str) -> ExecutorSelector {
    named(name)
}

#[test]
fn a_home_attempt_is_pinned_and_keeps_its_commit() {
    let home = HomeExecutor {
        executor_id: "bglab-mac".into(),
    };
    let mut committing = test_placement(true);
    let request = committing.attempt(Some(&home), true, BatchResidence::Home, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id.as_deref(), Some("bglab-mac"));
    assert_eq!(request.pin_basis, Some(PinBasis::Warmth));
    assert_eq!(request.mutation_policy, MutationPolicy::AllowDelta);
    let bound = PinBasis::Bound {
        by: "terminal `dev` is running in this job's working tree".into(),
    };
    let request = committing.attempt(Some(&home), true, BatchResidence::Home, bound.clone());
    assert_eq!(request.pin_basis, Some(bound));
    committing.template.executor = None;
    let detached = committing.attempt(
        Some(&home),
        true,
        BatchResidence::Detached,
        PinBasis::Warmth,
    );
    assert_eq!(detached.pinned_executor_id, None);
    assert_eq!(detached.pin_basis, None);
    assert_eq!(
        detached.placement_mobility,
        cairn_common::executor_protocol::PlacementMobility::SpillEligible
    );
    assert_eq!(detached.mutation_policy, MutationPolicy::AllowDelta);
}

#[test]
fn only_a_live_process_beside_a_commit_or_a_named_selector_binds_the_home_pin() {
    let quiet = HomeFacts::for_test("exec-a", Some(true), &[]);
    let live = HomeFacts::for_test("exec-a", Some(true), &["terminal `dev`"]);
    assert_eq!(pin_basis(None, None, true), PinBasis::Warmth);
    assert_eq!(pin_basis(None, Some(&quiet), true), PinBasis::Warmth);
    assert_eq!(pin_basis(None, Some(&live), false), PinBasis::Warmth);
    assert_eq!(
        pin_basis(None, Some(&live), true),
        PinBasis::Bound {
            by: "terminal `dev` is running in this job's working tree".into()
        }
    );
    assert_eq!(
        pin_basis(Some(&named("exec-a")), Some(&quiet), false),
        PinBasis::Bound {
            by: "this batch's `executor` names exec-a".into()
        }
    );
    let macos = ExecutorSelector {
        os: Some("macos".into()),
        ..ExecutorSelector::default()
    };
    assert_eq!(
        pin_basis(Some(&macos), Some(&quiet), false),
        PinBasis::Warmth
    );
}

fn home_short(live: &[&str]) -> HomeFacts {
    HomeFacts::for_test("exec-a", Some(true), live).with_unavailable_for_test(
            "no room on exec-a fits it: needs 41.6 GiB of memory, 54.9 GiB available less 19.0 GiB owed",
            "id-b",
            "exec-b",
        )
}

#[test]
fn a_home_that_could_not_take_the_batch_on_a_pass_is_left_unless_something_binds_it() {
    assert_eq!(
        BatchResidence::decide(None, Some(&home_short(&[])), true),
        Ok(BatchResidence::Detached)
    );
    assert_eq!(
        BatchResidence::decide(None, Some(&home_short(&["terminal `dev`"])), false),
        Ok(BatchResidence::Detached)
    );
    assert_eq!(
        BatchResidence::decide(None, Some(&home_short(&["terminal `dev`"])), true),
        Ok(BatchResidence::Home)
    );
    assert_eq!(
        BatchResidence::decide(Some(&named("exec-a")), Some(&home_short(&[])), false),
        Ok(BatchResidence::Home)
    );
}

fn released(shortfall: cairn_common::executor_protocol::HomeShortfall) -> CannotPlace {
    CannotPlace::from_outcome(&CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::HomeCannotPlace {
            home: "exec-a".into(),
            alternative_executor_id: "id-b".into(),
            alternative_executor_name: "exec-b".into(),
            shortfall,
        },
        diagnostic: String::new(),
    })
    .expect("a release is read as one")
}

#[test]
fn a_release_from_the_machine_a_batch_was_sent_to_keeps_it_away_unless_it_points_home() {
    use cairn_common::executor_protocol::HomeShortfall;
    let to_b = released(HomeShortfall::Unavailable("busy".into()));
    assert!(released_away_from_home(Some("id-a"), &to_b, Some("id-a")));
    assert!(
        released_away_from_home(Some("id-c"), &to_b, Some("id-a")),
        "released from the alternative to a third machine: it does not return home"
    );
    assert!(!released_away_from_home(Some("id-c"), &to_b, Some("id-b")));
    assert!(!released_away_from_home(None, &to_b, Some("id-a")));
    assert_eq!(
        BatchResidence::decide(
            None,
            Some(
                &HomeFacts::for_test("exec-a", Some(true), &[])
                    .with_unavailable_for_test("busy", "id-b", "exec-b")
            ),
            false,
        ),
        Ok(BatchResidence::Detached)
    );
}

#[test]
fn detached_retry_avoids_the_home_id_and_spills_without_warmth_pinning() {
    use cairn_common::executor_protocol::{HomeShortfall, PlacementMobility};

    let release = released(HomeShortfall::Unavailable("busy".into()));
    let home = HomeExecutor {
        executor_id: "id-a".into(),
    };
    let mut placement = test_placement(false);
    placement.template.executor = None;
    placement.template.avoided_executor_ids = vec!["already-excluded".into()];
    let request = placement.attempt_with_home_exclusion(
        Some(&home),
        true,
        BatchResidence::Detached,
        PinBasis::Warmth,
        Some(&home.executor_id),
    );

    assert_eq!(request.pinned_executor_id, None);
    assert_eq!(request.pin_basis, None);
    assert_eq!(request.placement_mobility, PlacementMobility::SpillEligible);
    assert_eq!(request.avoided_executor_ids, ["already-excluded", "id-a"]);
    assert!(!request
        .avoided_executor_ids
        .contains(&release.alternative_executor_id));
}

#[test]
fn detached_retry_reconsiders_home_only_on_placement_refusal() {
    use cairn_common::executor_protocol::CellUnavailableReason;

    let unavailable = |reason| CellOutcome::Unavailable {
        diagnostic: String::new(),
        reason,
    };
    assert!(detached_placement_can_reconsider_home(
        &unavailable(CellUnavailableReason::ExecutorUnavailable),
        false,
    ));
    assert!(detached_placement_can_reconsider_home(
        &unavailable(CellUnavailableReason::NoMatchingExecutor {
            rejected: Vec::new()
        }),
        false,
    ));
    assert!(!detached_placement_can_reconsider_home(
        &unavailable(CellUnavailableReason::Checkout),
        false,
    ));
}

#[test]
fn detached_retry_preserves_a_named_executor() {
    use cairn_common::executor_protocol::PlacementMobility;

    let mut placement = test_placement(false);
    placement.template.executor = Some(named("exec-b"));
    let request = placement.attempt_with_home_exclusion(
        None,
        false,
        BatchResidence::Detached,
        PinBasis::Warmth,
        Some("id-a"),
    );

    assert_eq!(request.executor, Some(named("exec-b")));
    assert_eq!(
        request.placement_mobility,
        PlacementMobility::PinnedOrColocated
    );
    assert_eq!(request.avoided_executor_ids, ["id-a"]);
}

#[test]
fn a_release_is_sticky_only_for_a_ceiling_and_its_note_names_both_machines() {
    use cairn_common::executor_protocol::{HomeShortfall, MemoryCeiling};
    let unavailable = released(HomeShortfall::Unavailable(
        "exec-a being emptied for an executor update".into(),
    ));
    assert!(!unavailable.sticky());
    assert_eq!(unavailable.label(), "unavailable");
    let note = unavailable.ran_elsewhere_note("exec-a");
    assert_eq!(
            note,
            "It ran on **exec-b** because its job's environment on **exec-a** could not take it: exec-a being emptied for an executor update. Your execution environment there is unchanged."
        );
    let ceiling = released(HomeShortfall::Ceiling(MemoryCeiling {
        estimate_bytes: 10_307_921_510,
        ceiling_bytes: 8_282_086_656,
        killed_here: None,
    }));
    assert!(ceiling.sticky());
    assert_eq!(ceiling.label(), "ceiling");
    assert!(
        ceiling
            .ran_elsewhere_note("exec-a")
            .contains("above exec-a's single-request share"),
        "{}",
        ceiling.ran_elsewhere_note("exec-a")
    );
}

#[test]
fn a_batch_pinning_b_beside_an_environment_on_a_runs_on_b_or_is_refused_naming_a() {
    let fedora = named("fedora");
    let on_halo = |live: &[&str]| HomeFacts::for_test("bginf-halo", Some(false), live);
    let halo = HomeExecutor {
        executor_id: "bginf-halo".into(),
    };
    let placement = |commit_present: bool| {
        let mut placement = test_placement(commit_present);
        placement.template.executor = Some(fedora.clone());
        placement
    };

    let residence =
        BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), false).unwrap();
    assert_eq!(residence, BatchResidence::Detached);
    let request = placement(false).attempt(Some(&halo), true, residence, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id, None);
    assert_eq!(request.executor.as_ref(), Some(&fedora));
    assert_eq!(request.mutation_policy, MutationPolicy::PureVerdict);

    let residence = BatchResidence::decide(Some(&fedora), Some(&on_halo(&[])), true).unwrap();
    assert_eq!(residence, BatchResidence::Detached);
    let request = placement(true).attempt(Some(&halo), true, residence, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id, None);
    assert_eq!(request.executor.as_ref(), Some(&fedora));

    let refusal = BatchResidence::decide(Some(&fedora), Some(&on_halo(&["terminal `lab`"])), true)
        .unwrap_err();
    assert!(
        refusal.contains("terminal `lab` is running in this job's working tree on bginf-halo"),
        "{refusal}"
    );

    let unknown = on_halo(&["terminal `lab`"]).with_selector_match_for_test(None);
    let residence = BatchResidence::decide(Some(&fedora), Some(&unknown), true).unwrap();
    assert_eq!(residence, BatchResidence::Home);
    let request = placement(true).attempt(Some(&halo), true, residence, PinBasis::Warmth);
    assert_eq!(request.pinned_executor_id.as_deref(), Some("bginf-halo"));
    assert_eq!(request.executor.as_ref(), Some(&fedora));
}
