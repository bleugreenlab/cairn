use cairn_checks::run::snapshot::CheckContractSnapshot;
use cairn_core::checks_host::{dispatched, seal_lane};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use super::notifying_orchestrator;
use cairn_checks::cadence_rows::*;
use cairn_checks::main_cadence::*;
use cairn_core::internal::fleet::DrainProjectionFleetExt as _;
use cairn_core_base::storage::check_lane_adoptions::RETIRED_CANDIDATE_CADENCE;

#[tokio::test]
async fn a_deferred_lane_is_silent_releases_its_slot_and_keeps_covered_filing() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    orch.fleet
        .declare_enrolled_remote("win", "win", "windows", "x86_64");
    let mut config = cairn_config::fleet::FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    };
    config
        .drains
        .impose_operator("win", &principal, "maintenance", &[], 1)
        .unwrap();
    orch.fleet.publish_drain_projection(&config);
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let mut tip = tip("p", "tip");
    tip.repository = root.path().join("absent-repo");
    let context = tip.context(Trigger::Startup);
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .offer(&lane, &tip, Trigger::Startup, 1));
    run_resolved_lane(
        &orch.checks_host(),
        db.clone(),
        &context,
        &lane,
        Ok(seal_lane(
            &orch,
            db.clone(),
            CheckContractSnapshot::for_cadence_test(&orch, "windows"),
        )),
    )
    .await;
    assert!(
        last_outcomes(&orch.checks_host(), "p").is_empty(),
        "deferral produced no report"
    );
    for table in [
        "check_result_observations",
        "check_result_cache",
        "main_incident_sources",
        "main_incidents",
        "messages",
        "attention_pushes",
    ] {
        assert_eq!(
            db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
                .await
                .unwrap(),
            0,
            "deferral wrote {table}"
        );
    }
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .lane_finished("p", &lane, 2)
        .is_none());
    assert!(orch.main_cadence.lock().unwrap().in_flight("p").is_none());
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .offer(&lane, &tip, Trigger::Heartbeat, 3));
    orch.main_cadence
        .lock()
        .unwrap()
        .lane_finished("p", &lane, 4);

    orch.fleet.publish_drain_projection(&config);
    db.execute_script(
        "INSERT INTO check_result_observations
         (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
          exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
          duration_ms,job_id,cadence,output_tail,executor_id,verdict_platform,public_handle,selection)
         VALUES('covered','p','tip','t','rust-tests','inputs','env',
                100,'failed',1,0,1,1,1000,5,'main:p','main','','win','windows','h-covered','full');
         INSERT INTO check_test_results(observation_id,test_id,status,failure_excerpt)
         VALUES('covered','test','failed','boom');",
    )
    .await
    .unwrap();
    run_resolved_lane(
        &orch.checks_host(),
        db.clone(),
        &context,
        &lane,
        Ok(seal_lane(
            &orch,
            db.clone(),
            CheckContractSnapshot::for_cadence_test(&orch, "windows"),
        )),
    )
    .await;
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM issues", (), |r| r.i64(0))
            .await
            .unwrap(),
        1,
        "coverage must retry incident filing before checking current capacity"
    );
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM check_result_observations", (), |r| r
            .i64(0))
            .await
            .unwrap(),
        1,
        "coverage never submits another run"
    );

    let missing_root = tempfile::tempdir().unwrap();
    let (missing_orch, missing_db) = notifying_orchestrator(&missing_root).await;
    run_resolved_lane(
        &missing_orch.checks_host(),
        missing_db.clone(),
        &context,
        &lane,
        Ok(seal_lane(
            &missing_orch,
            missing_db.clone(),
            CheckContractSnapshot::for_cadence_test(&missing_orch, "windows"),
        )),
    )
    .await;
    let outcomes = last_outcomes(&missing_orch.checks_host(), "p");
    assert_eq!(outcomes.len(), 1, "missing capacity must report");
    assert_eq!(outcomes[0].summary, "did not complete (death)");
    assert_eq!(
        missing_db
            .query_one("SELECT COUNT(*) FROM main_incidents", (), |r| r.i64(0))
            .await
            .unwrap(),
        1,
        "missing capacity must file its lane incident"
    );
}

struct QueuedLane {
    facts: cairn_checks::host::LaneFacts,
    fleet: cairn_fleet::Fleet<()>,
    claimed: bool,
    queued: tokio::sync::oneshot::Sender<String>,
    finish: Arc<tokio::sync::Notify>,
}

impl cairn_checks::host::SealedLane for QueuedLane {
    fn facts(&self) -> &cairn_checks::host::LaneFacts {
        &self.facts
    }

    fn execute(
        self: Box<Self>,
        dispatch: cairn_checks::host::LaneDispatch,
    ) -> cairn_platform::stack::BoxFuture<'static, Result<cairn_checks::host::LaneResult, String>>
    {
        use cairn_checks::contract::ManualCheckNoVerdict;
        use cairn_checks::failure::CheckFailureKind;
        use cairn_fleet::coalescing::CoalescedWaitError;
        use cairn_fleet::testing::{enqueue_request, provenance_request, register_coalesced};
        Box::pin(async move {
            let fleet = self.fleet.clone();
            let request = provenance_request();
            let leader = (request.request_id.clone(), request.attempt_id.clone());
            let subscriber = ("cadence:check".to_string(), "attempt:check".to_string());
            let (tx, rx) = tokio::sync::oneshot::channel();
            register_coalesced(&fleet, &leader, vec![(subscriber.clone(), tx, "job")]);
            fleet.bind_check_subscriber(
                subscriber,
                leader,
                "rust-tests",
                "main_cadence",
                dispatch.purpose.as_str(),
            );
            let (entry, _outcome) = enqueue_request(&fleet, request);
            if self.claimed {
                assert!(fleet.queue.offer(&entry, "win", "win", 1, 1));
                assert!(matches!(
                    fleet.queue.claim(&entry, "win", 1, 1),
                    cairn_fleet::queue::ClaimVerdict::Granted
                ));
            }
            self.queued.send(entry).unwrap();
            let (no_verdict, cancelled) = tokio::select! {
                delivery = rx => {
                    let Err(CoalescedWaitError::Cancelled(cause)) = delivery.unwrap() else {
                        panic!("a queued run can only be withdrawn here");
                    };
                    let no_verdict = ManualCheckNoVerdict {
                        kind: CheckFailureKind::Cancelled.as_str().into(),
                        after_failures: None,
                        cause: cause.sentence(),
                    };
                    (Some(no_verdict), Some(cause))
                }
                () = self.finish.notified() => (None, None),
            };
            Ok(cairn_checks::host::LaneResult {
                observation_id: None,
                no_verdict,
                left_running: None,
                cancelled,
                consumer_guard: None,
                exit_code: Some(0),
                not_recorded: None,
            })
        })
    }
}

async fn newer_tip_during(claimed: bool) {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    let host = orch.checks_host();
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let mut first = tip("p", "t1");
    first.repository = root.path().join("absent-repo");
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    let slots = &orch.main_cadence;
    assert!(slots.lock().unwrap().offer(&lane, &first, backstop, 1));
    let (queued, started) = tokio::sync::oneshot::channel();
    let finish = Arc::new(tokio::sync::Notify::new());
    let sealed = seal_lane(
        &orch,
        db.clone(),
        CheckContractSnapshot::for_cadence_test(&orch, "windows"),
    );
    let contract = Box::new(QueuedLane {
        facts: sealed.facts().clone(),
        fleet: orch.fleet.clone(),
        claimed,
        queued,
        finish: finish.clone(),
    });
    let context = first.context(backstop);
    let attempt = attempt_lane(&host, db.clone(), &context, &lane, Ok(contract));
    tokio::pin!(attempt);
    let entry = tokio::select! {
        _ = &mut attempt => panic!("the run is still pending"),
        entry = started => entry.unwrap(),
    };
    for newer in ["t2", "t3"] {
        slots
            .lock()
            .unwrap()
            .offer(&lane, &tip("p", newer), Trigger::Merge, 2);
    }
    if claimed {
        assert!(
            tokio::time::timeout(Duration::from_millis(250), &mut attempt)
                .await
                .is_err(),
            "a claimed run keeps going"
        );
        assert!(orch.fleet.queue.state_of(&entry).is_some());
        assert_eq!(
            slots.lock().unwrap().in_flight("p").unwrap().lanes[0].commit,
            "t1"
        );
        finish.notify_one();
    }
    let attempt = tokio::time::timeout(Duration::from_secs(30), attempt)
        .await
        .expect("the run ends");
    let LaneAttempt::Verdict(verdict, _) = attempt else {
        panic!("the run was dispatched");
    };
    assert_eq!(
        matches!(
            verdict,
            cairn_checks::main_report::CadenceVerdict::Withdrawn { .. }
        ),
        !claimed
    );
    assert_eq!(orch.fleet.queue.state_of(&entry).is_some(), claimed);
    let (reason, successor) = slots
        .lock()
        .unwrap()
        .lane_finished("p", &lane, 3)
        .expect("one successor");
    assert_eq!(successor.commit, "t3");
    assert_eq!(
        reason,
        Reason {
            trigger: Trigger::Merge,
            independent: !claimed
        },
        "a withdrawn run hands on what it owed"
    );
    assert_eq!(slots.lock().unwrap().lane_finished("p", &lane, 4), None);
}

#[tokio::test]
async fn a_queued_run_is_withdrawn_for_the_newest_tip() {
    newer_tip_during(false).await;
}

#[tokio::test]
async fn a_claimed_run_finishes_before_the_newest_tip_runs() {
    newer_tip_during(true).await;
}

#[derive(Clone, Copy, Debug)]
enum Landing {
    HistoricalQueue,
    MainRun,
    Review,
    Manual,
}

#[derive(Debug, PartialEq, Eq)]
enum Decision {
    Covered(String),
    Deferred,
    Ran,
}

async fn seed(db: &LocalDb, landing: Landing) {
    match landing {
        Landing::HistoricalQueue => {
            keyed_row(db, "mq", "tip", RETIRED_CANDIDATE_CADENCE, "full").await
        }
        Landing::MainRun => keyed_row(db, "main-run", "tip", "main", "full").await,
        Landing::Review => keyed_row(db, "review-run", "tip", "review", "full").await,
        Landing::Manual => keyed_row(db, "manual-run", "tip", "manual", "full").await,
    }
}

async fn decide(orch: &Orchestrator, db: &Arc<LocalDb>, root: &Path, reason: Reason) -> Decision {
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let mut tip = tip("p", "tip");
    tip.repository = root.join("absent-repo");
    let context = tip.context(reason);
    let attempt = tokio::time::timeout(
        Duration::from_secs(60),
        attempt_lane(
            &orch.checks_host(),
            db.clone(),
            &context,
            &lane,
            Ok(seal_lane(
                orch,
                db.clone(),
                CheckContractSnapshot::for_cadence_test(orch, "windows"),
            )),
        ),
    )
    .await
    .expect("a miss settles without capacity");
    let dispatched = dispatched::take(orch);
    match attempt {
        LaneAttempt::Covered(row) => {
            assert_eq!(row.commit, "tip", "{reason:?}");
            assert_eq!(dispatched, Vec::new(), "{reason:?}: covered");
            Decision::Covered(row.id)
        }
        LaneAttempt::CoolingDown { .. } => panic!("fixture has no cooldown"),
        LaneAttempt::Deferred => {
            assert_eq!(dispatched, Vec::new(), "{reason:?}: deferred");
            Decision::Deferred
        }
        LaneAttempt::Verdict(verdict, attempted) => {
            assert_eq!(attempted.inputs.as_deref(), Some("inputs"), "{reason:?}");
            assert!(!verdict.is_complete() && verdict.row().is_none());
            assert_eq!(
                dispatched,
                vec![dispatched::Dispatched {
                    consumer: "main_cadence",
                    purpose: cairn_fleet::purpose::PurposeKey::main_cadence(
                        "p",
                        &lane.check,
                        &lane.platform
                    )
                    .to_string(),
                    whole_suite: true,
                    retry: true,
                    inputs: "inputs".into(),
                }],
                "{reason:?}"
            );
            Decision::Ran
        }
    }
}

#[tokio::test]
async fn cadence_ignores_historical_queue_rows_and_independent_pass_requires_main() {
    use Decision::{Covered, Ran};
    let merge = Reason::from(Trigger::Merge);
    let backstop = Reason::from(Trigger::ScheduledBackstop);
    let absorbed = Reason {
        trigger: Trigger::Merge,
        independent: true,
    };
    let covered = |id: &str| Covered(id.to_string());
    for (landing, ordinary) in [
        (Landing::HistoricalQueue, Ran),
        (Landing::MainRun, covered("main-run")),
        (Landing::Review, covered("review-run")),
        (Landing::Manual, covered("manual-run")),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = notifying_orchestrator(&root).await;
        seed(&db, landing).await;
        let independent = match landing {
            Landing::MainRun => covered("main-run"),
            _ => Ran,
        };
        assert_eq!(
            decide(&orch, &db, root.path(), merge).await,
            ordinary,
            "{landing:?}: merge"
        );
        for reason in [backstop, absorbed] {
            assert_eq!(
                decide(&orch, &db, root.path(), reason).await,
                independent,
                "{landing:?}: {reason:?}"
            );
        }
    }
}

#[tokio::test]
async fn main_cadence_reports_unknown_executor_name_without_an_incident_or_verdict() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    orch.fleet
        .declare_enrolled_remote("win", "win", "windows", "x86_64");
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let tip = tip("p", "tip");
    let context = tip.context(Trigger::Startup);
    run_resolved_lane(
        &orch.checks_host(),
        db.clone(),
        &context,
        &lane,
        Ok(seal_lane(
            &orch,
            db.clone(),
            CheckContractSnapshot::for_cadence_test_with_pin(&orch, "windows", Some("old-win")),
        )),
    )
    .await;
    let outcomes = last_outcomes(&orch.checks_host(), "p");
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0]
        .summary
        .starts_with("Configuration error: Unknown executor.name 'old-win'"));
    assert!(outcomes[0].summary.contains("win"));
    assert!(outcomes[0].row.is_none());
    for table in [
        "check_result_observations",
        "main_incident_sources",
        "main_incidents",
    ] {
        assert_eq!(
            db.query_one(format!("SELECT COUNT(*) FROM {table}"), (), |r| r.i64(0))
                .await
                .unwrap(),
            0,
            "{table}",
        );
    }
}

#[tokio::test]
async fn a_lane_death_files_at_once_and_its_bout_still_names_it() {
    let root = tempfile::tempdir().unwrap();
    let (orch, db) = notifying_orchestrator(&root).await;
    db.execute_script(
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
           VALUES('thread-run','p','thread-job','live',1,1);",
    )
    .await
    .unwrap();
    let lane = CadenceLane {
        platform: "windows".into(),
        ..linux_lane()
    };
    let mut tip = tip("p", "tip");
    tip.repository = root.path().join("absent-repo");
    let context = tip.context(Trigger::Merge);
    assert!(orch
        .main_cadence
        .lock()
        .unwrap()
        .offer(&lane, &tip, Trigger::Merge, 1));
    run_resolved_lane(
        &orch.checks_host(),
        db.clone(),
        &context,
        &lane,
        Ok(seal_lane(
            &orch,
            db.clone(),
            CheckContractSnapshot::for_cadence_test(&orch, "windows"),
        )),
    )
    .await;
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM main_incidents", (), |r| r.i64(0))
            .await
            .unwrap(),
        1,
        "the death's incident is filed before its bout settles"
    );
    let directs = || {
        let db = &db;
        async move {
            db.query_all(
                "SELECT content, urgency FROM messages WHERE channel_type='direct'
                   AND sender_name='main cadence' ORDER BY rowid",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
        }
    };
    let before = directs().await;
    assert!(before
        .iter()
        .all(|(content, _)| !content.starts_with("**Main cadence · bout")));
    orch.main_cadence
        .lock()
        .unwrap()
        .lane_finished("p", &lane, 2);
    deliver_bouts(&orch.checks_host(), "p").await;
    let after = directs().await;
    let bouts: Vec<_> = after
        .iter()
        .filter(|(content, _)| content.starts_with("**Main cadence · bout at `tip`**"))
        .collect();
    assert_eq!(bouts.len(), 1, "{after:#?}");
    let (content, urgency) = bouts[0];
    assert!(
        content.contains("- rust-tests · windows · `tip`: death — "),
        "{content}"
    );
    let posted_in_full = before
        .iter()
        .any(|(content, _)| content.contains("MAIN CADENCE DID NOT COMPLETE"));
    assert_eq!(
        urgency.as_deref() == Some("passive"),
        posted_in_full,
        "{content}"
    );
}
