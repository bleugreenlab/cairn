use super::*;
#[cfg(test)]
use cairn_core_base::storage::{check_lane_adoptions as store, LocalDb};

#[cfg(test)]
pub(crate) trait CheckAdoptionsFleetInternal {
    #[cfg(test)]
    fn remove_machine_for_check_adoption_test(&self, executor_id: &str, evidence: &str);
}

#[cfg(test)]
impl CheckAdoptionsFleetInternal for Fleet {
    #[cfg(test)]
    fn remove_machine_for_check_adoption_test(&self, executor_id: &str, evidence: &str) {
        self.settle_purpose_debts_for_lost_machine(executor_id, evidence);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    fn claim(consumer: &str, state: &str) -> store::Claim {
        store::Claim {
            executor_protocol_version: None,
            request_id: "remote-request".into(),
            attempt_id: "remote-attempt".into(),
            project_id: "project".into(),
            check_names: vec!["rust-tests".into()],
            platform: "linux".into(),
            commit_sha: "original-commit".into(),
            input_hashes: vec!["original-input".into()],
            recording_plans: vec![serde_json::json!({"fixture": true})],
            consumer: consumer.into(),
            consumer_ref: cairn_fleet::purpose::PurposeKey::main_cadence(
                "project",
                "rust-tests",
                "linux",
            )
            .to_string(),
            executor_id: "remote-check".into(),
            machine: "remote-check".into(),
            granted_at_ms: 10,
            state: state.into(),
            stopped_at_ms: (state == "awaiting_adoption").then_some(20),
            evidence: None,
            observation_id: None,
            updated_ms: 10,
        }
    }

    fn identity(claim: &store::Claim) -> RequestIdentity {
        (claim.request_id.clone(), claim.attempt_id.clone())
    }

    async fn fixture(
        claim: store::Claim,
    ) -> (
        Fleet,
        Arc<LocalDb>,
        mpsc::UnboundedReceiver<ExecutorMessage>,
    ) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("fleet-check-adoption").await);
        let consumers: Vec<_> = claim
            .check_names
            .iter()
            .enumerate()
            .map(|(item_index, check_name)| store::Waiter {
                request_id: claim.request_id.clone(),
                attempt_id: claim.attempt_id.clone(),
                check_name: check_name.clone(),
                item_index,
                consumer: claim.consumer.clone(),
                consumer_ref: claim.consumer_ref.clone(),
                state: "running".into(),
                observation_id: None,
                evidence: None,
                updated_ms: 10,
            })
            .collect();
        store::insert_grant(&db, &claim, &consumers).await.unwrap();
        let fleet = crate::fleet::open_test_fleet();
        fleet.attach_purpose_debt_journal(db.clone());
        fleet.await_restart_adoptions_loaded().await;
        let remote = fleet.attach_unreported_machine_for_test(&claim.executor_id);
        (fleet, db, remote)
    }

    async fn live_fixture(
        claim: &store::Claim,
        direct: bool,
    ) -> (
        Fleet,
        Arc<LocalDb>,
        mpsc::UnboundedReceiver<ExecutorMessage>,
    ) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db("live-check-adoption").await);
        let fleet = crate::fleet::open_test_fleet();
        fleet.attach_purpose_debt_journal(db.clone());
        fleet.await_restart_adoptions_loaded().await;
        let remote = fleet.attach_unreported_machine_for_test(&claim.executor_id);
        let key = identity(claim);
        fleet.register_check_claim(key.clone(), claim.clone());
        if direct {
            fleet.register_direct_check(key.clone());
        }
        let selected = {
            let connections = fleet.lock_connections();
            let connection = &connections[&claim.executor_id];
            SelectedExecutor {
                executor_id: claim.executor_id.clone(),
                device_id: connection.identity.device_id.clone(),
                generation: connection.generation,
                capacity_revision: connection.capacity_revision,
                sender: connection.sender.clone(),
                colocated: false,
                capabilities: connection.advertisement.capabilities.clone(),
                peer_protocol: connection.peer_protocol,
            }
        };
        fleet
            .claim_check_at_grant(&key, &selected, claim.granted_at_ms as u64)
            .await;
        assert!(fleet.check_claim(&key).is_some());
        (fleet, db, remote)
    }

    fn outcome(claim: &store::Claim) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: claim.request_id.clone(),
            attempt_id: claim.attempt_id.clone(),
        }
    }

    fn send_result(fleet: &Fleet, claim: &store::Claim) {
        fleet.handle_executor_message(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            ExecutorMessage::Result {
                request_id: claim.request_id.clone(),
                attempt_id: claim.attempt_id.clone(),
                outcome: outcome(claim),
            },
        );
    }

    fn account(fleet: &Fleet, claim: &store::Claim, listed: bool) {
        let mut snapshot = FleetSnapshot::default();
        if listed {
            snapshot
                .granted_attempts
                .push(cairn_common::executor_protocol::GrantedAttempt {
                    request_id: claim.request_id.clone(),
                    attempt_id: claim.attempt_id.clone(),
                });
        }
        fleet.settle_purpose_debts_from_account(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            true,
            &snapshot,
        );
    }

    fn take_frames(remote: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> Vec<ExecutorMessage> {
        let mut frames = Vec::new();
        while let Ok(frame) = remote.try_recv() {
            frames.push(frame);
        }
        frames
    }

    async fn record_and_deliver(fleet: &Fleet, db: &LocalDb, claim: &store::Claim) {
        let key = identity(claim);
        fleet
            .record_check_claim_observation(&key, "rust-tests", "observation")
            .await
            .unwrap();
        let waiter = store::waiters(db, &key.0, &key.1).await.unwrap().remove(0);
        assert_eq!(waiter.state, "recorded");
        fleet
            .deliver_check_waiter(&waiter, "observation")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_requested_lane_printing_under_the_previous_runners_context_records_its_verdict() {
        use cairn_common::executor_protocol::{RunnerCallback, RunnerCallbackResult};
        let temp = tempfile::tempdir().unwrap();
        let orch = super::super::tests::test_orchestrator(temp.path()).await;
        let claim = claim("requested", "running");
        let (fleet, db, mut remote) = fixture(claim.clone()).await;
        let key = identity(&claim);
        assert_eq!(
            fleet.adoption_owner(&key),
            Some(AdoptionOwner::CheckRequest)
        );
        account(&fleet, &claim, true);

        assert_eq!(
            fleet
                .handle_runner_callback(
                    &orch,
                    RunnerCallback::ProcessEvent {
                        runner_context_id: "issued-by-the-previous-runner".into(),
                        stream_id: "rust-tests".into(),
                        payload: "test result: ok. 412 passed".into(),
                        frame: None,
                    },
                )
                .await,
            RunnerCallbackResult::Completed,
            "output under a context this runner never issued is taken, not refused"
        );

        let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &claim.executor_id));
        tokio::select! { biased; _ = &mut binding => panic!("the lane is still running"), _ = std::future::ready(()) => {} }
        let verdict = CellOutcome::Completed {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            exit_code: Some(0),
            output: "test result: ok. 412 passed".into(),
            timed_out: false,
            metadata: fleet.execution_meta_for_test(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        };
        fleet.handle_executor_message(
            &claim.executor_id,
            fleet.link_generation(&claim.executor_id).unwrap(),
            ExecutorMessage::Result {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                outcome: verdict,
            },
        );
        let CellOutcome::Completed { exit_code, .. } = binding.await.outcome else {
            panic!("the adopted lane reports its own exit");
        };
        assert_eq!(exit_code, Some(0));
        assert!(!take_frames(&mut remote)
            .iter()
            .any(|f| matches!(f, ExecutorMessage::Cancel { .. })));

        record_and_deliver(&fleet, &db, &claim).await;
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
    }

    #[tokio::test]
    async fn remote_check_adoption_shutdown_guard_preserves_only_adoptable_remote_work() {
        for consumer in ["main_cadence", "turn_end"] {
            let preserved = consumer != "turn_end";
            let claim = claim(consumer, "running");
            let (fleet, _db, mut remote) = fixture(claim.clone()).await;
            let key = identity(&claim);
            let generation = fleet.link_generation(&claim.executor_id).unwrap();
            let mut request = fleet.cell_request_for_test(&claim.request_id);
            request.attempt_id = claim.attempt_id.clone();
            request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
            let (entry_id, _receiver) = fleet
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
                &claim.executor_id,
                &claim.machine,
                generation,
                unix_time_ms()
            ));
            assert_eq!(
                fleet
                    .queue
                    .claim(&entry_id, &claim.executor_id, generation, unix_time_ms()),
                queue::ClaimVerdict::Granted
            );
            fleet.runner_stop.begin(50);
            drop(EntryDropGuard {
                runtime: &fleet,
                host: &FleetHooks(&fleet),
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
                entry_id,
                granted_to: Some(claim.executor_id.clone()),
                cause: Some(WithdrawalCause::RunnerStopped(50)),
                armed: true,
            });
            assert_eq!(
                take_frames(&mut remote)
                    .iter()
                    .any(|f| matches!(f, ExecutorMessage::Cancel { .. })),
                !preserved,
                "{consumer}"
            );
            assert_eq!(
                fleet.left_running_attempt(&key).is_some(),
                preserved,
                "{consumer}"
            );
        }
    }

    #[tokio::test]
    async fn a_cancel_taken_back_for_adoption_leaves_the_run_joinable() {
        for stopping in [false, true] {
            let claim = claim("main_cadence", "running");
            let (fleet, _db, _remote) = fixture(claim.clone()).await;
            let leader = identity(&claim);
            let result = CheckResultIdentity {
                project_id: claim.project_id.clone(),
                check_name: "rust-tests".into(),
                input_hash: "original-input".into(),
            };
            let subscriber = || CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter: oneshot::channel().0,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            };
            let admit = |identity: &RequestIdentity| {
                fleet.in_flight.lock().unwrap().admit(
                    result.clone(),
                    &PlacementDemand::default(),
                    identity,
                    identity.clone(),
                    subscriber(),
                )
            };
            assert!(admit(&leader).1);
            if stopping {
                fleet.runner_stop.begin(50);
            }
            fleet.detach_coalesced_subscriber(&leader, None);
            let (joined, opened) = admit(&("late".into(), "late-attempt".into()));
            assert_eq!(opened, !stopping);
            assert_eq!(joined.leader == leader, stopping);
        }
    }

    #[tokio::test]
    async fn live_consumer_guard_withdraws_before_result_and_after_recording_without_pinning_siblings(
    ) {
        for before_result in [true, false] {
            let mut physical = claim("requested", "running");
            physical.consumer_ref = "caller-a".into();
            let (fleet, db, mut remote) = live_fixture(&physical, false).await;
            let key = identity(&physical);
            let mut sibling = physical.clone();
            sibling.consumer_ref = "caller-b".into();
            {
                let gate = fleet.check_adoption_mutation();
                let _mutation = gate.lock().await;
                fleet
                    .register_check_join_locked(&key, "rust-tests", &sibling)
                    .await
                    .unwrap();
            }
            let a = ("subscriber-a".into(), "attempt-a".into());
            let b = ("subscriber-b".into(), "attempt-b".into());
            fleet.track_check_consumer(a.clone(), key.clone(), "rust-tests", &physical);
            fleet.track_check_consumer(b.clone(), key.clone(), "rust-tests", &sibling);
            let (a_tx, a_rx) = oneshot::channel();
            let (b_tx, b_rx) = oneshot::channel();
            let coalescing = CoalescingKey::new(
                CheckResultIdentity {
                    project_id: physical.project_id.clone(),
                    check_name: "rust-tests".into(),
                    input_hash: "original-input".into(),
                },
                key.clone(),
            );
            fleet.in_flight.lock().unwrap().open(
                coalescing.clone(),
                PlacementDemand::default(),
                HashMap::from([
                    (
                        a.clone(),
                        CoalescedSubscriber {
                            check_seat: None,
                            manual_request_id: None,
                            waiter: a_tx,
                            priority: CellPriority::ReviewCheck,
                            requesting_job_id: None,
                            seat: cairn_fleet::seat::Seat::Ordinary,
                        },
                    ),
                    (
                        b.clone(),
                        CoalescedSubscriber {
                            check_seat: None,
                            manual_request_id: None,
                            waiter: b_tx,
                            priority: CellPriority::ReviewCheck,
                            requesting_job_id: None,
                            seat: cairn_fleet::seat::Seat::Ordinary,
                        },
                    ),
                ]),
            );
            fleet.defer_result_acknowledgements(&key.0);
            fleet.acknowledge_settled_result(&physical.executor_id, &key);
            if before_result {
                fleet.detach_coalesced_subscriber(&b, None);
                tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
                        if consumers.iter().any(|waiter| {
                            waiter.consumer_ref == "caller-b" && waiter.state == "cancelled"
                        }) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            fleet.complete_coalesced_for_leader(&coalescing, outcome(&physical));
            let a_delivery = a_rx.await.unwrap().unwrap();
            let b_delivery = if before_result {
                None
            } else {
                Some(b_rx.await.unwrap().unwrap())
            };
            let a_guard = a_delivery.publication.consumer_guard().unwrap();
            fleet
                .record_check_claim_observation(&key, "rust-tests", "observation")
                .await
                .unwrap();
            a_guard.deliver("observation").await.unwrap();
            if !before_result {
                assert!(!take_frames(&mut remote)
                    .iter()
                    .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
                drop(b_delivery);
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let row = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
                    if row.state == "recorded" {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let consumers = store::waiters(&db, &key.0, &key.1).await.unwrap();
            let b = consumers
                .iter()
                .find(|waiter| waiter.consumer_ref == "caller-b")
                .unwrap();
            assert_eq!(
                b.state,
                if before_result {
                    "cancelled"
                } else {
                    "recorded_undelivered"
                }
            );
            if !before_result {
                assert_eq!(b.observation_id.as_deref(), Some("observation"));
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Some(frame @ ExecutorMessage::ResultAck { .. }) = remote.recv().await {
                        break frame;
                    }
                }
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn fleet_loss_requires_durable_cadence_interruption_before_release_and_retries_original_evidence(
    ) {
        use cairn_core_base::storage::RowExt;
        for cause in ["omitted", "removed", "overlap"] {
            let mut source = claim("main_cadence", "running");
            source.updated_ms = 17;
            source.stopped_at_ms = (cause != "removed").then_some(13);
            let key = identity(&source);
            let (fleet, db, mut remote) = fixture(source.clone()).await;
            let mut retries = fleet.direct_settlement_retries_for_test();
            db.execute_script(
                "CREATE TRIGGER reject_fleet_interruption BEFORE INSERT ON main_cadence_interruptions
                 BEGIN SELECT RAISE(ABORT,'reject fleet interruption'); END;
                 CREATE TRIGGER require_fleet_interruption BEFORE UPDATE OF state ON check_lane_adoptions
                 WHEN NEW.state='lost' BEGIN
                   SELECT RAISE(ABORT,'lost before interruption') WHERE NOT EXISTS
                     (SELECT 1 FROM main_cadence_interruptions WHERE project_id=NEW.project_id
                      AND check_name='rust-tests' AND platform=NEW.platform AND commit_sha=NEW.commit_sha
                      AND stopped_at=COALESCE(NEW.stopped_at_ms,17));
                 END;"
            ).await.unwrap();
            let mut binding = Box::pin(fleet.bind_adopted(key.clone(), &source.executor_id));
            tokio::select! { biased; _ = &mut binding => panic!("no loss evidence yet"), _ = std::future::ready(()) => {} }
            assert!(fleet.has_pending_adopted_binder(&key));
            match cause {
                "omitted" => account(&fleet, &source, false),
                "removed" => fleet.settle_purpose_debts_for_lost_machine(
                    &source.executor_id,
                    "enrollment removed",
                ),
                "overlap" => {
                    fleet
                        .authorize_purpose_overlap(
                            &cairn_fleet::purpose::PurposeKey::from_persisted(
                                source.consumer_ref.clone(),
                            ),
                            &key,
                            Some(&source.executor_id),
                            "operator",
                        )
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let (retried, original_evidence) =
                tokio::time::timeout(Duration::from_secs(10), retries.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(retried, key);
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "running"
            );
            assert!(fleet.check_claim(&key).is_some());
            assert!(fleet.has_pending_adopted_binder(&key));
            assert_eq!(fleet.purpose_debts().len(), 1);
            assert!(!take_frames(&mut remote).iter().any(|frame| matches!(
                frame,
                ExecutorMessage::Cancel { .. } | ExecutorMessage::ResultAck { .. }
            )));
            tokio::select! { biased; _ = &mut binding => panic!("failed interruption must not release the binder"), _ = std::future::ready(()) => {} }
            db.execute_script("DROP TRIGGER reject_fleet_interruption;")
                .await
                .unwrap();
            let executed = tokio::time::timeout(Duration::from_secs(15), binding)
                .await
                .unwrap();
            assert!(matches!(executed.outcome, CellOutcome::Unavailable { .. }));
            let lost = store::lookup(&db, &key.0, &key.1).await.unwrap().unwrap();
            assert_eq!(lost.state, "lost");
            assert_eq!(lost.evidence.as_deref(), Some(original_evidence.as_str()));
            assert!(fleet.purpose_debts().is_empty());
            assert!(fleet.check_claim(&key).is_none());
            let interruptions = db.query_all(
                "SELECT project_id,check_name,platform,commit_sha,stopped_at FROM main_cadence_interruptions",
                (), |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?, row.i64(4)?)),
            ).await.unwrap();
            assert_eq!(
                interruptions,
                vec![(
                    source.project_id,
                    "rust-tests".into(),
                    source.platform,
                    source.commit_sha,
                    source.stopped_at_ms.unwrap_or(source.updated_ms)
                )],
                "loss before the boot scan must leave one canonical durable repair citation"
            );
            assert_eq!(
                store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state,
                "lost"
            );
        }
    }

    #[tokio::test]
    async fn sole_manual_consumer_abort_before_result_settles_before_exactly_one_ack() {
        sole_manual_abandonment(false, false, false).await;
    }

    #[tokio::test]
    async fn sole_manual_consumer_abort_after_result_settles_before_exactly_one_ack() {
        sole_manual_abandonment(true, false, false).await;
    }

    #[tokio::test]
    async fn sole_manual_consumer_terminal_settlement_retries_store_failure() {
        sole_manual_abandonment(false, true, false).await;
    }

    #[tokio::test]
    async fn late_consumer_is_offered_its_own_run_once_the_abandoned_claim_settles() {
        sole_manual_abandonment(false, false, true).await;
    }

    async fn sole_manual_abandonment(result_first: bool, reject_settlement: bool, late_join: bool) {
        use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};
        use cairn_core_base::storage::SearchIndex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let home = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("runner.db"))
                .await
                .unwrap(),
        );
        let search = Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        orch.fleet.await_restart_adoptions_loaded().await;
        let mut physical = claim("requested", "template");
        physical.project_id = "p".into();
        physical.consumer_ref = "sole-manual".into();
        let key = identity(&physical);
        let mut remote = orch
            .fleet
            .attach_reported_machine_for_test(&physical.executor_id, &[]);
        orch.fleet
            .register_check_claim(key.clone(), physical.clone());
        let mut request = orch.fleet.cell_request_for_test(&key.0);
        request.attempt_id = key.1.clone();
        request.project_id = physical.project_id.clone();
        request.base_commit = physical.commit_sha.clone();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: physical.project_id.clone(),
        };
        request.pinned_executor_id = Some(physical.executor_id.clone());
        request.placement_work_class = PlacementWorkClass::ReviewChecks;
        request.wait_horizon_unix_ms = u64::MAX;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: CheckResultIdentity {
                project_id: physical.project_id.clone(),
                check_name: "rust-tests".into(),
                input_hash: "original-input".into(),
            },
            process: ProcessBatchItem {
                verdict_target: None,
                files: Vec::new(),
                stop_grace_ms: None,
                stated_admission: None,
                header: "rust-tests".into(),
                stream_id: "sole-manual:0".into(),
                execution: ProcessBatchExecution::NativeShell,
                program: String::new(),
                args: vec!["echo check".into()],
                env: vec![],
                stdin: None,
                timeout_ms: 1000,
                command_resource_identity: None,
                verdict_environment_names: vec![],
                silence_bound_ms: 0,
                sandbox_mode: None,
                environment: Default::default(),
            },
        };
        let follower_request = request.clone();
        let follower_item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: item.result_identity.clone(),
            process: item.process.clone(),
        };
        let (delivered, mut delivery_seen) = oneshot::channel();
        let submitting = orch.clone();
        let caller = cairn_common::task::spawn(async move {
            let delivery = submitting
                .fleet
                .submit_pure_verdict_check(
                    &submitting,
                    request,
                    item,
                    None,
                    None,
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await;
            let outcomes = format!("{:?}", delivery.as_ref().map(|delivery| &delivery.outcome));
            let _ = delivered.send(outcomes.clone());
            assert!(delivery.is_ok(), "submission outcome: {outcomes}");
            std::future::pending::<()>().await;
            drop(delivery);
        });
        let entry_id = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::select! {
                    frame = remote.recv() => if let Some(ExecutorMessage::Offer { entry_id, .. }) = frame { break entry_id; },
                    outcomes = &mut delivery_seen => panic!("submission ended before Offer: {outcomes:?}"),
                }
            }
        }).await.unwrap();
        let generation = orch.fleet.link_generation(&physical.executor_id).unwrap();
        orch.fleet.handle_executor_message(
            &physical.executor_id,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                }) = remote.recv().await
                {
                    assert_eq!((request.request_id, request.attempt_id), key);
                    assert_eq!(batch.items.len(), 1);
                    break;
                }
            }
        })
        .await
        .unwrap();
        let initial = store::waiters(&db, &key.0, &key.1).await.unwrap();
        assert_eq!(
            initial.len(),
            1,
            "no other recorder may mask the sole-consumer case"
        );
        assert_eq!(initial[0].consumer, "requested");
        let ack_count = Arc::new(AtomicUsize::new(0));
        let probe_count = ack_count.clone();
        let probe_db = db.clone();
        let probe_key = key.clone();
        orch.fleet
            .set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
                assert_eq!(
                    (request, attempt),
                    (probe_key.0.as_str(), probe_key.1.as_str())
                );
                cairn_core_base::storage::run_db_blocking(|| async {
                    let claim = store::lookup(&probe_db, request, attempt)
                        .await
                        .map_err(|e| e.to_string())?
                        .unwrap();
                    assert_eq!(claim.state, "cancelled");
                    let consumers = store::waiters(&probe_db, request, attempt)
                        .await
                        .map_err(|e| e.to_string())?;
                    assert_eq!(consumers.len(), 1);
                    assert_eq!(consumers[0].state, "cancelled");
                    assert!(consumers[0].observation_id.is_none());
                    Ok(())
                })
                .unwrap();
                probe_count.fetch_add(1, Ordering::SeqCst);
            }));
        if result_first {
            send_result(&orch.fleet, &physical);
            tokio::time::timeout(Duration::from_secs(10), &mut delivery_seen)
                .await
                .unwrap()
                .unwrap();
        }
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if store::waiters(&db, &key.0, &key.1).await.unwrap()[0].state == "cancelled" {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let follower = if late_join {
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running",
                "withdrawal cannot settle a claim whose machine has not reported"
            );
            let mut source = physical.clone();
            source.request_id = "late-request".into();
            source.attempt_id = "late-attempt".into();
            source.consumer_ref = "late-manual".into();
            orch.fleet
                .register_check_claim(identity(&source), source.clone());
            let late = identity(&source);
            let mut request = follower_request;
            request.request_id = source.request_id;
            request.attempt_id = source.attempt_id;
            let joining = orch.clone();
            let task = cairn_common::task::spawn(async move {
                joining
                    .fleet
                    .submit_pure_verdict_check(
                        &joining,
                        request,
                        follower_item,
                        None,
                        None,
                        cairn_fleet::seat::CheckSeat::Ordinary,
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(10), async {
                while !orch.fleet.in_flight.lock().unwrap().holds_leader(&late) {
                    assert!(
                        !task.is_finished(),
                        "the late request waits behind the abandoned execution"
                    );
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            Some(task)
        } else {
            None
        };
        let mut retries = orch.fleet.direct_settlement_retries_for_test();
        if reject_settlement {
            db.execute_script("CREATE TRIGGER reject_abandoned_terminal BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'reject abandoned terminal'); END;").await.unwrap();
        }
        if !result_first {
            send_result(&orch.fleet, &physical);
        }
        if reject_settlement {
            let (retried, evidence) = tokio::time::timeout(Duration::from_secs(10), retries.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(retried, key);
            assert!(evidence.contains("no live consumer"));
            assert_eq!(ack_count.load(Ordering::SeqCst), 0);
            assert_eq!(
                store::lookup(&db, &key.0, &key.1)
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "running"
            );
            db.execute_script("DROP TRIGGER reject_abandoned_terminal;")
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(15), async {
            let (mut acknowledged, mut offered) = (false, !late_join);
            while !(acknowledged && offered) {
                match remote.recv().await {
                    Some(ExecutorMessage::ResultAck {
                        request_id,
                        attempt_id,
                    }) => {
                        assert_eq!((request_id, attempt_id), key);
                        acknowledged = true;
                    }
                    Some(ExecutorMessage::Offer { summary, .. }) => {
                        assert_eq!(summary.request_id, "late-request");
                        offered = true;
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        if let Some(follower) = follower {
            follower.abort();
        }
        assert_eq!(ack_count.load(Ordering::SeqCst), 1);
        assert!(!take_frames(&mut remote).iter().any(|f| matches!(
            f,
            ExecutorMessage::ResultAck { .. }
                | ExecutorMessage::Granted { .. }
                | ExecutorMessage::Offer { .. }
        )));
        assert!(orch.fleet.check_claim(&key).is_none());
    }

    #[tokio::test]
    async fn retained_check_result_releases_update_only_after_durable_settlement_and_ack() {
        let source = claim("write", "running");
        let key = identity(&source);
        let (fleet, db, mut remote) = live_fixture(&source, true).await;
        let now = super::super::unix_time_ms() - super::super::rollout::UNMEASURED_HOLD_MS;
        {
            let mut connections = fleet.lock_connections();
            let entry = connections.get_mut(&source.executor_id).unwrap();
            entry.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
            entry.executor_build_id = Some("old".into());
            entry.snapshots_received = 2;
            fleet.executor_artifact_builds.lock().unwrap().insert(
                cairn_fleet::rollout_runtime::executor_artifact_target(entry)
                    .unwrap()
                    .into(),
                super::super::rollout::ArtifactBuild::Resolved("new".into()),
            );
        }
        let advance = |at| fleet.advance_self_update_rollout(at, |_| Ok(())).unwrap();
        let generation = fleet.link_generation(&source.executor_id).unwrap();
        fleet.apply_executor_snapshot(
            &source.executor_id,
            generation,
            FleetSnapshot {
                granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                }],
                ..FleetSnapshot::default()
            },
            Default::default(),
        );
        advance(now);
        {
            let entry = fleet.lock_connections()[&source.executor_id].clone();
            let candidate = super::super::rollout_candidate(&entry, now);
            let status = fleet
                .self_update
                .lock()
                .unwrap()
                .status(&candidate, &fleet.executor_artifact_builds.lock().unwrap())
                .unwrap();
            assert!(matches!(
                status.phase,
                cairn_common::executor_protocol::SelfUpdatePhase::Draining { .. }
            ));
        }
        send_result(&fleet, &source);
        fleet.apply_executor_snapshot(
            &source.executor_id,
            generation,
            FleetSnapshot::default(),
            Default::default(),
        );
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        advance(now + super::super::rollout::UNMEASURED_HOLD_MS);
        {
            let rollout = fleet.self_update.lock().unwrap();
            let entry = fleet
                .lock_connections()
                .get(&source.executor_id)
                .unwrap()
                .clone();
            let candidate = super::super::rollout_candidate(&entry, now);
            let status = rollout
                .status(&candidate, &fleet.executor_artifact_builds.lock().unwrap())
                .unwrap();
            assert!(matches!(
                status.phase,
                cairn_common::executor_protocol::SelfUpdatePhase::WaitingForSettlement {
                    ref blockers, ..
                } if blockers.len() == 1
            ));
        }
        assert!(take_frames(&mut remote).is_empty());
        record_and_deliver(&fleet, &db, &source).await;
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
        assert!(matches!(take_frames(&mut remote).as_slice(),
            [ExecutorMessage::ResultAck { request_id, attempt_id }]
                if (request_id, attempt_id) == (&key.0, &key.1)));
        assert!(fleet.check_claim(&key).is_none());
        for tick in 1..=4 {
            fleet.apply_executor_snapshot(
                &source.executor_id,
                fleet.link_generation(&source.executor_id).unwrap(),
                FleetSnapshot::default(),
                Default::default(),
            );
            advance(now + super::super::rollout::UNMEASURED_HOLD_MS + tick);
        }
        assert!(take_frames(&mut remote).iter().any(|frame|
            matches!(frame, ExecutorMessage::UpdateDirected { build_id, .. } if build_id == "new")));
    }

    #[tokio::test]
    async fn authoritative_same_generation_absence_releases_update_but_prestart_and_stale_do_not() {
        let source = claim("write", "running");
        let key = identity(&source);
        let (fleet, db, mut remote) = live_fixture(&source, true).await;
        let generation = fleet.link_generation(&source.executor_id).unwrap();
        let now = unix_time_ms() - super::super::rollout::UNMEASURED_HOLD_MS;
        {
            let mut connections = fleet.lock_connections();
            let entry = connections.get_mut(&source.executor_id).unwrap();
            entry.peer_protocol = cairn_common::executor_protocol::PeerProtocol::CURRENT;
            entry.executor_build_id = Some("old".into());
            entry.snapshots_received = 2;
            fleet.executor_artifact_builds.lock().unwrap().insert(
                cairn_fleet::rollout_runtime::executor_artifact_target(entry)
                    .unwrap()
                    .into(),
                super::super::rollout::ArtifactBuild::Resolved("new".into()),
            );
        }
        let advance = |at| fleet.advance_self_update_rollout(at, |_| Ok(())).unwrap();
        let apply = |generation, snapshot| {
            fleet.apply_executor_snapshot(
                &source.executor_id,
                generation,
                snapshot,
                ExecutorSubstrateReport::default(),
            );
        };
        advance(now);
        apply(generation, FleetSnapshot::default());
        apply(generation, FleetSnapshot::default());
        advance(now + super::super::rollout::UNMEASURED_HOLD_MS);
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        apply(
            generation,
            FleetSnapshot {
                granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                }],
                ..FleetSnapshot::default()
            },
        );
        fleet.handle_executor_message(
            &source.executor_id,
            generation,
            ExecutorMessage::SnapshotResponse {
                correlation_id: "stale-response".into(),
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(fleet.check_claim(&key).is_some());
        apply(generation.saturating_sub(1), FleetSnapshot::default());
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        apply(
            generation,
            FleetSnapshot {
                recent_completions: vec![cairn_fleet::testing::completion_of(&key)],
                ..FleetSnapshot::default()
            },
        );
        assert!(fleet.check_claim(&key).is_some());
        assert!(take_frames(&mut remote).is_empty());
        apply(generation, FleetSnapshot::default());
        tokio::time::timeout(Duration::from_secs(5), async {
            while fleet.check_claim(&key).is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("authoritative disappearance must settle without a reconnect");
        assert_eq!(
            store::lookup(&db, &key.0, &key.1)
                .await
                .unwrap()
                .unwrap()
                .state,
            "lost"
        );
        for tick in 1..=4 {
            apply(generation, FleetSnapshot::default());
            advance(now + super::super::rollout::UNMEASURED_HOLD_MS + tick);
        }
        assert!(take_frames(&mut remote).iter().any(|frame|
            matches!(frame, ExecutorMessage::UpdateDirected { build_id, .. } if build_id == "new")));
    }
}
