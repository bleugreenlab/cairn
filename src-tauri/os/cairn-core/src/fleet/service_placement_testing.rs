use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{
    ExecutorSelector, OwnerDeathPolicy, ResidencyFence, ResidencyFootprint,
    ResidentProcessEventKind, ResidentProcessStatus, ResidentProcessStream,
};
use cairn_fleet::service_placement::*;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        DeclineReason, ExecutorMessage, OfferSummary, ResidencyRuntimeConfig, LOCAL_EXECUTOR_NAME,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_exec::blocking::offload;
    use cairn_exec::{ExecutorRuntime, Fleet as ExecutorPool};
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;
    /// An orchestrator with a real executor runtime attached, standing in for
    /// the WebSocket link with the message pump the link would provide.
    ///
    /// Both callbacks are wired exactly as production wires them, so a one-shot
    /// run through this orchestrator meets the real executor's process
    /// supervision and the real runner's event admission. The pump handles each
    /// frame's synchronous pool work on the blocking pool, awaited in arrival
    /// order, as the executor's link-control worker does, so the executor's
    /// blocking guard sees what it sees in production. What it does not
    /// reproduce is the skew between an executor's two streams: in process,
    /// every callback is synchronous and in order.
    /// Tell this process's executor runtimes that their lineage callback socket
    /// is served, as the executor binary does once it binds one, and answer its
    /// path. Nothing listens there: a launch only needs to be named it. Set
    /// once per process, so a test that needs it runs in a process of its own.
    #[cfg(unix)]
    pub(crate) fn name_callback_socket() -> String {
        let path = PathBuf::from(format!("/tmp/cairn-test-cb-{}.sock", std::process::id()));
        cairn_exec::callback_roots::set_socket(path);
        cairn_exec::callback_roots::socket()
            .expect("the socket is named")
            .display()
            .to_string()
    }
    #[tokio::test]
    async fn resident_input_uses_the_started_process_generation() {
        let (orch, _config) = attached_orchestrator().await;
        let lease = acquire_service_lease(
            orch.residency_ports().clone(),
            ServiceIdentity {
                id: "axon/axon@local",
                label: "axon/axon on local",
            },
            named_executor(LOCAL_EXECUTOR_NAME),
            ResidencyFootprint {
                memory_bytes: 0,
                disk_growth_bytes: 0,
            },
            OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 10_000,
            },
            false,
        )
        .await
        .unwrap();
        let mut subscription = lease
            .start_resident(
                "facade",
                "facade",
                &ResidentLaunch::command(
                    "/bin/sh",
                    vec!["-c".into(), "read line; printf '%s' \"$line\"".into()],
                ),
            )
            .await
            .unwrap();

        lease
            .write_input("facade", b"generation-fenced\n")
            .await
            .unwrap();
        let mut stdout = Vec::new();
        while let Some(event) = subscription.recv().await {
            match event.event {
                ResidentProcessEventKind::Output {
                    stream: ResidentProcessStream::Stdout,
                    data,
                    ..
                } => stdout.extend(data),
                ResidentProcessEventKind::State {
                    status: ResidentProcessStatus::Exited { .. },
                } => break,
                _ => {}
            }
        }
        assert_eq!(stdout, b"generation-fenced");
        lease.release().await.unwrap();
    }
    async fn placed_watch(orch: &Orchestrator) -> (ServiceLease, ResidentSubscription) {
        let lease = acquire_service_lease(
            orch.residency_ports().clone(),
            ServiceIdentity {
                id: "channel-imessage",
                label: "iMessage channel",
            },
            named_executor(LOCAL_EXECUTOR_NAME),
            ResidencyFootprint {
                memory_bytes: 0,
                disk_growth_bytes: 0,
            },
            OwnerDeathPolicy {
                heartbeat_timeout_ms: 30_000,
                reclaim_grace_ms: 10_000,
            },
            false,
        )
        .await
        .expect("a named colocated executor must place a service residency");
        let watch = lease
            .start_resident(
                "imsg-watch",
                "watch",
                &ResidentLaunch::command("/bin/sh", vec!["-c".into(), "exec sleep 600".into()]),
            )
            .await
            .expect("a resident watch must start on a placed lease");
        (lease, watch)
    }
    /// Whether a subscription ends on its own, draining whatever it already
    /// holds, rather than parking for events that are never coming.
    async fn closes_promptly(subscription: &mut ResidentSubscription) -> bool {
        tokio::time::timeout(Duration::from_secs(5), async {
            while subscription.recv().await.is_some() {}
        })
        .await
        .is_ok()
    }
    /// An executor that stays away past its reclaim grace discards the cell,
    /// and the lease comes back to a fresh one under a new incarnation. No
    /// event will ever match the old watch's fence again, so unless the lease
    /// closes the watch's stream, the watch parks forever while every one-shot
    /// on the new cell reports the channel healthy.
    #[tokio::test]
    async fn reacquiring_a_fresh_cell_closes_the_discarded_cells_subscriptions() {
        let (orch, _config) = attached_orchestrator().await;
        let (lease, mut watch) = placed_watch(&orch).await;
        let discarded = lease.fence_for_test();

        // The executor's reaper, done by hand: the cell is gone while the
        // lease still holds its fence.
        super::super::residency::release(&orch, &discarded)
            .await
            .expect("the placed residency must release");
        lease.mark_executor_offline_for_test();
        let reacquired = lease
            .recover_for_test()
            .await
            .expect("a lease whose cell was discarded must reacquire a fresh one");

        assert_ne!(
            reacquired.incarnation_id, discarded.incarnation_id,
            "a discarded cell comes back as a new incarnation"
        );
        assert!(
            closes_promptly(&mut watch).await,
            "a watch started on a discarded cell must be told its stream is over"
        );
        lease.release().await.unwrap();
    }
    /// An executor that comes back in time readmits the same cell under a
    /// bumped epoch, and its processes are all exited. Closing on this
    /// reacquisition too means the watch restarts now, not whenever a later
    /// snapshot re-sends the executor-lost exit.
    #[tokio::test]
    async fn reacquiring_a_readmitted_cell_closes_its_subscriptions() {
        let (orch, _config) = attached_orchestrator().await;
        let (lease, mut watch) = placed_watch(&orch).await;
        let current = lease.fence_for_test();

        // Readmission bumps the cell's epoch under the same incarnation, so
        // the fence the lease held before the restart trails the cell's by one.
        let before_restart = ResidencyFence {
            cell_epoch: current
                .cell_epoch
                .checked_sub(1)
                .expect("a placed cell has been through at least one epoch"),
            ..current.clone()
        };
        lease.replace_fence_for_test(before_restart.clone());
        lease.mark_executor_offline_for_test();
        let reacquired = lease
            .recover_for_test()
            .await
            .expect("a lease whose cell is still held must reacquire it");

        assert_eq!(reacquired.incarnation_id, before_restart.incarnation_id);
        assert!(reacquired.cell_epoch > before_restart.cell_epoch);
        assert!(
            closes_promptly(&mut watch).await,
            "a watch started before readmission must be told its stream is over"
        );
        lease.release().await.unwrap();
    }
    fn no_footprint() -> ResidencyFootprint {
        ResidencyFootprint {
            memory_bytes: 0,
            disk_growth_bytes: 0,
        }
    }
    fn death_policy() -> OwnerDeathPolicy {
        OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        }
    }
    /// A service held to a machine waits through an outage with nothing ending,
    /// so only the runner's own judgement can speak for it. It stays quiet inside
    /// the grace, reports once past it however long the wait goes on, and reports
    /// the next outage too.
    #[tokio::test]
    async fn a_lease_parked_on_its_named_machine_reports_the_loss_once_past_the_grace() {
        const LOCAL: &str = super::super::COLOCATED_EXECUTOR_ID;
        let (orch, _config, link) = attached_orchestrator_with_link().await;
        let lease = acquire_service_lease(
            orch.residency_ports().clone(),
            ServiceIdentity {
                id: "thread:p:t-1:bugs",
                label: "bugs",
            },
            named_executor(LOCAL_EXECUTOR_NAME),
            no_footprint(),
            death_policy(),
            false,
        )
        .await
        .unwrap();
        let mut lost = lease.machine_lost_signal();
        let quiet = Duration::from_millis(200);

        assert!(orch.fleet.disconnect_advertised_executor(LOCAL, link));
        lease.mark_executor_offline_for_test();
        let parked = lease.spawn_recovery_for_test();

        assert!(
            tokio::time::timeout(quiet, lost.changed()).await.is_err(),
            "a machine inside the grace is only away"
        );
        orch.fleet
            .stage_link_absent(LOCAL, super::super::ENVIRONMENT_LEASE_GRACE_MS + 1);
        tokio::time::timeout(Duration::from_secs(5), lost.changed())
            .await
            .expect("a machine past the grace is reported while recovery waits")
            .unwrap();
        assert_eq!(lost.borrow_and_update().as_deref(), Some(LOCAL));
        assert!(
            tokio::time::timeout(quiet, lost.changed()).await.is_err(),
            "one report per outage, however long it lasts"
        );

        lease.reset_loss_report_for_test();
        lease.report_machine_lost(LOCAL);
        assert!(lost.has_changed().unwrap(), "the next outage reports again");

        // Refused, since its machine is still gone. Releasing is what ends the wait.
        let _ = lease.release().await;
        assert!(parked.await.unwrap().is_err());
    }
    /// A service free to move, on a machine that stayed away past the grace: the
    /// real eviction and re-placement, with the fleet choosing the runner's own
    /// machine. The report must arrive before the process's stream closes,
    /// because the supervisor stops reading at the exit that closure becomes.
    #[tokio::test]
    async fn an_unnamed_lease_on_a_lost_machine_reports_the_loss_and_recovers_home() {
        const LOCAL: &str = super::super::COLOCATED_EXECUTOR_ID;
        let (orch, _config) = attached_orchestrator().await;
        let lease = acquire_service_lease(
            orch.residency_ports().clone(),
            ServiceIdentity {
                id: "thread:p:t-1:bugs",
                label: "bugs",
            },
            ExecutorSelector {
                required_toolchains: vec!["bun".into()],
                ..ExecutorSelector::default()
            },
            no_footprint(),
            death_policy(),
            false,
        )
        .await
        .unwrap();
        let mut watch = lease
            .start_resident(
                "svc-1",
                "service",
                &ResidentLaunch::command("/bin/sh", vec!["-c".into(), "exec sleep 600".into()]),
            )
            .await
            .unwrap();
        let mut lost = lease.machine_lost_signal();
        assert_eq!(lease.executor_id().as_deref(), Some(LOCAL));

        // The residency's route as it stood on the service box, which has gone.
        let holder = lease.fence_for_test().holder;
        orch.fleet
            .update_residency_routes(|routes| {
                let route = routes
                    .remove(&(LOCAL.to_string(), holder.storage_key()))
                    .expect("the placed route");
                routes.insert(
                    ("pi1".to_string(), holder.storage_key()),
                    super::super::ResidencyRoute {
                        executor_id: "pi1".into(),
                        ..route
                    },
                );
            })
            .unwrap();
        orch.fleet
            .stage_link_absent("pi1", super::super::ENVIRONMENT_LEASE_GRACE_MS + 1);
        lease.mark_executor_offline_for_test();

        lease
            .recover_for_test()
            .await
            .expect("with the service box gone the fleet places the service at home");

        assert!(
            lost.has_changed().unwrap(),
            "the loss is reported by the time recovery has closed the process's stream"
        );
        assert_eq!(lost.borrow_and_update().as_deref(), Some("pi1"));
        assert_eq!(lease.executor_id().as_deref(), Some(LOCAL));
        assert!(closes_promptly(&mut watch).await);
        lease.release().await.unwrap();
    }
    /// A renewal task must not keep its own lease alive — least of all while it
    /// is parked waiting for a machine that is gone.
    ///
    /// This is the whole of CAIRN-4205 in one test, and it is deliberately
    /// staged in the hard state rather than the easy one. Asserting only that a
    /// freshly spawned renewal does not own its lease passes against a task that
    /// borrows weakly and then upgrades across `recover()`, because such a task
    /// owns the lease for the entire duration of an outage — which is exactly
    /// when an abandoned lease must stop reacquiring a holder that someone else
    /// now owns. So the executor is taken away first, recovery is left parked in
    /// `wait_for_named_executor` on a machine that never returns, and only then
    /// is the last handle dropped.
    #[tokio::test]
    async fn a_lease_dropped_while_recovery_is_parked_dies_at_once() {
        let (orch, _config, link) = attached_orchestrator_with_link().await;
        let lease = Arc::new(
            acquire_service_lease(
                orch.residency_ports().clone(),
                ServiceIdentity {
                    id: "axon/axon@local",
                    label: "axon/axon on local",
                },
                named_executor(LOCAL_EXECUTOR_NAME),
                ResidencyFootprint {
                    memory_bytes: 0,
                    disk_growth_bytes: 0,
                },
                OwnerDeathPolicy {
                    heartbeat_timeout_ms: 30_000,
                    reclaim_grace_ms: 10_000,
                },
                false,
            )
            .await
            .expect("a named colocated executor must place a service residency"),
        );

        lease.spawn_renewal();
        assert_eq!(
            Arc::strong_count(&lease),
            1,
            "renewal must be handed the lease's state, never a handle to the lease"
        );

        // Take the machine away, so recovery parks for a link that never
        // reattaches instead of completing.
        assert!(
            orch.fleet
                .disconnect_advertised_executor(super::super::COLOCATED_EXECUTOR_ID, link),
            "the test link must be disconnectable at the generation it attached with"
        );
        lease.mark_executor_offline_for_test();

        let parked = lease.spawn_recovery_for_test();
        // Let recovery reach its wait. Nothing else can advance it: the executor
        // is gone and only the lease's own release signal is racing that park.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let orphaned = Arc::downgrade(&lease);
        drop(lease);

        assert!(
            orphaned.upgrade().is_none(),
            "a parked renewal must not be its lease's last owner"
        );
        let recovered = tokio::time::timeout(Duration::from_secs(5), parked)
            .await
            .expect("dropping the lease must wake a recovery parked on a machine that is gone")
            .expect("the recovery task must not panic");
        assert!(
            recovered.is_err(),
            "an orphaned lease must abandon recovery rather than reacquire its holder"
        );
    }
    pub async fn attached_orchestrator() -> (Orchestrator, tempfile::TempDir) {
        let (orch, config, _link) = attached_orchestrator_with_link().await;
        (orch, config)
    }
    /// The same orchestrator, plus the connection generation its colocated link
    /// attached at — the fence `disconnect_advertised_executor` matches on, and
    /// therefore what a test needs to take the machine away.
    pub async fn attached_orchestrator_with_link() -> (Orchestrator, tempfile::TempDir, u64) {
        let config = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(config.path().join("cairn.turso.db"))
            .await
            .unwrap();
        let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
        let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = Orchestrator::builder(
            db_state,
            services,
            config.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let link = attach_executor_runtime(&orch, config.path().join("executor-home")).await;
        (orch, config, link)
    }
    pub async fn attach_executor_runtime(orch: &Orchestrator, home: PathBuf) -> u64 {
        const EXECUTOR_ID: &str = super::super::COLOCATED_EXECUTOR_ID;
        let fleet = orch.fleet.clone();
        let generation = Arc::new(AtomicU64::new(0));
        let (snapshot_fleet, snapshot_generation) = (fleet.clone(), generation.clone());
        let (event_fleet, event_generation) = (fleet.clone(), generation.clone());
        // The binary establishes its kernel lineage at startup, off the
        // runtime; without it a process the kernel withholds makes every
        // cell's cleanup unknown.
        let established =
            offload(move || ExecutorRuntime::new(home).with_established_occupancy_lineage()).await;
        let runtime = established
            .with_snapshot_callback(move |_reason, snapshot, health| {
                snapshot_fleet.handle_executor_message(
                    EXECUTOR_ID,
                    snapshot_generation.load(Ordering::Acquire),
                    ExecutorMessage::SnapshotUpdated { snapshot, health },
                );
            })
            .with_resident_process_event_callback(move |event| {
                let (fleet, generation) = (event_fleet.clone(), event_generation.clone());
                Box::pin(async move {
                    fleet.handle_executor_message(
                        EXECUTOR_ID,
                        generation.load(Ordering::Acquire),
                        ExecutorMessage::ResidentProcessEvent { event },
                    );
                })
            })
            // Every placed service is started relayed, and an executor that
            // serves no relay refuses it, as the executor binary always serves
            // one. Nothing here calls back, so the address reaches nothing.
            .with_resident_relay(|_identity| cairn_exec::ResidentRelayLease {
                callback_url: "http://127.0.0.1:9/resident/test/api/mcp".into(),
                registration: Box::new(()),
            });
        let pool = ExecutorPool::new(runtime);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        // A service with no named machine requires bun, which every real
        // executor advertises from its first frame.
        let attached = fleet.attach_executor_with_toolchains(sender, &["bun"]);
        generation.store(attached, Ordering::Release);
        // The room its own admission leaves, as the executor binary announces
        // it once the link opens: placement happens only against it.
        let room_fleet = fleet.clone();
        pool.spawn_room_publisher(move |seq, room| {
            room_fleet.handle_executor_message(
                EXECUTOR_ID,
                attached,
                ExecutorMessage::Room { seq, room },
            );
            true
        });
        cairn_common::task::spawn(async move {
            while let Some(message) = receiver.recv().await {
                match message {
                    ExecutorMessage::Offer { entry_id, summary } => {
                        let pool = pool.clone();
                        let answer = offload(move || answer_offer(&pool, entry_id, &summary)).await;
                        fleet.handle_executor_message(EXECUTOR_ID, attached, answer);
                    }
                    ExecutorMessage::Lost { entry_id } => {
                        let pool = pool.clone();
                        offload(move || {
                            if let Some(id) = pool.release_claim(&entry_id) {
                                pool.release_request_identity(&id);
                            }
                        })
                        .await;
                    }
                    ExecutorMessage::Cancel { request_id, .. } => {
                        let pool = pool.clone();
                        offload(move || pool.cancel_request(&request_id)).await;
                    }
                    ExecutorMessage::ResidencyRequest {
                        correlation_id,
                        config,
                        operation,
                        granted_entry_id,
                        object_routes: _,
                    } => {
                        if let ResidencyRuntimeConfig::Install(config) = config {
                            let pool = pool.clone();
                            offload(move || pool.configure(config)).await;
                        }
                        let (pool, fleet) = (pool.clone(), fleet.clone());
                        cairn_common::task::spawn(async move {
                            let result = pool.operate_residency(operation, granted_entry_id).await;
                            fleet.handle_executor_message(
                                EXECUTOR_ID,
                                attached,
                                ExecutorMessage::ResidencyResponse {
                                    correlation_id,
                                    result,
                                },
                            );
                        });
                    }
                    ExecutorMessage::Shutdown { .. } => break,
                    _ => {}
                }
            }
        });
        attached
    }
    /// Answer an offer in the executor link handler's order: claim, then bind
    /// the request identity. A refused claim has bound nothing, and a claim
    /// whose identity is already live here gives its capacity back without
    /// touching the binding, which belongs to whatever already holds it.
    pub fn answer_offer(
        pool: &ExecutorPool,
        entry_id: String,
        summary: &OfferSummary,
    ) -> ExecutorMessage {
        match pool.try_claim(&entry_id, summary) {
            Ok(()) if pool.bind_request_identity(&summary.request_id) => {
                ExecutorMessage::Claim { entry_id }
            }
            Ok(()) => {
                pool.release_claim(&entry_id);
                cairn_exec::AdmissionRefusal::new(
                    DeclineReason::Constraint,
                    Some("this machine already holds that request identity".into()),
                )
                .into_decline(entry_id)
            }
            Err(refusal) => refusal.into_decline(entry_id),
        }
    }
}
