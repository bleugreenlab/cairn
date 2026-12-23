#[cfg(test)]
use std::collections::{BTreeMap, HashMap};

#[cfg(test)]
use base64::Engine as _;
#[cfg(test)]
use cairn_common::executor_protocol::{
    BlobServing, GitObjectFormat, ObjectServeOutcome, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::executor_protocol::{ExecutorMessage, RepositoryIdentity};
use cairn_common::identity::PrincipalRef;
#[cfg(test)]
use cairn_common::object_grant::{ObjectGrantRefusal, ALG_ED25519};
#[cfg(test)]
use cairn_config::fleet::{FleetConfig, ObjectMirrorSettings};

#[cfg(test)]
use super::Fleet;
use crate::orchestrator::Orchestrator;
#[cfg(test)]
use cairn_fleet::{
    object_link::{Mirror, MirrorOptIn, Replication},
    unix_time_ms,
};

impl Orchestrator {
    pub fn replicate_object_commit(&self, repository: &RepositoryIdentity, commit: &str) {
        self.residency_ports()
            .replicate_object_commit(repository, commit);
    }

    pub fn inspect_executors(
        &self,
        captured_at_unix_ms: u64,
    ) -> Vec<cairn_common::executor_protocol::ExecutorInspection> {
        let mut inspections = self.fleet.inspect_executors(captured_at_unix_ms);
        self.fleet
            .inspect_object_mirrors(&self.object_plane, &mut inspections);
        inspections
    }

    pub(crate) fn object_grant_issuer(&self) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: self.anon_device_manager.device_id(),
        }
    }

    pub fn handle_object_mirror_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: &ExecutorMessage,
    ) -> bool {
        self.fleet.handle_object_message(
            &self.object_plane,
            executor_id,
            generation,
            message,
            |repository, commit| self.replicate_object_commit(repository, commit),
        )
    }

    pub fn refresh_object_mirror_assignments(&self, only: Option<(&str, u64)>) {
        self.fleet
            .refresh_object_mirror_assignments(&self.object_plane, only, || {
                match self.object_grant_signer.keys(&self.object_grant_issuer()) {
                    Ok(keys) => Some(keys),
                    Err(error) => {
                        log::warn!("Object mirror signing is unavailable: {error}");
                        None
                    }
                }
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fleet::{
        selected_executor,
        tests::{fleet_entry_at, targeted_request, test_orchestrator},
        CoreFleetInternal2,
    };
    use cairn_common::executor_protocol::{
        ObjectServeEvent, RepositoryLocator, ResidencyFence, ResidencyHolder, ResidencyOperation,
        ResidencyRuntimeConfig,
    };
    use cairn_common::object_grant::{proof_key_thumbprint, VerifyingKey};
    use cairn_core_base::object_plane::{grant_events::GrantEventJournal, ObjectPlaneState};
    use tokio::sync::mpsc;

    const MIRROR: &str = "mirror";
    const REQUESTER: &str = "requester";
    const GENERATION: u64 = 1;

    fn repository() -> RepositoryIdentity {
        RepositoryIdentity {
            project_id: "p".into(),
            repository_id: "repo".into(),
            object_format: GitObjectFormat::Sha1,
        }
    }

    fn attach(fleet: &Fleet, id: &str) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (_, mut entry) = fleet_entry_at(id, "linux", 0, &[], unix_time_ms());
        let (tx, rx) = mpsc::unbounded_channel();
        entry.sender = tx;
        fleet.lock_connections().insert(id.into(), entry);
        rx
    }

    fn assign(fleet: &Fleet, keys: Vec<VerifyingKey>) {
        let caps = ObjectMirrorSettings::default();
        *fleet.object_mirror_settings.lock().unwrap() = Some(BTreeMap::from([(
            MIRROR.into(),
            MirrorOptIn {
                caps,
                device_id: "device-mirror".into(),
                projects: vec!["p".into()],
            },
        )]));
        let connections = fleet.lock_connections();
        let mut link = connections[MIRROR].object_link.0.lock().unwrap();
        link.drains_reports = true;
        link.mirror = Some(Mirror {
            caps,
            keys,
            serving: Some(BlobServing {
                endpoints: vec!["127.0.0.1:3851".into()],
                spki_sha256: base64::engine::general_purpose::STANDARD.encode([1; 32]),
            }),
            holdings: HashMap::new(),
            pending: HashMap::new(),
            flush_scheduled: false,
        });
    }

    fn record_holdings(orch: &Orchestrator, commit: &str) {
        assert!(orch.handle_object_mirror_message(
            MIRROR,
            GENERATION,
            &ExecutorMessage::MirrorHoldings {
                repository: repository(),
                added: vec![commit.to_owned()],
                removed: Vec::new(),
                full: false,
            },
        ));
    }

    fn register_requester(orch: &Orchestrator) {
        assert!(orch.handle_object_mirror_message(
            REQUESTER,
            GENERATION,
            &ExecutorMessage::ObjectProofKey {
                alg: ALG_ED25519.into(),
                public_key: vec![2; 32]
            },
        ));
    }

    #[tokio::test]
    async fn mirror_misses_coalesce_and_non_live_links_get_no_route() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let mut mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        register_requester(&orch);
        let repo = repository();
        let first = "a".repeat(40);
        let second = "b".repeat(40);
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_none());
        assert_eq!(
            orch.fleet.queue_replication(&repo, &first),
            vec![(MIRROR.into(), GENERATION)]
        );
        assert!(orch.fleet.queue_replication(&repo, &first).is_empty());
        assert!(orch.fleet.queue_replication(&repo, &second).is_empty());
        let plane = &orch.object_plane;
        plane
            .issue_credential(
                MIRROR,
                "device-mirror",
                "runner",
                GENERATION,
                unix_time_ms(),
            )
            .unwrap();
        orch.fleet.send_replication(plane, MIRROR, GENERATION);
        assert_eq!(
            mirror.try_recv().ok().and_then(|message| match message {
                ExecutorMessage::ReplicateCommits {
                    repository,
                    commits,
                } => Some((repository, commits)),
                _ => None,
            }),
            Some((repo.clone(), vec![first.clone(), second])),
        );
        assert!(orch.fleet.queue_replication(&repo, &first).is_empty());
        let transfer = {
            let connections = orch.fleet.lock_connections();
            let link = connections[MIRROR].object_link.0.lock().unwrap();
            let pending = &link.mirror.as_ref().unwrap().pending[&repo][&first];
            let Replication::InFlight { coordinate, .. } = pending else {
                panic!("pull did not go out");
            };
            coordinate.clone()
        };
        assert!(orch.authorizes_object_transfer(&transfer, &first));
        assert!(orch
            .authorizes_object_delta_upload(&transfer, &first)
            .await
            .is_err());
        record_holdings(&orch, &first);
        assert!(!orch.authorizes_object_transfer(&transfer, &first));
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_some());
        orch.fleet
            .lock_connections()
            .get_mut(MIRROR)
            .unwrap()
            .last_progress_unix_ms =
            unix_time_ms().saturating_sub(EXECUTOR_PROGRESS_FRESHNESS_MS + 1);
        assert!(orch
            .fleet
            .route_for(&repo, &first, REQUESTER, GENERATION)
            .is_none());
    }

    #[tokio::test]
    async fn only_authoritative_opt_out_revokes_a_returning_mirrors_store() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let mut mirror = attach(&orch.fleet, MIRROR);
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(mirror.try_recv().is_err());

        orch.fleet.hydrate_object_mirrors(&FleetConfig::default());
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(matches!(
            mirror.try_recv().unwrap(),
            ExecutorMessage::ObjectMirrorRevoked {}
        ));
        orch.refresh_object_mirror_assignments(None);
        assert!(mirror.try_recv().is_err());
    }

    #[tokio::test]
    async fn only_assigned_mirror_links_can_report_serve_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let _mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        let message = ExecutorMessage::ObjectServeReport {
            events: vec![ObjectServeEvent {
                grant_id: "grant".into(),
                outcome: ObjectServeOutcome::Refused {
                    reason: ObjectGrantRefusal::NotHeld,
                },
            }],
        };
        assert!(orch.handle_object_mirror_message(REQUESTER, GENERATION, &message));
        assert!(orch.object_plane.grant_events.counters().refused.is_empty());
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &message));
        assert_eq!(
            orch.object_plane.grant_events.counters().refused[ObjectGrantRefusal::NotHeld.code()],
            1
        );
    }

    #[tokio::test]
    async fn an_opted_out_mirror_drains_its_reports_over_the_same_generation() {
        let dir = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(dir.path()).await;
        let _requester = attach(&orch.fleet, REQUESTER);
        let mut mirror = attach(&orch.fleet, MIRROR);
        assign(&orch.fleet, vec![VerifyingKey::ed25519(vec![1; 32])]);
        orch.fleet.hydrate_object_mirrors(&FleetConfig::default());
        orch.refresh_object_mirror_assignments(Some((MIRROR, GENERATION)));
        assert!(matches!(
            mirror.try_recv().unwrap(),
            ExecutorMessage::ObjectMirrorRevoked {}
        ));
        assert!(orch.fleet.lock_connections()[MIRROR]
            .object_link
            .0
            .lock()
            .unwrap()
            .mirror
            .is_none());

        let report = ExecutorMessage::ObjectServeReport {
            events: vec![ObjectServeEvent {
                grant_id: "grant".into(),
                outcome: ObjectServeOutcome::Refused {
                    reason: ObjectGrantRefusal::Aborted,
                },
            }],
        };
        let journal = &orch.object_plane.grant_events;
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert!(orch.handle_object_mirror_message(REQUESTER, GENERATION, &report));
        assert_eq!(writer.drain().await, 0, "never a mirror: ignored");
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &report));
        assert_eq!(writer.drain().await, 1);
        assert_eq!(
            journal
                .mirror_counters(&PrincipalRef::Machine {
                    device_id: "device-mirror".into()
                })
                .refused[ObjectGrantRefusal::Aborted.code()],
            1
        );

        let _mirror = attach(&orch.fleet, MIRROR);
        assert!(orch.handle_object_mirror_message(MIRROR, GENERATION, &report));
        assert_eq!(writer.drain().await, 0);
    }

    #[tokio::test]
    async fn proof_key_registration_needs_a_journal_slot_and_a_new_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut orch = test_orchestrator(dir.path()).await;
        let mut plane = ObjectPlaneState::default();
        plane.grant_events = GrantEventJournal::with_capacity(1);
        orch.replace_object_plane_for_test(std::sync::Arc::new(plane));
        let _requester = attach(&orch.fleet, REQUESTER);
        let registered = || {
            orch.fleet.lock_connections()[REQUESTER]
                .object_link
                .0
                .lock()
                .unwrap()
                .proof_jkt
                .clone()
        };
        let register = |key: u8| {
            assert!(orch.handle_object_mirror_message(
                REQUESTER,
                GENERATION,
                &ExecutorMessage::ObjectProofKey {
                    alg: ALG_ED25519.into(),
                    public_key: vec![key; 32]
                },
            ));
        };
        register(2);
        register(2);
        assert_eq!(registered(), Some(proof_key_thumbprint(&[2; 32])));

        register(3);
        assert_eq!(registered(), None, "no slot, no key, no route");
        let journal = &orch.object_plane.grant_events;
        assert_eq!(journal.counters().dropped["proof_key_registered"], 1);
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert_eq!(writer.drain().await, 1, "only the first registration");
        assert_eq!(writer.drain().await, 0, "nothing held beside the queue");

        register(3);
        assert_eq!(registered(), Some(proof_key_thumbprint(&[3; 32])));
        assert_eq!(writer.drain().await, 1);
    }

    #[tokio::test]
    async fn residency_routes_commit_only_after_send_and_journal_pressure_leaves_them_out() {
        let dir = tempfile::tempdir().unwrap();
        let mut orch = test_orchestrator(dir.path()).await;
        let mut plane = ObjectPlaneState::default();
        plane.grant_events = GrantEventJournal::with_capacity(1);
        orch.replace_object_plane_for_test(std::sync::Arc::new(plane));
        crate::security::secret_store::open_for_test();
        let keys = orch
            .object_grant_signer
            .keys(&orch.object_grant_issuer())
            .unwrap();
        let _mirror = attach(&orch.fleet, MIRROR);
        let mut requester = attach(&orch.fleet, REQUESTER);
        assign(&orch.fleet, keys);
        register_requester(&orch);
        let selected = selected_executor(&orch.fleet.lock_connections()[REQUESTER]);
        let mut request = targeted_request("linux");
        request.base_commit = "a".repeat(40);
        let repo = repository();
        request.repository = RepositoryLocator::ManagedObjects {
            project_id: repo.project_id,
            repository_id: repo.repository_id,
            object_format: repo.object_format,
        };
        record_holdings(&orch, &request.base_commit);

        let frame = || ExecutorMessage::ResidencyRequest {
            correlation_id: "correlation".into(),
            config: ResidencyRuntimeConfig::NotRequired,
            operation: ResidencyOperation::RefreshCheckout {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Job {
                        job_id: "job".into(),
                    },
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 1,
                },
                base_commit: request.base_commit.clone(),
                require_clean: true,
                hold_for_terminal_command: false,
            },
            granted_entry_id: None,
            object_routes: Vec::new(),
        };
        let journal = &orch.object_plane.grant_events;
        let mut writer = journal
            .writer(orch.db.local.clone(), orch.object_grant_issuer())
            .unwrap();
        assert_eq!(writer.drain().await, 1);
        let mut message = frame();
        let pending = orch
            .fleet
            .attach_object_route(
                orch.residency_ports().as_ref(),
                &request,
                &selected,
                &mut message,
            )
            .unwrap();
        let ExecutorMessage::ResidencyRequest { object_routes, .. } = &message else {
            unreachable!();
        };
        let claims = object_routes[0].grant.unverified_claims().unwrap();
        assert_eq!(claims.issuer, orch.object_grant_issuer());
        assert_eq!(claims.cnf.jkt, proof_key_thumbprint(&[2; 32]));

        let mut unrouted = frame();
        assert!(orch
            .fleet
            .attach_object_route(
                orch.residency_ports().as_ref(),
                &request,
                &selected,
                &mut unrouted
            )
            .is_none());
        selected.sender.send(unrouted).unwrap();
        assert!(
            matches!(requester.try_recv().unwrap(), ExecutorMessage::ResidencyRequest { object_routes, .. } if object_routes.is_empty())
        );
        drop(requester);
        assert!(selected.sender.send(message).is_err());
        drop(pending);
        assert_eq!(writer.drain().await, 0);
        assert_eq!(journal.counters().issued, 0);
        assert!(journal.reserve_issued().is_some());

        let mut requester = attach(&orch.fleet, REQUESTER);
        register_requester(&orch);
        assert_eq!(writer.drain().await, 1);
        let selected = selected_executor(&orch.fleet.lock_connections()[REQUESTER]);
        let mut message = frame();
        let pending = orch
            .fleet
            .attach_object_route(
                orch.residency_ports().as_ref(),
                &request,
                &selected,
                &mut message,
            )
            .unwrap();
        selected.sender.send(message).unwrap();
        pending.delivered(&orch.object_plane);
        assert!(
            matches!(requester.try_recv().unwrap(), ExecutorMessage::ResidencyRequest { object_routes, .. } if object_routes.len() == 1)
        );
        assert_eq!(writer.drain().await, 1);
        assert_eq!(journal.counters().issued, 1);
        assert_eq!(journal.counters().routed, 1);
    }
}
