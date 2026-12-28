use super::*;

pub(super) use cairn_fleet::testing::{
    fleet_entry_at, materialization_read_cell, runtime_update_hold_fixture,
};

pub trait TestingFleetExt {
    fn cell_request_for_test(&self, request_id: &str) -> CellRequest;
    fn seed_host_for_test(
        &self,
        name: &str,
        host: cairn_common::executor_protocol::HostHealth,
    ) -> String;
    fn seed_cells_for_test(&self, cells: Vec<cairn_common::executor_protocol::PersistentCellState>);
    fn set_update_hold_for_test(&self, executor_id: &str, enabled: bool);
    fn route_job_home_for_test(
        &self,
        executor_id: &str,
        job_id: &str,
        repository: RepositoryLocator,
    );
    fn job_home_cell_for_test(
        executor_id: &str,
        job_id: &str,
        incarnation_id: &str,
    ) -> cairn_common::executor_protocol::PersistentCellState;
    fn stop_with_run_batch_granted_for_test(
        &self,
        request_id: &str,
        attempt_id: &str,
        executor_id: &str,
    ) -> bool;
    fn attach_reported_machine_for_test(
        &self,
        id: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage>;
    fn attach_joining_machine_for_test(&self, id: &str)
        -> mpsc::UnboundedReceiver<ExecutorMessage>;
}

impl TestingFleetExt for Fleet {
    fn cell_request_for_test(&self, request_id: &str) -> CellRequest {
        let mut request = cairn_fleet::testing::targeted_request("linux");
        request.request_id = request_id.into();
        request
    }

    fn seed_host_for_test(
        &self,
        name: &str,
        host: cairn_common::executor_protocol::HostHealth,
    ) -> String {
        let (id, mut connection) = fleet_entry_at(name, "linux", 0, &[], NOW);
        Arc::make_mut(&mut connection.health).host = host;
        self.lock_connections().insert(id.clone(), connection);
        id
    }

    fn seed_cells_for_test(
        &self,
        cells: Vec<cairn_common::executor_protocol::PersistentCellState>,
    ) {
        let (id, mut connection) = fleet_entry_at("executor-test", "linux", 0, &[], NOW);
        Arc::make_mut(&mut connection.snapshot).cells = cells;
        self.lock_connections().insert(id, connection);
    }

    fn set_update_hold_for_test(&self, executor_id: &str, enabled: bool) {
        runtime_update_hold_fixture(
            self.lock_connections()
                .get_mut(executor_id)
                .expect("attached executor"),
            enabled,
        );
        self.connection_ready.notify_waiters();
    }

    fn route_job_home_for_test(
        &self,
        executor_id: &str,
        job_id: &str,
        repository: RepositoryLocator,
    ) {
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: job_id.into(),
        };
        let route = cairn_fleet::residency_store::ResidencyRoute {
            holder: holder.clone(),
            repository,
            executor_id: executor_id.into(),
            pending: false,
        };
        self.residency_routes
            .lock()
            .unwrap()
            .insert((executor_id.to_string(), holder.storage_key()), route);
    }

    fn job_home_cell_for_test(
        executor_id: &str,
        job_id: &str,
        incarnation_id: &str,
    ) -> cairn_common::executor_protocol::PersistentCellState {
        let mut cell = materialization_read_cell("job-home", job_id);
        cell.executor_id = executor_id.into();
        cell.residency.as_mut().unwrap().incarnation_id = incarnation_id.into();
        cell
    }

    fn stop_with_run_batch_granted_for_test(
        &self,
        request_id: &str,
        attempt_id: &str,
        executor_id: &str,
    ) -> bool {
        self.runner_stop.begin(unix_time_ms());
        let generation = self.link_generation(executor_id).unwrap_or(1);
        self.run_batch_shutdown(
            &(request_id.to_owned(), attempt_id.to_owned()),
            executor_id,
            generation,
        )
    }

    fn attach_reported_machine_for_test(
        &self,
        id: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        self.attach_reported_project_machine_for_test(id, "p", granted)
    }

    fn attach_joining_machine_for_test(
        &self,
        id: &str,
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let receiver = self.attach_reported_project_machine_for_test(id, "p", &[]);
        let generation = self.link_generation(id).expect("just attached");
        self.dispatcher_attached(id, generation);
        self.announce_room_for_test(id, generation);
        receiver
    }
}

pub(crate) trait TestingFleetInternal {
    fn attach_reported_project_machine_for_test(
        &self,
        id: &str,
        project: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage>;
}

impl TestingFleetInternal for Fleet {
    fn attach_reported_project_machine_for_test(
        &self,
        id: &str,
        project: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (id, mut connection) = fleet_entry_at(id, "linux", 0, &[], unix_time_ms());
        connection
            .advertisement
            .make_mut()
            .capabilities
            .projects_served = vec![project.into()];
        let (sender, receiver) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.snapshots_received = 1;
        Arc::make_mut(&mut connection.snapshot).granted_attempts = granted
            .iter()
            .map(
                |(request_id, attempt_id)| cairn_common::executor_protocol::GrantedAttempt {
                    request_id: (*request_id).into(),
                    attempt_id: (*attempt_id).into(),
                },
            )
            .collect();
        let generation = connection.generation;
        self.lock_connections().insert(id.clone(), connection);
        self.announce_room_for_test(&id, generation);
        receiver
    }
}

#[doc(hidden)]
pub trait TestingFleetInternal2 {
    fn advertise_containment_for_test(&self, id: &str);
    fn set_test_filing_floor(&self, id: &str, peer: cairn_common::executor_protocol::PeerProtocol);
}

impl TestingFleetInternal2 for Fleet {
    fn advertise_containment_for_test(&self, id: &str) {
        let mut links = self.lock_connections();
        let link = links.get_mut(id).expect("the executor is attached");
        link.advertisement.make_mut().capabilities.containment =
            Some(cairn_common::executor_protocol::ContainmentObservations {
                signed_in_accounts: Vec::new(),
                executor_build_id: "build-10".into(),
                boot_generation: "boot-2".into(),
                platform: None,
                current_fingerprints: Vec::new(),
                observations: Vec::new(),
            });
    }

    fn set_test_filing_floor(&self, id: &str, peer: cairn_common::executor_protocol::PeerProtocol) {
        use cairn_common::executor_protocol::*;
        let mut links = self.lock_connections();
        let link = links.get_mut(id).unwrap();
        link.peer_protocol = peer;
        let caps = &mut link.advertisement.make_mut().capabilities;
        let edge = EdgeId::OperatorCredentialRead;
        let definition = edge.definition();
        let fingerprint = Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: "f".repeat(64),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        caps.os = "macos".into();
        caps.containment = Some(ContainmentObservations {
            signed_in_accounts: vec![],
            executor_build_id: "test".into(),
            boot_generation: "test".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint.clone()),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "test".into(),
                        boot_generation: "test".into(),
                        platform: RemotePlatform::DarwinArm64,
                        process_class: definition.key.process_class,
                        carrier: definition.key.carrier,
                        policy_mode: definition.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: definition.claim_revision,
                        invalidation_fingerprint: fingerprint,
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "refused".into(),
                    },
                },
                observed_at_unix_ms: unix_time_ms(),
            }],
        });
    }
}

#[doc(hidden)]
pub trait TestsFleetInternal {
    fn advertise_capabilities_for_test(
        &self,
        id: &str,
        change: impl FnOnce(&mut cairn_common::executor_protocol::ExecutorCapabilities),
    );
}

impl TestsFleetInternal for Fleet {
    fn advertise_capabilities_for_test(
        &self,
        id: &str,
        change: impl FnOnce(&mut cairn_common::executor_protocol::ExecutorCapabilities),
    ) {
        let mut connections = self.lock_connections();
        let connection = connections.get_mut(id).expect("the executor is attached");
        change(&mut connection.advertisement.make_mut().capabilities);
    }
}
