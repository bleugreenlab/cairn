use super::node_scratch::NodeScratchEvent;
use super::{
    executor_public_name, link_clock, load, management, queue, runner_events, warm_roots,
    ExecutorConnectionState, Fleet,
};
use cairn_common::executor_protocol::{
    executor_names_match, ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
    ExecutorListenerAdvertisement, ExecutorMessage, ExecutorSubstrateState, GenerationEndMemory,
    MachineRole, RemoteAttachAttempt, RemoteConnectionTransition, RemoteLinkState, UpdateReport,
    EXECUTOR_LINK_STALL_REMEDIATION_MS, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS,
    LOCAL_EXECUTOR_NAME,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_fleet::candidate_survey::presence_cause;
use cairn_fleet::execution_lifetime::describe_runner_stop;
use cairn_fleet::preparation::stamp_preparation_refusals;
use cairn_fleet::unix_time_ms;
use cairn_uri::normalize_executor_name;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ListenerRotationPendingMachine {
    pub executor_id: String,
    pub name: String,
    pub presence_cause: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ListenerRotationStatus {
    pub staged_fingerprint: String,
    pub started_at_unix_ms: u64,
    pub pending_executor_ids: Vec<String>,
}

pub trait ListenerRotationControl: Send + Sync {
    fn pending(&self) -> Result<Option<ListenerRotationStatus>, String>;
    fn regenerate(&self, started_at_unix_ms: u64) -> Result<ListenerRotationStatus, String>;
    fn force_cutover(&self) -> Result<Vec<String>, String>;
    fn update_endpoints(&self, endpoints: Vec<String>) -> Result<(), String>;
    fn hold_for_connection(&self, executor_id: &str, display_name: &str) -> Result<(), String>;
    fn undeclared_holds(&self) -> Result<std::collections::BTreeMap<String, String>, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutorDisconnectOrigin {
    RunnerInitiated,
    PeerOrIo,
    ExecutorInitiated(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkRemediation {
    Healthy,
    Bounce {
        executor_id: String,
        generation: u64,
        cause: LinkStallCause,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkStallCause {
    Silence {
        silence_ms: u64,
        pump_silence_ms: Option<u64>,
    },
    TelemetryFrozen {
        // WHY: counted in awake time, because wall time runs while the host sleeps and a sleep
        // is not a freeze.
        frozen_ms: u64,
    },
}

impl LinkStallCause {
    pub fn describe(&self) -> String {
        match self {
            Self::Silence {
                silence_ms,
                pump_silence_ms,
            } => match pump_silence_ms {
                Some(pump_silence_ms) => format!(
                    "the link recorded nothing for {silence_ms}ms (socket reader last turned over {pump_silence_ms}ms ago)"
                ),
                None => format!("the link recorded nothing for {silence_ms}ms"),
            },
            Self::TelemetryFrozen { frozen_ms } => format!(
                "heartbeats kept arriving but the facts they carry have not been recomputed for {frozen_ms}ms of runner-awake time"
            ),
        }
    }

    pub fn detail(&self) -> serde_json::Value {
        match self {
            Self::Silence {
                silence_ms,
                pump_silence_ms,
            } => serde_json::json!({
                "stall_kind": "silence",
                "silence_ms": silence_ms,
                "pump_silence_ms": pump_silence_ms,
            }),
            Self::TelemetryFrozen { frozen_ms } => serde_json::json!({
                "stall_kind": "telemetry_frozen",
                "frozen_ms": frozen_ms,
            }),
        }
    }

    pub fn is_paced(&self) -> bool {
        matches!(self, Self::TelemetryFrozen { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkStallBounds {
    pub silence_ms: u64,
    pub telemetry_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StalledLinkAbandonment {
    pub disconnected: bool,
    pub abandoned_attempts: usize,
    pub abandoned_in_flight: usize,
    pub last_known_state: Option<ExecutorSubstrateState>,
}

impl Default for LinkStallBounds {
    fn default() -> Self {
        Self {
            silence_ms: EXECUTOR_LINK_STALL_REMEDIATION_MS,
            telemetry_ms: EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS,
        }
    }
}

use cairn_fleet::enrollment::EnrolledRemoteRecord;
use cairn_fleet::enrollment::REMOTE_CONNECTION_TIMELINE_LIMIT;

pub struct ExecutorHello {
    pub advertisement: ExecutorAdvertisement,
    pub warm_roots: cairn_common::executor_protocol::WarmRootInventory,
    pub executor_build_id: Option<String>,
    pub last_update: Option<UpdateReport>,
    pub peer_protocol: cairn_common::executor_protocol::PeerProtocol,
}

impl ExecutorHello {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn simulated(advertisement: ExecutorAdvertisement) -> Self {
        use cairn_common::executor_protocol::{PeerFeature, PeerProtocol};
        Self {
            peer_protocol: PeerProtocol::accept(PeerFeature::WorkPolicy.since() - 1).unwrap(),
            ..Self::current(advertisement)
        }
    }

    pub fn current(advertisement: ExecutorAdvertisement) -> Self {
        Self {
            advertisement,
            warm_roots: Default::default(),
            executor_build_id: None,
            last_update: None,
            peer_protocol: cairn_common::executor_protocol::PeerProtocol::CURRENT,
        }
    }
}

impl Fleet {
    pub fn attach_executor(&self, sender: mpsc::UnboundedSender<ExecutorMessage>) -> u64 {
        self.attach_colocated_advertising(sender, Vec::new())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn attach_executor_ending_output(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
    ) -> u64 {
        let generation = self.attach_executor(sender);
        if let Some(connection) = self.lock_connections().get_mut(COLOCATED_EXECUTOR_ID) {
            Arc::make_mut(&mut connection.advertisement)
                .capabilities
                .resident_output_end = true;
        }
        generation
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn attach_executor_with_toolchains(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: &[&str],
    ) -> u64 {
        let generation = self.attach_colocated_advertising(
            sender,
            toolchains.iter().map(|name| name.to_string()).collect(),
        );
        if let Some(connection) = self.lock_connections().get_mut(COLOCATED_EXECUTOR_ID) {
            Arc::make_mut(&mut connection.advertisement)
                .capabilities
                .service_recovery = true;
        }
        generation
    }

    pub(super) fn attach_colocated_advertising(
        &self,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        toolchains: Vec<String>,
    ) -> u64 {
        let advertisement = ExecutorAdvertisement {
            identity: ExecutorIdentity {
                device_id: "local-device".into(),
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                display_name: "Local executor".into(),
            },
            capabilities: ExecutorCapabilities {
                cross_linux_targets: Vec::new(),
                os: std::env::consts::OS.into(),
                arch: std::env::consts::ARCH.into(),
                logical_cores: 1,
                concurrency_capacity: None,
                toolchains,
                projects_served: Vec::new(),
                disk_budget_bytes: None,
                memory_budget_bytes: None,
                sandbox: None,
                toolchain_detection: None,
                build_prerequisites: None,
                containment: None,
                page_call_programs: None,
                github_credential: None,
                publish_isolation: None,
                windows_isolation: None,
                machine_services: Vec::new(),
                credential_floor_service_residents: false,
                resident_output_end: false,
                terminal_command_hold: false,
                service_recovery: false,
                service_bounds: None,
                fence_unavailable: None,
            },
            current_load: 0,
            observed_at_unix_ms: unix_time_ms(),
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
            node_scratches: Vec::new(),
        };
        self.attach_advertised_executor(ExecutorHello::current(advertisement), sender, true)
            .expect("a colocated attach places no listener rotation hold and cannot fail")
    }

    pub fn attach_advertised_executor(
        &self,
        hello: ExecutorHello,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        colocated: bool,
    ) -> Result<u64, String> {
        let ExecutorHello {
            advertisement,
            warm_roots,
            executor_build_id,
            last_update,
            peer_protocol,
        } = hello;
        let executor_id = advertisement.identity.executor_id.clone();
        let identity = self.addressed_identity(&advertisement.identity, colocated);
        if !executor_names_match(&identity.display_name, &advertisement.identity.display_name) {
            log::warn!(
                "executor_id={executor_id} advertises the name {:?} but is enrolled as {:?}; addressing it as {:?} (its executor.json predates a rename)",
                advertisement.identity.display_name,
                identity.display_name,
                identity.display_name
            );
        }
        let public_name = normalize_executor_name(&identity.display_name)
            .or_else(|| normalize_executor_name(&executor_id))
            .unwrap_or_else(|| executor_id.clone());
        if let Some(policy) = self
            .desired_runtime_policies
            .lock()
            .unwrap()
            .get(&executor_id)
            .cloned()
        {
            let _ = sender.send(ExecutorMessage::RuntimePolicyRequest {
                correlation_id: uuid::Uuid::new_v4().to_string(),
                policy,
            });
        }
        if let Some(roots) = self.weight_roots_message(&executor_id) {
            let _ = sender.send(roots);
        }
        let update_hold = self.self_update.lock().unwrap().holds(&executor_id);
        let generation = {
            let mut generations = self.connection_generations.lock().unwrap();
            let generation = generations
                .get(&executor_id)
                .copied()
                .unwrap_or(0)
                .checked_add(1)
                .expect("executor connection generation exhausted");
            generations.insert(executor_id.clone(), generation);
            generation
        };
        self.link_absence_since.lock().unwrap().remove(&executor_id);
        if executor_id == COLOCATED_EXECUTOR_ID {
            self.colocated_attached_once
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let advertised_scratches = advertisement.node_scratches.clone();
        self.host_memory_history
            .lock()
            .unwrap()
            .invalidate_member(&executor_id, "executor link attached or replaced");
        let mut connection = ExecutorConnectionState {
            identity,
            host_memory_history: self.host_memory_history.clone(),
            advertisement: Arc::new(advertisement),
            windows_sample_received_at: None,
            windows_probe_received_at: None,
            windows_probe_watermark: 0,
            windows_sample_boot_id: None,
            windows_sample_watermark: 0,
            warm_roots: Arc::new(warm_roots::WarmRootSet::from_inventory(warm_roots)),
            warm_roots_resync_requested: false,
            object_link: Arc::default(),
            generation,
            sender,
            snapshot: Arc::default(),
            posted_account: None,
            snapshots_received: 0,
            dev_inventory_sweep_claimed: false,
            witnessed_grants: HashSet::new(),
            last_progress_unix_ms: unix_time_ms(),
            health: Arc::default(),
            publishes_machine_samples: false,
            live_usage: load::LiveUsageIndex::default(),
            batch_progress: Default::default(),
            executor_build_id,
            last_update,
            peer_protocol,
            colocated,
            drained: true,
            drain_blockers: Vec::new(),
            drain_state: Default::default(),
            lease: None,
            work_policy: None,
            capacity_reservation: Default::default(),
            capacity_revision: 0,
            update_hold,
            machine_role: MachineRole::General,
            publish_kinds: Vec::new(),
            model_residents: Vec::new(),
            preparation_refusals: HashMap::new(),
            link_clock: Arc::default(),
            offer_silence: None,
            offer_answers: 0,
            offer_probe: None,
            link_path: None,
            room: None,
        };
        connection.link_clock.facts_recomputed();
        connection.link_clock.attached();
        let replaced_generation = {
            let projection = self.drain_projection.lock().unwrap();
            let mut connections = self.lock_connections();
            let stamp = projection.link_stamp(&executor_id, None);
            connection.drain_state = stamp.state;
            connection.drain_blockers = connection.drain_state.blockers.clone();
            connection.drained = !connection.drain_blockers.is_empty();
            connection.lease = stamp.lease;
            connection.capacity_reservation = projection.capacity_reservation(&executor_id);
            if projection.initialized && !projection.leases_loading {
                connection.reconcile_work_policy();
            }
            self.runner_events
                .record(runner_events::RunnerEvent::drain_changed(
                    &executor_id,
                    generation,
                    &connection.drain_state,
                ));
            // WHY: enqueued before either boundary is released, so a newer publication enqueues
            // after this frame and sees the inserted connection.
            if let Some(enabled) = stamp.changed_refusal {
                let _ = connection
                    .sender
                    .send(cairn_fleet::drain_projection::drain_mode_message(enabled));
            }
            stamp_preparation_refusals(
                &mut self.preparation_refusals.lock().unwrap(),
                &mut connection,
            );
            // WHY: read under the table lock `hydrate_machine_roles` also holds, so an adoption
            // is either seen here or restamps this entry once inserted.
            connection.machine_role = self.machine_role(&executor_id);
            connection.publish_kinds = self.publish_kinds(&executor_id);
            // WHY: under the same lock the model pass takes first when it publishes residents.
            connection.model_residents =
                self.model_residents_named(&executor_public_name(&connection));
            if !colocated {
                self.remember_remote_advertised_name(
                    &executor_id,
                    &connection.advertisement.identity.display_name,
                );
            }
            connections
                .insert(executor_id.clone(), connection)
                .map(|previous| previous.generation)
        };
        if let Some(replaced_generation) = replaced_generation {
            if colocated {
                self.fail_for_executor(
                    &executor_id,
                    "executor connection was replaced before returning a result",
                );
            } else {
                log::info!(
                    "executor_id={executor_id} generation {generation} replaced generation {replaced_generation} without a close; holding its work for reconciliation"
                );
                self.end_link_generation(
                    &executor_id,
                    replaced_generation,
                    &ExecutorDisconnectOrigin::PeerOrIo,
                );
            }
        }
        self.emit_node_scratch_event(NodeScratchEvent::Advertised {
            executor_id: executor_id.clone(),
            generation,
            replicas: advertised_scratches,
        });
        // WHY: rotation staging writes its record before it snapshots the fleet, so a hold
        // taken after insertion and before return leaves no window; taken earlier, a rotation
        // could see neither. A hold that cannot persist rolls the attach back, ahead of
        // rebinding, so a refusal loses no carried work.
        if !colocated {
            if let Err(error) =
                self.hold_listener_rotation_for_connection(&executor_id, &public_name)
            {
                let mut connections = self.lock_connections();
                if connections
                    .get(&executor_id)
                    .is_some_and(|entry| entry.generation == generation)
                {
                    connections.remove(&executor_id);
                }
                return Err(error);
            }
        }
        let carried = self.rebind_held_executions(&executor_id, generation);
        if !carried.is_empty() {
            log::info!(
                "executor_id={executor_id} reattached at generation {generation} carrying {} held execution(s)",
                carried.len()
            );
            self.unreconciled_executions
                .lock()
                .unwrap()
                .insert(executor_id.clone(), (generation, carried));
        }
        if !colocated {
            if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(&executor_id) {
                record.link = RemoteLinkState::Connected {
                    generation,
                    since_unix_ms: unix_time_ms(),
                };
                record.protocol_refusal = None;
                record.unreturned_update = None;
            }
        }
        self.dispatcher_attached(&executor_id, generation);
        self.connection_ready.notify_waiters();
        self.publisher_changes.bump();
        self.windows_publisher_facts_posted(&executor_id);
        Ok(generation)
    }

    pub async fn wait_for_enrolled_remote(&self, executor_id: &str, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let notified = self.connection_ready.notified();
            if self
                .lock_connections()
                .get(executor_id)
                .is_some_and(|entry| !entry.sender.is_closed())
            {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return false;
            }
        }
    }

    pub async fn wait_for_named_executor(&self, executor_name: &str) {
        loop {
            let notified = self.connection_ready.notified();
            if self.named_executor_is_connected(executor_name) {
                return;
            }
            notified.await;
        }
    }

    pub(crate) async fn wait_for_first_colocated_attach(&self, bound: std::time::Duration) -> bool {
        self.colocated_attached_once
            .load(std::sync::atomic::Ordering::Acquire)
            || tokio::time::timeout(bound, self.wait_for_named_executor(LOCAL_EXECUTOR_NAME))
                .await
                .is_ok()
    }

    pub fn named_executor_is_connected(&self, executor_name: &str) -> bool {
        self.lock_connections().values().any(|entry| {
            !entry.sender.is_closed()
                && executor_names_match(&executor_public_name(entry), executor_name)
        })
    }

    pub fn disconnect_advertised_executor(&self, executor_id: &str, generation: u64) -> bool {
        self.disconnect_advertised_executor_with_origin(
            executor_id,
            generation,
            ExecutorDisconnectOrigin::PeerOrIo,
        )
    }

    pub fn disconnect_advertised_executor_with_origin(
        &self,
        executor_id: &str,
        generation: u64,
        origin: ExecutorDisconnectOrigin,
    ) -> bool {
        let disconnected = {
            let mut connections = self.lock_connections();
            if connections
                .get(executor_id)
                .is_some_and(|entry| entry.generation == generation)
            {
                connections.remove(executor_id);
                self.host_memory_history
                    .lock()
                    .unwrap()
                    .invalidate_member(executor_id, "configured member disconnected");
                true
            } else {
                false
            }
        };
        if disconnected {
            if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
                let last_seen = unix_time_ms();
                record.last_seen_unix_ms = Some(last_seen);
                record.link = RemoteLinkState::Absent {
                    last_beat_unix_ms: Some(last_seen),
                    last_reason: match &origin {
                        ExecutorDisconnectOrigin::RunnerInitiated => {
                            "the runner closed this link".to_string()
                        }
                        ExecutorDisconnectOrigin::PeerOrIo => {
                            "the link went away; the machine reconnects on its own".to_string()
                        }
                        ExecutorDisconnectOrigin::ExecutorInitiated(reason) => {
                            format!("the executor closed this link: {reason}")
                        }
                    },
                };
            }
            self.link_absence_since
                .lock()
                .unwrap()
                .entry(executor_id.to_string())
                .or_insert_with(link_clock::monotonic_now_ns);
            if executor_id == COLOCATED_EXECUTOR_ID {
                self.disconnect_origins
                    .lock()
                    .unwrap()
                    .insert((executor_id.to_string(), generation), origin.clone());
            }
            self.end_link_generation(executor_id, generation, &origin);
        }
        disconnected
    }

    pub(super) fn end_link_generation(
        &self,
        executor_id: &str,
        generation: u64,
        origin: &ExecutorDisconnectOrigin,
    ) {
        let stopped_at = self.runner_stop.at();
        let diagnostic = match stopped_at {
            Some(at) => format!(
                "this runner began shutting down at {} before the request returned a result",
                describe_runner_stop(at)
            ),
            None => "executor connection closed before returning a result".to_string(),
        };
        let cause = match (origin, stopped_at) {
            (ExecutorDisconnectOrigin::RunnerInitiated, Some(stopped_at_unix_ms)) => {
                queue::GenerationEndCause::RunnerStopping { stopped_at_unix_ms }
            }
            (ExecutorDisconnectOrigin::RunnerInitiated, None) => {
                queue::GenerationEndCause::MachineGone
            }
            (
                ExecutorDisconnectOrigin::PeerOrIo | ExecutorDisconnectOrigin::ExecutorInitiated(_),
                _,
            ) => queue::GenerationEndCause::LinkGap,
        };
        let machine_gone = matches!(cause, queue::GenerationEndCause::MachineGone);
        let sweep =
            self.queue
                .end_generation(executor_id, generation, cause, &diagnostic, unix_time_ms());
        if !sweep.released_offers.is_empty() {
            log::info!(
                "returned {} offered entr(ies) to the queue for executor_id={executor_id}: nothing had been claimed on them",
                sweep.released_offers.len()
            );
        }
        self.dispatcher_detached(executor_id, generation, &sweep.released_offers);
        self.fail_adapter_stages(executor_id, generation);
        match origin {
            ExecutorDisconnectOrigin::RunnerInitiated => {
                self.fail_calls_for_executor(executor_id, &diagnostic);
            }
            ExecutorDisconnectOrigin::PeerOrIo | ExecutorDisconnectOrigin::ExecutorInitiated(_) => {
                self.hold_executions_across_link_gap(executor_id, sweep.held_claims);
            }
        }
        if machine_gone {
            self.settle_purpose_debts_for_lost_machine(
                executor_id,
                "the runner ended this machine's link on its own authority",
            );
        }
        self.connection_ready.notify_waiters();
        self.publisher_changes.bump();
        self.windows_publisher_facts_posted(executor_id);
    }

    pub fn publish_executor_listener(&self, advertisement: ExecutorListenerAdvertisement) {
        let previous = self
            .executor_listener
            .current
            .lock()
            .unwrap()
            .replace(advertisement.clone());
        if previous.as_ref() != Some(&advertisement) {
            self.runner_events.record(
                runner_events::RunnerEvent::new(runner_events::RunnerEventKind::ListenerRestaged)
                    .detail(serde_json::json!({
                        "previous_cert_sha256": previous.map(|previous| previous.cert_sha256),
                        "cert_sha256": advertisement.cert_sha256,
                        "endpoints": advertisement.endpoints,
                    })),
            );
        }
        self.executor_listener
            .updates
            .send_replace(Some(advertisement));
    }

    pub fn executor_listener(&self) -> Option<ExecutorListenerAdvertisement> {
        self.executor_listener.current.lock().unwrap().clone()
    }

    pub fn register_listener_rotation_control(&self, control: Arc<dyn ListenerRotationControl>) {
        *self.listener_rotation_control.lock().unwrap() = Some(control);
    }

    pub(super) fn hold_listener_rotation_for_connection(
        &self,
        executor_id: &str,
        display_name: &str,
    ) -> Result<(), String> {
        let control = self.listener_rotation_control.lock().unwrap().clone();
        let Some(control) = control else {
            return Ok(());
        };
        control.hold_for_connection(executor_id, display_name)
    }

    pub(super) fn listener_rotation_undeclared_holds(
        &self,
    ) -> std::collections::BTreeMap<String, String> {
        let control = self.listener_rotation_control.lock().unwrap().clone();
        control
            .and_then(|control| control.undeclared_holds().ok())
            .unwrap_or_default()
    }

    pub fn listener_rotation_status(&self) -> Result<Option<ListenerRotationStatus>, String> {
        let control = self.listener_rotation_control.lock().unwrap().clone();
        control.map(|control| control.pending()).unwrap_or(Ok(None))
    }

    pub fn regenerate_listener_certificate(&self) -> Result<ListenerRotationStatus, String> {
        let control = self
            .listener_rotation_control
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "the executor listener is not serving".to_string())?;
        control.regenerate(unix_time_ms())
    }

    pub fn force_listener_rotation_cutover(&self) -> Result<Vec<String>, String> {
        let control = self
            .listener_rotation_control
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "the executor listener is not serving".to_string())?;
        control.force_cutover()
    }

    pub fn serves_executor_listener(&self) -> bool {
        self.listener_rotation_control.lock().unwrap().is_some()
    }

    pub fn update_listener_endpoints(&self, endpoints: Vec<String>) -> Result<(), String> {
        let control = self
            .listener_rotation_control
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| "the executor listener is not serving".to_string())?;
        control.update_endpoints(endpoints)
    }

    pub fn listener_rotation_pending_machines(
        &self,
        ids: &[String],
    ) -> Vec<ListenerRotationPendingMachine> {
        // WHY: lock order: `connections` is taken and released before `enrolled_remotes`.
        let connected: HashMap<String, String> = self
            .lock_connections()
            .values()
            .filter(|entry| !entry.colocated && !entry.sender.is_closed())
            .map(|entry| {
                (
                    entry.identity.executor_id.clone(),
                    executor_public_name(entry),
                )
            })
            .collect();
        let held = self.listener_rotation_undeclared_holds();
        let enrolled = self.enrolled_remotes.lock().unwrap();
        ids.iter()
            .map(|id| match enrolled.get(id) {
                Some(record) => ListenerRotationPendingMachine {
                    executor_id: id.clone(),
                    name: record.name.clone(),
                    presence_cause: match &record.link {
                        RemoteLinkState::Connected { .. } => {
                            "connected; acknowledgement has not arrived".into()
                        }
                        RemoteLinkState::NeverConnected { .. } | RemoteLinkState::Absent { .. } => {
                            presence_cause(&record.link)
                        }
                        RemoteLinkState::Bootstrapping { .. }
                        | RemoteLinkState::BootstrapFailed { .. }
                        | RemoteLinkState::BootstrapHeld { .. } => {
                            "bootstrap-only; excluded from the gate".into()
                        }
                    },
                },
                None => match connected.get(id) {
                    Some(name) => ListenerRotationPendingMachine {
                        executor_id: id.clone(),
                        name: name.clone(),
                        presence_cause: "connected; acknowledgement has not arrived".into(),
                    },
                    None => match held.get(id) {
                        Some(name) => ListenerRotationPendingMachine {
                            executor_id: id.clone(),
                            name: name.clone(),
                            presence_cause:
                                "dialed in without an enrollment record; the link has since dropped"
                                    .into(),
                        },
                        None => ListenerRotationPendingMachine {
                            executor_id: id.clone(),
                            name: id.clone(),
                            presence_cause: "enrollment changed while status was read".into(),
                        },
                    },
                },
            })
            .collect()
    }

    pub fn subscribe_executor_listener(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ExecutorListenerAdvertisement>> {
        self.executor_listener.updates.subscribe()
    }

    pub fn listener_rotation_gate_executor_ids(&self) -> Vec<String> {
        // WHY: lock order: `connections` is taken and released before `enrolled_remotes`.
        let mut ids: Vec<String> = self
            .lock_connections()
            .values()
            .filter(|entry| !entry.colocated && !entry.sender.is_closed())
            .map(|entry| entry.identity.executor_id.clone())
            .collect();
        ids.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, record)| {
                    !matches!(
                        record.link,
                        RemoteLinkState::Bootstrapping { .. }
                            | RemoteLinkState::BootstrapFailed { .. }
                            | RemoteLinkState::BootstrapHeld { .. }
                    )
                })
                .map(|(executor_id, _)| executor_id.clone()),
        );
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn undeclared_connected_executors(&self) -> Vec<(String, String)> {
        // WHY: lock order: `connections` is taken and released before `enrolled_remotes`.
        let connected: Vec<(String, String)> = self
            .lock_connections()
            .values()
            .filter(|entry| !entry.colocated && !entry.sender.is_closed())
            .map(|entry| {
                (
                    entry.identity.executor_id.clone(),
                    executor_public_name(entry),
                )
            })
            .collect();
        let enrolled = self.enrolled_remotes.lock().unwrap();
        let mut machines: Vec<(String, String)> = connected
            .into_iter()
            .filter(|(id, _)| !enrolled.contains_key(id))
            .collect();
        machines.sort();
        machines.dedup();
        machines
    }

    pub fn declare_enrolled_remote(&self, executor_id: &str, name: &str, os: &str, arch: &str) {
        let mut enrolled = self.enrolled_remotes.lock().unwrap();
        let record =
            enrolled
                .entry(executor_id.to_string())
                .or_insert_with(|| EnrolledRemoteRecord {
                    name: name.to_string(),
                    last_reported_name: None,
                    os: os.to_string(),
                    arch: arch.to_string(),
                    link: RemoteLinkState::Absent {
                        last_beat_unix_ms: None,
                        last_reason: "this runner has not seen it since starting".to_string(),
                    },
                    last_attempt: None,
                    retired: Vec::new(),
                    last_seen_unix_ms: None,
                    connection_timeline: VecDeque::new(),
                    last_process_report: None,
                    protocol_refusal: None,
                    unreturned_update: None,
                });
        record.name = name.to_string();
        record.os = os.to_string();
        record.arch = arch.to_string();
        drop(enrolled);
        if !self.lock_connections().contains_key(executor_id) {
            self.link_absence_since
                .lock()
                .unwrap()
                .entry(executor_id.to_string())
                .or_insert_with(link_clock::monotonic_now_ns);
        }
        if let Some(entry) = self.lock_connections().get_mut(executor_id) {
            if !entry.colocated {
                entry.identity.display_name = name.to_string();
                self.remember_remote_advertised_name(
                    executor_id,
                    &entry.advertisement.identity.display_name,
                );
            }
        }
        self.enrollment_gate_changed.notify_waiters();
    }

    pub fn enrolled_remote_name(&self, executor_id: &str) -> Option<String> {
        self.enrolled_remotes
            .lock()
            .unwrap()
            .get(executor_id)
            .map(|record| record.name.clone())
    }

    pub fn addressed_identity(
        &self,
        advertised: &ExecutorIdentity,
        colocated: bool,
    ) -> ExecutorIdentity {
        let mut identity = advertised.clone();
        if colocated {
            return identity;
        }
        if let Some(enrolled) = self
            .enrolled_remote_name(&advertised.executor_id)
            .filter(|name| normalize_executor_name(name).is_some())
        {
            identity.display_name = enrolled;
        }
        identity
    }

    pub fn record_remote_link(&self, executor_id: &str, link: RemoteLinkState) {
        let changed =
            if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
                record.link = link;
                true
            } else {
                false
            };
        if changed {
            self.enrollment_gate_changed.notify_waiters();
        }
    }

    pub fn record_remote_retirement(&self, executor_id: &str, lines: Vec<String>, found: bool) {
        if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
            if found || record.retired.is_empty() {
                record.retired = lines;
            }
        }
    }

    pub fn remote_retirement(&self, executor_id: &str) -> Vec<String> {
        self.enrolled_remotes
            .lock()
            .unwrap()
            .get(executor_id)
            .map(|record| record.retired.clone())
            .unwrap_or_default()
    }

    pub fn record_remote_attach_attempt(
        &self,
        executor_id: &str,
        link: RemoteLinkState,
        attempt: RemoteAttachAttempt,
    ) {
        let changed =
            if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
                record.link = link;
                record.last_attempt = Some(attempt);
                true
            } else {
                false
            };
        if changed {
            self.enrollment_gate_changed.notify_waiters();
        }
    }

    pub fn record_link_path(
        &self,
        executor_id: &str,
        generation: u64,
        path: cairn_common::executor_protocol::ExecutorLinkPath,
    ) {
        if let Some(entry) = self
            .lock_connections()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        {
            entry.link_path = Some(path);
        }
    }

    pub fn record_remote_connection_transition(
        &self,
        executor_id: &str,
        mut transition: RemoteConnectionTransition,
    ) {
        if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
            if transition.phase.ends_generation() {
                if let Some(report) = record
                    .last_process_report
                    .as_ref()
                    .filter(|report| transition.generation == Some(report.generation))
                {
                    transition.memory_at_generation_end = Some(GenerationEndMemory {
                        received_at_unix_ms: report.received_at_unix_ms,
                        process: report.process.clone(),
                    });
                }
            }
            record.connection_timeline.push_back(transition);
            while record.connection_timeline.len() > REMOTE_CONNECTION_TIMELINE_LIMIT {
                record.connection_timeline.pop_front();
            }
        }
    }

    pub fn management(&self) -> &management::ExecutorManagementState {
        &self.management
    }

    pub fn forget_enrolled_remote(&self, executor_id: &str) {
        self.runner_events.forget_reach_history(executor_id);
        if self
            .enrolled_remotes
            .lock()
            .unwrap()
            .remove(executor_id)
            .is_some()
        {
            self.enrollment_gate_changed.notify_waiters();
        }
    }

    pub fn enrollment_gate_changed(&self) -> Arc<tokio::sync::Notify> {
        self.enrollment_gate_changed.clone()
    }

    pub async fn enrollment_admission(
        &self,
    ) -> tokio::sync::OwnedMutexGuard<super::ExecutorEnrollmentGate> {
        self.enrollment_admission.gate.clone().lock_owned().await
    }

    pub fn executor_admission_sealed(&self) -> bool {
        self.enrollment_admission
            .sealed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn take_disconnect_origin(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> Option<ExecutorDisconnectOrigin> {
        self.disconnect_origins
            .lock()
            .unwrap()
            .remove(&(executor_id.to_string(), generation))
    }

    pub fn clear_disconnect_origins(&self, executor_id: &str) {
        self.disconnect_origins
            .lock()
            .unwrap()
            .retain(|(id, _), _| id != executor_id);
    }
}
