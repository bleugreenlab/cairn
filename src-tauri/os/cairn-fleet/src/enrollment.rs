use crate::candidate_survey::presence_cause;
use crate::link_clock;
use cairn_common::executor_protocol::{ExecutorIdentity, GenerationEndMemory};
use cairn_common::wire_vocabulary::PlatformSpec;
use cairn_uri::normalize_executor_name;

use crate::{
    connection::{executor_public_name, matches_selector},
    execution_lifetime::ExecutorPlatform,
};
use crate::{rollout, runner_events, runtime::FleetRuntime, unix_time_ms, unreturned};
use cairn_common::executor_protocol::{
    executor_names_match, ExecutorSelector, LOCAL_EXECUTOR_NAME,
};
use cairn_common::executor_protocol::{
    EnrolledRemote, ExecutorListenerAdvertisement, ProcessTelemetry, RemoteAttachAttempt,
    RemoteConnectionTransition, RemoteLinkState,
};
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, ExecutorSubstrateState, UpdateReport,
    EXECUTOR_LINK_STALL_REMEDIATION_MS, EXECUTOR_TELEMETRY_STALL_REMEDIATION_MS,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolRefusalRun {
    expected: u32,
    received: u32,
    first_unix_ms: u64,
    last_unix_ms: u64,
    count: u32,
}

impl ProtocolRefusalRun {
    pub fn extended(
        previous: Option<Self>,
        expected: u32,
        received: u32,
        now_unix_ms: u64,
    ) -> Self {
        match previous {
            Some(run) if run.expected == expected && run.received == received => Self {
                last_unix_ms: now_unix_ms,
                count: run.count.saturating_add(1),
                ..run
            },
            _ => Self {
                expected,
                received,
                first_unix_ms: now_unix_ms,
                last_unix_ms: now_unix_ms,
                count: 1,
            },
        }
    }

    pub fn stranding(
        self,
        target: &str,
        artifacts: &HashMap<String, rollout::ArtifactBuild>,
    ) -> Option<cairn_common::executor_protocol::StrandedExecutor> {
        let rollout::ArtifactBuild::Unavailable(unavailable) = artifacts.get(target)? else {
            return None;
        };
        Some(cairn_common::executor_protocol::StrandedExecutor {
            target: target.to_string(),
            expected_protocol: self.expected,
            received_protocol: self.received,
            newest_held_protocol: unavailable.newest_held_protocol,
            reason: unavailable.reason.clone(),
            refused_since_unix_ms: self.first_unix_ms,
            last_refused_unix_ms: self.last_unix_ms,
            refusals: self.count,
        })
    }
}

pub fn enrolled_artifact_target(os: &str, arch: &str) -> Option<&'static str> {
    cairn_common::executor_protocol::RemotePlatform::from_os_arch(
        &os.to_ascii_lowercase(),
        &arch.to_ascii_lowercase(),
    )
    .map(cairn_common::executor_protocol::RemotePlatform::target)
}

#[derive(Debug, Clone)]
pub struct GenerationProcessReport {
    pub generation: u64,
    pub received_at_unix_ms: u64,
    pub process: ProcessTelemetry,
}

pub const REMOTE_CONNECTION_TIMELINE_LIMIT: usize = 32;

#[derive(Debug, Clone)]
pub struct EnrolledRemoteRecord {
    pub name: String,
    pub last_reported_name: Option<String>,
    pub os: String,
    pub arch: String,
    pub link: RemoteLinkState,
    pub last_attempt: Option<RemoteAttachAttempt>,
    pub retired: Vec<String>,
    pub last_seen_unix_ms: Option<u64>,
    pub connection_timeline: VecDeque<RemoteConnectionTransition>,
    // WHY: held on the enrollment rather than the connection, because a kill
    // destroys the connection and with it the size that got it killed.
    pub last_process_report: Option<GenerationProcessReport>,
    pub protocol_refusal: Option<ProtocolRefusalRun>,
    pub unreturned_update: Option<cairn_common::executor_protocol::UnreturnedUpdate>,
}

#[derive(Debug)]
pub struct ExecutorListenerPublication {
    pub current: Mutex<Option<ExecutorListenerAdvertisement>>,
    pub updates: tokio::sync::watch::Sender<Option<ExecutorListenerAdvertisement>>,
}

impl Default for ExecutorListenerPublication {
    fn default() -> Self {
        let (updates, _) = tokio::sync::watch::channel(None);
        Self {
            current: Mutex::new(None),
            updates,
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn unattached_enrolled_remotes(&self) -> Vec<EnrolledRemote> {
        // WHY: Release the connection lock before taking the enrollment lock.
        let attached: HashSet<String> = self.connections.lock().keys().cloned().collect();
        let enrolled = self.enrolled_remotes.lock().unwrap().clone();
        let roles = self.machine_roles.lock().unwrap().clone();
        let artifacts = self.executor_artifact_builds.lock().unwrap().clone();
        let returns_by: HashMap<_, _> = {
            let rollout = self.self_update.lock().unwrap();
            enrolled
                .keys()
                .filter_map(|id| rollout.returns_by(id).map(|at| (id.clone(), at)))
                .collect()
        };
        let now = unix_time_ms();
        let projection = self.drain_projection.lock().unwrap();
        let mut values: Vec<_> = enrolled
            .iter()
            .filter(|(executor_id, _)| !attached.contains(*executor_id))
            .map(|(executor_id, record)| EnrolledRemote {
                reach_history: self.runner_events.reach_history(executor_id),
                absence_since_unix_ms: Some(self.link_absent_since(executor_id, now)),
                update_returns_by_unix_ms: returns_by.get(executor_id).copied(),
                drain_state: projection.view(executor_id),
                stranded: record.protocol_refusal.and_then(|refusal| {
                    refusal.stranding(
                        enrolled_artifact_target(&record.os, &record.arch)?,
                        &artifacts,
                    )
                }),
                unreturned_update: record.unreturned_update.clone(),
                drained: !projection.blockers(executor_id).is_empty(),
                role: roles.get(executor_id).copied().unwrap_or_default(),
                executor_id: executor_id.clone(),
                name: record.name.clone(),
                os: record.os.clone(),
                arch: record.arch.clone(),
                link: record.link.clone(),
                last_attempt: record.last_attempt.clone(),
                last_seen_unix_ms: record.last_seen_unix_ms,
                retired: record.retired.clone(),
                connection_timeline: record.connection_timeline.iter().rev().cloned().collect(),
                lease: projection.leases.get(executor_id).map(|view| {
                    cairn_common::executor_protocol::DetachedLease {
                        lease_id: view.lease.id.clone(),
                        holder_node_uri: view.lease.holder_node_uri.clone(),
                        expires_at_unix_ms: view.expires_at_ms(),
                        family: view.family.iter().cloned().collect(),
                    }
                }),
            })
            .collect();
        values.sort_by(|a, b| a.name.cmp(&b.name));
        values
    }

    pub fn record_protocol_refusal(
        &self,
        executor_id: &str,
        expected: u32,
        received: u32,
    ) -> Option<cairn_common::executor_protocol::StrandedExecutor> {
        let (run, target) = {
            let mut enrolled = self.enrolled_remotes.lock().unwrap();
            let record = enrolled.get_mut(executor_id)?;
            let run = ProtocolRefusalRun::extended(
                record.protocol_refusal,
                expected,
                received,
                unix_time_ms(),
            );
            record.protocol_refusal = Some(run);
            (run, enrolled_artifact_target(&record.os, &record.arch))
        };
        let artifacts = self.executor_artifact_builds.lock().unwrap();
        run.stranding(target?, &artifacts)
    }

    pub(crate) fn note_unreturned(&self, unreturned: Vec<rollout::Unreturned>, now_unix_ms: u64) {
        for conclusion in unreturned {
            self.conclude_unreturned_update(
                &conclusion.executor_id,
                &conclusion.build_id,
                conclusion.directed_at_unix_ms,
                now_unix_ms,
            );
        }
    }

    pub fn conclude_unreturned_update(
        &self,
        executor_id: &str,
        build_id: &str,
        directed_at_unix_ms: u64,
        now_unix_ms: u64,
    ) -> bool {
        let recovery = {
            let mut enrolled = self.enrolled_remotes.lock().unwrap();
            let Some(record) = enrolled.get_mut(executor_id) else {
                return false;
            };
            let update = cairn_common::executor_protocol::UnreturnedUpdate {
                build_id: build_id.to_string(),
                directed_at_unix_ms,
                concluded_at_unix_ms: now_unix_ms,
                restart: None,
            };
            record.unreturned_update = Some(update.clone());
            unreturned::UpdateRecovery {
                executor_id: executor_id.to_string(),
                name: record.name.clone(),
                last_seen_unix_ms: record.last_seen_unix_ms,
                update,
            }
        };
        self.update_recoveries.push(recovery);
        true
    }

    pub fn take_update_recoveries(&self) -> Vec<unreturned::UpdateRecovery> {
        self.update_recoveries.take()
    }

    pub fn update_recovery_arrived(&self) -> Arc<tokio::sync::Notify> {
        self.update_recoveries.arrived()
    }

    pub fn record_update_restart(
        &self,
        executor_id: &str,
        build_id: &str,
        restart: cairn_common::executor_protocol::UpdateRestart,
    ) -> bool {
        let recorded = self
            .enrolled_remotes
            .lock()
            .unwrap()
            .get_mut(executor_id)
            .and_then(|record| record.unreturned_update.as_mut())
            .filter(|update| update.build_id == build_id)
            .map(|update| update.restart = Some(restart.clone()))
            .is_some();
        if let Some(outcome) = &restart.outcome {
            log::info!(
                "executor self-update restart executor_id={executor_id} build={build_id}: {outcome}"
            );
            self.runner_events.record(
                runner_events::RunnerEvent::new(runner_events::RunnerEventKind::ExecutorSelfUpdate)
                    .executor(executor_id)
                    .cause(unreturned::restart_text(&restart))
                    .detail(serde_json::json!({
                        "phase": "restarted",
                        "build": build_id,
                    })),
            );
        }
        recorded
    }

    pub fn remember_remote_advertised_name(&self, executor_id: &str, name: &str) {
        if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
            record.last_reported_name = Some(name.to_owned());
        }
    }

    pub fn note_generation_process_telemetry(
        &self,
        executor_id: &str,
        generation: u64,
        process: ProcessTelemetry,
    ) {
        let mut enrolled = self.enrolled_remotes.lock().unwrap();
        let Some(record) = enrolled.get_mut(executor_id) else {
            return;
        };
        if record
            .last_process_report
            .as_ref()
            .is_some_and(|held| held.generation > generation)
        {
            return;
        }
        record.last_process_report = Some(GenerationProcessReport {
            generation,
            received_at_unix_ms: unix_time_ms(),
            process,
        });
    }
}

impl<H> FleetRuntime<H> {
    pub fn recorded_executor_satisfies_selector(
        &self,
        executor_id: &str,
        selector: &ExecutorSelector,
    ) -> Option<bool> {
        if let Some(answer) = self.executor_satisfies_selector(executor_id, selector) {
            return Some(answer);
        }
        let (name, os) = if executor_id == COLOCATED_EXECUTOR_ID {
            (
                LOCAL_EXECUTOR_NAME.to_string(),
                std::env::consts::OS.to_string(),
            )
        } else {
            let enrolled = self.enrolled_remotes.lock().unwrap();
            let record = enrolled.get(executor_id)?;
            (record.name.clone(), record.os.clone())
        };
        if selector
            .name
            .as_deref()
            .is_some_and(|wanted| !executor_names_match(wanted, &name))
            || selector
                .os
                .as_deref()
                .is_some_and(|wanted| !wanted.eq_ignore_ascii_case(&os))
        {
            return Some(false);
        }
        let needs_advertisement = !selector.required_toolchains.is_empty()
            || selector.requires_macos_nested_sandbox_write
            || selector.containment.is_some();
        (!needs_advertisement).then_some(true)
    }

    pub fn executor_ids_named(&self, name: &str) -> Vec<String> {
        let mut ids: std::collections::BTreeSet<String> = self
            .connections
            .lock()
            .iter()
            .filter(|(_, entry)| executor_names_match(name, &executor_public_name(entry)))
            .map(|(executor_id, _)| executor_id.clone())
            .collect();
        ids.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, record)| executor_names_match(name, &record.name))
                .map(|(executor_id, _)| executor_id.clone()),
        );
        if executor_names_match(name, LOCAL_EXECUTOR_NAME) {
            ids.insert(COLOCATED_EXECUTOR_ID.to_string());
        }
        ids.into_iter().collect()
    }

    pub fn executor_platform(&self, executor_id: &str) -> Option<ExecutorPlatform> {
        if let Some(entry) = self.connections.lock().get(executor_id) {
            return Some(ExecutorPlatform::advertised(
                &entry.advertisement.capabilities,
            ));
        }
        if executor_id == COLOCATED_EXECUTOR_ID {
            return Some(ExecutorPlatform::this_process());
        }
        self.enrolled_remotes
            .lock()
            .unwrap()
            .get(executor_id)
            .map(|record| ExecutorPlatform {
                os: record.os.to_ascii_lowercase(),
                arch: record.arch.to_ascii_lowercase(),
            })
    }

    pub fn executor_platform_named(&self, name: &str) -> Option<String> {
        let label = |os: &str, arch: &str| {
            PlatformSpec {
                os,
                arch: Some(arch).filter(|arch| !arch.is_empty()),
            }
            .to_string()
            .to_ascii_lowercase()
        };
        let mut platforms: std::collections::BTreeSet<String> = self
            .connections
            .lock()
            .values()
            .filter(|entry| executor_names_match(name, &executor_public_name(entry)))
            .map(|entry| {
                let capabilities = &entry.advertisement.capabilities;
                label(&capabilities.os, &capabilities.arch)
            })
            .collect();
        platforms.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .values()
                .filter(|record| executor_names_match(name, &record.name))
                .map(|record| label(&record.os, &record.arch)),
        );
        if executor_names_match(name, LOCAL_EXECUTOR_NAME) {
            platforms.insert(label(std::env::consts::OS, std::env::consts::ARCH));
        }
        let mut platforms = platforms.into_iter();
        match (platforms.next(), platforms.next()) {
            (Some(platform), None) => Some(platform),
            _ => None,
        }
    }

    pub fn executor_satisfies_selector(
        &self,
        executor_id: &str,
        selector: &ExecutorSelector,
    ) -> Option<bool> {
        self.connections
            .lock()
            .get(executor_id)
            .map(|entry| matches_selector(entry, selector))
    }
}

pub(crate) struct EnrolledRemotesLoaded(tokio::sync::watch::Sender<bool>);

impl Default for EnrolledRemotesLoaded {
    fn default() -> Self {
        Self(tokio::sync::watch::channel(true).0)
    }
}

impl<H> FleetRuntime<H> {
    pub fn expect_enrolled_remotes(&self) {
        self.enrolled_remotes_loaded.0.send_replace(false);
    }

    pub fn mark_enrolled_remotes_loaded(&self) {
        self.enrolled_remotes_loaded.0.send_replace(true);
        self.notify_enrollment_gate_changed();
    }

    pub(crate) async fn await_enrolled_remotes_loaded(&self) {
        let mut loaded = self.enrolled_remotes_loaded.0.subscribe();
        let _ = loaded.wait_for(|loaded| *loaded).await;
    }

    // WHY: a caller that concludes from a machine's absence reads this before `enrolled_remotes`;
    // read afterwards, it could vouch for a map that was still being filled.
    pub fn enrolled_remotes_loaded(&self) -> bool {
        *self.enrolled_remotes_loaded.0.borrow()
    }

    pub fn is_enrolled_remote(&self, executor_id: &str) -> bool {
        self.enrolled_remotes
            .lock()
            .unwrap()
            .contains_key(executor_id)
    }
}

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

pub struct ExecutorHello {
    pub advertisement: ExecutorAdvertisement,
    pub warm_roots: cairn_common::executor_protocol::WarmRootInventory,
    pub executor_build_id: Option<String>,
    pub last_update: Option<UpdateReport>,
    pub peer_protocol: cairn_common::executor_protocol::PeerProtocol,
    #[cfg(any(test, feature = "test-utils"))]
    pub simulated: bool,
}

impl ExecutorHello {
    pub fn colocated(toolchains: Vec<String>) -> Self {
        use cairn_common::executor_protocol::ExecutorCapabilities;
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
                command_cgroups: None,
                fence_unavailable: None,
                isolated_bucket_projections: false,
                memory_limited_cargo_jobs: false,
                external_program_residents: false,
                node: None,
            },
            current_load: 0,
            observed_at_unix_ms: unix_time_ms(),
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
            node_scratches: Vec::new(),
        };
        Self::current(advertisement)
    }

    pub fn remote(
        advertisement: ExecutorAdvertisement,
        warm_roots: cairn_common::executor_protocol::WarmRootInventory,
        executor_build_id: Option<String>,
        last_update: Option<UpdateReport>,
        peer_protocol: cairn_common::executor_protocol::PeerProtocol,
    ) -> Self {
        Self {
            advertisement,
            warm_roots,
            executor_build_id,
            last_update,
            peer_protocol,
            #[cfg(any(test, feature = "test-utils"))]
            simulated: false,
        }
    }

    pub fn current(advertisement: ExecutorAdvertisement) -> Self {
        Self::remote(
            advertisement,
            Default::default(),
            None,
            None,
            cairn_common::executor_protocol::PeerProtocol::CURRENT,
        )
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn simulated(advertisement: ExecutorAdvertisement) -> Self {
        Self {
            simulated: true,
            ..Self::current(advertisement)
        }
    }
}

impl<H> FleetRuntime<H> {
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

    pub fn hold_listener_rotation_for_connection(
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

    pub fn listener_rotation_undeclared_holds(&self) -> std::collections::BTreeMap<String, String> {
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
            .connections
            .lock()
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
            .connections
            .lock()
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
            .connections
            .lock()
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
        if !self.connections.lock().contains_key(executor_id) {
            self.link_absence_since
                .lock()
                .unwrap()
                .entry(executor_id.to_string())
                .or_insert_with(link_clock::monotonic_now_ns);
        }
        if let Some(entry) = self.connections.lock().get_mut(executor_id) {
            if !entry.colocated {
                entry.identity.display_name = name.to_string();
                self.remember_remote_advertised_name(
                    executor_id,
                    &entry.advertisement.identity.display_name,
                );
            }
        }
        self.notify_enrollment_gate_changed();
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
            self.notify_enrollment_gate_changed();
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
            self.notify_enrollment_gate_changed();
        }
    }

    pub fn record_link_path(
        &self,
        executor_id: &str,
        generation: u64,
        path: cairn_common::executor_protocol::ExecutorLinkPath,
    ) {
        if let Some(entry) = self
            .connections
            .lock()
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

    pub fn management(&self) -> &crate::management::ExecutorManagementState {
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
            self.notify_enrollment_gate_changed();
        }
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

    pub fn record_disconnect_origin(
        &self,
        executor_id: &str,
        generation: u64,
        origin: ExecutorDisconnectOrigin,
    ) {
        self.disconnect_origins
            .lock()
            .unwrap()
            .insert((executor_id.to_string(), generation), origin);
    }
}

use crate::connection::ExecutorConnectionState;
use crate::preparation::stamp_preparation_refusals;
use crate::{load, warm_roots};
use cairn_common::executor_protocol::{ExecutorMessage, MachineRole, NodeScratchReplica};
use std::time::Duration;
use tokio::sync::mpsc;

pub enum AttachmentEvent<'a> {
    AdvertisedScratches {
        executor_id: &'a str,
        generation: u64,
        replicas: Vec<NodeScratchReplica>,
    },
}

impl<H> FleetRuntime<H> {
    pub fn disconnect_advertised_executor(&self, executor_id: &str, generation: u64) -> bool {
        let mut connections = self.connections.lock();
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
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn attach_advertised_executor_observed(
        self: &Arc<Self>,
        hello: ExecutorHello,
        sender: mpsc::UnboundedSender<ExecutorMessage>,
        colocated: bool,
        observe: impl FnOnce(AttachmentEvent<'_>),
        publisher_changed: impl Fn(&str),
    ) -> Result<u64, String> {
        let ExecutorHello {
            advertisement,
            warm_roots,
            executor_build_id,
            last_update,
            peer_protocol,
            #[cfg(any(test, feature = "test-utils"))]
            simulated,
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
            advertisement: crate::connection::HeldAdvertisement::new(advertisement),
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
            learned_repositories: Arc::default(),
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
            let mut connections = self.connections.lock();
            let stamp = projection.link_stamp(&executor_id, None);
            connection.drain_state = stamp.state;
            connection.drain_blockers = connection.drain_state.blockers.clone();
            connection.drained = !connection.drain_blockers.is_empty();
            connection.lease = stamp.lease;
            connection.capacity_reservation = projection.capacity_reservation(&executor_id);
            #[cfg(any(test, feature = "test-utils"))]
            if simulated {
                connection.assume_work_policy_applied_for_test();
            }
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
                    .send(crate::drain_projection::drain_mode_message(enabled));
            }
            stamp_preparation_refusals(
                &mut self.preparation_refusals.lock().unwrap(),
                &mut connection,
            );
            connection.learned_repositories =
                Arc::new(self.learned_requirements.github_repositories());
            // WHY: read under the table lock `hydrate_machine_roles` also holds, so an adoption
            // is either seen here or restamps this entry once inserted.
            connection.machine_role = self.machine_role(&executor_id);
            connection.publish_kinds = self.publish_kinds(&executor_id);
            // WHY: under the same lock the model pass takes first when it publishes residents.
            connection.model_residents = self
                .models
                .residents_named(&executor_public_name(&connection));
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
        if let Some(previous) = replaced_generation {
            self.replace_link_generation(
                executor_id.as_str(),
                generation,
                previous,
                colocated,
                &publisher_changed,
            );
        }
        observe(AttachmentEvent::AdvertisedScratches {
            executor_id: &executor_id,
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
                let mut connections = self.connections.lock();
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
        self.placement_link_attached(&executor_id, generation, |_| None);
        self.connection_ready.notify_waiters();
        self.publisher_changes.bump();
        publisher_changed(&executor_id);
        Ok(generation)
    }

    pub async fn wait_for_enrolled_remote(&self, executor_id: &str, within: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let notified = self.connection_ready.notified();
            if self
                .connections
                .lock()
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

    pub async fn wait_for_first_colocated_attach(&self, bound: std::time::Duration) -> bool {
        if self.without_colocated_executor() {
            return false;
        }
        self.colocated_attached_once
            .load(std::sync::atomic::Ordering::Acquire)
            || tokio::time::timeout(bound, self.wait_for_named_executor(LOCAL_EXECUTOR_NAME))
                .await
                .is_ok()
    }

    pub fn named_executor_is_connected(&self, executor_name: &str) -> bool {
        self.connections.lock().values().any(|entry| {
            !entry.sender.is_closed()
                && executor_names_match(&executor_public_name(entry), executor_name)
        })
    }

    pub fn hydrate_machine_roles(&self, roles: impl IntoIterator<Item = (String, MachineRole)>) {
        let adopted: std::collections::HashMap<String, MachineRole> = roles
            .into_iter()
            .filter(|(_, role)| *role != MachineRole::General)
            .collect();
        // WHY: map and entries change under the table lock attach stamps under, so no attach
        // inserts a role read from the replaced map; callers serialize adoptions by publishing from
        // inside `settings::mutate_fleet`.
        let mut connections = self.connections.lock();
        *self.machine_roles.lock().unwrap() = adopted.clone();
        for (executor_id, entry) in connections.iter_mut() {
            entry.machine_role = adopted.get(executor_id).copied().unwrap_or_default();
        }
    }

    pub fn hydrate_publish_kinds(
        &self,
        kinds: impl IntoIterator<
            Item = (
                String,
                Vec<cairn_common::executor_protocol::PublicationKind>,
            ),
        >,
    ) {
        let adopted: std::collections::HashMap<String, Vec<_>> = kinds.into_iter().collect();
        let mut connections = self.connections.lock();
        *self.publish_kinds.lock().unwrap() = adopted.clone();
        for (executor_id, entry) in connections.iter_mut() {
            entry.publish_kinds = adopted.get(executor_id).cloned().unwrap_or_else(|| {
                cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT.to_vec()
            });
        }
    }

    pub fn machine_role(&self, executor_id: &str) -> MachineRole {
        self.machine_roles
            .lock()
            .unwrap()
            .get(executor_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn publish_kinds(
        &self,
        executor_id: &str,
    ) -> Vec<cairn_common::executor_protocol::PublicationKind> {
        self.publish_kinds
            .lock()
            .unwrap()
            .get(executor_id)
            .cloned()
            .unwrap_or_else(|| {
                cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT.to_vec()
            })
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn disconnect_executor_observed(
        self: &std::sync::Arc<Self>,
        executor_id: &str,
        generation: u64,
        origin: ExecutorDisconnectOrigin,
        publisher_changed: impl FnOnce(),
    ) -> bool {
        let disconnected = self.disconnect_advertised_executor(executor_id, generation);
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
                self.record_disconnect_origin(executor_id, generation, origin.clone());
            }
            self.end_link_generation_observed(executor_id, generation, &origin, publisher_changed);
        }
        disconnected
    }

    fn replace_link_generation(
        self: &Arc<Self>,
        executor_id: &str,
        generation: u64,
        previous: u64,
        colocated: bool,
        publisher_changed: impl FnOnce(&str),
    ) {
        if colocated {
            let diagnostic = "executor connection was replaced before returning a result";
            self.queue
                .fail_claims_for(executor_id, diagnostic, unix_time_ms());
            self.settle_purpose_debts_for_lost_machine(executor_id, diagnostic);
            self.fail_calls_for_executor(executor_id, diagnostic);
        } else {
            log::info!(
                "executor_id={executor_id} generation {generation} replaced generation {previous} without a close; holding its work for reconciliation"
            );
            self.end_link_generation_observed(
                executor_id,
                previous,
                &ExecutorDisconnectOrigin::PeerOrIo,
                || publisher_changed(executor_id),
            );
        }
    }

    pub fn end_link_generation_observed(
        self: &std::sync::Arc<Self>,
        executor_id: &str,
        generation: u64,
        origin: &ExecutorDisconnectOrigin,
        publisher_changed: impl FnOnce(),
    ) {
        let stopped_at = self.runner_stop.at();
        let diagnostic = match stopped_at {
            Some(at) => format!(
                "this runner began shutting down at {} before the request returned a result",
                crate::execution_lifetime::describe_runner_stop(at)
            ),
            None => "executor connection closed before returning a result".to_string(),
        };
        let cause = match (origin, stopped_at) {
            (ExecutorDisconnectOrigin::RunnerInitiated, Some(stopped_at_unix_ms)) => {
                crate::queue::GenerationEndCause::RunnerStopping { stopped_at_unix_ms }
            }
            (ExecutorDisconnectOrigin::RunnerInitiated, None) => {
                crate::queue::GenerationEndCause::MachineGone
            }
            (
                ExecutorDisconnectOrigin::PeerOrIo | ExecutorDisconnectOrigin::ExecutorInitiated(_),
                _,
            ) => crate::queue::GenerationEndCause::LinkGap,
        };
        let machine_gone = matches!(cause, crate::queue::GenerationEndCause::MachineGone);
        let sweep =
            self.queue
                .end_generation(executor_id, generation, cause, &diagnostic, unix_time_ms());
        if !sweep.released_offers.is_empty() {
            log::info!(
                "returned {} offered entr(ies) to the queue for executor_id={executor_id}: nothing had been claimed on them",
                sweep.released_offers.len()
            );
        }
        self.placement_link_detached(executor_id, generation, &sweep.released_offers, |_| None);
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
        publisher_changed();
    }
}

#[cfg(test)]
mod enrollment_tests {
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_attach_racing_a_role_adoption_comes_out_with_the_adopted_role() {
        let fleet = Arc::new(FleetRuntime::<()>::default());
        let table = fleet.connections.lock();
        let attaching = {
            let fleet = fleet.clone();
            tokio::task::spawn_blocking(move || {
                let (sender, receiver) = mpsc::unbounded_channel();
                let (_, entry) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
                fleet
                    .attach_advertised_executor_observed(
                        ExecutorHello::simulated(entry.advertisement.into_inner()),
                        sender,
                        true,
                        |_| {},
                        |_| {},
                    )
                    .unwrap();
                receiver
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        fleet.machine_roles.lock().unwrap().insert(
            COLOCATED_EXECUTOR_ID.to_string(),
            MachineRole::InferenceOnly,
        );
        drop(table);
        let _receiver = attaching.await.unwrap();
        assert_eq!(
            fleet
                .connections
                .lock()
                .get(COLOCATED_EXECUTOR_ID)
                .map(|entry| entry.machine_role),
            Some(MachineRole::InferenceOnly)
        );
    }

    use super::*;
    use crate::testing::fleet_entry;
    use cairn_common::executor_protocol::RemoteConnectionPhase;
    use std::time::Duration;

    #[test]
    fn an_enrolled_machine_is_projected_before_it_ever_attaches() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");

        let unattached = fleet.unattached_enrolled_remotes();

        assert_eq!(unattached.len(), 1);
        assert_eq!(unattached[0].name, "bglab-ub");
        assert!(matches!(
            unattached[0].link,
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                ..
            }
        ));
        assert_eq!(unattached[0].last_attempt, None);
        assert_eq!(
            unattached[0].last_seen_unix_ms, None,
            "a machine that has never attached must not claim to have been seen"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_machine_that_never_dials_is_bounded_and_not_a_failure() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");

        let arrived = fleet
            .wait_for_enrolled_remote("bglab-ub", Duration::from_millis(60_000))
            .await;

        assert!(!arrived, "nothing dialled, so the wait must report that");
        let enrolled = fleet.unattached_enrolled_remotes();
        assert_eq!(enrolled.len(), 1);
        assert!(!enrolled[0].link.is_connected());
    }

    #[test]
    fn remote_connection_history_is_bounded_and_newest_first() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");

        for generation in 1..=REMOTE_CONNECTION_TIMELINE_LIMIT as u64 + 3 {
            fleet.record_remote_connection_transition(
                "bglab-ub",
                RemoteConnectionTransition {
                    occurred_at_unix_ms: generation,
                    phase: RemoteConnectionPhase::ProtocolReady,
                    generation: Some(generation),
                    reason: None,
                    remote_process_exit_status: None,
                    last_stderr: None,
                    memory_at_generation_end: None,
                },
            );
        }

        let remote = &fleet.unattached_enrolled_remotes()[0];
        assert_eq!(
            remote.connection_timeline.len(),
            REMOTE_CONNECTION_TIMELINE_LIMIT
        );
        assert_eq!(remote.connection_timeline[0].generation, Some(35));
        assert_eq!(
            remote.connection_timeline.last().unwrap().generation,
            Some(4)
        );
    }

    #[test]
    fn listener_rotation_gate_covers_every_non_ceremony_enrollment() {
        let fleet = FleetRuntime::<()>::default();
        for id in ["absent", "bootstrapping", "bootstrap-failed"] {
            fleet.declare_enrolled_remote(id, id, "linux", "x86_64");
        }
        fleet.record_remote_attach_attempt(
            "bootstrapping",
            RemoteLinkState::Bootstrapping {
                phase: cairn_common::executor_protocol::BootstrapPhase::Installing,
            },
            RemoteAttachAttempt::bootstrap_failure(1, "installing"),
        );
        fleet.record_remote_attach_attempt(
            "bootstrap-failed",
            RemoteLinkState::BootstrapFailed {
                cause: "failed".into(),
            },
            RemoteAttachAttempt::bootstrap_failure(2, "failed"),
        );

        assert_eq!(fleet.listener_rotation_gate_executor_ids(), vec!["absent"]);
        fleet.forget_enrolled_remote("absent");
        assert!(fleet.listener_rotation_gate_executor_ids().is_empty());
    }

    #[test]
    fn listener_rotation_gate_covers_connected_machines_that_were_never_declared() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("declared", "Declared", "linux", "x86_64");
        for id in ["declared", "dialed-in", COLOCATED_EXECUTOR_ID] {
            let (executor_id, entry) = fleet_entry(id, "linux", 0, &[]);
            fleet.connections.lock().insert(executor_id, entry);
        }

        assert_eq!(
            fleet.listener_rotation_gate_executor_ids(),
            vec!["declared", "dialed-in"]
        );
    }

    #[tokio::test]
    async fn listener_publication_notifies_live_subscribers() {
        let fleet = FleetRuntime::<()>::default();
        let mut updates = fleet.subscribe_executor_listener();
        let advertisement = ExecutorListenerAdvertisement {
            endpoints: vec!["wss://runner:3850/api/executor".into()],
            cert_sha256: vec!["new".into(), "old".into()],
        };
        fleet.publish_executor_listener(advertisement.clone());

        updates.changed().await.expect("publication");
        assert_eq!(*updates.borrow_and_update(), Some(advertisement.clone()));
        assert_eq!(fleet.executor_listener(), Some(advertisement));
    }

    #[test]
    fn forgetting_an_enrollment_removes_it_rather_than_failing_it() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("bglab-ub", "bglab-ub", "linux", "x86_64");
        fleet.record_remote_attach_attempt(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
            RemoteAttachAttempt::bootstrap_failure(4_000, "no route to host"),
        );

        fleet.forget_enrolled_remote("bglab-ub");

        assert!(fleet.unattached_enrolled_remotes().is_empty());
        fleet.record_remote_attach_attempt(
            "bglab-ub",
            RemoteLinkState::BootstrapFailed {
                cause: String::new(),
            },
            RemoteAttachAttempt::bootstrap_failure(6_000, "stale supervisor"),
        );
        assert!(fleet.unattached_enrolled_remotes().is_empty());
    }

    struct RefusingRotationControl;

    impl ListenerRotationControl for RefusingRotationControl {
        fn pending(&self) -> Result<Option<ListenerRotationStatus>, String> {
            Ok(None)
        }

        fn regenerate(&self, _started_at_unix_ms: u64) -> Result<ListenerRotationStatus, String> {
            Err("the rotation record could not be written".into())
        }

        fn force_cutover(&self) -> Result<Vec<String>, String> {
            Err("the rotation record could not be written".into())
        }

        fn update_endpoints(&self, _endpoints: Vec<String>) -> Result<(), String> {
            Err("the rotation record could not be written".into())
        }

        fn hold_for_connection(
            &self,
            _executor_id: &str,
            _display_name: &str,
        ) -> Result<(), String> {
            Err("the rotation record could not be written".into())
        }

        fn undeclared_holds(&self) -> Result<std::collections::BTreeMap<String, String>, String> {
            Ok(std::collections::BTreeMap::new())
        }
    }

    #[test]
    fn a_connection_is_refused_when_its_cutover_hold_cannot_be_recorded() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default());
        fleet.register_listener_rotation_control(Arc::new(RefusingRotationControl));
        let (_, entry) = fleet_entry("dialed-in", "linux", 0, &[]);

        assert!(fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(entry.advertisement.into_inner()),
                entry.sender,
                false,
                |_| {},
                |_| {}
            )
            .is_err());

        assert_eq!(fleet.live_generation("dialed-in"), None);
        assert!(fleet.listener_rotation_gate_executor_ids().is_empty());
        assert!(fleet.undeclared_connected_executors().is_empty());
    }

    #[test]
    fn a_colocated_attach_survives_a_rotation_record_that_cannot_be_written() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default());
        fleet.register_listener_rotation_control(Arc::new(RefusingRotationControl));
        let (_, entry) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(entry.advertisement.into_inner()),
                entry.sender,
                true,
                |_| {},
                |_| {},
            )
            .expect("a colocated link needs no rotation hold");
        assert!(generation > 0);
        assert_eq!(
            fleet.live_generation(COLOCATED_EXECUTOR_ID),
            Some(1),
            "the colocated link attaches regardless of the rotation record"
        );
    }

    #[test]
    fn pending_listener_rotation_names_each_machine_and_its_presence_cause() {
        let fleet = FleetRuntime::<()>::default();
        fleet.declare_enrolled_remote("executor-a", "bglab-ub", "linux", "x86_64");
        fleet.declare_enrolled_remote("executor-b", "bglab-win", "windows", "x86_64");
        fleet.record_remote_attach_attempt(
            "executor-b",
            RemoteLinkState::NeverConnected {
                since_bootstrap_unix_ms: 42,
            },
            RemoteAttachAttempt::bootstrap_failure(42, "installed"),
        );

        let (executor_id, entry) = fleet_entry("executor-c", "linux", 0, &[]);
        fleet.connections.lock().insert(executor_id, entry);

        let pending = fleet.listener_rotation_pending_machines(&[
            "executor-a".into(),
            "executor-b".into(),
            "executor-c".into(),
            "executor-d".into(),
        ]);
        assert_eq!(pending[0].name, "bglab-ub");
        assert_eq!(pending[1].name, "bglab-win");
        assert_eq!(pending[2].name, "executor-c");
        assert_eq!(pending[3].name, "executor-d");
    }

    #[test]
    fn only_a_changed_listener_advertisement_is_recorded_as_a_restage() {
        let pool = FleetRuntime::<()>::default();
        let advertisement = |cert: &str| ExecutorListenerAdvertisement {
            endpoints: vec!["wss://runner:3850/api/executor".into()],
            cert_sha256: vec![cert.into()],
        };
        pool.publish_executor_listener(advertisement("aa"));
        pool.publish_executor_listener(advertisement("aa"));
        pool.publish_executor_listener(advertisement("bb"));
        let restages: Vec<_> = pool
            .runner_events()
            .recent()
            .into_iter()
            .filter(|event| event.kind == runner_events::RunnerEventKind::ListenerRestaged)
            .collect();
        assert_eq!(restages.len(), 2);
        assert_eq!(
            restages[0].detail["previous_cert_sha256"],
            serde_json::Value::Null
        );
        assert_eq!(restages[1].detail["previous_cert_sha256"][0], "aa");
        assert_eq!(restages[1].detail["cert_sha256"][0], "bb");
    }

    #[tokio::test]
    async fn a_later_generation_attaching_during_the_first_dial_wait_ends_it() {
        let fleet = std::sync::Arc::new(FleetRuntime::<()>::default());
        fleet.declare_enrolled_remote("sp1", "sp1", "linux", "aarch64");
        let (_, first) = fleet_entry("sp1", "linux", 0, &[]);
        let generation = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(first.advertisement.into_inner()),
                first.sender,
                false,
                |_| {},
                |_| {},
            )
            .expect("generation 1 attaches");
        assert!(fleet.disconnect_advertised_executor("sp1", generation));
        assert!(
            !fleet.wait_for_enrolled_remote("sp1", Duration::ZERO).await,
            "generation 1 is gone"
        );

        let waiting = cairn_common::task::spawn({
            let fleet = fleet.clone();
            async move {
                fleet
                    .wait_for_enrolled_remote("sp1", Duration::from_secs(2))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!waiting.is_finished(), "no generation is attached yet");
        let (_, second) = fleet_entry("sp1", "linux", 0, &[]);
        let later = fleet
            .attach_advertised_executor_observed(
                ExecutorHello::simulated(second.advertisement.into_inner()),
                second.sender,
                false,
                |_| {},
                |_| {},
            )
            .expect("generation 2 attaches");

        assert!(later > generation);
        assert!(
            tokio::time::timeout(Duration::from_secs(10), waiting)
                .await
                .expect("the wait returns")
                .unwrap(),
            "the later generation is the dial the wait was for"
        );
    }
}
