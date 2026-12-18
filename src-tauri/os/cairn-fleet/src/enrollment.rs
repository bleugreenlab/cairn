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
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

/// Consecutive refusals of one machine on the same pair of protocols.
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

    /// The stranding this run amounts to: a refusal is stranding exactly when
    /// the runner has resolved the machine's target and has nothing to serve.
    /// A target not yet resolved claims nothing either way.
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

/// The artifact target an enrolled machine's platform runs.
pub fn enrolled_artifact_target(os: &str, arch: &str) -> Option<&'static str> {
    cairn_common::executor_protocol::RemotePlatform::from_os_arch(
        &os.to_ascii_lowercase(),
        &arch.to_ascii_lowercase(),
    )
    .map(cairn_common::executor_protocol::RemotePlatform::target)
}

/// One generation's most recent process telemetry, waiting for that generation
/// to end so it can be stamped onto the transition that ended it.
#[derive(Debug, Clone)]
pub struct GenerationProcessReport {
    pub generation: u64,
    pub received_at_unix_ms: u64,
    pub process: ProcessTelemetry,
}

pub const REMOTE_CONNECTION_TIMELINE_LIMIT: usize = 32;

/// What the runner knows about an enrolled machine independently of whether it
/// is attached: who it is, and the account of the last time the runner tried to
/// bring it up.
///
/// This outlives every connection to the machine on purpose. A record that only
/// existed while the link was up could not describe a link that is down, which
/// is the state the fleet most needs described.
#[derive(Debug, Clone)]
pub struct EnrolledRemoteRecord {
    pub name: String,
    pub last_reported_name: Option<String>,
    pub os: String,
    pub arch: String,
    pub link: RemoteLinkState,
    pub last_attempt: Option<RemoteAttachAttempt>,
    /// See [`cairn_common::executor_protocol::EnrolledRemote::retired`].
    pub retired: Vec<String>,
    pub last_seen_unix_ms: Option<u64>,
    pub connection_timeline: VecDeque<RemoteConnectionTransition>,
    /// The most recent process telemetry any generation of this machine has
    /// reported. Held here rather than on the connection because a connection
    /// that has ended cannot describe how big it was when it ended, which is
    /// the one moment worth describing.
    pub last_process_report: Option<GenerationProcessReport>,
    /// The run of protocol refusals this machine is in, if its last dial was
    /// refused on protocol. Cleared when it attaches.
    pub protocol_refusal: Option<ProtocolRefusalRun>,
    /// The self-update this machine was directed to and did not return from
    /// (see [`unreturned`]). Cleared when it attaches.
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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

    /// Record that an enrolled machine dialled in speaking `received` and was
    /// refused for not speaking `expected`, and answer whether that leaves it
    /// stranded: refused, and with no artifact this runner could repair it
    /// with. `None` for a machine this runner has not enrolled, and for one a
    /// self-update can still repair (or whose target is not yet resolved).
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

    /// Record that this machine, directed to install `build_id`, did not
    /// return: on its enrolment record, where the fleet page reads it, and in
    /// the queue its bootstrap holder restarts it from. `false` for a machine
    /// this runner has not enrolled, which has no record or bootstrap.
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

    /// The strandings queued since the last call, for the holder of the
    /// machines' bootstrap.
    pub fn take_update_recoveries(&self) -> Vec<unreturned::UpdateRecovery> {
        self.update_recoveries.take()
    }

    /// Signalled whenever a stranding is queued.
    pub fn update_recovery_arrived(&self) -> Arc<tokio::sync::Notify> {
        self.update_recoveries.arrived()
    }

    /// Record the restart made for a machine that did not return from the
    /// update to `build_id`, on its page and in the runner journal. `false`
    /// when the machine no longer stands unreturned from that build: it
    /// attached meanwhile, or it was removed.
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

    /// Keep the last reported label across disconnects, without making it a
    /// placement alias. Call under the connection lock to order advertisements.
    pub fn remember_remote_advertised_name(&self, executor_id: &str, name: &str) {
        if let Some(record) = self.enrolled_remotes.lock().unwrap().get_mut(executor_id) {
            record.last_reported_name = Some(name.to_owned());
        }
    }

    /// Remember how big a machine's executor process was the last time the
    /// generation now reporting said anything.
    ///
    /// Kept on the enrollment record rather than the connection because the
    /// connection is exactly what a kill destroys. An executor's own memory
    /// readings live in its process and reach the runner on a heartbeat, so a
    /// process killed for its size takes the measurement of that size with it,
    /// and the machine that comes back reports a fresh process from nothing.
    /// The runner is a different process on a different machine: holding the
    /// last sample here costs the remote machine nothing, asks nothing of a
    /// dying process, and survives every way one can end.
    ///
    /// Generations only advance, so an older generation's late report is
    /// refused rather than allowed to overwrite a newer one's.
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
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

    pub fn executor_os_named(&self, name: &str) -> Option<String> {
        let mut platforms: std::collections::BTreeSet<String> = self
            .connections
            .lock()
            .values()
            .filter(|entry| executor_names_match(name, &executor_public_name(entry)))
            .map(|entry| entry.advertisement.capabilities.os.to_ascii_lowercase())
            .collect();
        platforms.extend(
            self.enrolled_remotes
                .lock()
                .unwrap()
                .values()
                .filter(|record| executor_names_match(name, &record.name))
                .map(|record| record.os.to_ascii_lowercase()),
        );
        if executor_names_match(name, LOCAL_EXECUTOR_NAME) {
            platforms.insert(std::env::consts::OS.to_string());
        }
        let mut platforms = platforms.into_iter();
        match (platforms.next(), platforms.next()) {
            (Some(os), None) => Some(os),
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

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    pub fn is_enrolled_remote(&self, executor_id: &str) -> bool {
        self.enrolled_remotes
            .lock()
            .unwrap()
            .contains_key(executor_id)
    }
}
