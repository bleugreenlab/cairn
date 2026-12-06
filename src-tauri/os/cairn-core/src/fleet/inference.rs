//! The fleet's half of inference deployments: the commands sent to a
//! deployment's head, the reports that come back, and the batches on a gang's
//! machines that placement's model pass drains for a loading model
//! ([`super::models`]). Machines are named by executor public name, which is
//! how a deployment names its machines.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use cairn_common::executor_protocol::{
    BlobGrant, BlobServing, DeploymentOperation, DeploymentPhaseReport, ExecutorMessage,
    HeldWeight, HeldWeightRef, MachineRole, PeerFeature, PeerSourceFailure,
    MACHINE_READING_STALE_AFTER_MS,
};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_inference::control::gib;
use tokio::sync::{mpsc, oneshot};

use super::models::room::RunningBatch;
use super::{executor_names_match, executor_public_name, CancelCause, Fleet, RequestIdentity};

/// Why a batch was stopped to make room for an inference deployment: what the
/// deployment needed on the machine and what the measurements said, so the
/// work's own record says what took its machine.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Preemption {
    pub deployment: String,
    /// The model the deployment serves.
    pub model: String,
    /// The machine, by public name.
    pub executor: String,
    pub need_bytes: u64,
    pub free_bytes: u64,
    /// What the batch's processes held when it was chosen.
    pub resident_bytes: u64,
}

impl Preemption {
    pub fn sentence(&self) -> String {
        format!(
            "preempted to load {} (inference deployment {}) on {}, which needed {} there with {} free while this work held {}, measured",
            self.model,
            self.deployment,
            self.executor,
            gib(self.need_bytes),
            gib(self.free_bytes),
            gib(self.resident_bytes)
        )
    }
}

/// How long a start's target stops being offered a holder it could not
/// reach.
const UNREACHABLE_FOR_MS: u64 = 60 * 60 * 1_000;

/// What one machine's Hugging Face cache holds, as it last reported it
/// (cairn/8318).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Holdings {
    pub files: Vec<HeldWeight>,
    pub refs: Vec<HeldWeightRef>,
    pub reported_at_ms: u64,
}

impl Holdings {
    /// The snapshot directory under which this cache holds `path` of `repo`
    /// at `revision` (a commit, or a ref it resolves) with exactly `size`
    /// bytes.
    pub fn snapshot_of(&self, repo: &str, revision: &str, path: &str, size: u64) -> Option<&str> {
        let commit = self
            .refs
            .iter()
            .find(|held| held.repo == repo && held.name == revision)
            .map_or(revision, |held| held.revision.as_str());
        self.files
            .iter()
            .find(|held| {
                held.repo == repo
                    && held.path == path
                    && held.size == size
                    && (held.revision == revision || held.revision == commit)
            })
            .map(|held| held.revision.as_str())
    }
}

/// A holder's answer to a set of grants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobAck {
    pub accepted: Vec<String>,
    pub serving: Option<BlobServing>,
}

/// An attached machine that may serve weights to a start, with what it holds.
#[derive(Debug, Clone)]
pub struct PeerHolder {
    pub name: String,
    pub holdings: Arc<Holdings>,
}

/// The runner's half of peer weight transfer: what each machine holds, the
/// grant answers it is waiting for, the holders a target could not reach,
/// and the grants each start was given so its end can revoke them. Memory
/// only: every machine reports its holdings whole at each Ready, and grants
/// are minted per start and expire with it.
#[derive(Default)]
pub(crate) struct PeerWeights {
    holdings: Mutex<HashMap<String, Arc<Holdings>>>,
    acks: Mutex<HashMap<String, oneshot::Sender<BlobAck>>>,
    /// (target, holder) by public name, to when the holder may be offered
    /// to that target again.
    unreachable: Mutex<HashMap<(String, String), u64>>,
    /// A start's command id to each holder's grant ids.
    grants: Mutex<HashMap<String, StartGrants>>,
}

/// Each holder a start was granted, by public name, with its grant ids.
pub type StartGrants = Vec<(String, Vec<String>)>;

/// One report from a deployment's head, with the machine it came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentReportReceived {
    pub executor: String,
    pub command_id: String,
    pub deployment: String,
    pub phase: DeploymentPhaseReport,
}

impl Fleet {
    /// The batches running on the attached machines publicly named `names`,
    /// by name, as a reserving deployment's drain weighs them.
    ///
    /// A batch is restartable when it was submitted as a check, so an agent
    /// turn (and work stating no priority) never is. Its memory is the latest
    /// live sample of its whole process tree, and only while that sample is
    /// fresh: an old reading is history, not a measurement of a conflict.
    pub fn running_batches(&self, names: &BTreeSet<String>) -> BTreeMap<String, Vec<RunningBatch>> {
        let now = super::unix_time_ms();
        let connections = self.lock_connections();
        let causes = self.cancel_causes.lock().unwrap();
        let mut running = BTreeMap::new();
        for entry in connections.values() {
            let name = executor_public_name(entry);
            if !names.contains(&name) {
                continue;
            }
            let batches = entry
                .occupancy()
                .executing_requests
                .into_iter()
                .map(|request| RunningBatch {
                    restartable: matches!(
                        request.priority,
                        Some(CellPriority::ReviewCheck | CellPriority::WriteCheck)
                    ),
                    resident_bytes: request
                        .live_usage
                        .filter(|sample| {
                            now.saturating_sub(sample.measured_at_unix_ms)
                                <= MACHINE_READING_STALE_AFTER_MS
                        })
                        .and_then(|sample| sample.resident_bytes),
                    preempted: causes
                        .preempted(&(request.request_id.clone(), request.attempt_id.clone())),
                    request_id: request.request_id,
                    attempt_id: request.attempt_id,
                })
                .collect();
            running.insert(name, batches);
        }
        running
    }

    /// Stop one running batch to make room for an inference deployment. The
    /// cause travels to whoever waits on it, so a check ends as preempted, not
    /// as a failure. False when the attempt is no longer bound to a machine.
    pub(crate) fn preempt(&self, request: RequestIdentity, preemption: Preemption) -> bool {
        if self.queue.binding_of(&request).is_none() {
            return false;
        }
        log::info!(
            "inference: preempting request {} attempt {}: {}",
            request.0,
            request.1,
            preemption.sentence()
        );
        self.retire_item(&request, CancelCause::Preempted(Arc::new(preemption)));
        true
    }

    /// Receive every deployment report from now on. One subscriber: a second
    /// call replaces the first, whose receiver then ends.
    pub fn subscribe_deployment_reports(
        &self,
    ) -> mpsc::UnboundedReceiver<DeploymentReportReceived> {
        let (tx, rx) = mpsc::unbounded_channel();
        *self.deployment_reports.lock().unwrap() = Some(tx);
        rx
    }

    pub(super) fn deliver_deployment_report(
        &self,
        executor_id: &str,
        command_id: String,
        deployment: String,
        phase: DeploymentPhaseReport,
    ) {
        let executor = self
            .executor_public_name(executor_id)
            .unwrap_or_else(|| executor_id.to_string());
        let delivered = self
            .deployment_reports
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|tx| {
                tx.send(DeploymentReportReceived {
                    executor: executor.clone(),
                    command_id: command_id.clone(),
                    deployment: deployment.clone(),
                    phase: phase.clone(),
                })
                .is_ok()
            });
        if !delivered {
            log::warn!(
                "inference: {executor} reported {phase:?} for deployment {deployment} (command {command_id}) and nothing is listening"
            );
        }
    }

    pub(super) fn record_weight_holdings(
        &self,
        executor_id: &str,
        files: Vec<HeldWeight>,
        refs: Vec<HeldWeightRef>,
    ) {
        self.peer_weights.holdings.lock().unwrap().insert(
            executor_id.to_string(),
            Arc::new(Holdings {
                files,
                refs,
                reported_at_ms: super::unix_time_ms(),
            }),
        );
    }

    pub(super) fn deliver_blob_ack(
        &self,
        correlation_id: &str,
        accepted: Vec<String>,
        serving: Option<BlobServing>,
    ) {
        if let Some(waiter) = self
            .peer_weights
            .acks
            .lock()
            .unwrap()
            .remove(correlation_id)
        {
            let _ = waiter.send(BlobAck { accepted, serving });
        }
    }

    /// A start's target could not use `holder`. An unreachable holder is not
    /// offered to that target for [`UNREACHABLE_FOR_MS`]; one that served
    /// bytes missing their pin no longer counts as holding that file until
    /// it reports again.
    pub(super) fn note_peer_source_failed(
        &self,
        executor_id: &str,
        holder: String,
        file: Option<String>,
        reason: PeerSourceFailure,
    ) {
        let target = self
            .executor_public_name(executor_id)
            .unwrap_or_else(|| executor_id.to_string());
        log::info!("inference: {target} could not use {holder} as a weight source: {reason:?}");
        match reason {
            PeerSourceFailure::Unreachable => {
                self.peer_weights
                    .unreachable
                    .lock()
                    .unwrap()
                    .insert((target, holder), super::unix_time_ms() + UNREACHABLE_FOR_MS);
            }
            PeerSourceFailure::Checksum => {
                let Some((repo, rest)) = file.as_deref().and_then(|file| file.split_once('@'))
                else {
                    return;
                };
                let Some((revision, path)) = rest.split_once('/') else {
                    return;
                };
                let holder_id = {
                    let connections = self.lock_connections();
                    connections
                        .iter()
                        .find(|(_, entry)| {
                            super::executor_names_match(&holder, &executor_public_name(entry))
                        })
                        .map(|(id, _)| id.clone())
                };
                let Some(holder_id) = holder_id else { return };
                let mut all = self.peer_weights.holdings.lock().unwrap();
                if let Some(held) = all.get(&holder_id) {
                    let mut trimmed = (**held).clone();
                    let commit = trimmed
                        .refs
                        .iter()
                        .find(|held| held.repo == repo && held.name == revision)
                        .map_or(revision.to_string(), |held| held.revision.clone());
                    trimmed.files.retain(|held| {
                        !(held.repo == repo
                            && held.path == path
                            && (held.revision == revision || held.revision == commit))
                    });
                    all.insert(holder_id, Arc::new(trimmed));
                }
            }
            PeerSourceFailure::Transfer | PeerSourceFailure::Busy => {}
        }
    }

    /// The machines that may serve weights to a start headed by `target`,
    /// with `target`'s own holdings; `None` when `target` cannot take peer
    /// sources (detached, or older than peer transfer). A holder is attached,
    /// not `target`, new enough to serve, not a publisher, and not one
    /// `target` recently could not reach. A drained machine still serves:
    /// drain refuses new work, and a granted read is not work.
    pub fn peer_holders(&self, target: &str) -> Option<(Option<Arc<Holdings>>, Vec<PeerHolder>)> {
        let now = super::unix_time_ms();
        let holdings = self.peer_weights.holdings.lock().unwrap().clone();
        let unreachable = {
            let mut unreachable = self.peer_weights.unreachable.lock().unwrap();
            unreachable.retain(|_, until| *until > now);
            unreachable.clone()
        };
        let connections = self.lock_connections();
        let mut own = None;
        let mut target_supports = false;
        let mut holders = Vec::new();
        for (id, entry) in connections.iter() {
            let name = executor_public_name(entry);
            let supports = entry.peer_protocol.supports(PeerFeature::BlobPeerTransfer);
            if executor_names_match(target, &name) {
                target_supports = supports;
                own = holdings.get(id).cloned();
                continue;
            }
            if !supports
                || entry.machine_role == MachineRole::PublishOnly
                || unreachable.contains_key(&(target.to_string(), name.clone()))
            {
                continue;
            }
            if let Some(held) = holdings.get(id) {
                holders.push(PeerHolder {
                    name,
                    holdings: held.clone(),
                });
            }
        }
        target_supports.then_some((own, holders))
    }

    /// Ask `holder` to serve `grants`. The receiver answers with the
    /// holder's acknowledgement, or ends unanswered.
    pub fn send_blob_grants(
        &self,
        holder: &str,
        grants: Vec<BlobGrant>,
    ) -> Result<oneshot::Receiver<BlobAck>, String> {
        let sender = {
            let connections = self.lock_connections();
            connections
                .values()
                .find(|entry| executor_names_match(holder, &executor_public_name(entry)))
                .map(|entry| entry.sender.clone())
        };
        let Some(sender) = sender else {
            return Err(format!("executor {holder} is not attached"));
        };
        let correlation_id = format!("blob-grants-{}", uuid::Uuid::new_v4());
        let (tx, rx) = oneshot::channel();
        self.peer_weights
            .acks
            .lock()
            .unwrap()
            .insert(correlation_id.clone(), tx);
        if sender
            .send(ExecutorMessage::BlobGrants {
                correlation_id: correlation_id.clone(),
                grants,
            })
            .is_err()
        {
            self.peer_weights
                .acks
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return Err(format!("executor {holder}'s link closed"));
        }
        Ok(rx)
    }

    /// Remember the grants a start was given, for [`Self::revoke_start_grants`].
    pub fn remember_start_grants(&self, command_id: &str, grants: StartGrants) {
        if !grants.is_empty() {
            self.peer_weights
                .grants
                .lock()
                .unwrap()
                .insert(command_id.to_string(), grants);
        }
    }

    /// The start `command_id` ended: its holders stop serving it. A revoke
    /// lost with a link is covered by the grants' own expiry.
    pub fn revoke_start_grants(&self, command_id: &str) {
        let Some(grants) = self.peer_weights.grants.lock().unwrap().remove(command_id) else {
            return;
        };
        let connections = self.lock_connections();
        for (holder, grant_ids) in grants {
            if let Some(entry) = connections
                .values()
                .find(|entry| executor_names_match(&holder, &executor_public_name(entry)))
            {
                let _ = entry
                    .sender
                    .send(ExecutorMessage::RevokeBlobGrants { grant_ids });
            }
        }
    }

    /// Send a deployment command to the attached machine with this public
    /// name. Fails, naming why, when no such machine is attached or its link
    /// has closed: the caller fails the command rather than waiting out its
    /// bound.
    pub fn send_deployment_command(
        &self,
        executor_name: &str,
        command_id: &str,
        deployment: &str,
        operation: DeploymentOperation,
    ) -> Result<(), String> {
        let sender = {
            let connections = self.lock_connections();
            connections
                .values()
                .find(|entry| executor_names_match(executor_name, &executor_public_name(entry)))
                .map(|entry| entry.sender.clone())
        };
        let Some(sender) = sender else {
            return Err(format!("executor {executor_name} is not attached"));
        };
        sender
            .send(ExecutorMessage::DeploymentCommand {
                command_id: command_id.to_string(),
                deployment: deployment.to_string(),
                operation,
            })
            .map_err(|_| {
                format!("executor {executor_name}'s link closed before the command was sent")
            })
    }
}
