use crate::placement_facts::HardKeyFacts;
use crate::{
    eligibility::{account_from_journal, describe_declines, describe_memory_rejections},
    preparation::describe_preparation_rejections,
};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorSelector,
    PlacementCounterfactualWinner, PlacementDecision, PlacementOutcome, PlacementPolicyEvidence,
    PlacementRejection, PlacementRejectionReason, QueuedPlacementEvidence,
    QueuedPlacementRejection, QueuedPlacementTarget,
};

pub fn queued_placement_evidence(decision: &PlacementDecision) -> QueuedPlacementEvidence {
    let selected = match &decision.outcome {
        PlacementOutcome::Selected(selection) => Some(QueuedPlacementTarget {
            executor_name: selection.executor_name.clone(),
            executor_id: selection.executor_id.clone(),
            available_memory_bytes: selection
                .readings
                .memory
                .value()
                .map(|value| value.available_bytes),
            free_volume_bytes: selection
                .readings
                .volume
                .value()
                .map(|value| value.free_bytes),
            reservation: selection.reservation.clone(),
        }),
        PlacementOutcome::Refused { .. } | PlacementOutcome::Waiting { .. } => None,
    };
    QueuedPlacementEvidence {
        decided_at_unix_ms: decision.decided_at_unix_ms,
        mobility: decision.mobility,
        pinned_executor_id: decision.pinned_executor_id.clone(),
        selected,
        rejected: decision
            .rejected
            .iter()
            .map(|rejection| QueuedPlacementRejection {
                drain_blockers: rejection.drain_blockers.clone(),
                executor_name: rejection.executor_name.clone(),
                executor_id: rejection.executor_id.clone(),
                reason: rejection.reason.clone(),
            })
            .collect(),
    }
}

pub fn placement_decision(
    request: &CellRequest,
    decided_at_unix_ms: u64,
    policy: Option<PlacementPolicyEvidence>,
    unpinned_winner: Option<PlacementCounterfactualWinner>,
    outcome: PlacementOutcome,
    rejected: Vec<PlacementRejection>,
) -> PlacementDecision {
    PlacementDecision {
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        decided_at_unix_ms,
        mobility: request.placement_mobility,
        selector: request
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty())
            .cloned(),
        pinned_executor_id: request.pinned_executor_id.clone(),
        pin_warmth: request.pinned_executor_id.is_some()
            && cairn_common::executor_protocol::PinBasis::is_warmth(request.pin_basis.as_ref()),
        unpinned_winner,
        binding: Vec::new(),
        binding_elided: 0,
        policy,
        outcome,
        rejected,
    }
}

/// What makes two placement decisions for one queue entry materially the same,
/// as one string: the outcome's kind, the machine it chose, and each machine
/// passed over with its reason's signature (see
/// [`placement_rejection_signature`]) and the drains holding it. `extra`
/// carries material facts the decision does not, such as a wait's room line.
///
/// Forecasts, readings and prose are left out: they change on every pass
/// without the situation changing. So is the binding chain: each binding step
/// is journaled as its own state row.
pub fn decision_signature(decision: &PlacementDecision, extra: &[(String, String)]) -> String {
    let outcome = match &decision.outcome {
        PlacementOutcome::Selected(selection) => format!("selected:{}", selection.executor_id),
        PlacementOutcome::Waiting { .. } => "waiting".to_string(),
        PlacementOutcome::Refused { .. } => "refused".to_string(),
    };
    let mut parts: Vec<(String, String)> = decision
        .rejected
        .iter()
        .map(|rejection| {
            let blockers: Vec<(&str, &str)> = rejection
                .drain_blockers
                .iter()
                .map(|blocker| (blocker.owner.as_str(), blocker.reason.as_str()))
                .collect();
            (
                rejection.executor_id.clone(),
                format!(
                    "{}:{blockers:?}",
                    placement_rejection_signature(&rejection.reason)
                ),
            )
        })
        .chain(extra.iter().cloned())
        .collect();
    parts.sort();
    format!("{outcome}|{parts:?}")
}

/// What makes two rejections of one machine for one request "the same" for
/// the log: the reason's kind, and for a decline the machine's own reason.
/// The figures inside (silence, free bytes, ages) move on every pass and are
/// not part of it.
pub fn placement_rejection_signature(reason: &PlacementRejectionReason) -> String {
    let kind = match reason {
        PlacementRejectionReason::Reconnecting { returns_by_unix_ms } => {
            return format!("reconnecting:{}", returns_by_unix_ms / 60_000);
        }
        PlacementRejectionReason::AbsenceExpired { .. } => "absenceExpired",
        PlacementRejectionReason::ConnectionClosed => "connectionClosed",
        PlacementRejectionReason::ConnectionStale { .. } => "connectionStale",
        PlacementRejectionReason::OfferUnanswered { .. } => "offerUnanswered",
        PlacementRejectionReason::RunnerNotListening { .. } => "runnerNotListening",
        PlacementRejectionReason::SelectorMismatch { .. } => "selectorMismatch",
        PlacementRejectionReason::PinMismatch { .. } => "pinMismatch",
        PlacementRejectionReason::ProjectUnavailable { .. } => "projectUnavailable",
        PlacementRejectionReason::NotColocated => "notColocated",
        PlacementRejectionReason::RepositoryNotTransferable { .. } => "repositoryNotTransferable",
        PlacementRejectionReason::TelemetryGap { measurement, .. } => {
            return format!("telemetryGap:{}", measurement.as_str());
        }
        PlacementRejectionReason::TelemetryStale { measurement, .. } => {
            return format!("telemetryStale:{}", measurement.as_str());
        }
        PlacementRejectionReason::InsufficientMemory { .. } => "insufficientMemory",
        PlacementRejectionReason::InsufficientVolume { .. } => "insufficientVolume",
        PlacementRejectionReason::ExceedsMemoryCeiling { .. } => "exceedsMemoryCeiling",
        PlacementRejectionReason::ExceedsExecutorMemoryBound { .. } => "exceedsExecutorMemoryBound",
        PlacementRejectionReason::StatedFloorExceedsBudget { .. } => "statedFloorExceedsBudget",
        PlacementRejectionReason::MemoryKillExcluded { .. } => "memoryKillExcluded",
        PlacementRejectionReason::ProcessTooLarge(_) => "processTooLarge",
        PlacementRejectionReason::ProcessDeferred(_) => "processDeferred",
        PlacementRejectionReason::OutrankedBy { .. } => "outrankedBy",
        PlacementRejectionReason::NestedSandboxCapableElsewhere { .. } => {
            "nestedSandboxCapableElsewhere"
        }
        PlacementRejectionReason::UntrustedVerdictPlatform { .. } => "untrustedVerdictPlatform",
        PlacementRejectionReason::Drained => "drained",
        PlacementRejectionReason::Leased { lease_id, .. } => return format!("leased:{lease_id}"),
        // The bound's minute is part of the verdict: a bound that moves is
        // news to a parked request, so its wait is recorded afresh.
        PlacementRejectionReason::UpdatePending { returns_by_unix_ms } => {
            return match returns_by_unix_ms {
                Some(at) => format!("updatePending:{}", at / 60_000),
                None => "updatePending".to_string(),
            };
        }
        PlacementRejectionReason::ModelResident { .. } => "modelResident",
        PlacementRejectionReason::BuildVolumeAbsent { .. } => "buildVolumeAbsent",
        PlacementRejectionReason::PipeDegraded { .. } => "pipeDegraded",
        PlacementRejectionReason::RoleExcluded { .. } => "roleExcluded",
        PlacementRejectionReason::ExplicitExecutorRequired { .. } => "explicitExecutorRequired",
        PlacementRejectionReason::AvoidedInfrastructure => "avoidedInfrastructure",
        PlacementRejectionReason::PeerProtocol { needs, .. } => {
            return format!("peerProtocol:{needs}");
        }
        PlacementRejectionReason::Declined { reason, .. } => return format!("declined:{reason:?}"),
        PlacementRejectionReason::Held { evidence } => {
            return format!("held:{}", evidence.as_str());
        }
        PlacementRejectionReason::ProvisioningTurn { .. } => "provisioningTurn",
        PlacementRejectionReason::CadenceTurn { .. } => "cadenceTurn",
        PlacementRejectionReason::WaitingForRoom { .. } => "waitingForRoom",
        PlacementRejectionReason::PreparationToolchainMissing { .. } => {
            "preparationToolchainMissing"
        }
        PlacementRejectionReason::PreparationRefused { .. } => "preparationRefused",
        PlacementRejectionReason::BuildPrerequisitesMissing { .. } => "buildPrerequisitesMissing",
        PlacementRejectionReason::GithubCredentialMissing { .. } => "githubCredentialMissing",
        PlacementRejectionReason::NotPublishEligible { .. } => "notPublishEligible",
        PlacementRejectionReason::FenceUnavailable { .. } => "fenceUnavailable",
    };
    kind.to_string()
}

pub fn executor_unavailable(diagnostic: String) -> CellOutcome {
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::ExecutorUnavailable,
        diagnostic,
    }
}

/// The answer a request gets when this runner withdraws it because the runner
/// itself is shutting down.
pub fn runner_stopping(stopped_at_unix_ms: u64, diagnostic: String) -> CellOutcome {
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::RunnerStopping { stopped_at_unix_ms },
        diagnostic,
    }
}

#[derive(Debug, Clone)]
pub struct PlacementReplayInputs {
    pub process_evidence: crate::process_evidence::ProcessEvidence,
    pub hard_key: HardKeyFacts,
}

/// What a request is tied to, when anything: its pin, or its selector.
#[derive(Clone, Debug, Default)]
pub struct RequestTarget {
    pinned_executor_id: Option<String>,
    selector: Option<ExecutorSelector>,
}

impl RequestTarget {
    pub fn of(request: &CellRequest) -> Self {
        Self {
            pinned_executor_id: request.pinned_executor_id.clone(),
            selector: request
                .executor
                .clone()
                .filter(|selector| !selector.is_empty()),
        }
    }
}

/// Whether the machine `executor_id`, refused for `reason`, is one a request
/// tied to `target` could have run on: its pin, or a machine its selector
/// names, judged against the machine itself rather than the refusal's reason,
/// since a role or fence refusal takes precedence over the selector's. An
/// untargeted request could have run on any of them. Only those bear on a
/// refusal of work the caller tied to a machine; every other machine would
/// only say it is not that one.
fn bears_on_target(
    target: &RequestTarget,
    executor_id: &str,
    reason: &PlacementRejectionReason,
    matches_attached: &impl Fn(&str, &ExecutorSelector) -> Option<bool>,
) -> bool {
    if let Some(pinned) = target.pinned_executor_id.as_deref() {
        return executor_id == pinned;
    }
    let Some(selector) = target.selector.as_ref() else {
        return true;
    };
    matches_attached(executor_id, selector).unwrap_or_else(|| !reason.excluded_by_request())
}

/// The ids of the machines among `rows` that a request tied to `target` could
/// not have run on ([`bears_on_target`]), judged on `connections`: the
/// snapshot the refusal is decided on, never a later read, in which a machine
/// that has since detached would be judged by its reason alone.
pub fn outside_target<'a>(
    target: &RequestTarget,
    rows: impl IntoIterator<Item = &'a PlacementRejection>,
    matches_attached: impl Fn(&str, &ExecutorSelector) -> Option<bool>,
) -> std::collections::BTreeSet<String> {
    rows.into_iter()
        .filter(|row| !bears_on_target(target, &row.executor_id, &row.reason, &matches_attached))
        .map(|row| row.executor_id.clone())
        .collect()
}

/// `rejected` as a refusal carries them, each marked when its machine is in
/// `outside` ([`outside_target`]).
pub fn refusal_rows(
    rejected: &[PlacementRejection],
    outside: &std::collections::BTreeSet<String>,
) -> Vec<cairn_common::executor_protocol::PlacementRefusal> {
    rejected
        .iter()
        .map(|row| cairn_common::executor_protocol::PlacementRefusal {
            outside_target: outside.contains(&row.executor_id),
            ..row.into()
        })
        .collect()
}

/// The drain blockers `rows` carry, as trailing sentences.
pub fn describe_drain_blockers<'a>(rows: impl Iterator<Item = &'a PlacementRejection>) -> String {
    rows.filter(|row| !row.drain_blockers.is_empty())
        .map(|row| {
            format!(
                " {} Blocking records/fences: {}.",
                row.executor_name,
                row.drain_blockers
                    .iter()
                    .map(|blocker| blocker.describe())
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        })
        .collect()
}

/// The refusal owed at a request's horizon, from the rows its decision
/// records.
///
/// Work tied to a machine (pinned, or a selector) is told only that machine's
/// rows: what it was waiting on there, in the account's words. The fleet's
/// inventory answers a different question and stays on cairn://executors.
pub fn horizon_outcome(
    request: &CellRequest,
    rejected: &[PlacementRejection],
    matches_attached: impl Fn(&str, &ExecutorSelector) -> Option<bool>,
    known_inventory: impl FnOnce() -> String,
    absent_inventory: impl FnOnce() -> String,
) -> CellOutcome {
    let targeted = request.pinned_executor_id.is_some()
        || request
            .executor
            .as_ref()
            .is_some_and(|selector| !selector.is_empty());
    let diagnostic = if targeted {
        let target = request
            .executor
            .as_ref()
            .filter(|selector| !selector.is_empty())
            .map(|selector| selector.describe())
            .unwrap_or_else(|| "the machine holding this job's working tree".to_string());
        let tied = RequestTarget::of(request);
        let bearing: Vec<&PlacementRejection> = rejected
            .iter()
            .filter(|row| bears_on_target(&tied, &row.executor_id, &row.reason, &matches_attached))
            .collect();
        let account = if bearing.is_empty() {
            format!(". No attached machine is {target}. {}", absent_inventory())
        } else {
            format!(
                ": {}.",
                bearing
                    .iter()
                    .map(|row| format!("{}: {}", row.executor_name, row.reason.describe()))
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        };
        let live = match bearing.as_slice() {
            [only] => format!("cairn://executors/{}", only.executor_name),
            _ => "cairn://executors".to_string(),
        };
        format!(
            "no executor satisfying {target} became usable before this request's wait horizon{account}{} Read {live} for live state.",
            describe_drain_blockers(bearing.iter().copied())
        )
    } else {
        let inventory = format!("{} {}", known_inventory(), absent_inventory());
        let declines = format!(
            "{}{}{}{}",
            describe_memory_rejections(rejected)
                .map(|memory| format!(" Not placed where it cannot run: {memory}."))
                .unwrap_or_default(),
            describe_declines(rejected),
            describe_preparation_rejections(rejected),
            describe_drain_blockers(rejected.iter())
        );
        if !request.verdict_platforms.is_empty() {
            // Trust is why nothing here was usable, so trust is what the
            // diagnostic has to name. An operator reading "no executor
            // became usable" beside a fleet of idle machines would have no
            // way to tell that they were passed over deliberately.
            format!(
                "no executor on {} — the platform(s) this verdict counts from — became usable before this request's wait horizon. Known executors: {inventory}.{declines} Read cairn://executors for live state.",
                request.verdict_platforms.join(", ")
            )
        } else if !declines.is_empty() {
            format!(
                "no executor became usable before this request's wait horizon. Known executors: {inventory}.{declines} Read cairn://executors for live state."
            )
        } else {
            "no executor became usable before this request's wait horizon".to_string()
        }
    };
    let outside = outside_target(&RequestTarget::of(request), rejected, matches_attached);
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::NoMatchingExecutor {
            rejected: refusal_rows(rejected, &outside),
        },
        diagnostic,
    }
}

pub fn horizon_rows(
    surveyed: Vec<PlacementRejection>,
    rows: &[PlacementRejection],
    usable: Vec<(String, String)>,
) -> Vec<PlacementRejection> {
    let mut rejected = account_from_journal(surveyed, rows);
    for (executor_id, executor_name) in usable {
        if rejected.iter().all(|row| row.executor_id != executor_id) {
            rejected.push(PlacementRejection {
                unreadable_memory: Vec::new(),
                drain_blockers: Vec::new(),
                prediction: None,
                executor_name,
                executor_id,
                reason: PlacementRejectionReason::WaitingForRoom {
                    account: "eligible now, but this request was never in line for its room".into(),
                },
            });
        }
    }
    rejected
}

use crate::eligibility::{placement_rejection_line, placement_rejection_log_level};
use crate::runtime::{AdmissionSendError, FleetRuntime};
use crate::unix_time_ms;
use std::collections::HashMap;

pub const RECENT_PLACEMENT_DECISIONS: usize = 32;

impl<const START_OPEN: bool, H> FleetRuntime<START_OPEN, H> {
    pub(crate) fn record_admission_refusal(
        &self,
        executor_id: &str,
        request: &CellRequest,
        refusal: &AdmissionSendError,
    ) {
        let decision = placement_decision(
            request,
            unix_time_ms(),
            None,
            None,
            PlacementOutcome::Refused {
                diagnostic: refusal.diagnostic.clone(),
            },
            vec![PlacementRejection {
                unreadable_memory: Vec::new(),
                executor_name: self
                    .executor_public_name(executor_id)
                    .unwrap_or_else(|| executor_id.to_owned()),
                executor_id: executor_id.to_owned(),
                reason: refusal.reason.clone(),
                prediction: None,
                drain_blockers: refusal.blockers.clone(),
            }],
        );
        self.queue.record_unqueued_refusal(request, &decision);
        self.record_placement_decision(decision);
    }

    pub fn record_binding_chain(&self, decision: &mut PlacementDecision, entry_id: &str) {
        (decision.binding, decision.binding_elided) = self
            .queue
            .with_entry(entry_id, |entry| {
                (entry.chain.clone(), entry.chain_elided())
            })
            .unwrap_or_default();
    }

    pub fn record_placement_decision(&self, decision: PlacementDecision) {
        let signature = decision_signature(&decision, &[]);
        self.record_signed_placement_decision(decision, signature);
    }

    fn record_signed_placement_decision(&self, decision: PlacementDecision, signature: String) {
        self.queue.record_placement_signed(&decision, signature);
        // WHY: Logging can take the logger's lock and write to disk; it stays outside the hot rejection lock.
        let due = if decision.rejected.is_empty() {
            Vec::new()
        } else {
            let now = std::time::Instant::now();
            let mut logged = self.placement_rejection_log.lock().unwrap();
            decision
                .rejected
                .iter()
                .filter_map(|rejection| {
                    logged
                        .note(
                            now,
                            (decision.request_id.clone(), rejection.executor_id.clone()),
                            &placement_rejection_signature(&rejection.reason),
                        )
                        .map(|due| (rejection, due))
                })
                .collect()
        };
        for (rejection, due) in due {
            let line = due.line(&placement_rejection_line(
                &decision.request_id,
                &decision.attempt_id,
                rejection,
            ));
            log::log!(
                target: "cairn::fleet::placement",
                placement_rejection_log_level(rejection),
                "{line}"
            );
        }
        let mut recent = self.recent_placements.lock().unwrap();
        if recent.len() >= RECENT_PLACEMENT_DECISIONS {
            recent.pop_front();
        }
        recent.push_back(decision);
    }

    pub fn placements_by_executor<'a>(
        &self,
        executor_ids: impl IntoIterator<Item = &'a str>,
    ) -> HashMap<&'a str, Vec<PlacementDecision>> {
        let mut grouped: HashMap<_, Vec<_>> = executor_ids
            .into_iter()
            .map(|id| (id, Vec::new()))
            .collect();
        if grouped.is_empty() {
            return grouped;
        }

        let mut seen = std::collections::HashSet::new();
        let mut add = |decision: &PlacementDecision, historical: bool| {
            seen.clear();
            for id in decision.mentioned_executor_ids() {
                let Some((&id, _)) = grouped.get_key_value(id) else {
                    continue;
                };
                if !seen.insert(id) {
                    continue;
                }
                let values = grouped.get_mut(id).expect("executor bucket exists");
                if !historical || !values.contains(decision) {
                    values.push(decision.clone());
                }
            }
        };
        for decision in self.queue.live_placements() {
            add(&decision, false);
        }
        for decision in self.recent_placements.lock().unwrap().iter().rev() {
            add(decision, true);
        }
        for values in grouped.values_mut() {
            values.sort_by(|a, b| {
                b.decided_at_unix_ms
                    .cmp(&a.decided_at_unix_ms)
                    .then_with(|| a.request_id.cmp(&b.request_id))
            });
        }
        grouped
    }
}
