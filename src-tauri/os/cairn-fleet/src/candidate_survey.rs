use crate::{
    admission_policy::{refusing, resident_work},
    connection::{
        executor_public_name, matches_selector, selector_shortfall, serves_project,
        ExecutorConnectionState,
    },
    eligibility::{
        admits_verdict_platform, containment_deficiency, native_verdict_platform,
        nested_sandbox_summary, repository_is_transferable, repository_locator_name,
        SelectorShortfall, ENVIRONMENT_LEASE_GRACE_MS,
    },
    placement_record::describe_drain_blockers,
    unix_time_ms,
};
use crate::{
    eligibility::{
        matches_sandbox_capability, nested_sandbox_fit, waits_on_machine, NestedSandboxFit,
        PlacementScope,
    },
    placement_record::{placement_decision, refusal_rows},
    preparation::is_preparation_rejection,
};
use cairn_common::executor_protocol::{
    executor_names_match, EnrolledRemote, ExecutorSelector, RemoteLinkState,
};
use cairn_common::executor_protocol::{
    AdmissionHoldEvidence, CellRequest, CellUnavailableReason, DeclineReason, DrainBlocker,
    ExecutorCapabilities, PlacementCounterfactualWinner, PlacementDecision, PlacementOutcome,
    PlacementPolicyEvidence, PlacementRejection, PlacementRejectionReason,
};
use cairn_config::fleet::MachineRole;
use std::collections::HashMap;

pub trait SurveyMachine {
    fn executor_id(&self) -> &str;
    fn public_name(&self) -> String;
    fn capabilities(&self) -> &ExecutorCapabilities;
    fn drain_blockers(&self) -> &[DrainBlocker];
    fn rejection(
        &self,
        scope: PlacementScope<'_>,
        now_unix_ms: u64,
    ) -> Option<PlacementRejectionReason>;
}

#[derive(Debug)]
pub struct PlacementFailure {
    pub diagnostic: String,
    pub rejected: Vec<PlacementRejection>,
}

impl std::fmt::Display for PlacementFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.diagnostic.fmt(f)
    }
}

impl std::ops::Deref for PlacementFailure {
    type Target = str;
    fn deref(&self) -> &str {
        &self.diagnostic
    }
}

impl From<PlacementFailure> for String {
    fn from(failure: PlacementFailure) -> Self {
        failure.diagnostic
    }
}

#[derive(Debug)]
pub struct RefusedPlacement {
    pub decision: PlacementDecision,
    pub diagnostic: String,
    pub reason: CellUnavailableReason,
}

pub fn refused_placement(
    request: &CellRequest,
    decided_at_unix_ms: u64,
    policy: PlacementPolicyEvidence,
    unpinned_winner: Option<PlacementCounterfactualWinner>,
    failure: PlacementFailure,
    outside: &std::collections::BTreeSet<String>,
) -> RefusedPlacement {
    let PlacementFailure {
        diagnostic,
        rejected,
    } = failure;
    RefusedPlacement {
        decision: placement_decision(
            request,
            decided_at_unix_ms,
            Some(policy),
            unpinned_winner,
            PlacementOutcome::Refused {
                diagnostic: diagnostic.clone(),
            },
            rejected.clone(),
        ),
        diagnostic,
        reason: CellUnavailableReason::NoMatchingExecutor {
            rejected: refusal_rows(&rejected, outside),
        },
    }
}

#[derive(Clone)]
pub struct CandidateSurvey<'a, T> {
    pub usable: Vec<&'a T>,
    pub rejected: Vec<PlacementRejection>,
}

pub fn nested_sandbox_preference<T: SurveyMachine>(
    ordered: &[&T],
    scope: PlacementScope<'_>,
    now_unix_ms: u64,
) -> Vec<String> {
    let Some(selector) = scope
        .selector
        .filter(|selector| selector.requires_macos_nested_sandbox_write)
    else {
        return Vec::new();
    };
    ordered
        .iter()
        .filter(|entry| matches_sandbox_capability(entry.capabilities(), selector))
        .filter(|entry| {
            entry
                .rejection(scope, now_unix_ms)
                .is_none_or(|reason| waits_on_machine(&reason))
        })
        .map(|entry| entry.public_name())
        .collect()
}

pub fn survey<'a, T: SurveyMachine>(
    mut ordered: Vec<&'a T>,
    detached: impl IntoIterator<Item = PlacementRejection>,
    request: &CellRequest,
    now_unix_ms: u64,
    is_immobile_home: impl Fn(&str) -> bool,
    no_matching_executor: impl FnOnce(&[PlacementRejection]) -> String,
    rejection: impl Fn(&T, PlacementScope<'_>, u64) -> Option<PlacementRejectionReason>,
) -> Result<CandidateSurvey<'a, T>, PlacementFailure> {
    let scope = PlacementScope::of(request);
    let targeted = scope.targeted();
    let immobile = request.pinned_executor_id.is_some()
        || (!targeted && !request.placement_mobility.may_spill());

    ordered.sort_by(|a, b| a.executor_id().cmp(b.executor_id()));
    let nests_elsewhere = nested_sandbox_preference(&ordered, scope, now_unix_ms);

    let mut usable = Vec::new();
    let mut rejected = Vec::new();
    for entry in ordered {
        let waived_needlessly = !nests_elsewhere.is_empty()
            && scope.selector.is_some_and(|selector| {
                nested_sandbox_fit(entry.capabilities(), selector) == NestedSandboxFit::Waivable
            });
        let reason = rejection(entry, scope, now_unix_ms)
            .or_else(|| {
                waived_needlessly.then(|| PlacementRejectionReason::NestedSandboxCapableElsewhere {
                    capable: nests_elsewhere.clone(),
                })
            })
            .map(|reason| match reason {
                PlacementRejectionReason::PipeDegraded { assessment }
                    if immobile && is_immobile_home(entry.executor_id()) =>
                {
                    PlacementRejectionReason::Held {
                        evidence: AdmissionHoldEvidence::FreshPipeFloor { assessment },
                    }
                }
                other => other,
            });
        match reason {
            Some(reason) => rejected.push(PlacementRejection {
                unreadable_memory: Vec::new(),
                drain_blockers: entry.drain_blockers().to_vec(),
                prediction: None,
                executor_name: entry.public_name(),
                executor_id: entry.executor_id().to_owned(),
                reason,
            }),
            None => usable.push(entry),
        }
    }
    rejected.extend(detached);
    let home_row = immobile
        .then(|| {
            rejected
                .iter()
                .find(|rejection| is_immobile_home(&rejection.executor_id))
        })
        .flatten();
    let awaiting_decliner = match home_row {
        Some(home) => waits_on_machine(&home.reason) && !declined_for_good(&home.reason),
        None => rejected
            .iter()
            .any(|rejection| waits_on_machine(&rejection.reason)),
    };

    if usable.is_empty() && targeted && !awaiting_decliner {
        return Err(PlacementFailure {
            diagnostic: no_matching_executor(&rejected),
            rejected,
        });
    }
    if usable.is_empty() && !request.placement_mobility.may_spill() && !awaiting_decliner {
        if let Some(diagnostic) = rejected
            .iter()
            .find(|rejection| is_immobile_home(&rejection.executor_id))
            .and_then(|home| immobile_home_refusal(request, home))
        {
            return Err(PlacementFailure {
                diagnostic,
                rejected,
            });
        }
    }
    Ok(CandidateSurvey { usable, rejected })
}

fn immobile_home_refusal(request: &CellRequest, home: &PlacementRejection) -> Option<String> {
    let name = &home.executor_name;
    let reason = home.reason.describe();
    match &home.reason {
        PlacementRejectionReason::RoleExcluded { .. } => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Its role is set by an operator on cairn://executors/{name}."
        )),
        PlacementRejectionReason::UntrustedVerdictPlatform { .. } => {
            Some(untrusted_verdict_platform_diagnostic(request, home))
        }
        other if is_preparation_rejection(other) => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Read cairn://executors/{name} for what it advertises."
        )),
        other if declined_for_good(other) => Some(format!(
            "this request cannot leave {name}, and {name} said it could never take it: {reason}. Nothing was run."
        )),
        PlacementRejectionReason::GithubCredentialMissing { .. } => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Read cairn://executors/{name} for its credentials."
        )),
        PlacementRejectionReason::FenceUnavailable { .. } => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Read cairn://executors/{name} for its fence."
        )),
        PlacementRejectionReason::BucketProjectionIsolationUnavailable => Some(format!(
            "this request cannot leave {name}. Nothing was run: {reason}."
        )),
        PlacementRejectionReason::Drained
        | PlacementRejectionReason::ConnectionClosed
        | PlacementRejectionReason::AbsenceExpired { .. } => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Read cairn://executors/{name} for its state."
        )),
        _ => None,
    }
}

fn declined_for_good(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Declined {
            reason: DeclineReason::Constraint,
            ..
        }
    )
}

fn untrusted_verdict_platform_diagnostic(
    request: &CellRequest,
    rejection: &PlacementRejection,
) -> String {
    format!(
        "this request cannot leave {} ({}), and its verdict counts only from {}. Nothing was run. Either widen the platforms this verdict counts from or move the work to a cadence that can be placed elsewhere.",
        rejection.executor_name,
        rejection.reason.describe(),
        request.verdict_platforms.join(", ")
    )
}

pub fn survey_candidates<'a>(
    connections: &'a HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    now_unix_ms: u64,
) -> Result<CandidateSurvey<'a, ExecutorConnectionState>, PlacementFailure> {
    survey_candidates_with_publish_hosts(connections, unattached, request, now_unix_ms, None)
}

pub fn survey_candidates_with_publish_hosts<'a>(
    connections: &'a HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    now_unix_ms: u64,
    groups: Option<&std::collections::BTreeMap<String, String>>,
) -> Result<CandidateSurvey<'a, ExecutorConnectionState>, PlacementFailure> {
    let detached = unattached
        .iter()
        .filter(|machine| !connections.contains_key(&machine.executor_id))
        .map(|machine| PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: machine.drain_state.blockers.clone(),
            prediction: None,
            executor_name: machine.name.clone(),
            executor_id: machine.executor_id.clone(),
            reason: detached_candidate_rejection(machine, request, now_unix_ms),
        });
    survey(
        connections.values().collect(),
        detached,
        request,
        now_unix_ms,
        |executor_id| is_immobile_home(request, connections, executor_id),
        |rejected| no_matching_executor_diagnostic(connections, unattached, request, rejected),
        |entry, scope, now| {
            let isolation = groups
                .filter(|_| {
                    scope
                        .publication
                        .is_some_and(|custody| custody.publisher_required)
                })
                .map(|groups| {
                    crate::publishers::effective_publish_isolation(entry, connections, groups, now)
                });
            crate::connection::candidate_rejection_with_isolation(
                entry,
                scope,
                now,
                isolation.as_ref(),
            )
        },
    )
}
fn is_immobile_home(
    request: &CellRequest,
    connections: &HashMap<String, ExecutorConnectionState>,
    executor_id: &str,
) -> bool {
    match request.pinned_executor_id.as_deref() {
        Some(pinned) => pinned == executor_id,
        None => connections
            .get(executor_id)
            .is_some_and(|entry| entry.colocated),
    }
}
pub fn known_executor_inventory(
    connections: &HashMap<String, ExecutorConnectionState>,
    request: &CellRequest,
) -> String {
    let needs_nesting = request
        .executor
        .as_ref()
        .is_some_and(|selector| selector.requires_macos_nested_sandbox_write);
    let mut rows: Vec<String> = connections
        .values()
        .filter(|entry| !entry.sender.is_closed())
        .map(|entry| {
            let capabilities = &entry.advertisement.capabilities;
            let toolchains = if capabilities.toolchains.is_empty() {
                "no advertised toolchains".to_string()
            } else {
                format!("toolchains {}", capabilities.toolchains.join(", "))
            };
            let sandbox = if needs_nesting {
                format!(
                    ", {}",
                    capabilities.sandbox.as_ref().map_or_else(
                        || "nested Seatbelt write capability not reported".to_string(),
                        nested_sandbox_summary,
                    )
                )
            } else {
                String::new()
            };
            let role = match entry.machine_role {
                MachineRole::General => String::new(),
                role => format!("{}, ", role.label()),
            };
            format!(
                "{} ({}, {role}{toolchains}{sandbox})",
                executor_public_name(entry),
                capabilities.os
            )
        })
        .collect();
    rows.sort();
    if rows.is_empty() {
        "no executor is currently attached".to_string()
    } else {
        rows.join("; ")
    }
}

pub fn presence_cause(link: &RemoteLinkState) -> String {
    match link {
        RemoteLinkState::Connected { .. } => "connected".into(),
        RemoteLinkState::NeverConnected { .. } => "installed; waiting for first connection".into(),
        RemoteLinkState::Absent { last_reason, .. } if !last_reason.is_empty() => {
            last_reason.clone()
        }
        RemoteLinkState::Absent { .. } => "absent".into(),
        RemoteLinkState::Bootstrapping { phase } => format!("bootstrap is in progress ({phase:?})"),
        RemoteLinkState::BootstrapFailed { cause } => cause.clone(),
        RemoteLinkState::BootstrapHeld { precondition } => {
            format!("bootstrap held by the runner — {}", precondition.describe())
        }
    }
}
pub fn detached_candidate_rejection(
    machine: &EnrolledRemote,
    request: &CellRequest,
    now_unix_ms: u64,
) -> PlacementRejectionReason {
    let scope = PlacementScope::of(request);
    let pinned_here = scope.pinned_executor_id == Some(machine.executor_id.as_str());
    if let Some(pinned) = scope.pinned_executor_id.filter(|_| !pinned_here) {
        return PlacementRejectionReason::PinMismatch {
            pinned_executor_id: pinned.to_string(),
        };
    }
    if scope.selector.is_some_and(|selector| {
        selector
            .name
            .as_deref()
            .is_some_and(|name| !executor_names_match(name, &machine.name))
            || !selector.admits_platform(&machine.os, &machine.arch)
    }) {
        return PlacementRejectionReason::SelectorMismatch {
            requested: scope
                .selector
                .map(|selector| selector.describe())
                .unwrap_or_default(),
        };
    }
    if !native_verdict_platform(scope.verdict_platforms, &machine.os, &machine.arch) {
        return PlacementRejectionReason::UntrustedVerdictPlatform {
            os: machine.os.clone(),
            arch: machine.arch.clone(),
            trusted: scope.verdict_platforms.to_vec(),
        };
    }
    if let Some(reason) =
        crate::eligibility::posix_default_rejection(&machine.os, &machine.executor_id, false, scope)
    {
        return reason;
    }
    if !scope.mobility.may_spill() && !scope.targeted() {
        return PlacementRejectionReason::NotColocated;
    }
    if !repository_is_transferable(scope.repository) {
        return PlacementRejectionReason::RepositoryNotTransferable {
            locator: repository_locator_name(scope.repository).into(),
        };
    }
    if scope
        .avoided_executor_ids
        .iter()
        .any(|id| id == &machine.executor_id)
    {
        return PlacementRejectionReason::AvoidedInfrastructure;
    }
    if machine.role == MachineRole::ExplicitOnly {
        if let Some(reason) =
            crate::eligibility::explicit_only_rejection(&machine.executor_id, scope, || {
                machine.name.clone()
            })
        {
            return reason;
        }
    } else {
        let role_accepts = match scope.publication {
            Some(_) => machine.role.takes_publication_legs(),
            None => machine.role.accepts(scope.work_class),
        };
        if !role_accepts && !pinned_here {
            return PlacementRejectionReason::RoleExcluded {
                role: machine.role,
                work_class: scope.work_class,
                publication_leg: scope.publication.is_some(),
            };
        }
    }
    let blockers = refusing(
        &machine.drain_state.blockers,
        resident_work(request, &machine.executor_id),
    );
    use cairn_common::executor_protocol::{ExecutorDrainOwner, ExecutorRuntimeDrainKind};
    let update_only = !machine.drain_state.records.is_empty()
        && machine.drain_state.records.len() == machine.drain_state.blockers.len()
        && machine.drain_state.records.iter().all(|record| {
            matches!(
                &record.owner,
                ExecutorDrainOwner::Runtime { context }
                    if context.kind == ExecutorRuntimeDrainKind::SelfUpdate
            )
        });
    let updating = machine.update_returns_by_unix_ms.is_some() || update_only;
    if (!blockers.is_empty() && !update_only)
        || (machine.drained && machine.drain_state.blockers.is_empty() && !updating)
    {
        return PlacementRejectionReason::Drained;
    }
    if let Some(lease) = machine.lease.as_ref() {
        let holder = !scope.work_class.is_check_lane()
            && scope
                .caller_jobs
                .iter()
                .flatten()
                .any(|job| lease.family.iter().any(|member| member == job));
        if !holder {
            return PlacementRejectionReason::Leased {
                lease_id: lease.lease_id.clone(),
                holder_node_uri: lease.holder_node_uri.clone(),
                expires_at_unix_ms: lease.expires_at_unix_ms,
            };
        }
    }
    let since = machine
        .absence_since_unix_ms
        .or(machine.last_seen_unix_ms)
        .unwrap_or(0);
    let returns_by = machine
        .update_returns_by_unix_ms
        .unwrap_or_else(|| since.saturating_add(ENVIRONMENT_LEASE_GRACE_MS));
    if now_unix_ms >= returns_by || machine.unreturned_update.is_some() {
        PlacementRejectionReason::AbsenceExpired {
            absent_since_unix_ms: since,
        }
    } else if updating {
        PlacementRejectionReason::UpdatePending {
            returns_by_unix_ms: Some(returns_by),
        }
    } else {
        PlacementRejectionReason::Reconnecting {
            returns_by_unix_ms: returns_by,
        }
    }
}

pub fn absent_enrolled_inventory(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
) -> String {
    let selector = request
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty());
    let pinned = request.pinned_executor_id.as_deref();
    let targeted = selector.is_some() || !request.verdict_platforms.is_empty();
    let mut rows: Vec<_> = unattached
        .iter()
        .filter(|machine| {
            if let Some(pinned) = pinned {
                return machine.executor_id == pinned;
            }
            if let Some(name) = selector.and_then(|selector| selector.name.as_deref()) {
                return machine.name == name;
            }
            selector.is_none_or(|selector| selector.admits_platform(&machine.os, &machine.arch))
                && native_verdict_platform(&request.verdict_platforms, &machine.os, &machine.arch)
        })
        .map(|machine| {
            let reason = detached_candidate_rejection(machine, request, unix_time_ms());
            let cause = match reason {
                PlacementRejectionReason::Reconnecting { .. }
                | PlacementRejectionReason::UpdatePending { .. }
                | PlacementRejectionReason::AbsenceExpired { .. } => {
                    format!("{}; {}", reason.describe(), presence_cause(&machine.link))
                }
                _ if machine.drained => "drained, refusing new work".to_string(),
                _ => presence_cause(&machine.link),
            };
            format!(
                "{} ({}/{}) — {cause}",
                machine.name, machine.os, machine.arch
            )
        })
        .collect();
    rows.sort();
    if !rows.is_empty() {
        return format!("Absent enrolled machines: {}.", rows.join("; "));
    }
    if pinned.is_some() {
        return String::new();
    }
    if targeted {
        let selected = selector.filter(|selector| selector.platform_label().is_some());
        let platform =
            selected
                .and_then(ExecutorSelector::platform_label)
                .or_else(|| match request.verdict_platforms.as_slice() {
                    [only] => Some(only.clone()),
                    _ => None,
                });
        if let Some(platform) = platform {
            let attached = connections.values().any(|entry| {
                let capabilities = &entry.advertisement.capabilities;
                !entry.sender.is_closed()
                    && match selected {
                        Some(selector) => {
                            selector.admits_platform(&capabilities.os, &capabilities.arch)
                        }
                        None => admits_verdict_platform(
                            &request.verdict_platforms,
                            &request.cross_verdict_targets,
                            capabilities,
                        ),
                    }
            });
            if !attached {
                return format!("No enrolled machine on {platform} exists.");
            }
        }
    }
    String::new()
}
pub fn containment_refusal_inventory(
    connections: &HashMap<String, ExecutorConnectionState>,
    selector: &ExecutorSelector,
) -> Option<String> {
    selector.containment.as_ref()?;
    let mut rows: Vec<String> = connections
        .values()
        .filter(|entry| !entry.sender.is_closed())
        .filter_map(|entry| {
            containment_deficiency(&entry.advertisement.capabilities, selector)
                .map(|reason| format!("{}: {reason}", executor_public_name(entry)))
        })
        .collect();
    rows.sort();
    (!rows.is_empty()).then(|| rows.join("; "))
}
pub fn describe_exclusions(
    connections: &HashMap<String, ExecutorConnectionState>,
    request: &CellRequest,
    rejected: &[PlacementRejection],
) -> String {
    let selector = request
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty());
    let mut rows = Vec::new();
    let mut elsewhere: Vec<&str> = Vec::new();
    let mut wanted_platform = String::new();
    for rejection in rejected {
        let shortfall = match (&rejection.reason, selector) {
            (PlacementRejectionReason::SelectorMismatch { .. }, Some(selector)) => connections
                .get(&rejection.executor_id)
                .and_then(|entry| selector_shortfall(entry, selector)),
            _ => None,
        };
        match shortfall {
            Some(SelectorShortfall::Platform { wanted }) => {
                wanted_platform = wanted;
                elsewhere.push(&rejection.executor_name);
            }
            Some(shortfall) => rows.push(format!(
                "{}: {}",
                rejection.executor_name,
                shortfall.describe()
            )),
            None => rows.push(format!(
                "{}: {}",
                rejection.executor_name,
                rejection.reason.describe()
            )),
        }
    }
    match elsewhere.as_slice() {
        [] => {}
        [only] => rows.push(format!("{only}: not {wanted_platform}")),
        many => rows.push(format!(
            "{} {}machines: not {wanted_platform}",
            many.len(),
            if rows.is_empty() { "" } else { "other " }
        )),
    }
    rows.join("; ")
}
fn no_matching_executor_diagnostic_inner(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    rejected: &[PlacementRejection],
) -> String {
    if let Some(pinned) = request.pinned_executor_id.as_deref() {
        if let Some(rejection) = rejected
            .iter()
            .find(|rejection| rejection.executor_id == pinned)
        {
            return format!(
                "the machine holding this job's working tree ({}) cannot take this batch: {}. Read cairn://executors for live state.",
                rejection.executor_name,
                rejection.reason.describe()
            );
        }
    }
    let named = request
        .executor
        .as_ref()
        .and_then(|selector| selector.name.as_deref());
    let role_target = named.and_then(|named| {
        rejected.iter().find(|rejection| {
            matches!(
                rejection.reason,
                PlacementRejectionReason::RoleExcluded { .. }
            ) && executor_names_match(named, &rejection.executor_name)
        })
    });
    if let Some(rejection) = role_target {
        return format!(
            "{name} {}. Its role is set by an operator on cairn://executors/{name}.",
            rejection.reason.describe(),
            name = rejection.executor_name,
        );
    }
    let account = match describe_exclusions(connections, request, rejected) {
        rows if rows.is_empty() => String::new(),
        rows => format!(" Per machine: {rows}."),
    };
    let would_serve = |rejection: &&PlacementRejection| {
        connections
            .get(&rejection.executor_id)
            .is_some_and(|entry| {
                request
                    .executor
                    .as_ref()
                    .filter(|selector| !selector.is_empty())
                    .is_none_or(|selector| matches_selector(entry, selector))
                    && serves_project(entry, &request.project_id)
            })
    };
    if request.placement_work_class
        == cairn_common::executor_protocol::PlacementWorkClass::DevInstances
        && named.is_none()
    {
        let names = rejected
            .iter()
            .filter_map(|rejection| match &rejection.reason {
                PlacementRejectionReason::ExplicitExecutorRequired { name } => Some(name.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        if !names.is_empty() {
            return format!(
                "No automatic native dev executor is available. Name an explicit-only Mac with --executor: {}.{account}",
                names.join(", "),
            );
        }
    }
    let drained_target = rejected.iter().find(|rejection| {
        matches!(rejection.reason, PlacementRejectionReason::Drained) && would_serve(rejection)
    });
    if let Some(rejection) = drained_target {
        return format!(
            "{} is drained, so the runner is refusing new work there. Read cairn://executors for live state.{account}",
            rejection.executor_name
        );
    }
    let leased_target = rejected.iter().find(|rejection| {
        matches!(rejection.reason, PlacementRejectionReason::Leased { .. })
            && would_serve(rejection)
    });
    if let Some(rejection) = leased_target {
        return format!(
            "{name} is {}. cairn://executors/{name}/lease shows the lease.{account}",
            rejection.reason.describe(),
            name = rejection.executor_name,
        );
    }
    let updating_target = rejected.iter().find(|rejection| {
        matches!(
            rejection.reason,
            PlacementRejectionReason::UpdatePending { .. }
        ) && would_serve(rejection)
    });
    if let Some(rejection) = updating_target {
        let back = match &rejection.reason {
            PlacementRejectionReason::UpdatePending {
                returns_by_unix_ms: Some(at),
            } => format!(
                ", expected by {}",
                cairn_common::executor_protocol::describe_clock(*at)
            ),
            _ => String::new(),
        };
        return format!(
            "{name} is being emptied for an executor update, so the runner is refusing new work there until it returns on the runner's build{back}. This clears on its own; cairn://executors/{name} shows how far along it is.{account}",
            name = rejection.executor_name
        );
    }
    let model_target = rejected.iter().find(|rejection| {
        matches!(
            rejection.reason,
            PlacementRejectionReason::ModelResident { .. }
        ) && would_serve(rejection)
    });
    if let Some(rejection) = model_target {
        return format!(
            "on {name}, {}. cairn://inference/pools shows the models placement holds and when each may go.{account}",
            rejection.reason.describe(),
            name = rejection.executor_name
        );
    }
    let pinned = request.pinned_executor_id.as_deref().map(|pinned| {
        match connections
            .values()
            .find(|entry| entry.identity.executor_id == pinned)
            .map(executor_public_name)
        {
            Some(name) => format!("the machine holding this job's working tree ({name})"),
            None => "the machine holding this job's working tree".to_string(),
        }
    });
    let asked = request
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty())
        .map(|selector| selector.describe());
    let wanted = match (pinned, asked) {
        (Some(pinned), Some(asked)) => format!("{pinned}, which must also satisfy {asked}"),
        (Some(pinned), None) => pinned,
        (None, Some(asked)) => asked,
        (None, None) => "any executor".to_string(),
    };
    let wanted = if request.verdict_platforms.is_empty() {
        wanted
    } else {
        format!(
            "{wanted} on {} (the platform(s) this verdict counts from)",
            request.verdict_platforms.join(", ")
        )
    };
    let containment = request
        .executor
        .as_ref()
        .and_then(|selector| containment_refusal_inventory(connections, selector))
        .map(|rows| format!(" Containment evidence: {rows}."))
        .unwrap_or_default();
    let other_name = request
        .executor
        .as_ref()
        .and_then(|selector| selector.name.as_deref())
        .and_then(|wanted| own_label_refusal(connections, wanted))
        .unwrap_or_default();
    format!(
        "no live enrolled executor satisfies {wanted} for project {}.{account}{other_name} Known executors: {}. {}{containment} Read cairn://executors for live state.",
        request.project_id,
        known_executor_inventory(connections, request),
        absent_enrolled_inventory(connections, unattached, request),
    )
}
pub fn own_label_refusal(
    connections: &HashMap<String, ExecutorConnectionState>,
    wanted: &str,
) -> Option<String> {
    connections.values().find_map(|entry| {
        let public = executor_public_name(entry);
        (!entry.colocated
            && executor_names_match(wanted, &entry.advertisement.identity.display_name)
            && !executor_names_match(wanted, &public))
        .then(|| {
            format!(
                " {wanted} is the name {public}'s own executor.json carries, not its address: this runner has it enrolled as {public}, and the fleet addresses it as {public}. Name {public}, or rename it with `cairn executor rename {public} {wanted}`."
            )
        })
    })
}

pub fn no_matching_executor_diagnostic(
    connections: &HashMap<String, ExecutorConnectionState>,
    unattached: &[EnrolledRemote],
    request: &CellRequest,
    rejected: &[PlacementRejection],
) -> String {
    let mut diagnostic =
        no_matching_executor_diagnostic_inner(connections, unattached, request, rejected);
    diagnostic.push_str(&describe_drain_blockers(rejected.iter()));
    let unfenceable = |rejection: &PlacementRejection| {
        matches!(
            rejection.reason,
            PlacementRejectionReason::FenceUnavailable { .. }
        )
    };
    if request.fenced_spawn
        && request.placement_work_class
            == cairn_common::executor_protocol::PlacementWorkClass::AgentSessions
        && rejected.iter().any(unfenceable)
    {
        diagnostic.push_str(" Only the operator can let agents run on a machine that can't fence them, one named machine at a time, in cairn://settings/unfencedExecutors.");
    }
    diagnostic
}

#[cfg(test)]
mod unavailable_diagnostic_tests {
    use super::*;
    use crate::testing::targeted_request;
    use cairn_common::executor_protocol::RemoteLinkState;

    #[test]
    fn a_windows_targeted_refusal_names_the_absent_windows_machine_and_its_cause() {
        let request = targeted_request("windows");
        let absent = EnrolledRemote {
            reach_history: None,
            executor_id: "bglab-win".into(),
            name: "bglab-win".into(),
            os: "windows".into(),
            arch: "x86_64".into(),
            link: RemoteLinkState::BootstrapFailed {
                cause: "ssh connection timed out".into(),
            },
            last_attempt: None,
            drained: false,
            drain_state: Default::default(),
            role: Default::default(),
            last_seen_unix_ms: None,
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: None,
            update_returns_by_unix_ms: None,
            lease: None,
        };
        let diagnostic = no_matching_executor_diagnostic(&HashMap::new(), &[absent], &request, &[]);
        assert!(diagnostic.contains("bglab-win (windows/x86_64)"));
        assert!(diagnostic.contains("ssh connection timed out"));
    }

    #[test]
    fn a_pinned_refusal_names_only_the_machine_the_work_is_pinned_to() {
        let mut request = targeted_request("linux");
        request.executor = None;
        request.pinned_executor_id = Some("execution-home".into());
        let pinned = EnrolledRemote {
            reach_history: None,
            executor_id: "execution-home".into(),
            name: "bglab-ub".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            link: RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: "offline".into(),
            },
            last_attempt: None,
            drained: false,
            drain_state: Default::default(),
            role: Default::default(),
            last_seen_unix_ms: None,
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: None,
            update_returns_by_unix_ms: None,
            lease: None,
        };
        let bystander = EnrolledRemote {
            executor_id: "elsewhere".into(),
            name: "bglab-sp1".into(),
            ..pinned.clone()
        };

        let diagnostic =
            no_matching_executor_diagnostic(&HashMap::new(), &[pinned, bystander], &request, &[]);

        assert!(diagnostic.contains("bglab-ub (linux/x86_64)"));
        assert!(!diagnostic.contains("bglab-sp1"));
    }
}

#[cfg(test)]
mod policy_tests {
    use crate::testing::{capable_and_floored_evidence, materialization_read_cell, set_sandbox};
    use std::sync::Arc;

    #[test]
    fn project_cache_placement_excludes_only_live_native_dev_hosts() {
        use cairn_common::executor_protocol::{
            ResidentProcess, ResidentProcessKind, ResidentProcessStatus,
        };

        let (_, mut entry) = fleet_entry("mac", "macos", 0, &[]);
        let request = spillable_request();
        let ordinary = PlacementScope::of(&request);
        let cached = PlacementScope {
            uses_project_caches: true,
            ..PlacementScope::of(&request)
        };
        let caches_blocked = |entry: &ExecutorConnectionState, scope| {
            candidate_rejection(entry, scope, NOW).is_some_and(|reason| {
                reason
                    .describe()
                    .contains("a live dev instance prevents executor-private cache storage")
            })
        };
        for (status, expected) in [
            (ResidentProcessStatus::Starting, true),
            (
                ResidentProcessStatus::Running {
                    started_at_unix_ms: NOW,
                    process_group_id: None,
                    ownership: None,
                },
                true,
            ),
            (ResidentProcessStatus::Stopped, false),
        ] {
            let mut cell = materialization_read_cell("dev", "builder");
            cell.occupancy.processes.insert(
                "dev".into(),
                ResidentProcess {
                    recorded_descendants: Vec::new(),
                    generation: 1,
                    kind: ResidentProcessKind::DevInstance {
                        source_terminal_session_id: None,
                    },
                    spec: None,
                    status,
                    reservation: None,
                    live_usage: None,
                    charge: None,
                },
            );
            Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
            assert_eq!(caches_blocked(&entry, cached), expected);
            assert!(!caches_blocked(&entry, ordinary));
        }
    }

    #[test]
    fn native_dev_selection_requires_live_eligibility_and_private_root_evidence() {
        let (_, mut entry) = fleet_entry("mac", "macos", 0, &[]);
        let mut request = spillable_request();
        request.placement_work_class = PlacementWorkClass::DevInstances;
        request.explicit_executor_name = Some("mac".into());
        request.executor = Some(ExecutorSelector {
            name: Some("mac".into()),
            ..Default::default()
        });
        let rejection = |entry: &ExecutorConnectionState| {
            candidate_rejection(entry, PlacementScope::of(&request), NOW)
                .expect("a named machine cannot bypass native dev eligibility")
                .describe()
        };
        assert!(rejection(&entry).contains("not reported native dev host eligibility"));
        Arc::make_mut(&mut entry.health)
            .host
            .native_dev_host_eligible = Some(false);
        assert!(rejection(&entry).contains("refuses to host native dev instances"));
        Arc::make_mut(&mut entry.health)
            .host
            .native_dev_host_eligible = Some(true);
        assert!(rejection(&entry).contains("no edge has evidence"));

        let (_, mut linux) = fleet_entry("mac", "linux", 0, &[]);
        Arc::make_mut(&mut linux.health)
            .host
            .native_dev_host_eligible = Some(true);
        assert!(rejection(&linux).contains("require macOS"));

        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId, EdgeObservation,
            EffectClass, Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope,
            ProbeVersion, RemotePlatform,
        };
        let edge = EdgeId::ExecutorInferenceRead;
        let definition = edge.definition();
        let fingerprint = Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: "test".into(),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        entry.advertisement.make_mut().capabilities.containment = Some(ContainmentObservations {
            executor_build_id: "build".into(),
            boot_generation: "boot".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint.clone()),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "build".into(),
                        boot_generation: "boot".into(),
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
                observed_at_unix_ms: NOW,
            }],
            signed_in_accounts: Vec::new(),
        });

        entry.machine_role = MachineRole::ExplicitOnly;
        assert_eq!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            None
        );
        request.explicit_executor_name = None;
        request.executor = None;
        assert!(matches!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            Some(PlacementRejectionReason::ExplicitExecutorRequired { .. })
        ));
        entry.machine_role = MachineRole::General;
        assert_eq!(
            candidate_rejection(&entry, PlacementScope::of(&request), NOW),
            None
        );
    }

    #[test]
    fn a_refusal_inventory_names_the_nesting_state_only_for_work_that_needs_it() {
        let (_, mut floored) = capable_and_floored_evidence();
        floored.nested_sandbox_write_detail =
            "outer profile inherited (the operator credential operator_auth_secret in /Users/op/.cairn)"
                .into();
        let mut connections = HashMap::from([fleet_entry("mac", "macos", 0, &[])]);
        set_sandbox(&mut connections, "mac", Some(floored));
        let mut request = targeted_request("macos");
        let plain = known_executor_inventory(&connections, &request);
        assert!(!plain.contains("Seatbelt"), "{plain}");
        request
            .executor
            .as_mut()
            .unwrap()
            .requires_macos_nested_sandbox_write = true;
        let nesting = known_executor_inventory(&connections, &request);
        assert!(
            nesting.contains("check-lane nested Seatbelt write=unavailable"),
            "{nesting}"
        );
        assert!(!nesting.contains("operator_auth_secret"), "{nesting}");
    }

    fn nested_sandbox_lane(os: &str) -> CellRequest {
        let mut request = targeted_request(os);
        request.repository = RepositoryLocator::ManagedObjects {
            project_id: "p".into(),
            repository_id: "repo".into(),
            object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
        };
        request.placement_mobility = PlacementMobility::SpillEligible;
        request.executor = Some(ExecutorSelector {
            os: Some(os.into()),
            required_toolchains: vec!["rust".into()],
            requires_macos_nested_sandbox_write: true,
            ..ExecutorSelector::default()
        });
        request
    }

    #[test]
    fn the_nested_sandbox_preference_leaves_linux_placement_alone() {
        use crate::testing::{capable_and_floored_evidence, set_sandbox};

        let (_, floored) = capable_and_floored_evidence();
        let mut connections = HashMap::from([
            fleet_entry("mac-floor", "macos", 0, &[]),
            fleet_entry("fedora", "linux", 4, &[]),
        ]);
        set_sandbox(&mut connections, "mac-floor", Some(floored));

        let draft = place(&connections, &nested_sandbox_lane("linux")).expect("linux places");
        let (selected, selection) = draft.selected.expect("placed");
        assert_eq!(selected.executor_id, "fedora");
        assert_eq!(selection.nested_sandbox_waived, None);

        let mut either = nested_sandbox_lane("linux");
        either.executor.as_mut().unwrap().os = None;
        let draft = place(&connections, &either).expect("either platform places");
        assert_eq!(draft.selected.expect("placed").0.executor_id, "fedora");
    }

    use super::*;
    use crate::connection::candidate_rejection;
    use crate::testing::{
        advertising, choose_executor, chosen, fleet_entry, measured, pipes_reading, place,
        project_needs, rejection_for, runtime_update_hold_fixture, spillable_request,
        targeted_request, NOW,
    };
    use cairn_common::executor_protocol::{
        ExecutorSelector, PlacementMobility, PlacementWorkClass, PublicationCustody,
        PublicationKind, RepositoryLocator, EXECUTOR_PROGRESS_FRESHNESS_MS,
        RESIDENCY_ACQUIRE_ATTEMPT_ID,
    };
    use cairn_common::pipe_health::PipeFloorWork;
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    fn busy_home_and_idle_remote(role: MachineRole) -> HashMap<String, ExecutorConnectionState> {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        let (remote_id, mut remote) = fleet_entry("sp1", "linux", 0, &[]);
        measured(&mut local, 0.9, 8_000_000_000, 8_000_000_000);
        measured(&mut remote, 0.05, 64_000_000_000, 800_000_000_000);
        remote.machine_role = role;
        HashMap::from([(local_id, local), (remote_id, remote)])
    }

    fn publication_leg(publisher_required: bool) -> CellRequest {
        let mut request = spillable_request();
        request.placement_work_class = PlacementWorkClass::ReviewChecks;
        request.publication = Some(PublicationCustody {
            publisher_required,
            kind: PublicationKind::Executor,
        });
        request
    }

    #[test]
    fn explicit_only_uses_direct_name_or_residency_but_not_other_placement_hints() {
        let mut connections = busy_home_and_idle_remote(MachineRole::General);
        let mut request = spillable_request();
        request.placement_work_class = PlacementWorkClass::AgentSessions;
        let rejection = |connections: &HashMap<String, ExecutorConnectionState>,
                         request: &CellRequest| {
            candidate_rejection(&connections["sp1"], PlacementScope::of(request), NOW)
        };
        assert_eq!(rejection(&connections, &request), None);
        connections.get_mut("sp1").unwrap().machine_role = MachineRole::ExplicitOnly;
        let reserved = |reason: Option<PlacementRejectionReason>| {
            let reason = reason.expect("a reserved executor refuses this request");
            assert!(matches!(
                &reason,
                PlacementRejectionReason::ExplicitExecutorRequired { name } if name == "sp1"
            ));
            assert_eq!(
                reason.describe(),
                "sp1 is explicit only; select it with executor:{name:\"sp1\"}"
            );
        };
        reserved(rejection(&connections, &request));
        request.executor = targeted_request("linux").executor;
        reserved(rejection(&connections, &request));
        request.executor = Some(ExecutorSelector {
            name: Some("sp1".into()),
            ..Default::default()
        });
        reserved(rejection(&connections, &request));
        request.explicit_executor_name = Some("other".into());
        reserved(rejection(&connections, &request));
        request.explicit_executor_name = Some("sp1".into());
        assert_eq!(rejection(&connections, &request), None);
        request.executor.as_mut().unwrap().required_toolchains = vec!["unavailable".into()];
        assert!(matches!(
            rejection(&connections, &request),
            Some(PlacementRejectionReason::SelectorMismatch { .. })
        ));

        request.explicit_executor_name = None;
        request.executor = None;
        request.pinned_executor_id = Some("sp1".into());
        reserved(rejection(&connections, &request));
        request.resident_executor_id = Some("sp1".into());
        assert_eq!(rejection(&connections, &request), None);
        request.placement_work_class = PlacementWorkClass::Services;
        reserved(rejection(&connections, &request));

        for secret in [false, true] {
            let mut publication = publication_leg(secret);
            publication.pinned_executor_id = Some("sp1".into());
            publication.resident_executor_id = Some("sp1".into());
            publication.explicit_executor_name = Some("sp1".into());
            assert!(matches!(
                rejection(&connections, &publication),
                Some(PlacementRejectionReason::RoleExcluded {
                    publication_leg: true,
                    ..
                })
            ));
        }
    }

    #[test]
    fn a_residency_pin_crosses_a_role_that_changed_under_it() {
        let connections = busy_home_and_idle_remote(MachineRole::InferenceOnly);
        let mut request = targeted_request("linux");
        request.executor = None;
        request.pinned_executor_id = Some("sp1".into());
        let selection = place(&connections, &request)
            .expect("resident work crosses the role gate")
            .selected
            .expect("its home is the only destination")
            .0;
        assert_eq!(selection.executor_id, "sp1");
    }

    #[test]
    fn the_colocated_machine_is_not_exempt_from_its_role() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        measured(&mut local, 0.1, 8_000_000_000, 8_000_000_000);
        local.machine_role = MachineRole::InferenceOnly;
        let connections = HashMap::from([(local_id, local)]);
        let mut request = spillable_request();
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        place(&connections, &request).expect_err("immobile work is refused");

        let mobile = spillable_request();
        let draft = place(&connections, &mobile).expect("mobile work waits for a machine");
        assert!(draft.selected.is_none());
        assert!(matches!(
            rejection_for(&draft, COLOCATED_EXECUTOR_ID),
            PlacementRejectionReason::RoleExcluded { .. }
        ));
    }

    #[test]
    fn placement_waits_on_a_machine_emptied_for_its_update() {
        let mut connections = HashMap::from([
            fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
            fleet_entry("bbs", "linux", 0, &[]),
        ]);
        connections
            .get_mut(COLOCATED_EXECUTOR_ID)
            .unwrap()
            .colocated = true;
        runtime_update_hold_fixture(connections.get_mut("bbs").unwrap(), true);
        let mut request = targeted_request("linux");
        request.executor = Some(ExecutorSelector {
            name: Some("bbs".into()),
            ..ExecutorSelector::default()
        });
        let draft = place(&connections, &request)
            .expect("a machine being emptied for its update is waited on, not refused");
        assert!(draft.selected.is_none(), "it takes no new work meanwhile");
        assert!(
            draft
                .rejected
                .iter()
                .any(|rejection| rejection.executor_name == "bbs"
                    && matches!(
                        rejection.reason,
                        PlacementRejectionReason::UpdatePending { .. }
                    )),
            "{:?}",
            draft.rejected
        );

        runtime_update_hold_fixture(connections.get_mut("bbs").unwrap(), false);
        assert_eq!(
            place(&connections, &request)
                .unwrap()
                .selected
                .expect("the hold's end re-admits it")
                .0
                .executor_id,
            "bbs"
        );
    }

    #[test]
    fn an_update_hold_admits_work_pinned_to_the_execution_home_it_already_hosts() {
        let (executor_id, mut resident_home) = fleet_entry("bbs", "linux", 0, &[]);
        runtime_update_hold_fixture(&mut resident_home, true);
        let connections = HashMap::from([(executor_id, resident_home)]);
        let mut resident = targeted_request("linux");
        resident.pinned_executor_id = Some("bbs".into());
        let selected = place(&connections, &resident)
            .expect("resident work crosses the update hold")
            .selected
            .expect("its home takes it")
            .0;
        assert_eq!(selected.executor_id, "bbs");

        let mut named = targeted_request("linux");
        named.executor = Some(ExecutorSelector {
            name: Some("bbs".into()),
            ..ExecutorSelector::default()
        });
        let draft = place(&connections, &named).expect("new work waits for the update");
        assert!(draft.selected.is_none(), "new work is still held");
    }

    #[test]
    fn a_pin_elsewhere_is_not_reported_as_waiting_on_another_machines_update() {
        let mut connections = HashMap::from([
            fleet_entry("bbs", "linux", 0, &[]),
            fleet_entry("bgsrv-ub", "linux", 0, &[]),
        ]);
        runtime_update_hold_fixture(connections.get_mut("bbs").unwrap(), true);
        connections.get_mut("bgsrv-ub").unwrap().drained = true;
        let mut request = targeted_request("linux");
        request.pinned_executor_id = Some("bgsrv-ub".into());
        let rejected = match survey_candidates(&connections, &[], &request, NOW) {
            Ok(survey) => survey.rejected,
            Err(failure) => failure.rejected,
        };
        assert!(
            !rejected
                .iter()
                .any(|rejection| rejection.executor_id == "bbs"
                    && matches!(
                        rejection.reason,
                        PlacementRejectionReason::UpdatePending { .. }
                    )),
            "{rejected:?}"
        );
        let survey = HashMap::from([connections
            .remove("bbs")
            .map(|entry| ("bbs".to_string(), entry))
            .unwrap()]);
        let reason = candidate_rejection(&survey["bbs"], PlacementScope::of(&request), NOW);
        assert!(
            matches!(reason, Some(PlacementRejectionReason::PinMismatch { .. })),
            "{reason:?}"
        );
    }

    #[test]
    fn an_immobile_refusal_names_its_home_and_never_another_machine() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        measured(&mut local, 0.01, 48 << 30, 900 << 30);
        advertising(&mut local, &[]);
        let mut connections = HashMap::from([(local_id, local)]);
        for id in ["bbs", "fedora"] {
            let (id, mut remote) = fleet_entry(id, "linux", 0, &[]);
            measured(&mut remote, 0.01, 48 << 30, 900 << 30);
            connections.insert(id, remote);
        }
        let mut request = spillable_request();
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        request.verdict_platforms = vec!["macos".into()];
        request.project_requirements = project_needs(&["bun"], &[]).into();

        let refusal = place(&connections, &request).expect_err("the home cannot prepare it");
        assert!(refusal.contains("cannot leave local"), "{refusal}");
        assert!(!refusal.contains("bbs"), "{refusal}");

        *request.project_requirements = Default::default();
        request.verdict_platforms = vec!["linux".into()];
        place(&connections, &request).expect_err("the home is not gated on");
    }

    #[test]
    fn a_qualified_verdict_platform_takes_only_its_architecture() {
        let mut request = spillable_request();
        let on = |arch: &str| {
            let (id, mut entry) = fleet_entry("sp1", "linux", 0, &[]);
            entry.advertisement.make_mut().capabilities.arch = arch.into();
            (id, entry)
        };
        let attached = |request: &CellRequest, arch: &str| {
            crate::connection::candidate_rejection(
                &on(arch).1,
                crate::eligibility::PlacementScope::of(request),
                NOW,
            )
        };
        let detached = |request: &CellRequest, arch: &str| {
            let mut machine = fleet_entry_enrolled("sp1");
            machine.arch = arch.into();
            detached_candidate_rejection(&machine, request, NOW)
        };
        let untrusted = |reason: &PlacementRejectionReason| {
            matches!(
                reason,
                PlacementRejectionReason::UntrustedVerdictPlatform { .. }
            )
        };

        request.verdict_platforms = vec!["linux/x86_64".into()];
        for reason in [
            attached(&request, "aarch64").expect("an aarch64 machine cannot answer"),
            detached(&request, "aarch64"),
        ] {
            assert_eq!(
                reason.describe(),
                "runs linux/aarch64, and this verdict counts only from linux/x86_64"
            );
        }
        assert!(!attached(&request, "x86_64").is_some_and(|reason| untrusted(&reason)));
        assert!(!untrusted(&detached(&request, "x86_64")));

        request.verdict_platforms = vec!["linux".into()];
        for arch in ["x86_64", "aarch64"] {
            assert!(!attached(&request, arch).is_some_and(|reason| untrusted(&reason)));
            assert!(!untrusted(&detached(&request, arch)));
        }

        request.verdict_platforms.clear();
        request.executor = Some(ExecutorSelector {
            os: Some("linux".into()),
            arch: Some("x86_64".into()),
            ..ExecutorSelector::default()
        });
        let mismatched = |reason: &PlacementRejectionReason| matches!(reason, PlacementRejectionReason::SelectorMismatch { requested } if requested == "os linux/x86_64");
        assert!(attached(&request, "aarch64").is_some_and(|reason| mismatched(&reason)));
        assert!(mismatched(&detached(&request, "aarch64")));
        assert!(!attached(&request, "x86_64").is_some_and(|reason| mismatched(&reason)));
        assert!(!mismatched(&detached(&request, "x86_64")));
    }

    #[test]
    fn a_request_for_an_absent_architecture_never_waits_on_the_other() {
        let fleet = crate::runtime::FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut arm) = fleet_entry("sp1", "linux", 0, &[]);
        arm.advertisement.make_mut().capabilities.arch = "aarch64".into();
        fleet.connections.lock().insert(id, arm);
        fleet.declare_enrolled_remote("sp2", "sp2", "linux", "aarch64");
        fleet
            .connections
            .lock()
            .extend([fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[])]);
        let platforms = ["linux/x86_64".to_string()];
        assert!(matches!(
            fleet.unplaceable_reason(None, &platforms, &[]),
            Some(UnplaceableReason::NoCapableMachine(_))
        ));
        assert_eq!(
            fleet.unplaceable_reason(None, &["linux".to_string()], &[]),
            None
        );
        fleet.declare_enrolled_remote("fedora", "fedora", "linux", "x86_64");
        assert_eq!(fleet.unplaceable_reason(None, &platforms, &[]), None);
    }

    #[test]
    fn a_detached_leased_machine_keeps_non_holder_work_waiting_on_the_lease() {
        let mut request = spillable_request();
        request.requesting_job_id = Some("someone-else".into());
        request.pinned_executor_id = Some("away".into());
        let mut machine = fleet_entry_enrolled("away");
        let away = detached_candidate_rejection(&machine, &request, NOW);
        assert!(
            !matches!(away, PlacementRejectionReason::Leased { .. }),
            "{away:?}"
        );
        machine.lease = Some(cairn_common::executor_protocol::DetachedLease {
            lease_id: "l1".into(),
            holder_node_uri: "cairn://p/omlx/3/1/builder".into(),
            expires_at_unix_ms: NOW + 60_000,
            family: vec!["holder-job".into()],
        });
        let leased = detached_candidate_rejection(&machine, &request, NOW);
        assert!(
            matches!(&leased, PlacementRejectionReason::Leased { lease_id, .. } if lease_id == "l1"),
            "{leased:?}"
        );
        request.requesting_job_id = Some("holder-job".into());
        let holder = detached_candidate_rejection(&machine, &request, NOW);
        assert!(
            !matches!(holder, PlacementRejectionReason::Leased { .. }),
            "{holder:?}"
        );
    }

    fn fleet_entry_enrolled(id: &str) -> EnrolledRemote {
        EnrolledRemote {
            reach_history: None,
            executor_id: id.into(),
            name: id.into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            link: RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: "offline".into(),
            },
            last_attempt: None,
            drained: false,
            drain_state: Default::default(),
            role: Default::default(),
            last_seen_unix_ms: Some(NOW),
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: Some(NOW),
            update_returns_by_unix_ms: None,
            lease: None,
        }
    }

    fn pipe_health_rejection(
        entry: &ExecutorConnectionState,
        work: PipeFloorWork,
        at: u64,
    ) -> Option<PlacementRejectionReason> {
        crate::eligibility::pipe_health_rejection(entry.health.host.pipe_health.as_ref(), work, at)
    }

    #[test]
    fn conservative_untargeted_work_never_leaves_the_colocated_executor() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        measured(&mut local, 0.99, 1024 * 1024 * 1024, 1024 * 1024 * 1024);
        let (remote_id, mut remote) = fleet_entry("bglab-ub", "linux", 0, &[]);
        measured(
            &mut remote,
            0.01,
            48 * 1024 * 1024 * 1024,
            900 * 1024 * 1024 * 1024,
        );
        let connections = HashMap::from([(local_id, local), (remote_id, remote)]);

        let mut request = spillable_request();
        request.placement_mobility = PlacementMobility::PinnedOrColocated;
        let draft = place(&connections, &request).unwrap();
        assert_eq!(chosen(&draft).executor_id, COLOCATED_EXECUTOR_ID);
        assert_eq!(
            rejection_for(&draft, "bglab-ub"),
            &PlacementRejectionReason::NotColocated
        );
    }

    #[test]
    fn stale_colocated_link_is_rejected_before_blind_ranking_and_healthy_remote_wins() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        local.last_progress_unix_ms = NOW - EXECUTOR_PROGRESS_FRESHNESS_MS - 1;
        let (remote_id, mut remote) = fleet_entry("fedora", "linux", 0, &[]);
        measured(
            &mut remote,
            0.87,
            8 * 1024 * 1024 * 1024,
            500 * 1024 * 1024 * 1024,
        );
        let connections = HashMap::from([(local_id, local), (remote_id, remote)]);

        let draft = place(&connections, &spillable_request()).unwrap();
        assert_eq!(chosen(&draft).executor_id, "fedora");
        assert!(matches!(
            rejection_for(&draft, COLOCATED_EXECUTOR_ID),
            PlacementRejectionReason::ConnectionStale { .. }
        ));
    }

    #[test]
    fn pinned_stale_executor_reports_link_unavailability_instead_of_rehoming() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        local.last_progress_unix_ms = NOW - EXECUTOR_PROGRESS_FRESHNESS_MS - 1;
        let (remote_id, remote) = fleet_entry("fedora", "linux", 0, &[]);
        let connections = HashMap::from([(local_id, local), (remote_id, remote)]);
        let mut request = spillable_request();
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());

        place(&connections, &request).unwrap_err();
    }

    #[test]
    fn a_pipe_degraded_machine_is_passed_over_and_binds_its_pins() {
        use cairn_common::pipe_health::{FRESH_FOR_MS, STALE_HOLD_MS};
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        measured(
            &mut local,
            0.01,
            48 * 1024 * 1024 * 1024,
            900 * 1024 * 1024 * 1024,
        );
        let (remote_id, mut remote) = fleet_entry("bglab-ub", "linux", 0, &[]);
        measured(
            &mut remote,
            0.85,
            8 * 1024 * 1024 * 1024,
            500 * 1024 * 1024 * 1024,
        );
        assert!(
            pipe_health_rejection(&local, PipeFloorWork::Process, NOW).is_none(),
            "no evidence is a named gap that admits"
        );
        pipes_reading(&mut local, NOW, 512);
        let connections = HashMap::from([(local_id, local), (remote_id, remote)]);

        let draft = place(&connections, &spillable_request()).unwrap();
        assert_eq!(chosen(&draft).executor_id, "bglab-ub");
        let PlacementRejectionReason::PipeDegraded { assessment } =
            rejection_for(&draft, COLOCATED_EXECUTOR_ID)
        else {
            panic!("the degraded machine is rejected for its pipes");
        };
        assert_eq!(
            assessment.capacity.map(|capacity| capacity.accepted_bytes),
            Some(512)
        );
        assert!(!waits_on_machine(&PlacementRejectionReason::PipeDegraded {
            assessment: assessment.clone()
        }));

        let mut pinned = spillable_request();
        pinned.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
        pinned.placement_mobility = PlacementMobility::PinnedOrColocated;
        assert!(matches!(
            candidate_rejection(
                &connections[COLOCATED_EXECUTOR_ID],
                PlacementScope::of(&pinned),
                NOW
            ),
            Some(PlacementRejectionReason::PipeDegraded { .. })
        ));

        let local = &connections[COLOCATED_EXECUTOR_ID];
        assert!(matches!(
            pipe_health_rejection(local, PipeFloorWork::Process, NOW + FRESH_FOR_MS + 1),
            Some(PlacementRejectionReason::PipeDegraded { assessment })
                if assessment.admission == cairn_common::pipe_health::PipeAdmission::StaleHold
        ));
        assert!(
            pipe_health_rejection(
                local,
                PipeFloorWork::Process,
                NOW + FRESH_FOR_MS + STALE_HOLD_MS
            )
            .is_none(),
            "expired evidence admits with a gap rather than refusing forever"
        );
    }

    #[test]
    fn an_agent_command_passes_recovery_hysteresis_and_nothing_else_does() {
        let (_, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        pipes_reading(&mut local, NOW, 512);
        let mut command = spillable_request();
        command.priority = CellPriority::AgentInteractive;
        let mut check = spillable_request();
        check.priority = CellPriority::ReviewCheck;
        let mut acquisition = command.clone();
        acquisition.attempt_id = RESIDENCY_ACQUIRE_ATTEMPT_ID.into();

        let rejected = |entry: &ExecutorConnectionState, request: &CellRequest, at| {
            matches!(
                candidate_rejection(entry, PlacementScope::of(request), at),
                Some(PlacementRejectionReason::PipeDegraded { .. })
            )
        };
        for request in [&command, &check, &acquisition] {
            assert!(rejected(&local, request, NOW));
        }
        pipes_reading(&mut local, NOW + 5_000, 65_536);
        let at = NOW + 5_000;
        assert!(!rejected(&local, &command, at));
        assert!(rejected(&local, &check, at));
        assert!(rejected(&local, &acquisition, at));
    }

    #[test]
    fn a_verdict_never_travels_to_a_platform_the_project_does_not_gate_on() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        measured(
            &mut local,
            0.97,
            2 * 1024 * 1024 * 1024,
            100 * 1024 * 1024 * 1024,
        );
        let (windows_id, mut windows) = fleet_entry("bglab-win", "windows", 0, &[]);
        measured(
            &mut windows,
            0.01,
            64 * 1024 * 1024 * 1024,
            900 * 1024 * 1024 * 1024,
        );
        let connections = HashMap::from([(local_id, local), (windows_id, windows)]);

        let mut request = spillable_request();
        request.verdict_platforms = vec!["macos".into()];
        let draft = place(&connections, &request).unwrap();
        assert_eq!(
            chosen(&draft).executor_id,
            COLOCATED_EXECUTOR_ID,
            "a busy machine the project gates on beats an idle one it does not"
        );
        let rejection = rejection_for(&draft, "bglab-win");
        assert!(
            matches!(
                rejection,
                PlacementRejectionReason::UntrustedVerdictPlatform { .. }
            ),
            "the reason must be the trust, not a reading: {rejection:?}"
        );
    }

    #[test]
    fn mobile_work_waits_when_only_ungated_platforms_are_attached() {
        let (windows_id, mut windows) = fleet_entry("bglab-win", "windows", 0, &[]);
        measured(
            &mut windows,
            0.01,
            64 * 1024 * 1024 * 1024,
            900 * 1024 * 1024 * 1024,
        );
        let connections = HashMap::from([(windows_id, windows)]);

        let mut request = spillable_request();
        request.verdict_platforms = vec!["macos".into()];
        let draft = place(&connections, &request).unwrap();
        assert!(draft.selected.is_none(), "{draft:?}");
    }

    #[test]
    fn naming_one_machine_runs_there_whether_or_not_it_can_be_measured() {
        let connections = HashMap::from([
            fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]),
            fleet_entry("bglab-ub", "linux", 0, &[]),
        ]);
        let mut request = spillable_request();
        request.executor = Some(ExecutorSelector {
            name: Some("bglab-ub".into()),
            ..ExecutorSelector::default()
        });
        let draft = place(&connections, &request).unwrap();
        let selection = chosen(&draft);
        assert_eq!(selection.executor_id, "bglab-ub");
    }

    #[test]
    fn an_existing_checkout_is_never_spilled() {
        let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        measured(
            &mut local,
            0.95,
            8 * 1024 * 1024 * 1024,
            500 * 1024 * 1024 * 1024,
        );
        let (remote_id, mut remote) = fleet_entry("bglab-ub", "linux", 0, &[]);
        measured(
            &mut remote,
            0.01,
            48 * 1024 * 1024 * 1024,
            900 * 1024 * 1024 * 1024,
        );
        let connections = HashMap::from([(local_id, local), (remote_id, remote)]);

        let mut request = spillable_request();
        request.repository = RepositoryLocator::ExistingCheckout {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        };
        let draft = place(&connections, &request).unwrap();
        assert_eq!(chosen(&draft).executor_id, COLOCATED_EXECUTOR_ID);
        assert!(matches!(
            rejection_for(&draft, "bglab-ub"),
            PlacementRejectionReason::RepositoryNotTransferable { .. }
        ));
    }

    #[test]
    fn a_named_selector_reaches_the_machine_the_resource_publishes() {
        let mut connections = HashMap::from([
            fleet_entry("remote-a", "linux", 0, &[]),
            fleet_entry("remote-b", "linux", 0, &[]),
        ]);
        connections
            .get_mut("remote-a")
            .unwrap()
            .identity
            .display_name = "BGLab UB".into();
        connections
            .get_mut("remote-b")
            .unwrap()
            .identity
            .display_name = "bglab-mac".into();

        for typed in ["bglab-ub", "BGLab UB", "BGLAB_UB"] {
            let mut request = targeted_request("linux");
            request.executor = Some(ExecutorSelector {
                name: Some(typed.into()),
                ..ExecutorSelector::default()
            });
            assert_eq!(
                choose_executor(&connections, &request)
                    .unwrap()
                    .unwrap()
                    .executor_id,
                "remote-a",
                "selector {typed}"
            );
        }

        let mut request = targeted_request("linux");
        request.executor = Some(ExecutorSelector {
            name: Some("bglab-ub".into()),
            required_toolchains: vec!["msvc".into()],
            ..ExecutorSelector::default()
        });
        assert!(choose_executor(&connections, &request).is_err());
    }

    #[test]
    fn a_no_match_refusal_names_the_request_and_every_machine_that_exists() {
        let mut connections = HashMap::from([fleet_entry("remote-a", "linux", 0, &[])]);
        connections
            .get_mut("remote-a")
            .unwrap()
            .identity
            .display_name = "bglab-ub".into();
        let mut request = targeted_request("linux");
        request.executor = Some(ExecutorSelector {
            name: Some("bglab-win".into()),
            ..ExecutorSelector::default()
        });

        choose_executor(&connections, &request).unwrap_err();
    }
}

#[cfg(test)]
mod selector_tests {
    use crate::testing::{choose_executor, fleet_entry, targeted_request};
    use cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
    use std::collections::HashMap;

    #[test]
    fn a_pinned_batch_reaches_only_the_machine_holding_its_tree() {
        let connections = HashMap::from([
            fleet_entry("remote-a", "linux", 0, &[]),
            fleet_entry("remote-b", "linux", 0, &[]),
        ]);
        let mut request = targeted_request("linux");
        request.executor = None;
        request.pinned_executor_id = Some("remote-b".into());
        assert_eq!(
            choose_executor(&connections, &request)
                .unwrap()
                .unwrap()
                .executor_id,
            "remote-b"
        );

        request.pinned_executor_id = Some("remote-c".into());
        choose_executor(&connections, &request).unwrap_err();
    }

    #[test]
    fn a_pinned_batch_that_also_asked_for_something_is_refused_in_its_own_words() {
        let connections = HashMap::from([fleet_entry("remote-a", "linux", 0, &[])]);
        let mut request = targeted_request("plan9");
        request.pinned_executor_id = Some("remote-a".into());

        choose_executor(&connections, &request).unwrap_err();
    }

    #[test]
    fn an_untargeted_batch_still_routes_to_the_colocated_executor() {
        let connections = HashMap::from([
            fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 5, &[]),
            fleet_entry("remote-a", "linux", 0, &[]),
        ]);
        let mut request = targeted_request("linux");
        request.executor = None;
        assert_eq!(
            choose_executor(&connections, &request)
                .unwrap()
                .unwrap()
                .executor_id,
            COLOCATED_EXECUTOR_ID
        );
    }

    #[test]
    fn the_reserved_local_name_selects_the_runner_own_executor() {
        let connections = HashMap::from([fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[])]);
        let mut request = targeted_request("linux");
        request.executor.as_mut().unwrap().name = Some(LOCAL_EXECUTOR_NAME.into());
        assert_eq!(
            choose_executor(&connections, &request)
                .unwrap()
                .unwrap()
                .executor_id,
            COLOCATED_EXECUTOR_ID
        );
    }

    #[test]
    fn no_match_is_typed_and_never_uses_colocated() {
        let connections = HashMap::from([fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[])]);
        assert!(choose_executor(&connections, &targeted_request("windows"))
            .unwrap_err()
            .contains("no live enrolled executor"));
    }
}

#[cfg(test)]
mod candidate_survey_policy_tests {
    use crate::testing::{fleet_entry, place, targeted_request};
    use std::collections::HashMap;

    #[test]
    fn fenced_work_is_never_offered_to_a_machine_that_cannot_fence() {
        let (id, mut entry) = fleet_entry("bgcar", "linux", 0, &[]);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .fence_unavailable = Some("its kernel has no Landlock (ABI none)".into());
        let connections = HashMap::from([(id.clone(), entry)]);

        let mut fenced = targeted_request("linux");
        fenced.fenced_spawn = true;
        let refusal = place(&connections, &fenced).expect_err("refused at once, never offered");
        assert!(
            refusal.contains("can't run fenced batches: its kernel has no Landlock (ABI none)"),
            "{refusal}"
        );

        let mut pinned = fenced.clone();
        pinned.executor = None;
        pinned.pinned_executor_id = Some(id.clone());
        let refusal = place(&connections, &pinned).expect_err("a home that cannot fence refuses");
        assert!(
            refusal.contains("(bgcar) cannot take this batch")
                && refusal.contains("can't run fenced batches: its kernel has no Landlock"),
            "{refusal}"
        );

        let unfenced = targeted_request("linux");
        assert!(place(&connections, &unfenced).unwrap().selected.is_some());
    }
}

use cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

#[derive(Debug, PartialEq, Eq)]
pub enum UnplaceableReason {
    NoCapableMachine(String),
    UnknownExecutorName {
        requested: String,
        enrolled: Vec<String>,
        reporting: Vec<String>,
    },
}

impl std::fmt::Display for UnplaceableReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoCapableMachine(reason) => f.write_str(reason),
            Self::UnknownExecutorName {
                requested,
                enrolled,
                reporting,
            } => {
                write!(
                    f,
                    "Unknown executor.name '{requested}'. Enrolled names: {}.",
                    enrolled.join(", ")
                )?;
                if !reporting.is_empty() {
                    let names = reporting
                        .iter()
                        .map(|name| format!("'{name}'"))
                        .collect::<Vec<_>>();
                    let instruction = if reporting.len() == 1 {
                        "use the enrolled name"
                    } else {
                        "use the intended enrolled name"
                    };
                    write!(
                        f,
                        " '{requested}' is advertised by {}; {instruction}.",
                        names.join(", ")
                    )?;
                }
                Ok(())
            }
        }
    }
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn unknown_executor_name(&self, requested: &str) -> Option<UnplaceableReason> {
        if requested.is_empty() {
            return None;
        }
        let without_local = self.without_colocated_executor();
        if executor_names_match(requested, LOCAL_EXECUTOR_NAME) {
            return without_local.then(|| {
                UnplaceableReason::NoCapableMachine(self.colocated_executor_off_refusal())
            });
        }
        if !self.enrolled_remotes_loaded() {
            return None;
        }
        let enrolled = self.enrolled_remotes.lock().unwrap();
        if enrolled
            .values()
            .any(|record| executor_names_match(requested, &record.name))
        {
            return None;
        }
        let names = enrolled
            .values()
            .filter_map(|record| cairn_uri::normalize_executor_name(&record.name))
            .chain((!without_local).then(|| LOCAL_EXECUTOR_NAME.to_string()))
            .collect::<std::collections::BTreeSet<_>>();
        let reporting = enrolled
            .values()
            .filter(|record| {
                record
                    .last_reported_name
                    .as_deref()
                    .is_some_and(|name| executor_names_match(requested, name))
            })
            .filter_map(|record| cairn_uri::normalize_executor_name(&record.name))
            .collect::<std::collections::BTreeSet<_>>();
        Some(UnplaceableReason::UnknownExecutorName {
            requested: requested.to_string(),
            enrolled: names.into_iter().collect(),
            reporting: reporting.into_iter().collect(),
        })
    }

    pub fn unplaceable_reason(
        &self,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
    ) -> Option<UnplaceableReason> {
        let selector = selector.filter(|selector| !selector.is_empty());
        if let Some(reason) = selector
            .and_then(|selector| selector.name.as_deref())
            .and_then(|name| self.unknown_executor_name(name))
        {
            return Some(reason);
        }
        if selector.is_none() && verdict_platforms.is_empty() {
            return None;
        }
        if !self.enrolled_remotes_loaded() {
            return None;
        }
        let admits_platform = |os: &str, arch: &str| {
            selector.is_none_or(|selector| selector.admits_platform(os, arch))
                && native_verdict_platform(verdict_platforms, os, arch)
        };
        let admits_name = |name: &str| {
            selector
                .and_then(|selector| selector.name.as_deref())
                .is_none_or(|wanted| executor_names_match(wanted, name))
        };
        // WHY: read before the connection lock is taken: it takes that lock and the enrollment lock
        // one at a time, and must not nest inside either.
        let unattached = self.unattached_enrolled_remotes();
        if unattached.iter().any(|machine| {
            admits_name(&machine.name) && admits_platform(&machine.os, &machine.arch)
        }) {
            return None;
        }
        let connections = self.connections.lock();
        if connections.values().any(|entry| {
            selector.is_none_or(|selector| matches_selector(entry, selector))
                && admits_verdict_platform(
                    verdict_platforms,
                    cross_verdict_targets,
                    &entry.advertisement.capabilities,
                )
        }) {
            return None;
        }
        if !self.without_colocated_executor()
            && !connections.values().any(|entry| entry.colocated)
            && admits_name(LOCAL_EXECUTOR_NAME)
            && admits_platform(std::env::consts::OS, std::env::consts::ARCH)
        {
            return None;
        }
        let wanted = match (selector, verdict_platforms) {
            (Some(selector), []) => selector.describe(),
            (Some(selector), platforms) => {
                format!("{} on {}", selector.describe(), platforms.join(" or "))
            }
            (None, platforms) => format!("work on {}", platforms.join(" or ")),
        };
        let measured_requirement = selector.filter(|selector| {
            selector.containment.is_some() || !selector.page_call_programs.is_empty()
        });
        let mut known: Vec<String> = connections
            .values()
            .map(|entry| {
                let capabilities = &entry.advertisement.capabilities;
                let mut toolchains = capabilities.toolchains.clone();
                toolchains.sort();
                let shortfall = selector
                    .and_then(|selector| selector_shortfall(entry, selector))
                    .filter(|shortfall| {
                        measured_requirement.is_some()
                            || matches!(
                                shortfall,
                                SelectorShortfall::Toolchains { states, .. } if !states.is_empty()
                            )
                    })
                    .map(|shortfall| format!("; {}", shortfall.describe()))
                    .unwrap_or_default();
                format!(
                    "{} ({}; {}{shortfall})",
                    executor_public_name(entry),
                    capabilities.os,
                    if toolchains.is_empty() {
                        "no toolchains".to_string()
                    } else {
                        toolchains.join(", ")
                    }
                )
            })
            .chain(
                unattached
                    .iter()
                    .map(|machine| format!("{} ({}; not attached)", machine.name, machine.os)),
            )
            .collect();
        known.sort();
        let known = if known.is_empty() {
            "none".to_string()
        } else {
            known.join(", ")
        };
        Some(UnplaceableReason::NoCapableMachine(format!(
            "No machine enrolled in this fleet, attached or not, satisfies {wanted}. Known machines: {known}."
        )))
    }

    pub fn placement_names(&self) -> cairn_common::executor_shorthand::ExecutorNameSnapshot {
        // WHY: the enrollment lock is released before the connection lock is taken, so this read
        // never holds both.
        let mut machines: Vec<(String, String)> = self
            .enrolled_remotes
            .lock()
            .unwrap()
            .iter()
            .map(|(executor_id, record)| (executor_id.clone(), record.name.clone()))
            .collect();
        let connections = self.connections.lock();
        machines.extend(
            connections
                .iter()
                .map(|(executor_id, entry)| (executor_id.clone(), executor_public_name(entry))),
        );
        if !connections.values().any(|entry| entry.colocated) {
            machines.push((
                COLOCATED_EXECUTOR_ID.to_string(),
                LOCAL_EXECUTOR_NAME.to_string(),
            ));
        }
        cairn_common::executor_shorthand::ExecutorNameSnapshot::new(machines)
    }

    pub fn unknown_executor_name_diagnostic(&self, name: &str) -> Option<String> {
        self.unknown_executor_name(name)
            .map(|reason| reason.to_string())
    }
}

#[cfg(test)]
mod fleet_placeability_tests {
    use super::*;
    use crate::{
        runtime::FleetRuntime,
        testing::{fleet_entry, provenance_request, NOW},
    };

    fn windows_check_fleet() -> FleetRuntime<()> {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let mut connections = fleet.connections.lock();
        connections.extend([
            fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]),
            fleet_entry("bgsrv-ub", "linux", 0, &[]),
        ]);
        drop(connections);
        fleet
    }

    fn rust_selector() -> ExecutorSelector {
        ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        }
    }

    #[test]
    fn cross_verdict_requires_a_matching_advertisement() {
        use cairn_common::executor_protocol::{CrossVerdictTarget, VerdictTarget};

        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let (id, mut mac) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
        let allowed = CrossVerdictTarget {
            host_os: "macos".into(),
            triple: "aarch64-unknown-linux-gnu".into(),
            sysroot_digest: "matching-digest".into(),
        };
        let caps = &mut mac.advertisement.make_mut().capabilities;
        caps.cross_linux_targets.push(VerdictTarget {
            triple: allowed.triple.clone(),
            sysroot_digest: allowed.sysroot_digest.clone(),
        });
        let mut request = provenance_request();
        request.verdict_platforms = vec!["linux".into()];
        request.cross_verdict_targets = vec![allowed];
        let fits = |entry: &ExecutorConnectionState, request: &CellRequest| {
            crate::eligibility::cross_verdict_target(
                &request.verdict_platforms,
                &request.cross_verdict_targets,
                &entry.advertisement.capabilities,
            )
            .is_some()
        };
        assert!(fits(&mac, &request));
        assert!(!matches!(
            crate::connection::candidate_rejection(
                &mac,
                crate::eligibility::PlacementScope::of(&request),
                NOW,
            ),
            Some(
                cairn_common::executor_protocol::PlacementRejectionReason::UntrustedVerdictPlatform { .. }
            )
        ));
        let connections = HashMap::from([(id, mac)]);
        assert!(
            crate::candidate_survey::absent_enrolled_inventory(&connections, &[], &request,)
                .is_empty()
        );
        fleet.connections.lock().extend(connections);
        let selector = ExecutorSelector {
            os: Some("macos".into()),
            ..Default::default()
        };
        let placeable = |request: &CellRequest| {
            fleet
                .unplaceable_reason(
                    Some(&selector),
                    &request.verdict_platforms,
                    &request.cross_verdict_targets,
                )
                .is_none()
        };
        assert!(placeable(&request));
        request.cross_verdict_targets[0].sysroot_digest = "different-digest".into();
        assert!(!placeable(&request));
        request.cross_verdict_targets.clear();
        assert!(!placeable(&request));
        let (_, linux) = fleet_entry("linux", "linux", 0, &[]);
        assert!(crate::eligibility::admits_verdict_platform(
            &request.verdict_platforms,
            &request.cross_verdict_targets,
            &linux.advertisement.capabilities,
        ));
    }

    #[test]
    fn a_platform_no_known_machine_runs_is_unplaceable() {
        let fleet = windows_check_fleet();
        assert!(matches!(
            fleet.unplaceable_reason(Some(&rust_selector()), &["windows".to_string()], &[]),
            Some(UnplaceableReason::NoCapableMachine(_))
        ));
    }

    #[test]
    fn an_enrolled_but_detached_machine_on_the_platform_is_a_wait() {
        let fleet = windows_check_fleet();
        fleet.declare_enrolled_remote("bgsrv-win", "bgsrv-win", "windows", "x86_64");
        assert_eq!(
            fleet.unplaceable_reason(Some(&rust_selector()), &["windows".to_string()], &[]),
            None
        );
    }

    #[test]
    fn an_attached_machine_on_the_platform_without_the_toolchain_leaves_it_unplaceable() {
        let fleet = windows_check_fleet();
        let (id, mut windows) = fleet_entry("bgsrv-win", "windows", 0, &[]);
        windows
            .advertisement
            .make_mut()
            .capabilities
            .toolchains
            .clear();
        fleet.connections.lock().insert(id, windows);
        assert!(matches!(
            fleet.unplaceable_reason(Some(&rust_selector()), &["windows".to_string()], &[]),
            Some(UnplaceableReason::NoCapableMachine(_))
        ));
    }

    #[test]
    fn an_attached_machine_that_satisfies_the_lane_makes_it_placeable() {
        let fleet = windows_check_fleet();
        let (id, windows) = fleet_entry("bgsrv-win", "windows", 0, &[]);
        fleet.connections.lock().insert(id, windows);
        assert_eq!(
            fleet.unplaceable_reason(Some(&rust_selector()), &["windows".to_string()], &[]),
            None
        );
    }

    #[test]
    fn nothing_is_unplaceable_until_the_enrolled_list_is_loaded() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let named = ExecutorSelector {
            name: Some("absent".into()),
            ..Default::default()
        };
        let platform = ["plan9".to_string()];
        fleet.expect_enrolled_remotes();
        assert_eq!(fleet.unplaceable_reason(Some(&named), &[], &[]), None);
        assert_eq!(fleet.unplaceable_reason(None, &platform, &[]), None);

        fleet.mark_enrolled_remotes_loaded();
        assert!(matches!(
            fleet.unplaceable_reason(Some(&named), &[], &[]),
            Some(UnplaceableReason::UnknownExecutorName { .. })
        ));
        assert!(matches!(
            fleet.unplaceable_reason(None, &platform, &[]),
            Some(UnplaceableReason::NoCapableMachine(_))
        ));
    }

    #[test]
    fn untargeted_work_is_never_unplaceable() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        assert_eq!(fleet.unplaceable_reason(None, &[], &[]), None);
        assert_eq!(
            fleet.unplaceable_reason(Some(&ExecutorSelector::default()), &[], &[]),
            None
        );
    }

    #[test]
    fn the_colocated_executor_counts_on_its_platform_before_it_attaches() {
        let fleet = FleetRuntime::<()>::default().open_admission_for_test();
        let host = std::env::consts::OS.to_string();
        assert_eq!(
            fleet.unplaceable_reason(Some(&rust_selector()), std::slice::from_ref(&host), &[]),
            None
        );
        let elsewhere = if host == "windows" {
            "linux"
        } else {
            "windows"
        };
        assert!(fleet
            .unplaceable_reason(Some(&rust_selector()), &[elsewhere.to_string()], &[])
            .is_some());
    }
}
