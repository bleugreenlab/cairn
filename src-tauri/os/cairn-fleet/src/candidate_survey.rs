use crate::{
    admission_policy::{refusing, resident_work},
    connection::{
        executor_public_name, matches_selector, selector_shortfall, serves_project,
        ExecutorConnectionState,
    },
    eligibility::{
        containment_deficiency, nested_sandbox_summary, repository_is_transferable,
        repository_locator_name, SelectorShortfall, ENVIRONMENT_LEASE_GRACE_MS,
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

/// A request that could be placed nowhere, carrying the same candidate
/// evaluation a successful placement would have.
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

/// The machines that survived the structural filters, and the ones that did not
/// with the reason each was passed over.
#[derive(Clone)]
pub struct CandidateSurvey<'a, T> {
    pub usable: Vec<&'a T>,
    pub rejected: Vec<PlacementRejection>,
}

/// The machines among `ordered` that satisfy the scope's nested-Seatbelt
/// requirement outright and could take the work: structurally eligible, or
/// away only for something that ends on its own (a decline, an update, a
/// provisioning turn). Empty when the scope requires nothing of the kind.
///
/// While any is named, a Mac that is merely [`NestedSandboxFit::Waivable`]
/// takes none of this work: a lane never runs without the capability while a
/// machine with it could have run it. A capable machine an operator drained,
/// or one the work's own selector excludes, does not hold the fallback back.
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

/// Every machine that could structurally take this work, and every one that
/// could not with the reason.
///
/// It answers what placement owes at once rather than at a horizon: whether
/// targeted work has anything usable, and whether work that cannot move has a
/// home that could ever take it. A request waiting for an executor to attach
/// surveys an empty fleet.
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

    // Deterministic order in, deterministic rejections out: an operator reading
    // two decisions about the same fleet must not see the machines reshuffle.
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
                // The floor recovers by itself, and work tied to this machine
                // has nowhere else to go: refusing it protects nothing and
                // loses the verdict, so it is a hold to wait out.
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
    // A capable machine that has said "not yet" is something to wait for, so
    // neither immediate refusal below applies while one stands. Work tied to
    // one machine waits only on that machine's answer, and a home that said
    // it could never take the work is not a "not yet".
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

    // A caller that named a machine or a platform is owed an immediate answer
    // naming what exists. An untargeted request with nothing usable is instead
    // waiting for its own executor to attach, which its horizon already bounds.
    if usable.is_empty() && targeted && !awaiting_decliner {
        return Err(PlacementFailure {
            diagnostic: no_matching_executor(&rejected),
            rejected,
        });
    }
    // Waiting is the right answer for a mobile request that trust left with
    // nothing: a machine on a platform this verdict counts from may still
    // attach, and the horizon bounds how long that hope lasts. It is the wrong
    // answer for a request that cannot move at all, because its one possible
    // machine is attached right now and its platform will not change while the
    // horizon runs down. That combination is a contradiction between what the
    // check declared and the cadence it runs at, and saying so immediately is
    // the difference between a legible config error and a suite that silently
    // stalls out its horizon on every commit.
    if usable.is_empty() && !request.placement_mobility.may_spill() && !awaiting_decliner {
        // Only the machine the work is tied to can answer for it. Every other
        // row is a machine it was never going to use, and quoting the first of
        // those by id told a lane held on the runner's Mac that it could not
        // leave bbs (cairn/7220). A home with no row (not attached) is waited
        // for like any untargeted request's executor.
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

/// The immediate refusal owed to work that cannot leave `home`, when the
/// home's own reason is one time does not change: waiting would only run out
/// the horizon on it. `None` leaves the request to wait as it otherwise would.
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
        // Only an operator ends this drain, and only a new link a closed or
        // expired one; neither is a wait with an end.
        PlacementRejectionReason::Drained
        | PlacementRejectionReason::ConnectionClosed
        | PlacementRejectionReason::AbsenceExpired { .. } => Some(format!(
            "this request cannot leave {name}, and {name} {reason}. Nothing was run. Read cairn://executors/{name} for its state."
        )),
        _ => None,
    }
}

/// A machine's own decline that says it could never take the work, whatever
/// its load: not a "not yet" to wait on for work that cannot go elsewhere.
fn declined_for_good(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Declined {
            reason: DeclineReason::Constraint,
            ..
        }
    )
}

/// The refusal for work that can only run on the machine holding the runner's
/// checkout, whose platform is not one this verdict counts from.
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
            || selector
                .os
                .as_deref()
                .is_some_and(|os| !os.eq_ignore_ascii_case(&machine.os))
    }) {
        return PlacementRejectionReason::SelectorMismatch {
            requested: scope
                .selector
                .map(|selector| selector.describe())
                .unwrap_or_default(),
        };
    }
    if !scope.verdict_platforms.is_empty()
        && !scope
            .verdict_platforms
            .iter()
            .any(|os| os.eq_ignore_ascii_case(&machine.os))
    {
        return PlacementRejectionReason::UntrustedVerdictPlatform {
            os: machine.os.clone(),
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
            let selector_os = selector.and_then(|selector| selector.os.as_deref());
            selector_os.is_none_or(|os| os.eq_ignore_ascii_case(&machine.os))
                && (request.verdict_platforms.is_empty()
                    || request
                        .verdict_platforms
                        .iter()
                        .any(|os| os.eq_ignore_ascii_case(&machine.os)))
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
        if let Some(os) = selector.and_then(|selector| selector.os.as_deref()).or(
            match request.verdict_platforms.as_slice() {
                [only] => Some(only.as_str()),
                _ => None,
            },
        ) {
            let attached_on_os = connections.values().any(|entry| {
                !entry.sender.is_closed()
                    && entry.advertisement.capabilities.os.eq_ignore_ascii_case(os)
            });
            if !attached_on_os {
                return format!("No enrolled machine on {os} exists.");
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
    diagnostic
}
