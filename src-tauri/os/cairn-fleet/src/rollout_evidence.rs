use crate::{link_clock, load::LiveUsageIndex, rollout, service_placement, RequestIdentity};
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, FleetSnapshot, EXECUTOR_HEARTBEAT_INTERVAL_MS,
};
use std::collections::{HashMap, HashSet};

/// Three missed 30-second executor heartbeats make the live connection stale.
/// This bound describes the *link*, and nothing else: an executor beating on
/// time is reachable whatever the facts it carries look like.
pub const EXECUTOR_LINK_STALE_AFTER_MS: u64 = 90_000;

/// An executor emits beats from one task and computes what they carry on
/// another, so a link that is demonstrably alive can still be shipping facts
/// that stopped moving. The payload refreshes on the same interval the beat
/// does, so the same three-cycle allowance applies: past it, the pressure, disk,
/// queue, and warm-root numbers on this snapshot are history, and presenting
/// them as current is the failure this bound exists to prevent.
///
/// It is reported separately from the link, because they call for different
/// responses and every surface has to say which one happened. Folding aged facts
/// into the connection status is how a healthy machine came to be labelled
/// "heartbeat stale" while its heartbeats were arriving on time. This is a
/// health verdict only — link stall remediation is silence, and silence alone.
pub const EXECUTOR_TELEMETRY_STALE_AFTER_MS: u64 = EXECUTOR_LINK_STALE_AFTER_MS;

/// The minimum gap between two telemetry-stall bounces anywhere in the fleet.
///
/// Two heartbeat intervals: long enough for the machine that just went to
/// reattach and publish a beat or two, so the next candidate is judged against
/// a fleet that has already absorbed the previous recovery rather than against
/// the moment of maximum disruption.
pub const TELEMETRY_STALL_BOUNCE_SPACING_MS: u64 = 2 * EXECUTOR_HEARTBEAT_INTERVAL_MS;

/// How long ago this connection's executor last recomputed the facts its
/// heartbeats carry, by the executor's own stamp.
///
/// `None` when the executor publishes no such stamp. The beat's own
/// `observed_at_unix_ms` is deliberately not substituted for it: that would
/// answer a freshness question about the facts with a timestamp taken when they
/// were shipped, which is precisely the conflation the split stamp exists to
/// prevent.
pub fn published_facts_age_ms(
    advertisement: &ExecutorAdvertisement,
    now_unix_ms: u64,
) -> Option<u64> {
    advertisement
        .liveness_observed_at_unix_ms
        .map(|observed_at| now_unix_ms.saturating_sub(observed_at))
}

/// How long this connection has been publishing facts that stopped being
/// recomputed *and has not said why*.
///
/// Stall remediation reads this rather than the raw age, because the two
/// freezes are not the same fault. An executor whose refresh pass has overrun
/// its bound names the phase it is stuck in on every beat: that is a machine
/// reporting its own defect while still running its work and still answering
/// its link, and recycling that link answers the report by destroying the
/// reporter along with every batch it holds. A freeze with no explanation is
/// the case the watchdog was written for and reaches it unchanged — including
/// from an executor too old to explain itself, which claims nothing here and is
/// judged exactly as before.
///
/// The facts are equally stale either way, and nothing here makes them
/// trustworthy: placement, warmth, queue forecasting and `telemetry_stale` all
/// keep reading [`published_facts_age_ms`] and keep refusing them. What the
/// explanation buys is the difference between a degraded machine and a dead
/// link.
///
/// Nor is a freeze the runner cannot attribute to the executor: while a
/// heartbeat the reader has received is still waiting behind the link's ingest
/// (a slow snapshot apply, say), the advertisement on record is old because
/// the runner has not applied the newer one, not because the executor stopped
/// recomputing. Bouncing on that would be the runner blaming the peer for its
/// own backlog, which is the failure [`link_clock`] exists to prevent.
///
/// What it measures is how long the executor's recompute stamp has gone
/// unchanged on the runner's awake clock, not the stamp's wall-clock age. The
/// two agree on a host that stays awake. They part across a sleep: wall time
/// runs on, and an executor whose refresh interval is counted in its own awake
/// time correctly ships its pre-sleep facts in the first beats after the wake.
/// Read as wall age, a fifteen-minute sleep was a fifteen-minute freeze, and
/// the colocated executor was recycled on every wake. Placement keeps the wall
/// age, because facts measured before a sleep really are old.
pub fn unexplained_facts_frozen_ms(
    advertisement: &ExecutorAdvertisement,
    clock: &link_clock::LinkClock,
    now_ns: u64,
) -> Option<u64> {
    if advertisement.facts_stale_refresh_blocked.is_some() || clock.heartbeat_pending() {
        return None;
    }
    advertisement.liveness_observed_at_unix_ms?;
    clock.facts_frozen_ms(now_ns)
}

/// The key a command holds a self-update drain under, shared by every witness
/// to it (the machine's executing, queued, and granted lists, and the runner's
/// queue binding), so one command is one piece of work however many report it.
pub fn held_request_key(request_id: &str, attempt_id: &str) -> String {
    format!(
        "request:{}:{request_id}:{}:{attempt_id}",
        request_id.len(),
        attempt_id.len()
    )
}

/// A command named the way an operator reads it: the first line of what it
/// runs, and whose work it is.
pub fn held_command_label(
    command: &str,
    owner: Option<&cairn_common::executor_protocol::CellOwnerRef>,
) -> String {
    let head: String = command
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .chars()
        .take(60)
        .collect();
    let head = if head.is_empty() {
        "a command".to_string()
    } else {
        format!("`{head}`")
    };
    match owner {
        Some(cairn_common::executor_protocol::CellOwnerRef {
            project_key: Some(project),
            issue_number: Some(issue),
            ..
        }) => format!("{head} for {project}/{issue}"),
        Some(cairn_common::executor_protocol::CellOwnerRef {
            job_id: Some(job_id),
            ..
        }) => format!("{head} for job {job_id}"),
        _ => head,
    }
}

/// ` of cairn/6613`, ` of job j-1`, or nothing: whose a resident is, the way
/// [`held_command_label`] names a command's owner.
pub fn resident_owner_suffix(
    owner: Option<&cairn_common::executor_protocol::CellOwnerRef>,
) -> String {
    match owner {
        Some(cairn_common::executor_protocol::CellOwnerRef {
            project_key: Some(project),
            issue_number: Some(issue),
            ..
        }) => format!(" of {project}/{issue}"),
        Some(cairn_common::executor_protocol::CellOwnerRef {
            job_id: Some(job_id),
            ..
        }) => format!(" of job {job_id}"),
        _ => String::new(),
    }
}

/// What a restart of this machine would end, as its own snapshot reports it,
/// in three kinds: work that will finish on its own, one item per piece; the
/// long-lived service instances the restart cycles, which never finish and
/// are placed again by their owners; and the terminals, REPLs and dev
/// instances it ends, which never finish on their own and hold a turn only
/// for its notice period. A service's one-shot command is work.
pub fn snapshot_work(
    snapshot: &FleetSnapshot,
    live_usage: &LiveUsageIndex,
) -> (Vec<rollout::HeldWork>, Vec<String>, Vec<rollout::Resident>) {
    use cairn_common::executor_protocol::{ResidentProcessKind, ResidentProcessStatus};

    let learned = |estimate: Option<&cairn_common::executor_protocol::LearnedResourceEstimate>| {
        estimate.and_then(|estimate| estimate.upper_duration_ms)
    };
    // A granted attempt names no command; the cell it holds does.
    let active: HashMap<(&str, &str), &cairn_common::executor_protocol::ActiveCellRequest> =
        snapshot
            .cells
            .iter()
            .filter_map(|cell| cell.occupancy.command.as_ref())
            .map(|command| {
                (
                    (command.request_id.as_str(), command.attempt_id.as_str()),
                    command,
                )
            })
            .collect();
    // What the attempt's own stall stop holds about its tree, from the latest
    // machine sample. Absent whenever that stop cannot judge, which leaves the
    // drain to the bound alone.
    let progress = |request_id: &str, attempt_id: &str| {
        let subject = cairn_common::executor_protocol::LiveUsageSubject::Command {
            request_id: request_id.to_string(),
            attempt_id: attempt_id.to_string(),
        };
        let sample = live_usage.get(&subject)?;
        let window = sample.quiet_window?;
        Some(rollout::Progress {
            quiet_ms: window.quiet_ms,
            silence_bound_ms: window.silence_bound_ms,
            measured_at_unix_ms: sample.measured_at_unix_ms,
        })
    };
    // Richest witness first, so the dedup below keeps its label and timing.
    let mut work: Vec<rollout::HeldWork> = Vec::new();
    for request in &snapshot.executing_requests {
        work.push(rollout::HeldWork {
            key: held_request_key(&request.request_id, &request.attempt_id),
            label: held_command_label(&request.command, request.owner.as_ref()),
            started_at_unix_ms: Some(request.started_at_unix_ms),
            expected_ms: learned(request.learned_estimate.as_ref()),
            progress: progress(&request.request_id, &request.attempt_id),
        });
    }
    // A result the machine holds on disk for the runner's acknowledgement is
    // replayed after a restart, so it is not work the restart ends.
    let retained = retained_results(snapshot);
    for granted in &snapshot.granted_attempts {
        let identity = (granted.request_id.clone(), granted.attempt_id.clone());
        if retained.contains(&identity) {
            continue;
        }
        let key = held_request_key(&granted.request_id, &granted.attempt_id);
        if let Some(command) =
            active.get(&(granted.request_id.as_str(), granted.attempt_id.as_str()))
        {
            work.push(rollout::HeldWork {
                key,
                label: held_command_label(&command.command, command.owner.as_ref()),
                started_at_unix_ms: command.started_at_unix_ms,
                expected_ms: learned(command.learned_estimate.as_ref()),
                progress: progress(&granted.request_id, &granted.attempt_id),
            });
            continue;
        }
        // No command runs for it: say what the machine reports it doing,
        // never a phase it did not report.
        let same = |request_id: &str, attempt_id: &str| {
            request_id == granted.request_id && attempt_id == granted.attempt_id
        };
        let (label, started_at_unix_ms) = if let Some(preparing) = snapshot
            .preparing_requests
            .iter()
            .find(|p| same(&p.request_id, &p.attempt_id))
        {
            (
                format!(
                    "request {} (preparing its cell: {} since {})",
                    granted.request_id,
                    preparing.phase.describe(),
                    cairn_common::executor_protocol::describe_clock(preparing.phase_since_unix_ms)
                ),
                Some(preparing.preparing_since_unix_ms),
            )
        } else if let Some(finishing) = snapshot
            .finishing_requests
            .iter()
            .find(|f| same(&f.request_id, &f.attempt_id))
        {
            (
                format!(
                    "request {} (finishing: {} since {})",
                    granted.request_id,
                    finishing.phase.describe(),
                    cairn_common::executor_protocol::describe_clock(finishing.phase_since_unix_ms)
                ),
                Some(finishing.commands_exited_at_unix_ms),
            )
        } else {
            (
                format!(
                    "request {} (granted, no command running)",
                    granted.request_id
                ),
                None,
            )
        };
        work.push(rollout::HeldWork {
            key,
            label,
            started_at_unix_ms,
            expected_ms: None,
            progress: None,
        });
    }
    for queued in &snapshot.queued_requests {
        work.push(rollout::HeldWork {
            key: held_request_key(&queued.request_id, &queued.attempt_id),
            label: held_command_label(&queued.command, queued.owner.as_ref()),
            started_at_unix_ms: None,
            expected_ms: learned(queued.learned_estimate.as_ref()),
            progress: None,
        });
    }
    for request_id in snapshot.in_flight_residency_operations.keys() {
        work.push(rollout::HeldWork {
            key: format!("residency:{request_id}"),
            label: format!("an environment being acquired (request {request_id})"),
            started_at_unix_ms: None,
            expected_ms: None,
            progress: None,
        });
    }
    let mut services = Vec::new();
    let mut residents = Vec::new();
    for cell in &snapshot.cells {
        let residency = cell.residency.as_ref();
        let owner = residency.and_then(|residency| residency.owner_ref.as_ref());
        for (process_key, process) in &cell.occupancy.processes {
            let started_at_unix_ms = match &process.status {
                ResidentProcessStatus::Starting => None,
                ResidentProcessStatus::Running {
                    started_at_unix_ms, ..
                } => Some(*started_at_unix_ms),
                _ => continue,
            };
            let key = format!(
                "process:{}/{process_key}/{}",
                cell.cell_id, process.generation
            );
            match &process.kind {
                ResidentProcessKind::Service { role, .. }
                    if role != service_placement::ONE_SHOT_ROLE =>
                {
                    services.push(resident_process_label(&process.kind));
                }
                kind @ (ResidentProcessKind::Terminal { .. }
                | ResidentProcessKind::Repl { .. }
                | ResidentProcessKind::DevInstance { .. }) => {
                    residents.push(rollout::Resident {
                        key,
                        label: format!(
                            "{}{}",
                            resident_process_label(kind),
                            resident_owner_suffix(owner)
                        ),
                        address: rollout::ResidentAddress {
                            process_key: process_key.clone(),
                            kind: Some(kind.clone()),
                            holder: residency.map(|residency| residency.holder.clone()),
                            owner: owner.cloned(),
                            project_id: Some(cell.project_id.clone())
                                .filter(|project| !project.is_empty()),
                            selector: residency.and_then(|residency| residency.selector.clone()),
                        },
                    });
                }
                kind => work.push(rollout::HeldWork {
                    key,
                    label: resident_process_label(kind),
                    started_at_unix_ms,
                    expected_ms: None,
                    progress: None,
                }),
            }
        }
    }
    let mut keys = HashSet::new();
    work.retain(|item| keys.insert(item.key.clone()));
    services.sort();
    services.dedup();
    residents.sort_by(|a, b| a.label.cmp(&b.label).then_with(|| a.key.cmp(&b.key)));
    (work, services, residents)
}

/// The attempts whose results this machine holds on disk awaiting the
/// runner's acknowledgement. An executor that predates the report names none.
pub fn retained_results(snapshot: &FleetSnapshot) -> HashSet<RequestIdentity> {
    snapshot
        .unacknowledged_results
        .iter()
        .map(|attempt| (attempt.request_id.clone(), attempt.attempt_id.clone()))
        .collect()
}

/// The runner's own account joined to the machine's: work its queue binds to
/// the machine (offered or claimed) and residency acquisitions it is waiting
/// on there, either of which the machine's last snapshot may not show yet.
///
/// A binding is keyed by the request the machine reports it under, so the two
/// accounts union. A pending acquisition is keyed by the runner's own
/// correlation id, which the machine never sees, so only the excess over what
/// the machine reports is added: two witnesses to one acquisition count once.
pub fn join_runner_work(
    work: &mut Vec<rollout::HeldWork>,
    bound: &[RequestIdentity],
    pending_residency: &[String],
) {
    for (request_id, attempt_id) in bound {
        work.push(rollout::HeldWork {
            key: held_request_key(request_id, attempt_id),
            label: format!("request {request_id} (bound here, not yet reported by the machine)"),
            started_at_unix_ms: None,
            expected_ms: None,
            progress: None,
        });
    }
    let reported = work
        .iter()
        .filter(|item| item.key.starts_with("residency:"))
        .count();
    let mut pending: Vec<&String> = pending_residency.iter().collect();
    pending.sort();
    for correlation_id in pending.into_iter().skip(reported) {
        work.push(rollout::HeldWork {
            key: format!("residency:{correlation_id}"),
            label: "an environment being acquired".to_string(),
            started_at_unix_ms: None,
            expected_ms: None,
            progress: None,
        });
    }
    let mut keys = HashSet::new();
    work.retain(|item| keys.insert(item.key.clone()));
}

/// A resident process named the way an agent addresses it.
pub fn resident_process_label(
    kind: &cairn_common::executor_protocol::ResidentProcessKind,
) -> String {
    use cairn_common::executor_protocol::ResidentProcessKind;
    match kind {
        ResidentProcessKind::Terminal { slug } => format!("terminal `{slug}`"),
        ResidentProcessKind::Repl { slug } => format!("REPL `{slug}`"),
        ResidentProcessKind::Service { name, .. } if !name.is_empty() => {
            format!("service `{name}`")
        }
        ResidentProcessKind::Service { .. } => "a service process".into(),
        ResidentProcessKind::DevInstance { .. } => "a dev instance".into(),
        ResidentProcessKind::WorkflowRuntime { workflow } => format!("workflow `{workflow}`"),
        ResidentProcessKind::BranchPreview { branch, .. } => {
            format!("the preview of `{branch}`")
        }
    }
}
