use crate::{link_clock, load::LiveUsageIndex, rollout, service_placement, RequestIdentity};
use cairn_common::executor_protocol::{
    ExecutorAdvertisement, FleetSnapshot, EXECUTOR_HEARTBEAT_INTERVAL_MS,
};
use std::collections::{HashMap, HashSet};

// WHY: three missed beats of the executor's 30-second heartbeat.
pub const EXECUTOR_LINK_STALE_AFTER_MS: u64 = 90_000;

pub const EXECUTOR_TELEMETRY_STALE_AFTER_MS: u64 = EXECUTOR_LINK_STALE_AFTER_MS;

pub const TELEMETRY_STALL_BOUNCE_SPACING_MS: u64 = 2 * EXECUTOR_HEARTBEAT_INTERVAL_MS;

// WHY: the beat's `observed_at_unix_ms` is deliberately not a fallback: it
// stamps when facts were shipped, not when they were recomputed.
pub fn published_facts_age_ms(
    advertisement: &ExecutorAdvertisement,
    now_unix_ms: u64,
) -> Option<u64> {
    advertisement
        .liveness_observed_at_unix_ms
        .map(|observed_at| now_unix_ms.saturating_sub(observed_at))
}

// WHY: measured on the runner's awake clock, not wall age: an executor counts
// its refresh interval in awake time, so after a host sleep it correctly ships
// pre-sleep facts, and wall age would recycle the link on every wake.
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

pub fn held_request_key(request_id: &str, attempt_id: &str) -> String {
    format!(
        "request:{}:{request_id}:{}:{attempt_id}",
        request_id.len(),
        attempt_id.len()
    )
}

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

pub fn snapshot_work(
    snapshot: &FleetSnapshot,
    live_usage: &LiveUsageIndex,
) -> (Vec<rollout::HeldWork>, Vec<String>, Vec<rollout::Resident>) {
    use cairn_common::executor_protocol::{ResidentProcessKind, ResidentProcessStatus};

    let learned = |estimate: Option<&cairn_common::executor_protocol::LearnedResourceEstimate>| {
        estimate.and_then(|estimate| estimate.upper_duration_ms)
    };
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

pub fn retained_results(snapshot: &FleetSnapshot) -> HashSet<RequestIdentity> {
    snapshot
        .unacknowledged_results
        .iter()
        .map(|attempt| (attempt.request_id.clone(), attempt.attempt_id.clone()))
        .collect()
}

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
