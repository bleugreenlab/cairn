use cairn_common::executor_protocol::{
    ExecutorCapabilities, ExecutorInspection, UpdateReport, UpdateState,
};
use cairn_fleet::rollout_runtime::{duration_ms, hold_remaining};

use super::text::age;

pub(crate) fn render_update_report(
    report: Option<&UpdateReport>,
    captured_at_unix_ms: u64,
) -> String {
    let Some(report) = report else {
        return String::new();
    };
    let state = match report.state {
        UpdateState::Pending => "pending",
        UpdateState::Succeeded => "succeeded",
        UpdateState::Failed => "failed",
    };
    let mut out = format!(
        "- Last update: {state}, {} → {} (build {}), {}\n",
        report.from_build,
        report.to_distribution_id,
        report.to_build,
        age(captured_at_unix_ms.saturating_sub(report.at_unix_ms)),
    );
    if report.state == UpdateState::Failed {
        if let Some(cause) = report.cause.as_deref() {
            out.push_str(&format!("- Update failure: {cause}\n"));
        }
    }
    out
}

pub(super) fn render_build(executor: &ExecutorInspection) -> String {
    let target = executor
        .self_update
        .as_ref()
        .map(|status| status.target.as_str());
    match (
        &executor.executor_build_id,
        &executor.health.build_skew,
        target,
    ) {
        (_, Some(skew), Some(target)) => format!(
            "{} — SKEWED from {}, the build the runner serves for {target}",
            skew.executor_build_id, skew.runner_build_id
        ),
        (_, Some(skew), None) => format!(
            "{} — SKEWED from the runner's deployed {}",
            skew.executor_build_id, skew.runner_build_id
        ),
        (Some(build), None, Some(target))
            if executor
                .self_update
                .as_ref()
                .and_then(|status| status.runner_build_id.as_ref())
                == Some(build) =>
        {
            format!("{build}, the build the runner serves for {target}")
        }
        (Some(build), None, _) => build.clone(),
        (None, None, _) => "not reported".to_string(),
    }
}

pub(super) fn render_self_update(
    status: &cairn_common::executor_protocol::SelfUpdateStatus,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::SelfUpdatePhase;
    let served = status.runner_build_id.as_deref().unwrap_or("its build");
    match &status.phase {
        SelfUpdatePhase::Current => "current".to_string(),
        SelfUpdatePhase::ArtifactUnavailable { reason } => format!(
            "not compared: the runner has no {} executor to serve ({reason})",
            status.target
        ),
        SelfUpdatePhase::Waiting {
            ahead,
            updating,
            draining: Some(drain),
        } => format!(
            "update pending: {} ahead; {drain} holds the drain slot this machine needs for its work in flight{}",
            machines(*ahead),
            updating
                .as_ref()
                .map(|name| format!(", and {name} is updating now"))
                .unwrap_or_default()
        ),
        SelfUpdatePhase::Waiting {
            ahead,
            updating: Some(name),
            draining: None,
        } => format!(
            "update pending: {} ahead, {name} updating now, since the fleet updates one machine at a time",
            machines(*ahead)
        ),
        SelfUpdatePhase::Waiting {
            ahead: 0,
            updating: None,
            draining: None,
        } => "update pending: next in line".to_string(),
        SelfUpdatePhase::Waiting {
            ahead,
            updating: None,
            draining: None,
        } => format!(
            "update pending: {} ahead, none updating now",
            machines(*ahead)
        ),
        SelfUpdatePhase::Draining {
            in_flight: 0,
            since_unix_ms,
            cycles,
            residents,
            restart_expected_unix_ms,
            waits_for_turn,
            updating,
            ..
        } if !residents.is_empty() => format!(
            "draining for update: only residents remain ({}){}{} (new work refused since {}){}",
            resident_clauses(residents),
            match (waits_for_turn, updating) {
                (true, Some(name)) => format!("; it updates once {name} has finished updating"),
                _ => String::new(),
            },
            restart_at(*restart_expected_unix_ms),
            age(captured_at_unix_ms.saturating_sub(*since_unix_ms)),
            restart_cycles(cycles)
        ),
        SelfUpdatePhase::Draining {
            in_flight: 0,
            since_unix_ms,
            cycles,
            waits_for_turn: true,
            updating,
            ..
        } => format!(
            "draining for update: empty, and updates next{} (new work refused since {}){}",
            match updating {
                Some(name) => format!(", once {name} has finished updating"),
                None => String::new(),
            },
            age(captured_at_unix_ms.saturating_sub(*since_unix_ms)),
            restart_cycles(cycles)
        ),
        SelfUpdatePhase::Draining {
            in_flight: 0,
            since_unix_ms,
            cycles,
            ..
        } => format!(
            "draining for update: empty, confirming nothing new arrived before the restart (new work refused since {}){}",
            age(captured_at_unix_ms.saturating_sub(*since_unix_ms)),
            restart_cycles(cycles)
        ),
        SelfUpdatePhase::Draining {
            in_flight,
            since_unix_ms,
            holds,
            cycles,
            waits_for_turn,
            residents,
            restart_expected_unix_ms,
            ..
        } => {
            let waiting_on = match holds.first() {
                Some(hold) => format!(
                    ", {}{}, {}",
                    if *in_flight > 1 { "the longest " } else { "" },
                    hold.label,
                    hold_remaining(hold, captured_at_unix_ms)
                ),
                None => String::new(),
            };
            let residents = match residents.as_slice() {
                [] => String::new(),
                residents => format!("; {}", resident_clauses(residents)),
            };
            let restart = if restart_expected_unix_ms.is_some() && !residents.is_empty() {
                restart_at(*restart_expected_unix_ms)
            } else {
                String::new()
            };
            format!(
                "draining for update: {in_flight} in flight{waiting_on}; new work goes elsewhere{} (since {}){}{residents}{restart}",
                if *waits_for_turn {
                    ", and it holds no other machine's update"
                } else {
                    ""
                },
                age(captured_at_unix_ms.saturating_sub(*since_unix_ms)),
                restart_cycles(cycles)
            )
        }
        SelfUpdatePhase::Directed {
            at_unix_ms,
            cycled,
            ended,
        } => format!(
            "updating: directed to install {served} {}; waiting for it to return on that build{}{}",
            age(captured_at_unix_ms.saturating_sub(*at_unix_ms)),
            match cycled.as_slice() {
                [] => String::new(),
                cycled => format!("; {} down until it does", cycled.join(", ")),
            },
            match ended.as_slice() {
                [] => String::new(),
                ended => format!(
                    "; the restart ended {}",
                    ended
                        .iter()
                        .map(|resident| format!(
                            "{} ({})",
                            resident.label,
                            owner_told(&resident.notice)
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            }
        ),
        SelfUpdatePhase::WaitingForSettlement {
            blockers,
            since_unix_ms,
            unsuccessful_drains,
            refused_ms,
        } => format!(
            "Update not installed, pending since {} ({}); waiting for {}; admitting work with no new drain until these attempts settle; {unsuccessful_drains} unsuccessful drain{} and {} total refused this boot; no safe bound for installing the update is known.",
            cairn_common::executor_protocol::describe_clock(*since_unix_ms),
            age(captured_at_unix_ms.saturating_sub(*since_unix_ms)),
            blockers.join(", "),
            if *unsuccessful_drains == 1 { "" } else { "s" },
            duration_ms(*refused_ms),
        ),
        SelfUpdatePhase::Halted { cause } => {
            format!("update halted for {served}: {cause}")
        }
        SelfUpdatePhase::Excluded { cause } => {
            format!("update skipped on this machine for {served}: {cause}")
        }
    }
}

fn machines(count: u32) -> String {
    match count {
        1 => "1 machine".to_string(),
        count => format!("{count} machines"),
    }
}

fn resident_clauses(residents: &[cairn_common::executor_protocol::ResidentHold]) -> String {
    residents
        .iter()
        .map(|resident| {
            format!(
                "{} ends with the restart, no earlier than {} ({})",
                resident.label,
                cairn_common::executor_protocol::describe_clock(resident.ends_at_unix_ms),
                owner_told(&resident.notice)
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn owner_told(notice: &cairn_common::executor_protocol::ResidentNotice) -> String {
    use cairn_common::executor_protocol::{describe_clock, ResidentNotice};
    match notice {
        ResidentNotice::Told { at_unix_ms } => {
            format!("owner told at {}", describe_clock(*at_unix_ms))
        }
        ResidentNotice::OwnerNotFound => "owner not found; noted in its own transcript".into(),
        ResidentNotice::Pending => "owner not yet told".into(),
    }
}

fn restart_at(restart_expected_unix_ms: Option<u64>) -> String {
    match restart_expected_unix_ms {
        Some(at) => format!(
            "; restarts by {}",
            cairn_common::executor_protocol::describe_clock(at)
        ),
        None => String::new(),
    }
}

fn restart_cycles(cycles: &[String]) -> String {
    match cycles {
        [] => String::new(),
        cycles => format!("; the restart cycles {}", cycles.join(", ")),
    }
}

// WHY: By digest because the version string cannot tell two builds apart: a month-stale CLI
// reported the same version as the runner's selection.
pub(super) fn render_cli_build(capabilities: &ExecutorCapabilities) -> String {
    let Some(probe) = capabilities
        .toolchain_detection
        .as_ref()
        .and_then(|detection| {
            detection.probes.iter().find(|probe| {
                probe.toolchain == cairn_common::toolchain_requirements::CAIRN_CLI_TOOLCHAIN
            })
        })
    else {
        return "not reported by this executor".to_string();
    };
    let at = probe.resolved_path.as_deref().unwrap_or("not on PATH");
    match (&probe.build_sha256, probe.detected) {
        (Some(sha256), true) => format!("{sha256} at {at} ({})", probe.detail),
        (Some(sha256), false) => format!(
            "{sha256} at {at} — NOT the runner's selected CLI, so `cairn-cli` is not advertised: {}",
            probe.detail
        ),
        (None, _) if probe.resolved_path.is_none() => {
            format!("none — `cairn-cli` is not advertised: {}", probe.detail)
        }
        (None, _) => format!(
            "not reported by this executor, which predates CLI build identity; {at}: {}",
            probe.detail
        ),
    }
}
