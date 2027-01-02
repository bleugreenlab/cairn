use cairn_fleet::rollout_runtime::duration_ms;

use super::attribution::{self, RunningAttributions};
use super::text::{age, bytes, span};

pub(super) fn render_stopped_commands(
    stopped: &[cairn_common::executor_protocol::StoppedCommandReport],
    os: &str,
    captured_at_unix_ms: u64,
) -> String {
    let stall_detection = matches!(os, "macos" | "linux");
    if stopped.is_empty() && stall_detection {
        return String::new();
    }
    let mut out = String::from("\n## Stopped commands\n");
    if !stall_detection {
        out.push_str(
            "- Stall stop disabled on this platform: disk I/O unmeasured. Windows CPU TIME and observed identities are reported separately when available; missing evidence is unknown, never zero. Only cancellation stops an unbounded command here\n",
        );
    }
    for stop in stopped.iter().rev() {
        let groups = if stop.signalled_groups.is_empty() {
            String::new()
        } else {
            format!(
                "; signalled groups {}",
                stop.signalled_groups
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let survivors = if stop.surviving_pids.is_empty() {
            String::new()
        } else {
            format!(
                " — STILL RUNNING: pids {} (each fences its cell until it exits)",
                stop.surviving_pids
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        out.push_str(&format!(
            "- {} ({}, request {}): {}{groups}{survivors}\n",
            stop.header,
            age(captured_at_unix_ms.saturating_sub(stop.stopped_at_unix_ms)),
            stop.request_id,
            stop.cause.describe(),
        ));
    }
    out
}

#[cfg(test)]
pub(super) fn render_running_now(
    occupancy: &cairn_common::executor_protocol::FleetSnapshot,
    gap: Option<cairn_common::wire_vocabulary::MeasurementGap>,
    now: u64,
    fleet: &cairn_fleet::Fleet,
) -> String {
    render_running_now_with_attribution(occupancy, gap, now, fleet, &RunningAttributions::default())
}

pub(super) fn render_running_now_with_attribution(
    occupancy: &cairn_common::executor_protocol::FleetSnapshot,
    gap: Option<cairn_common::wire_vocabulary::MeasurementGap>,
    now: u64,
    fleet: &cairn_fleet::Fleet,
    attributions: &RunningAttributions,
) -> String {
    let residents: Vec<_> = occupancy
        .cells
        .iter()
        .flat_map(|cell| {
            cell.occupancy
                .processes
                .iter()
                .filter(|(_, process)| process.is_live())
                .map(move |(key, process)| (cell, key, process))
        })
        .collect();
    if occupancy.executing_requests.is_empty()
        && occupancy.finishing_requests.is_empty()
        && occupancy.preparing_requests.is_empty()
        && residents.is_empty()
    {
        return String::new();
    }
    let publication_phase = |request_id: &str| {
        cairn_core::internal::runs::batches::detached::live_publication(request_id)
            .or_else(|| fleet.observed_publication(request_id).map(Into::into))
            .map(|phase| phase.describe(now as i64))
    };
    let mut out = String::from(
        "\n## Running now\nCPU and resident memory describe sampled process trees, not exhaustive accounting; descendants missed between censuses are not included.\n",
    );
    if let Some(gap) = gap {
        out.push_str(&format!(
            "Live usage: not reported ({}); CPU and memory below are a gap, not zero.\n",
            gap.describe()
        ));
    }
    let usage = |sample: Option<cairn_common::executor_protocol::LiveUsageSample>| match sample {
        Some(sample) => format!(
            "{} CPU, {} resident, over {} measured {}{}",
            sample.cores().map_or_else(
                || "unmeasured".to_string(),
                |cores| format!("{cores:.1} cores")
            ),
            sample
                .resident_bytes
                .map_or_else(|| "unread".to_string(), bytes),
            duration_ms(sample.window_ms),
            age(now.saturating_sub(sample.measured_at_unix_ms)),
            sample
                .windows_quiet_description(now)
                .map(|detail| format!("; {detail}"))
                .unwrap_or_default()
        ),
        None if gap.is_some() => "usage not reported".to_string(),
        None => "usage not measured yet".to_string(),
    };
    for request in &occupancy.executing_requests {
        let command: String = request
            .command
            .lines()
            .next()
            .unwrap_or_default()
            .chars()
            .take(80)
            .collect();
        let build_jobs = request
            .build_jobs
            .map(|jobs| format!("; {}", jobs.describe()))
            .unwrap_or_default();
        let (place, identity) = match &request.adopted {
            Some(tree) => (
                format!(
                    "{}, pid {} (adopted, not a cell)",
                    tree.label, tree.leader_pid
                ),
                format!("attempt {}", request.attempt_id),
            ),
            None => (request.cell_id.clone(), {
                use cairn_core::internal::runs::batches::detached;
                match detached::live_owner(&request.request_id)
                    .and_then(|owner| owner.home)
                    .zip(detached::live_number(&request.request_id))
                {
                    Some((home, number)) => format!(
                        "[{}]({})",
                        number.label(),
                        detached::batch_uri_under(&home, Some(number), &request.request_id)
                    ),
                    None => format!("request {}", request.request_id),
                }
            }),
        };
        let charge = match request.memory_charge() {
            (charged, Some(phase)) => {
                format!("; {} charged ({})", bytes(charged), phase.describe())
            }
            (_, None) => String::new(),
        };
        let attribution = attributions
            .get(&(request.request_id.clone(), request.attempt_id.clone()))
            .map(attribution::RunningAttribution::render)
            .unwrap_or_default();
        let publication = publication_phase(&request.request_id)
            .map(|phase| format!("; {phase}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "- {place}: `{command}`{attribution} [{}] ({identity}, started {}): {}{build_jobs}{charge}{publication}\n",
            request.command_class.as_str(),
            age(now.saturating_sub(request.started_at_unix_ms)),
            usage(request.live_usage)
        ));
    }
    for finishing in &occupancy.finishing_requests {
        let command: String = finishing.command.chars().take(80).collect();
        let attribution = attributions
            .get(&(finishing.request_id.clone(), finishing.attempt_id.clone()))
            .map(attribution::RunningAttribution::render)
            .unwrap_or_default();
        if let Some(phase) = publication_phase(&finishing.request_id) {
            out.push_str(&format!(
                "- {}: `{command}`{attribution} (request {}): {phase}\n",
                finishing.cell_id, finishing.request_id,
            ));
            continue;
        }
        if finishing.phase
            == cairn_common::executor_protocol::FinishingPhase::JobEnvironmentCheckout
        {
            out.push_str(&format!(
                "- {}: `{command}`{attribution} (request {}): finishing: {} for {} (the batch answered without starting)\n",
                finishing.cell_id,
                finishing.request_id,
                finishing.phase.describe(),
                span(now.saturating_sub(finishing.phase_since_unix_ms)),
            ));
            continue;
        }
        out.push_str(&format!(
            "- {}: `{command}`{attribution} (request {}): finishing: {} for {} (commands exited {})\n",
            finishing.cell_id,
            finishing.request_id,
            finishing.phase.describe(),
            span(now.saturating_sub(finishing.phase_since_unix_ms)),
            age(now.saturating_sub(finishing.commands_exited_at_unix_ms)),
        ));
    }
    for preparing in &occupancy.preparing_requests {
        let command: String = preparing.command.chars().take(80).collect();
        let attribution = attributions
            .get(&(preparing.request_id.clone(), preparing.attempt_id.clone()))
            .map(attribution::RunningAttribution::render)
            .unwrap_or_default();
        let detail = preparing
            .detail
            .as_deref()
            .map(|detail| format!(" ({})", detail.chars().take(200).collect::<String>()))
            .unwrap_or_default();
        out.push_str(&format!(
            "- {}: `{command}`{attribution} (request {}): preparing: {}{detail} for {} (admitted {})\n",
            preparing.cell_id.as_deref().unwrap_or("no cell yet"),
            preparing.request_id,
            preparing.phase.describe(),
            span(now.saturating_sub(preparing.phase_since_unix_ms)),
            age(now.saturating_sub(preparing.preparing_since_unix_ms)),
        ));
    }
    for (cell, key, process) in residents {
        out.push_str(&format!(
            "- {}: resident `{}` (generation {}): {}{}\n",
            cell.cell_id,
            key,
            process.generation,
            usage(process.live_usage),
            describe_resident_charge(process),
        ));
    }
    out
}

fn describe_resident_charge(process: &cairn_common::executor_protocol::ResidentProcess) -> String {
    use cairn_common::executor_protocol::{
        ResidentChargeBasis, MEASURED_RESERVATION_HEADROOM_PERCENT,
    };
    let Some(charge) = process.charge else {
        return String::new();
    };
    let watched = |ms: u64| {
        if ms < 90_000 {
            duration_ms(ms)
        } else {
            span(ms)
        }
    };
    let why = match charge.basis {
        ResidentChargeBasis::Stated => "as its reservation states".to_string(),
        ResidentChargeBasis::Claimed { watched_ms: None } => {
            "declared, not yet read by the sampler".to_string()
        }
        ResidentChargeBasis::Claimed {
            watched_ms: Some(0),
        } => "declared, watched under one window".to_string(),
        ResidentChargeBasis::Claimed {
            watched_ms: Some(ms),
        } => format!("declared, watched {}", watched(ms)),
        ResidentChargeBasis::Measured {
            peak_bytes,
            watched_ms,
            generation,
        } => {
            let inherited = if generation == process.generation {
                String::new()
            } else {
                format!(" on generation {generation}")
            };
            let over = if watched_ms == 0 {
                String::new()
            } else {
                format!(" over {}", watched(watched_ms))
            };
            format!(
                "{} measured{inherited}{over}, plus {MEASURED_RESERVATION_HEADROOM_PERCENT}%",
                bytes(peak_bytes)
            )
        }
    };
    format!("; charged {} ({why})", bytes(charge.memory_bytes))
}

pub(super) fn render_resident_settlement(
    report: Option<&cairn_common::executor_protocol::ResidentSettlementHealth>,
) -> String {
    let Some(report) = report else {
        return "- Resident settlement: unmeasured\n".into();
    };
    let mut out = format!(
        "- Resident settlement: {} leader(s) held unreaped, {} settling\n",
        report.held_count, report.settling_count
    );
    for entry in &report.settling {
        let mut state = if entry.parked {
            "parked (supervisor ended first)".to_string()
        } else {
            "settling".to_string()
        };
        if let Some(blocked) = entry.callback_blocked_ms {
            state.push_str(&format!("; persistence callback blocked {}", age(blocked)));
        }
        if let Some(failure) = &entry.failure {
            state.push_str(&format!("; failed: {failure}"));
        }
        out.push_str(&format!(
            "  - PID {} `{}` in {}: {state}, for {}\n",
            entry.pid,
            entry.process_key,
            entry.slot,
            age(entry.age_ms)
        ));
    }
    out
}

pub(super) fn render_orphan_census(
    report: Option<&cairn_common::executor_protocol::CellOrphanCensusReport>,
) -> String {
    let Some(report) = report else {
        return "- Cell orphan census: not yet measured\n".into();
    };
    fn diagnostic(value: &str) -> String {
        value
            .chars()
            .map(|ch| match ch {
                '\n' | '\r' | '\t' | '|' | '`' => ' ',
                ch => ch,
            })
            .collect()
    }
    let mut out = format!(
        "- Cell orphan census: {} unresolved, {} reaped in pass; observed at {} Unix ms{}\n",
        report.unresolved_count,
        report.reaped_count,
        report.observed_at_unix_ms,
        report
            .error
            .as_ref()
            .map(|error| format!("; incomplete/failed: {}", diagnostic(error)))
            .unwrap_or_default(),
    );
    for entry in &report.unresolved {
        out.push_str(&format!(
            "  - PID {}: {}; executable {}; slot {} ({}); age {}; start token {}; why: {}\n",
            entry.pid,
            diagnostic(&entry.command),
            entry
                .executable
                .as_deref()
                .map(diagnostic)
                .unwrap_or_else(|| "unknown".into()),
            diagnostic(&entry.slot),
            diagnostic(&entry.path),
            entry
                .age_ms
                .map(|age| format!("{age}ms"))
                .unwrap_or_else(|| "unknown".into()),
            diagnostic(&entry.start_token),
            diagnostic(&entry.reason),
        ));
    }
    if report.unresolved_count > report.unresolved.len() {
        out.push_str(&format!(
            "  - {} more unresolved processes omitted (bounded report).\n",
            report.unresolved_count - report.unresolved.len()
        ));
    }
    out
}
