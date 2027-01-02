use cairn_common::abnormal_exit::{crash_report_for, AbnormalExit};
use cairn_common::executor_protocol::{
    ColocatedGenerationHold, ColocatedSupervision, ExecutorHealthStatus, ExecutorInspection,
    ExecutorRetirementSummary, ExecutorSubstrateEvidence, ExecutorSubstrateState,
    GenerationHoldReason, MachineRole, RetirementOrigin, RetirementOutcome, RetirementPhase,
    WorkloadSurvivor,
};
use cairn_fleet::rollout_runtime::duration_ms;

use super::text::{age, held};

pub(super) fn runner_restart_section(
    exit: Option<&AbnormalExit>,
    captured_at_unix_ms: u64,
) -> String {
    let Some(exit) = exit else {
        return String::new();
    };
    let restarted_at =
        cairn_core::internal::clock::stamp_millis_with_seconds(exit.at_unix_ms as i64)
            .unwrap_or_else(|| "an unknown time".to_string());
    let mut out = String::from(
        "## Runner restarted\n\nThis runner replaced one that exited abnormally. Work in flight at that moment was interrupted.\n\n",
    );
    out.push_str(&format!(
        "- Restarted: {restarted_at} ({})\n",
        age(exit.elapsed_ms(captured_at_unix_ms))
    ));
    out.push_str(&format!("- Cause: {}\n", exit.reason));
    out.push_str(&format!("- Predecessor pid: {}\n", exit.pid));
    // WHY: The report is resolved now rather than stored, because the OS writes it seconds after
    // the abort, after the successor has already booted.
    match crash_report_for(exit) {
        Some(path) => out.push_str(&format!("- Crash report: {}\n\n", path.display())),
        None => out.push_str(
            "- Crash report: none found for this exit (the platform may not write one)\n\n",
        ),
    }

    out
}

pub(crate) fn render_colocated_supervision(
    substrate: Option<&ExecutorSubstrateEvidence>,
    supervision: &ColocatedSupervision,
    attached: bool,
    captured_at_unix_ms: u64,
) -> String {
    let since = |at: u64| {
        format!(
            "{} ({})",
            cairn_core::internal::clock::stamp_millis_with_seconds(at as i64)
                .unwrap_or_else(|| "an unknown time".to_string()),
            age(captured_at_unix_ms.saturating_sub(at))
        )
    };
    let mut lines = Vec::new();
    if let Some(wait) = &supervision.kernel_wait {
        lines.push(format!(
            "- Supervisor: since {}, {}",
            since(wait.since_unix_ms),
            cairn_fleet::connection::kernel_wait_diagnostic(wait, captured_at_unix_ms)
        ));
    } else if let Some(hold) = &supervision.generation_hold {
        lines.push(format!(
            "- Supervisor: waiting since {}: {}",
            since(hold.observed_since_unix_ms),
            generation_hold_cause(hold, captured_at_unix_ms)
        ));
    } else if let Some(failing_since) = supervision.failing_since_unix_ms {
        lines.push(format!(
            "- Supervisor: successor failing since {} ({} {}): {}",
            since(failing_since),
            supervision.failed_attempts,
            if supervision.failed_attempts == 1 {
                "attempt"
            } else {
                "attempts"
            },
            supervision
                .last_cause
                .as_deref()
                .unwrap_or("no cause was recorded")
        ));
    } else if let Some(evidence) = substrate.filter(|_| !attached) {
        lines.push(format!(
            "- Supervisor: {} since {}",
            substrate_state_label(evidence.state),
            since(evidence.since_unix_ms)
        ));
    }
    if let Some(retirement) = &supervision.last_retirement {
        lines.push(format!(
            "- Last handoff: {} ({})",
            describe_retirement(retirement),
            age(captured_at_unix_ms.saturating_sub(retirement.completed_at_unix_ms))
        ));
    }
    for survivor in &supervision.workload_survivors {
        lines.push(format!(
            "- Survivor: {}",
            describe_survivor(survivor, captured_at_unix_ms)
        ));
    }
    for cell in &supervision.unresolved_cells {
        lines.push(format!(
            "- Unresolved cell: `{}`{}: what ran there is unknown since {} ago, because {}; it clears on its own at the next boot of this host; {}",
            cell.cell_authority,
            cell.retired_executor_pid
                .map(|pid| format!(" (retired executor pid {pid})"))
                .unwrap_or_default(),
            age(captured_at_unix_ms.saturating_sub(cell.first_seen_unix_ms))
                .trim_end_matches(" ago"),
            cell.reason,
            next_look(cell.next_verification_unix_ms, captured_at_unix_ms)
        ));
    }
    if lines.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Local executor supervision\n\n");
    if !attached {
        out.push_str("The colocated executor `local` is not attached to this runner.\n\n");
    }
    for line in lines {
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn generation_hold_cause(hold: &ColocatedGenerationHold, captured_at_unix_ms: u64) -> String {
    let holder = match hold.holder_pid {
        Some(pid) => format!("pid {pid}"),
        None => "a process that left no record of itself".to_string(),
    };
    let recorded = hold
        .holder_acquired_at_unix_ms
        .map(|at| {
            format!(
                " (recorded {})",
                age(captured_at_unix_ms.saturating_sub(at))
            )
        })
        .unwrap_or_default();
    match hold.reason {
        GenerationHoldReason::Unidentified => format!(
            "generation held by {holder}{recorded}, which this runner did not start and will not signal; `local` starts when it exits"
        ),
        GenerationHoldReason::RetirementStuck {
            phase: RetirementPhase::Verify,
        } => format!(
            "outgoing executor {holder}{recorded} is gone, but work it launched survived SIGKILL (listed below); looking again a few times before starting `local` anyway, since a survivor holds only its own cell"
        ),
        GenerationHoldReason::RetirementStuck { phase } => format!(
            "outgoing executor {holder}{recorded} is still alive after retirement reached {}; retrying, and starting no successor while it holds the generation",
            phase.label()
        ),
    }
}

fn describe_survivor(survivor: &WorkloadSurvivor, captured_at_unix_ms: u64) -> String {
    let mut line = format!(
        "pid {} ({}, start token `{}`) outlived its executor's retirement at verification; cell `{}`, lock {}; first seen {}; {} verified SIGKILL{} sent",
        survivor.pid,
        survivor.kind.label(),
        survivor.start_token,
        survivor.cell_authority,
        if survivor.cell_lock_held {
            "still held"
        } else {
            "free"
        },
        age(captured_at_unix_ms.saturating_sub(survivor.first_seen_unix_ms)),
        survivor.kill_attempts,
        if survivor.kill_attempts == 1 { "" } else { "s" },
    );
    if let Some(why) = &survivor.unsignalled_because {
        line.push_str(&format!("; not signalled at the last look: {why}"));
    }
    line.push_str("; ");
    line.push_str(&next_look(
        survivor.next_verification_unix_ms,
        captured_at_unix_ms,
    ));
    line
}

fn next_look(next_verification_unix_ms: u64, captured_at_unix_ms: u64) -> String {
    match next_verification_unix_ms.saturating_sub(captured_at_unix_ms) {
        0 => "re-verification due now".to_string(),
        next => format!("next re-verification in {}", duration_ms(next)),
    }
}

fn describe_retirement(retirement: &ExecutorRetirementSummary) -> String {
    let whose = match retirement.origin {
        RetirementOrigin::OwnChild => "this runner's executor",
        RetirementOrigin::PriorRunner => "left running by a previous runner",
    };
    let seconds = |ms: u64| format!("{:.1}s", ms as f64 / 1_000.0);
    let workload = &retirement.workload;
    let mut described = match (retirement.outcome, retirement.escalated_to) {
        (RetirementOutcome::Retired, None) if retirement.graceful_ms == 0 => format!(
            "retired pid {} ({whose}); it had already exited",
            retirement.pid
        ),
        (RetirementOutcome::Retired, None) => format!(
            "retired pid {} ({whose}); it exited {} after being asked",
            retirement.pid,
            seconds(retirement.graceful_ms)
        ),
        (RetirementOutcome::Retired, Some(phase)) => format!(
            "retired pid {} ({whose}); escalated to {} after a {} graceful window",
            retirement.pid,
            phase.label(),
            seconds(retirement.graceful_ms)
        ),
        (
            RetirementOutcome::Stuck {
                phase: RetirementPhase::Verify,
            },
            _,
        ) => {
            let plural = |count: u32, one: &str, many: &str| {
                format!("{count} {}", if count == 1 { one } else { many })
            };
            let mut failures = Vec::new();
            if !workload.surviving_pids.is_empty() {
                failures.push(format!(
                    "workload pids {:?} are still running",
                    workload.surviving_pids
                ));
            }
            if workload.held_cell_locks > 0 {
                failures.push(format!(
                    "{} still held",
                    plural(workload.held_cell_locks, "cell lock is", "cell locks are")
                ));
            }
            if workload.unreadable_cells > 0 {
                failures.push(format!(
                    "{} could not be decoded, so what ran there is unknown",
                    plural(
                        workload.unreadable_cells,
                        "cell state file",
                        "cell state files"
                    )
                ));
            }
            if let Some(why) = &workload.ownership_unconfirmed {
                failures.push(format!("nothing was signalled: {why}"));
            }
            format!(
                "pid {} ({whose}) is gone, but verification failed: {}",
                retirement.pid,
                failures.join("; ")
            )
        }
        (RetirementOutcome::Stuck { phase }, _) => format!(
            "pid {} ({whose}) is still alive after retirement reached {}",
            retirement.pid,
            phase.label()
        ),
        (RetirementOutcome::AwaitingKernel, _) => format!(
            "pid {} ({whose}) was SIGKILLed and is waiting on the kernel: a thread of it is in uninterruptible sleep, and it exits when that wait returns",
            retirement.pid
        ),
    };
    if workload.reaped > 0 {
        described.push_str(&format!(
            "; SIGKILLed {} workload process{} it had left running",
            workload.reaped,
            if workload.reaped == 1 { "" } else { "es" }
        ));
    }
    if let Some(because) = &workload.left_alone_because {
        described.push_str(&format!(
            "; its recorded workload was left alone: {because}"
        ));
    }
    described
}

fn substrate_state_label(state: ExecutorSubstrateState) -> &'static str {
    match state {
        ExecutorSubstrateState::SupervisorSpawning => "starting",
        ExecutorSubstrateState::SupervisorRespawning => "restarting",
        ExecutorSubstrateState::PermanentRefusal => "refused by this runner's executor binary",
        ExecutorSubstrateState::ProtocolAttaching => "attaching",
        ExecutorSubstrateState::InitialStorageSweep => "sweeping storage",
        ExecutorSubstrateState::StorageAccounting => "accounting storage",
        ExecutorSubstrateState::DispatchPreparing => "preparing dispatch",
        ExecutorSubstrateState::SlotAdoption => "adopting cells",
        ExecutorSubstrateState::CapacityBusy => "at capacity",
        ExecutorSubstrateState::ExecutionRunning => "running work",
        ExecutorSubstrateState::ConnectedStalled => "stalled",
        ExecutorSubstrateState::Draining => "draining",
        ExecutorSubstrateState::GenerationHeld => "generation held by another process",
        ExecutorSubstrateState::KernelWait => "waiting on the kernel",
    }
}

pub(super) fn link_summary(executor: &ExecutorInspection) -> String {
    match executor.health.status {
        ExecutorHealthStatus::Online => {
            match executor
                .occupancy
                .substrate_state
                .as_ref()
                .filter(|evidence| {
                    matches!(
                        evidence.state,
                        ExecutorSubstrateState::ConnectedStalled
                            | ExecutorSubstrateState::Draining
                            | ExecutorSubstrateState::PermanentRefusal
                            | ExecutorSubstrateState::GenerationHeld
                            | ExecutorSubstrateState::KernelWait
                    )
                }) {
                Some(evidence) => format!(
                    "online, but {}{}",
                    substrate_state_label(evidence.state),
                    evidence
                        .diagnostic
                        .as_deref()
                        .map(|diagnostic| format!(": {diagnostic}"))
                        .unwrap_or_default()
                ),
                None => "online".to_string(),
            }
        }
        ExecutorHealthStatus::Stale if executor.health.role == MachineRole::ServicesOnly => {
            format!(
                "stale — no heartbeat for {}; {} runs services only and is expected to be always on, so that is an incident, not sleep: residents not pinned to it fall back to other machines until it returns",
                held(executor.health.heartbeat_age_ms),
                executor.name
            )
        }
        ExecutorHealthStatus::Stale => format!(
            "stale — no heartbeat for {}",
            age(executor.health.heartbeat_age_ms)
        ),
    }
}
