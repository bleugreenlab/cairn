use cairn_common::executor_protocol::{
    BindingEvent, DeclineReason, ExecutorHealthStatus, ExecutorInspection, FleetPublisher,
    MachineRole, PlacementDecision, PlacementOutcome, PlacementPrediction, PlacementReason,
    PlacementRejectionReason, PlacementSyncCost, ReachCandidateOutcome, ReachCandidateReport,
    ReachHistory, ReachReportSource, ReservationRationale, MIN_CONFIDENT_RESERVATION_SAMPLES,
};
use cairn_common::executor_protocol::{
    DiskDecline, DiskReliefOutlook, ExternalCacheBreakdown, OccupancyLineageReport, OccupancyRule,
    OccupiedTreeSkip, QuarantineTargetStrip, RetiredHomeAccounting, RetiredHomeState, SkippedEntry,
    StoragePressureOutcome, StoragePressureReport, StorageReclaimRung, StorageRungReclaim,
    StorageWithheld, StorageWithheldReason,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
use cairn_fleet::handle::LeasesFleetExt as _;
use cairn_fleet::rollout_runtime::{duration_ms, hold_remaining};

pub(crate) fn render_lease_line(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    executor_id: &str,
    name: &str,
) -> String {
    match orch.fleet.active_lease(executor_id) {
        None => format!("\nLease: none (cairn://executors/{name}/lease)\n"),
        Some(view) => format!(
            "\nLease: {} to {} until {} ({}); {} (cairn://executors/{name}/lease)\n",
            view.lease.state.as_str(),
            view.lease.holder_node_uri,
            cairn_common::executor_protocol::describe_clock(view.expires_at_ms()),
            cairn_common::executor_protocol::describe_remaining(view.expires_at_ms()),
            match &view.lease.scope {
                cairn_db::storage::executor_leases::LeaseScope::Whole => {
                    "whole machine: other callers' work waits".to_string()
                }
                cairn_db::storage::executor_leases::LeaseScope::Capacity {
                    reservation, ..
                } => {
                    format!("capacity reservation: {}", lease_capacity(*reservation))
                }
            },
        ),
    }
}

fn lease_capacity(reservation: cairn_db::storage::executor_leases::CapacityReservation) -> String {
    let mut dimensions = Vec::new();
    if let Some(cores) = reservation.cores {
        dimensions.push(format!("{cores} cores"));
    }
    if let Some(memory) = reservation.memory_bytes {
        dimensions.push(bytes(memory.get()));
    }
    dimensions.join(" / ")
}

fn lease_runtime(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    executor_id: &str,
    reservation: cairn_db::storage::executor_leases::CapacityReservation,
) -> (
    Option<usize>,
    Option<u64>,
    Option<cairn_common::executor_protocol::WorkPolicyStatus>,
    Option<String>,
) {
    let connections = orch.fleet.connections.lock();
    let Some(entry) = connections.get(executor_id) else {
        return (
            None,
            None,
            None,
            reservation
                .memory_bytes
                .map(|_| "executor disconnected; memory headroom unconfirmed".into()),
        );
    };
    let projected = entry.capacity_reservation;
    if projected.cores != reservation.cores.map_or(0, std::num::NonZeroU32::get)
        || projected.memory_bytes
            != reservation
                .memory_bytes
                .map_or(0, std::num::NonZeroU64::get)
    {
        return (
            None,
            None,
            Some(cairn_common::executor_protocol::WorkPolicyStatus::Pending),
            reservation
                .memory_bytes
                .map(|_| "waiting for the reservation projection".into()),
        );
    }
    let cores = entry.advertisement.capabilities.logical_cores;
    let reserved = entry.capacity_reservation.cores as usize;
    (
        (cores > 0).then(|| cores.saturating_sub(reserved)),
        cairn_fleet::connection::capacity_memory_room(entry).map(|(_, _, _, room)| room),
        Some(entry.work_policy_status()),
        cairn_fleet::connection::capacity_memory_drain_blocker(entry),
    )
}

pub(crate) fn render_lease_json(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    name: &str,
) -> Result<String, String> {
    let (executor_id, _) = cairn_fleet::management::machine_of(orch, name)?;
    let value = match orch.fleet.active_lease(&executor_id) {
        None => serde_json::json!({ "leased": false }),
        Some(view) => {
            use cairn_db::storage::executor_leases::LeaseScope;
            let mut facts = serde_json::json!({
                "leased": true,
                "id": view.lease.id,
                "state": view.lease.state.as_str(),
                "holder": view.lease.holder_node_uri,
                "expiresAtMs": view.expires_at_ms(),
                "waiting": orch.fleet.waiting_on_lease(&executor_id),
            });
            match &view.lease.scope {
                LeaseScope::Whole => facts["scope"] = serde_json::json!("whole"),
                LeaseScope::Capacity {
                    reservation,
                    owner_principal,
                } => {
                    facts["scope"] = serde_json::json!("capacity");
                    facts["ownerPrincipal"] = serde_json::json!(owner_principal);
                    facts["reserved"] = serde_json::json!({
                        "cores": reservation.cores,
                        "memoryBytes": reservation.memory_bytes,
                    });
                    let (cores, memory_bytes, enforcement, memory_blocker) =
                        lease_runtime(orch, &executor_id, *reservation);
                    facts["remaining"] = serde_json::json!({
                        "cores": cores,
                        "memoryBytes": memory_bytes,
                    });
                    facts["enforcement"] = serde_json::json!(enforcement);
                    facts["memoryBlocker"] = serde_json::json!(memory_blocker);
                }
            }
            facts
        }
    };
    serde_json::to_string_pretty(&value).map_err(|error| error.to_string())
}

pub(crate) async fn render_lease(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    name: &str,
) -> Result<String, String> {
    use std::fmt::Write as _;
    let (executor_id, machine) = cairn_fleet::management::machine_of(orch, name)?;
    let mut out = format!("# Machine lease on {machine}\n\n");
    let Some(view) = orch.fleet.active_lease(&executor_id) else {
        let _ = writeln!(
            out,
            "{machine} is unleased: placement admits every caller's work there as usual. Acquire it with the create action below; the operator approves it once, or always for your project or thread."
        );
        return Ok(out);
    };
    let lease = &view.lease;
    let clock =
        |ms: i64| cairn_common::executor_protocol::describe_clock(u64::try_from(ms).unwrap_or(0));
    if let cairn_db::storage::executor_leases::LeaseScope::Capacity {
        reservation,
        owner_principal,
    } = &lease.scope
    {
        let _ = writeln!(out, "- scope: capacity ({})", lease_capacity(*reservation));

        let _ = writeln!(
            out,
            "- owner: {owner_principal} ({})",
            lease.holder_node_uri
        );
        let _ = writeln!(out, "- reason: {}", lease.reason);
        let _ = writeln!(out, "- expires: {}", clock(lease.expires_at_ms));
        let (cores, memory, enforcement, memory_blocker) =
            lease_runtime(orch, &executor_id, *reservation);
        if let Some(blocker) = memory_blocker {
            let _ = writeln!(out, "- memory readiness: {blocker}");
        }
        let cores = cores
            .map(|cores| cores.to_string())
            .unwrap_or_else(|| "unknown".into());
        let memory = memory.map(bytes).unwrap_or_else(|| "unknown".into());
        let _ = writeln!(out, "- logical cores after reservation: {cores}");
        let _ = writeln!(out, "- memory room for new Cairn work: {memory}");
        use cairn_common::executor_protocol::WorkPolicyStatus;
        let enforcement = match enforcement {
            None => "executor disconnected; current enforcement unconfirmed".into(),
            Some(WorkPolicyStatus::Pending) => "awaiting executor confirmation".into(),
            Some(WorkPolicyStatus::Applied {
                max_cpu_cores,
                priority_pending,
            }) => {
                let quota = max_cpu_cores
                    .map(|cores| format!("hard CPU ceiling for executor work: {cores} cores"))
                    .unwrap_or_else(|| "no CPU quota requested".into());
                if priority_pending {
                    format!("{quota}; existing work not yet lowered")
                } else {
                    quota
                }
            }
            Some(WorkPolicyStatus::PriorityOnly {
                reason,
                priority_pending,
            }) => {
                let pending = if priority_pending {
                    "; existing work not yet lowered"
                } else {
                    ""
                };
                format!("priority only: {reason}{pending}")
            }
            Some(WorkPolicyStatus::Unsupported { reason }) => format!("placement only: {reason}"),
            Some(WorkPolicyStatus::Failed { reason }) => format!("failed: {reason}"),
        };
        let _ = writeln!(out, "- enforcement: {enforcement}");
        out.push_str(
            "\nCairn work that fits may still be placed here. Renew explicitly before expiry.\n",
        );
        return Ok(out);
    }
    out.push_str("- scope: whole machine\n");
    let state = match lease.state {
        cairn_db::storage::executor_leases::LeaseState::Active => format!(
            "active (quiet since {})",
            lease.quiesced_at_ms.map(clock).unwrap_or_default()
        ),
        cairn_db::storage::executor_leases::LeaseState::Quiescing => {
            "quiescing: other work or model teardown is still finishing; start a benchmark only once it is active".to_string()
        }
        cairn_db::storage::executor_leases::LeaseState::Released => "released".to_string(),
    };
    let _ = writeln!(out, "- state: {state}");
    let place = match (&lease.holder_issue_number, &lease.holder_thread_id) {
        (Some(number), _) => format!("issue {number}"),
        (None, Some(thread)) => format!("thread {thread}"),
        (None, None) => "no issue or thread".to_string(),
    };
    let _ = writeln!(
        out,
        "- holder: {} (project {}, {place}) and its sub-agent tasks",
        lease.holder_node_uri, lease.holder_project_id
    );
    let _ = writeln!(out, "- reason: {}", lease.reason);
    let _ = writeln!(
        out,
        "- authorized by: {} (acquired by {})",
        lease
            .authorized_by_grant_id
            .as_deref()
            .map(|grant| format!("grant {grant} (cairn://grants/{grant})"))
            .unwrap_or_else(|| "no recorded grant".to_string()),
        lease.acquired_by_principal
    );
    let _ = writeln!(
        out,
        "- acquired {}; renewed {}; expires {} ({})",
        clock(lease.acquired_at_ms),
        clock(lease.renewed_at_ms),
        clock(lease.expires_at_ms),
        cairn_common::executor_protocol::describe_remaining(view.expires_at_ms())
    );
    let still = cairn_core::internal::fleet::leases::unquiet(orch, &view).await?;
    if still.is_empty() {
        out.push_str("- other work in flight: none\n");
    } else {
        out.push_str("- still finishing (waited out, never cancelled by the lease):\n");
        for line in still.batches.iter().chain(&still.inference) {
            let _ = writeln!(out, "  - {line}");
        }
    }
    if let Ok(models) = cairn_fleet::models::view(orch).await {
        let evicted: Vec<String> = models
            .departures
            .iter()
            .filter(|departure| {
                departure.at >= lease.acquired_at_ms
                    && matches!(
                        &departure.why,
                        cairn_fleet::models::Left::MachineLeased { machines }
                            if machines.iter().any(|m| m == &machine)
                    )
            })
            .map(|departure| format!("{} (deployment {})", departure.model, departure.deployment))
            .collect();
        let _ = writeln!(
            out,
            "- inference evicted for it: {}",
            if evicted.is_empty() {
                "none".to_string()
            } else {
                evicted.join(", ")
            }
        );
    }
    let _ = writeln!(
        out,
        "- other callers' work waiting on it: {}",
        orch.fleet.waiting_on_lease(&executor_id)
    );
    out.push_str("\nThe holder's running work on the machine renews the lease; renew it explicitly otherwise. It is released when its holder ends.\n");
    Ok(out)
}

mod attribution;
pub(crate) mod projection;
pub(crate) mod unfenced;
pub(crate) use attribution::running_attributions;
use attribution::RunningAttributions;

pub(crate) fn render_blocked_questions(
    blocked: &[cairn_fleet::purpose::BlockedQuestion],
    journal_error: Option<&str>,
) -> String {
    if blocked.is_empty() && journal_error.is_none() {
        return String::new();
    }
    let mut out = format!("## Blocked questions ({})\n\n", blocked.len());
    if !blocked.is_empty() {
        out.push_str(
            "Each question below will not dispatch its next answer while an earlier one may still be running. Each settles on the evidence named, never on a timer or a restart. Only an operator can authorize the overlap instead, from the fleet view in the app.\n\n",
        );
    }
    for question in blocked {
        out.push_str(&format!("### {}\n", question.question));
        out.push_str(&format!(
            "- Item: request {} attempt {}, retired {} ago {}\n",
            question.request_id, question.attempt_id, question.retired_ago, question.phase
        ));
        out.push_str(&format!("- Machine: {}\n", question.placement));
        out.push_str(&format!("- Cause: {}\n", question.cause));
        out.push_str(&format!("- Confirmation: {}\n", question.confirmation));
        out.push_str(&format!("- Settles when: {}\n\n", question.settles_when));
    }
    if let Some(error) = journal_error {
        out.push_str(&format!(
            "Debts are not durable right now ({error}): a runner restart would forget them.\n\n"
        ));
    }
    out
}

pub(crate) fn render_session_admission(
    sessions: &[cairn_db::storage::LaneBudget],
    calls: &[cairn_core::internal::execution::jobs::CallLaneBudget],
    now_unix_secs: i64,
) -> String {
    let mut out = String::from(
        "\n## Session admission\n\nPrivate agent sessions on this runner are admitted against measured host memory, keeping free the same reserve the warm-process collector keeps. An operator ceiling, when set, also bounds each lane. Ephemeral calls draw on the same memory but yield to sessions: a call is admitted only while it leaves room above the reserve for the session launches queued here.\n\n",
    );
    if sessions.is_empty() && calls.is_empty() {
        out.push_str("No session or call lane holds queued or running work.\n");
        return out;
    }
    for lane in sessions {
        out.push_str(&format!(
            "- {}\n",
            cairn_core::internal::execution::jobs::describe_lane(lane, now_unix_secs)
        ));
        if let Some(shortfall) = &lane.shortfall {
            out.push_str(&format!(
                "  - Queue head waiting because {}.\n",
                cairn_core::internal::execution::jobs::describe_shortfall(shortfall)
            ));
        }
    }
    for call in calls {
        out.push_str(&format!(
            "- {}\n",
            cairn_core::internal::execution::jobs::describe_call_lane(&call.budget, now_unix_secs)
        ));
        if let Some(shortfall) = &call.budget.shortfall {
            out.push_str(&format!(
                "  - Last decision: held its queue head because {}.\n",
                cairn_core::internal::execution::jobs::describe_shortfall(shortfall)
            ));
        } else if call.admitted {
            out.push_str("  - Last decision: admitted its queue head.\n");
        }
    }
    out
}

pub(crate) fn pipe_floor_line(
    assessment: &cairn_common::pipe_health::PipeHealthAssessment,
) -> String {
    use cairn_common::pipe_health::{
        HoldPhase, PipeAdmission, DEGRADED_BELOW_BYTES, RECOVERED_AT_BYTES, RECOVERY_SAMPLES,
    };
    let headline = match (assessment.admission, assessment.hold_phase()) {
        (PipeAdmission::Healthy, _) if assessment.degraded_latch => "admitting",
        (PipeAdmission::Healthy, _) => "admitting (measured)",
        (PipeAdmission::Unmeasured, _) => "admitting with a gap (not currently measured)",
        (PipeAdmission::StaleHold, _) => "refusing new processes (bounded stale hold)",
        (_, Some(HoldPhase::Recovering)) => {
            "refusing new processes (recovering; pipe healthy again)"
        }
        _ => "refusing new processes (degraded)",
    };
    let mut line = format!(
        "- New-work admission (fresh pipes): {headline}. {}",
        assessment.describe()
    );
    if !matches!(assessment.admission, PipeAdmission::Healthy) || assessment.degraded_latch {
        line.push_str(&format!(
            ". Degrades below {DEGRADED_BELOW_BYTES} B; recovers after {RECOVERY_SAMPLES} spaced readings of at least {RECOVERED_AT_BYTES} B"
        ));
    }
    if let Some(failure) = &assessment.last_failure {
        line.push_str(&format!(". Latest attempt failed: {failure}"));
    }
    line.push('\n');
    line
}

fn executor_pipe_floor(
    host: &cairn_common::executor_protocol::HostHealth,
    captured_at_unix_ms: u64,
) -> cairn_common::pipe_health::PipeHealthAssessment {
    match host.pipe_health.as_ref() {
        Some(evidence) => evidence.assess(captured_at_unix_ms),
        None => cairn_common::pipe_health::PipeHealthAssessment::not_reported(
            "this executor posted no fresh-pipe evidence (it may predate the probe)",
        ),
    }
}

pub(crate) fn render_runner_pipe_floor(
    assessment: &cairn_common::pipe_health::PipeHealthAssessment,
) -> String {
    format!(
        "\n## Runner host process floor\n\nNew agent processes on this runner's host (sessions, process-backed calls, new Codex app-servers) are admitted against its fresh-pipe capacity, independently of memory.\n\n{}",
        pipe_floor_line(assessment)
    )
}

pub(crate) fn render_host_memory_groups(config_dir: &std::path::Path) -> String {
    let mut out = String::from("\n## Host-memory groups (persisted)\n\n");
    match cairn_core::config::settings::read_fleet_strict(config_dir) {
        Ok(config) => {
            out.push_str("Stable enrolled executor IDs; disconnected members remain expected. Edit with an exclusive hostMemoryGroups collection patch; an empty object clears groups.\n\n");
            match serde_json::to_string_pretty(&config.host_memory_groups) {
                Ok(groups) => out.push_str(&format!("```json\n{groups}\n```\n")),
                Err(error) => out.push_str(&format!("Unavailable: {error}\n")),
            }
        }
        Err(error) => out.push_str(&format!("Unavailable: {error}\n")),
    }
    out
}

pub(crate) fn render_listener_identity(listener: Option<&ExecutorListenerAdvertisement>) -> String {
    match listener {
        Some(listener) => format!(
            "\n## Executor listener\n\n- Endpoints: {}\n- Certificate SHA-256: {}\n",
            listener.endpoints.join(", "),
            listener.cert_sha256.join(", ")
        ),
        None => "\n## Executor listener\n\nNot configured; this runner accepts no resident remote executors.\n".to_string(),
    }
}
use cairn_common::executor_protocol::{
    AllocatorState, BuildPrerequisiteStatus, EnrolledRemote, ExecutorCapabilities,
    ExecutorListenerAdvertisement, GenerationEndMemory, RemoteArtifactFault, RemoteAttachAttempt,
    RemoteConnectionPhase, RemoteConnectionTransition, RemoteLinkState, StallBlindness,
    StallInstrument, StallInstrumentHealth, StallInstrumentPolicy, StallInstrumentState,
    UpdateReport, UpdateState, MACHINE_READING_STALE_AFTER_MS, MACHINE_SAMPLE_BLIND_AFTER_MS,
};

use cairn_common::executor_protocol::{CpuArm, LoweredCpu, LoweredWaitHold, UnadoptedStage};

use cairn_common::abnormal_exit::{crash_report_for, AbnormalExit};
use cairn_common::executor_protocol::{
    ColocatedGenerationHold, ColocatedSupervision, ExecutorRetirementSummary,
    ExecutorSubstrateEvidence, ExecutorSubstrateState, GenerationHoldReason, RetirementOrigin,
    RetirementOutcome, RetirementPhase, WorkloadSurvivor,
};
use cairn_common::executor_protocol::{
    GpuDevice, GpuMemory, MachineMemory, UnifiedAllocationSource, UnifiedPool,
};

use cairn_common::executor_protocol::ProjectCapability;
use cairn_common::executor_protocol::{
    DiskWriteArm, ExecutorRuntimePolicy, HostHealth, Interconnect, StallGauge,
};
use cairn_fleet::management::{EnrollmentCleanup, EnrollmentOperation};
use cairn_fleet::pools::{derive_pools, FAST_LINK_FLOOR_GBPS};

fn runner_restart_section(exit: Option<&AbnormalExit>, captured_at_unix_ms: u64) -> String {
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

pub(crate) fn render_attach_log(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    let mut out = format!("# Executor {} attach log\n\n", remote.name);
    let Some(attempt) = &remote.last_attempt else {
        out.push_str("No attach attempt has completed since the runner started.\n");
        return out;
    };
    out.push_str(&format!(
        "- Attempted: {}\n",
        age(captured_at_unix_ms.saturating_sub(attempt.attempted_at_unix_ms))
    ));
    if let Some(uptime) = attempt.held_for_ms {
        out.push_str(&format!("- Link held: {}\n", held(uptime)));
    }
    out.push_str(&format!("- Cause: {}\n", attempt.summary));
    out.push_str(&retirement_lines(&remote.retired));
    out.push('\n');
    match &attempt.detail {
        Some(detail) => out.push_str(&format!("```text\n{detail}\n```\n")),
        None => out.push_str("The runner recorded no session output beyond the cause above.\n"),
    }
    out
}

pub(crate) fn retirement_lines(retired: &[String]) -> String {
    match retired {
        [] => String::new(),
        [only] => format!("- Retired: {only}\n"),
        lines => {
            let mut out = String::from("- Retired:\n");
            for line in lines {
                out.push_str(&format!("  - {line}\n"));
            }
            out
        }
    }
}

fn render_connection_timeline(
    transitions: &[RemoteConnectionTransition],
    captured_at_unix_ms: u64,
) -> String {
    if transitions.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Recent connection transitions\n");
    for transition in transitions {
        let mut evidence = Vec::new();
        if let Some(generation) = transition.generation {
            evidence.push(format!("generation {generation}"));
        }
        if let Some(status) = transition.remote_process_exit_status {
            evidence.push(format!("remote process exit {status}"));
        }
        if let Some(reason) = &transition.reason {
            evidence.push(reason.clone());
        }
        if let Some(memory) = &transition.memory_at_generation_end {
            evidence.push(generation_end_memory_summary(
                memory,
                transition.occurred_at_unix_ms,
            ));
        }
        if let Some(stderr) = &transition.last_stderr {
            evidence.push(format!("stderr: {}", stderr.trim()));
        }
        out.push_str(&format!(
            "- {}: {}{}\n",
            age(captured_at_unix_ms.saturating_sub(transition.occurred_at_unix_ms)),
            connection_phase_label(transition.phase),
            if evidence.is_empty() {
                String::new()
            } else {
                format!(" — {}", evidence.join("; "))
            }
        ));
    }
    out.push('\n');
    out
}

// WHY: The age is the reading's own, from when the executor took it, not the heartbeat's: a sampler
// starves under the pressure that ends the process, so the last heartbeat can be recent while the
// reading inside it is minutes old.
fn generation_end_memory_summary(memory: &GenerationEndMemory, occurred_at_unix_ms: u64) -> String {
    let resident = &memory.process.resident_bytes;
    let Some(size) = resident.value() else {
        return "memory at generation end: resident size unmeasured".to_string();
    };
    let reading_age_ms = occurred_at_unix_ms.saturating_sub(resident.measured_at_unix_ms);
    let before_end = |ms: u64| age(ms).trim_end_matches(" ago").to_string();
    if reading_age_ms > MACHINE_READING_STALE_AFTER_MS {
        return format!(
            "memory at generation end: unknown — last reading {} was taken {} before it ended, \
             past the {} sampler bound; the executor had stopped measuring",
            bytes(*size),
            before_end(reading_age_ms),
            before_end(MACHINE_READING_STALE_AFTER_MS),
        );
    }
    let allocator = &memory.process.allocator;
    let allocator = match allocator.value() {
        Some(state)
            if occurred_at_unix_ms.saturating_sub(allocator.measured_at_unix_ms)
                <= MACHINE_READING_STALE_AFTER_MS =>
        {
            format!(", allocator {}", allocator_split(state))
        }
        _ => String::new(),
    };
    format!(
        "memory at generation end: resident {}{allocator} (measured {} before it ended)",
        bytes(*size),
        before_end(reading_age_ms),
    )
}

fn connection_phase_label(phase: RemoteConnectionPhase) -> &'static str {
    match phase {
        RemoteConnectionPhase::Attempting => "attempting connection",
        RemoteConnectionPhase::CredentialRecovered => "credential recovered",
        RemoteConnectionPhase::ProtocolReady => "protocol ready",
        RemoteConnectionPhase::ProtocolReadyTimedOut => "protocol Ready timed out",
        RemoteConnectionPhase::HeartbeatLost => "heartbeat lost",
        RemoteConnectionPhase::TelemetryStalled => "telemetry stalled",
        RemoteConnectionPhase::Disconnected => "protocol disconnected",
        RemoteConnectionPhase::RemoteProcessExited => "remote executor exited",
        RemoteConnectionPhase::RetryScheduled => "retry scheduled",
        RemoteConnectionPhase::EnvironmentEvicted => "execution environment rebuilt elsewhere",
    }
}

#[cfg(test)]
pub(crate) fn render_executors(
    executors: &[ExecutorInspection],
    enrolled: &[EnrolledRemote],
    enrolling: &[EnrollmentOperation],
    replaced_abnormal_exit: Option<&AbnormalExit>,
    captured_at_unix_ms: u64,
    warming_up: bool,
    incidents: &std::collections::HashMap<String, String>,
) -> String {
    render_fleet(
        executors,
        enrolled,
        enrolling,
        replaced_abnormal_exit,
        captured_at_unix_ms,
        warming_up,
        incidents,
        &[],
    )
}

pub(crate) fn render_colocated_off(earlier: Option<&str>) -> String {
    let mut sentence = cairn_fleet::connection::COLOCATED_EXECUTOR_OFF.to_string();
    sentence[..1].make_ascii_uppercase();
    let earlier = earlier
        .map(|why| {
            format!(
                "\n**One started by an earlier boot is not proven stopped**: {why}. Commands it started may still run in this orchestrator's account. The orchestrator keeps trying to stop it.\n"
            )
        })
        .unwrap_or_default();
    format!("\n{sentence}.\n{earlier}")
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn render_fleet(
    executors: &[ExecutorInspection],
    enrolled: &[EnrolledRemote],
    enrolling: &[EnrollmentOperation],
    replaced_abnormal_exit: Option<&AbnormalExit>,
    captured_at_unix_ms: u64,
    warming_up: bool,
    incidents: &std::collections::HashMap<String, String>,
    publishers: &[FleetPublisher],
) -> String {
    let is_publisher = |executor_id: &str| {
        publishers
            .iter()
            .any(|publisher| publisher.executor_id == executor_id)
    };
    let executors: Vec<&ExecutorInspection> = executors
        .iter()
        .filter(|executor| !is_publisher(&executor.health.identity.executor_id))
        .collect();
    let enrolled: Vec<&EnrolledRemote> = enrolled
        .iter()
        .filter(|remote| !is_publisher(&remote.executor_id))
        .collect();
    let publisher_line = |host_executor_id: &str| {
        publishers
            .iter()
            .filter(|publisher| publisher.host_executor_id.as_deref() == Some(host_executor_id))
            .map(|publisher| {
                format!(
                    "- Publisher: {} ({}, under its own account on this machine; read cairn://executors/{})\n",
                    publisher.readiness(),
                    publisher.name,
                    publisher.name
                )
            })
            .collect::<String>()
    };
    let lone_publishers: Vec<&FleetPublisher> = publishers
        .iter()
        .filter(|publisher| {
            publisher.host_executor_id.as_deref().is_none_or(|host| {
                !executors
                    .iter()
                    .any(|executor| executor.health.identity.executor_id == host)
                    && !enrolled.iter().any(|remote| remote.executor_id == host)
            })
        })
        .collect();
    if executors.is_empty() && enrolled.is_empty() && enrolling.is_empty() {
        let mut empty = if warming_up {
            String::from(
                "# Executors\n\nStatus: warming\n\nWaiting quietly for the first executor heartbeat in this runner session.\n",
            )
        } else {
            String::from(
                "# Executors\n\nNo executor is attached to this runner.\n\nEnrolled machines are added with `cairn executor add <user@host>`.\n",
            )
        };
        empty.push_str(&runner_restart_section(
            replaced_abnormal_exit,
            captured_at_unix_ms,
        ));
        empty.push_str(&lone_publishers_section(&lone_publishers));
        return empty;
    }
    let mut out = String::from("# Executors\n\n");
    out.push_str(&runner_restart_section(
        replaced_abnormal_exit,
        captured_at_unix_ms,
    ));
    if executors.is_empty() && warming_up {
        out.push_str("Status: warming\n\nWaiting quietly for the first executor heartbeat in this runner session.\n\n");
    } else if executors.is_empty() {
        out.push_str(
            "No executor is attached to this runner, but it is enrolled with machines that are not reporting. Nothing can be placed until one attaches.\n\n",
        );
    } else {
        out.push_str(&format!(
            "{} attached to this runner. These names are what a placement request accepts.\n\n",
            plural(executors.len(), "executor", "executors")
        ));
    }
    out.push_str(&role_census(&executors, &enrolled));
    out.push_str(&stranded_summary(&enrolled));
    for executor in executors.iter().copied() {
        out.push_str(&format!("## {}\n", executor.name));
        out.push_str(&advertised_name_line(executor));
        let capabilities = &executor.health.advertisement.capabilities;
        out.push_str(&format!(
            "- Platform: {} / {} ({} logical cores)\n",
            capabilities.os, capabilities.arch, capabilities.logical_cores
        ));
        out.push_str(&format!(
            "- Toolchains: {}\n",
            toolchain_summary(capabilities)
        ));
        if let Some(summary) = build_prerequisite_summary(capabilities) {
            out.push_str(&format!("- Build prerequisites: {summary}\n"));
        }
        out.push_str(&format!(
            "- GitHub: {}\n",
            github_credential_summary(capabilities, executor.captured_at_unix_ms)
        ));
        out.push_str(&publishes_line(
            executor.health.role,
            &executor.health.publish_kinds,
        ));
        if let Some(summary) = publish_isolation_summary(
            executor.health.role,
            capabilities,
            executor.health.effective_publish_isolation.as_ref(),
            executor.captured_at_unix_ms,
        ) {
            out.push_str(&format!("- Publish isolation: {summary}\n"));
        }
        for eligibility in &executor.project_eligibility {
            if let Some(why) = ineligibility_summary(&eligibility.refusals) {
                out.push_str(&format!(
                    "- Not eligible for {}: {why}\n",
                    eligibility.project_id
                ));
            }
        }
        if let Some(incident) = incidents.get(&executor.health.identity.executor_id) {
            out.push_str(incident);
            out.push('\n');
        } else {
            out.push_str(&format!("- Link: {}\n", link_summary(executor)));
        }
        out.push_str(&reach_warning(executor.reach_history.as_ref()));
        out.push_str(&pipe_floor_line(&executor_pipe_floor(
            &executor.health.host,
            executor.captured_at_unix_ms,
        )));
        if executor.health.role != MachineRole::General {
            out.push_str(&machine_role_line(executor.health.role));
        }
        out.push_str(&publisher_line(&executor.health.identity.executor_id));
        if executor.drain_state.effective_refusal {
            out.push_str(&format!(
                "- Draining: yes ({})\n",
                cairn_fleet::residency_store::DrainResidents::of(&executor.occupancy).headline()
            ));
        }
        out.push_str(&owned_drain_lines(&executor.drain_state));
        out.push_str(&model_residents_line(&executor.health.model_residents));
        if let Some(recommendation) =
            write_saturation_recommendation(&executor.health, executor.captured_at_unix_ms)
        {
            out.push_str(&format!(
                "- Build volume: write-saturated ({}); see the recommendation on its page\n",
                recommendation.flag
            ));
        }
        let finishing = match executor.occupancy.finishing_requests.len() {
            0 => String::new(),
            count => format!(", finishing {count}"),
        };
        out.push_str(&format!(
            "- Running now: {} (queued {}{finishing})\n",
            executor.occupancy.executing_requests.len(),
            executor.occupancy.queued_requests.len()
        ));
        out.push_str(&format!("- Read: cairn://executors/{}\n\n", executor.name));
    }
    out.push_str(&render_model_pools(&executors));
    if !enrolled.is_empty() {
        out.push_str(&format!(
            "## Enrolled, not attached ({})\n\nThese machines are enrolled with this runner and are not reporting. They cannot be targeted until they attach.\n\n",
            enrolled.len()
        ));
        for remote in enrolled.iter().copied() {
            out.push_str(&format!("### {}\n", remote.name));
            out.push_str(&render_reach(
                remote.reach_history.as_ref(),
                captured_at_unix_ms,
            ));
            out.push_str(&format!("- Platform: {} / {}\n", remote.os, remote.arch));
            if let Some(incident) = incidents.get(&remote.executor_id) {
                out.push_str(incident);
                out.push('\n');
            } else {
                out.push_str(&format!(
                    "- Link: {}\n",
                    enrolled_link_summary(remote, captured_at_unix_ms)
                ));
            }
            if remote.role != MachineRole::General {
                out.push_str(&machine_role_line(remote.role));
            }
            out.push_str(&publisher_line(&remote.executor_id));
            out.push_str(&owned_drain_lines(&remote.drain_state));
            if !incidents.contains_key(&remote.executor_id) {
                out.push_str(&format!(
                    "- Last seen: {}\n",
                    last_seen(remote, captured_at_unix_ms)
                ));
            }
            out.push_str(&format!(
                "- Last attempt: {}\n",
                last_attempt_age(remote, captured_at_unix_ms)
            ));
            if remote
                .last_attempt
                .as_ref()
                .is_some_and(|attempt| attempt.detail.is_some())
            {
                out.push_str(&format!(
                    "- Full attach log: cairn://executors/{}?view=attach-log\n",
                    remote.name
                ));
            }
            out.push_str(&format!("- Read: cairn://executors/{}\n\n", remote.name));
        }
    }

    if !enrolling.is_empty() {
        out.push_str(&format!(
            "## Enrolling now ({})\n\nThese machines are being brought up. They are not targetable until they report ready.\n\n",
            enrolling.len()
        ));
        for operation in enrolling {
            out.push_str(&format!("### {}\n", operation.name));
            out.push_str(&format!(
                "- Phase: {} ({})\n",
                operation.phase.label(),
                age(operation.elapsed_ms(captured_at_unix_ms))
            ));
            out.push_str(&format!("- Read: {}\n\n", operation.uri));
        }
    }
    out.push_str(&lone_publishers_section(&lone_publishers));
    out.push_str("Target one with `run({executor:{name:\"<name>\"}})`, or any machine on a platform with `run({executor:{os:\"linux\"}})`.\n");
    out
}

fn lone_publishers_section(publishers: &[&FleetPublisher]) -> String {
    if publishers.is_empty() {
        return String::new();
    }
    let mut out = String::from(
        "## Publishers without a machine row\n\nA publisher on a host with no ordinary executor listed here; publishers that share a machine are listed together. They take publication legs only, so they are not machines work can be placed on and are not counted above.\n\n",
    );
    let listed_here = |executor_id: &str| {
        publishers
            .iter()
            .any(|publisher| publisher.executor_id == executor_id)
    };
    for publisher in publishers.iter().filter(|publisher| {
        !publisher
            .host_executor_id
            .as_deref()
            .is_some_and(listed_here)
    }) {
        out.push_str(&format!(
            "- {}: publisher {}; read cairn://executors/{}\n",
            publisher.name,
            publisher.readiness(),
            publisher.name
        ));
        for member in publishers.iter().filter(|member| {
            member.host_executor_id.as_deref() == Some(publisher.executor_id.as_str())
        }) {
            out.push_str(&format!(
                "  - {}, on the same machine: publisher {}; read cairn://executors/{}\n",
                member.name,
                member.readiness(),
                member.name
            ));
        }
    }
    out.push('\n');
    out
}

pub(crate) fn render_host_publisher(
    host_executor_id: &str,
    publishers: &[FleetPublisher],
) -> String {
    let hosted: Vec<&FleetPublisher> = publishers
        .iter()
        .filter(|publisher| publisher.host_executor_id.as_deref() == Some(host_executor_id))
        .collect();
    if hosted.is_empty() {
        return String::new();
    }
    let heading = if hosted.len() == 1 {
        "Publisher"
    } else {
        "Publishers"
    };
    let mut out = format!("\n## {heading}\n\n");
    for publisher in &hosted {
        out.push_str(&format!(
            "- Publisher: {} ({}; read cairn://executors/{})\n",
            publisher.readiness(),
            publisher.name,
            publisher.name
        ));
    }
    out.push_str("\nEach publisher is a further executor on this machine under its own account that takes publication legs only, of the kinds it was enrolled for. It is a role this machine has, not a machine of its own. Its own page carries its isolation verdict, toolchain probes, build prerequisites and release-secret custody.\n");
    out
}

pub(crate) fn frame_as_publisher(
    page: String,
    executor_id: &str,
    publishers: &[FleetPublisher],
) -> String {
    let Some(publisher) = publishers
        .iter()
        .find(|publisher| publisher.executor_id == executor_id)
    else {
        return page;
    };
    let heading = format!("# Executor {}\n\n", publisher.name);
    let body = page.strip_prefix(&heading).unwrap_or(&page);
    let opening = match (&publisher.host_name, &publisher.host_executor_id) {
        (Some(host), Some(_)) => format!(
            "# A publisher on {host}\n\n{} is a publisher on {host}'s machine, not a machine of its own: a further executor under its own account that takes publication legs only. Publisher: {}. {host}'s row and page (cairn://executors/{host}) carry this line; the executor facts below are its own.\n\n",
            publisher.name,
            publisher.readiness(),
        ),
        _ => format!(
            "# A publisher on a host with no ordinary executor\n\n{} is a publisher on a host with no ordinary executor; any other publisher on the same host is listed under Publishers below. It takes publication legs only, so it is not a machine work can be placed on. Publisher: {}.\n\n",
            publisher.name,
            publisher.readiness(),
        ),
    };
    format!("{opening}{body}")
}

pub(crate) fn render_held_lanes(
    held: &Result<Vec<cairn_core::internal::execution::lane_breaker::HeldLane>, String>,
) -> String {
    let lanes = match held {
        Ok(lanes) if lanes.is_empty() => return String::new(),
        Ok(lanes) => lanes,
        Err(error) => {
            return format!("## Lanes held by the breaker\n\nUnavailable: {error}\n\n");
        }
    };
    let mut out = format!(
        "## Lanes held by the breaker ({})\n\nReview lanes that failed as infrastructure the same way {} times on the same input and the same machines. Review waves do not run them until their input, the machines that can run them, or a genuine verdict changes; `cairn check run <check>` re-tests one by hand.\n\n",
        lanes.len(),
        cairn_core::internal::execution::lane_breaker::LANE_IDENTICAL_FAILURE_BOUND
    );
    for lane in lanes {
        out.push_str(&format!(
            "- {} / {}{}: {}\n",
            lane.project,
            lane.check_name,
            lane.job_id
                .as_deref()
                .map(|job| format!(" (job {})", &job[..job.len().min(8)]))
                .unwrap_or_default(),
            lane.sentence
        ));
    }
    out.push('\n');
    out
}

pub(crate) fn render_room_line(
    line: &cairn_fleet::queue::RoomLine,
    machine: &str,
    captured_at_unix_ms: u64,
) -> String {
    if line.holders.is_empty() {
        return String::new();
    }
    let mut out = format!(
        "\n## Room line\n\nMain's cadence lanes below have a default-branch tip with no complete row for their suite, so the next room {machine} frees goes to them first. Interactive work is offered as before, and nothing running is displaced.\n\n"
    );
    for holder in &line.holders {
        let (check, platform) = holder
            .key
            .main_cadence_lane()
            .unwrap_or((holder.key.as_str(), "?"));
        out.push_str(&format!(
            "- main cadence, tip unobserved: {check} on {platform}, request {}, waiting {}; takes the next freed room on {machine}\n",
            holder.request_id,
            age(captured_at_unix_ms.saturating_sub(holder.waiting_since_unix_ms)),
        ));
    }
    if line.behind > 0 {
        out.push_str(&format!(
            "- {} other request{} wait{} behind them for this machine\n",
            line.behind,
            if line.behind == 1 { "" } else { "s" },
            if line.behind == 1 { "s" } else { "" },
        ));
    }
    out
}

fn stranded_summary(enrolled: &[&EnrolledRemote]) -> String {
    let stranded: Vec<_> = enrolled
        .iter()
        .filter_map(|remote| remote.stranded.as_ref())
        .collect();
    let Some(first) = stranded.first() else {
        return String::new();
    };
    let mut targets: Vec<&str> = stranded.iter().map(|s| s.target.as_str()).collect();
    targets.sort_unstable();
    targets.dedup();
    format!(
        "{} stranded: refused at every dial for speaking an older executor protocol, and this runner holds no executor for protocol {} on {}. Nothing on those machines needs fixing; publish executor-protocol-v{} for {} (publish-executor-protocol.yml), or roll the app back.\n\n",
        plural(
            stranded.len(),
            "enrolled machine is",
            "enrolled machines are"
        ),
        first.expected_protocol,
        targets.join(", "),
        first.expected_protocol,
        if targets.len() == 1 {
            "that target"
        } else {
            "those targets"
        },
    )
}

pub(crate) fn render_node_operation(
    operation: Option<&EnrollmentOperation>,
    captured_at_unix_ms: u64,
) -> String {
    let Some(operation) = operation else {
        return String::new();
    };
    let mut out = format!(
        "\n## Dedicated-node operation\n\n- Phase: {} ({})\n- Operation: {}\n",
        operation.phase.label(),
        age(operation.elapsed_ms(captured_at_unix_ms)),
        operation.id
    );
    if let Some(account) = &operation.diagnostic {
        out.push_str(&format!("- Result: {account}\n"));
    }
    out
}

pub(crate) fn render_enrollment(
    operation: &EnrollmentOperation,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = format!("# Executor {}\n\n", operation.name);
    out.push_str("## Enrollment\n");
    out.push_str(&format!("- Phase: {}\n", operation.phase.label()));
    out.push_str(&format!(
        "- Elapsed: {}\n",
        age(operation.elapsed_ms(captured_at_unix_ms))
    ));
    out.push_str(&format!("- Operation: {}\n", operation.id));
    if let Some(diagnostic) = &operation.diagnostic {
        out.push_str(&format!("- Diagnostic: {diagnostic}\n"));
    }
    out.push_str(&format!(
        "- Rollback: {}\n\n",
        match operation.cleanup {
            EnrollmentCleanup::NotApplicable => "nothing to roll back",
            EnrollmentCleanup::Complete => "complete — nothing was left on the host",
            EnrollmentCleanup::Incomplete =>
                "incomplete — remove this machine to clear what the rollback could not",
        }
    ));
    out.push_str(if operation.phase.is_terminal() {
        "This enrollment has finished. Nothing is placed here; the machine either attached or did not.\n"
    } else {
        "This machine is being enrolled. No load, admission, or occupancy is reported: those are measured on the machine, and it is not reporting yet.\n"
    });
    out
}

fn model_residents_line(
    residents: &[cairn_common::executor_protocol::MachineModelResident],
) -> String {
    if residents.is_empty() {
        return String::new();
    }
    format!(
        "- Models: {}; see cairn://inference/pools\n",
        residents
            .iter()
            .map(|resident| resident.describe())
            .collect::<Vec<_>>()
            .join("; ")
    )
}

pub(crate) fn render_drain_initialization(error: Option<&str>) -> String {
    match error {
        Some(error) => format!(
            "\n## Admission initialization closed\n\nNew admission remains refused because the authoritative fleet drain state could not be loaded: {error}\n"
        ),
        None => String::new(),
    }
}

fn owned_drain_lines(state: &cairn_common::executor_protocol::ExecutorDrainState) -> String {
    use cairn_common::executor_protocol::{
        ExecutorDrainAdmissionEffect, ExecutorDrainOwner, ExecutorDrainProvenance,
    };
    let mut out = format!(
        "- Effective drain refusal: {}\n",
        match (state.effective_refusal, state.effective_effect) {
            (false, _) => "no drain admission refusal",
            (true, Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments)) => {
                "new environments refused; a resident job's pinned batches and terminals are admitted"
            }
            (true, _) => "new admission refused",
        }
    );
    out.push_str(&format!(
        "- Drain machine revision: {}\n",
        state.machine_revision
    ));
    if let Some(error) = &state.startup_error {
        out.push_str(&format!("- Admission initialization closed: {error}\n"));
    }
    for record in &state.records {
        let (owner, release) = match &record.owner {
            ExecutorDrainOwner::Operator => (
                "operator".to_string(),
                "accepted lift_drain request required; authenticated issue/thread runs file or join it; operators use the shared request card",
            ),
            ExecutorDrainOwner::Thread { thread_id } => (
                format!("thread {thread_id}"),
                "only the owning thread may clear its record",
            ),
            ExecutorDrainOwner::Runtime { context } => (
                format!(
                    "runtime {}",
                    serde_json::to_string(context).expect("runtime context serializes")
                ),
                "only the owning runtime operation may release its exact generation",
            ),
            ExecutorDrainOwner::Legacy => (
                "legacy".to_string(),
                "authenticated thread/operator may clear only the imported legacy record",
            ),
        };
        let provenance = match &record.provenance {
            ExecutorDrainProvenance::LegacyUnknown => {
                "attribution unknown; imposed time unknown".to_string()
            }
            ExecutorDrainProvenance::Attributed {
                imposed_by,
                imposed_at_unix_ms,
            } => format!(
                "imposed by {}; imposed at {}",
                serde_json::to_string(imposed_by).expect("principal serializes"),
                cairn_core::internal::clock::stamp_millis_with_seconds(*imposed_at_unix_ms)
                    .unwrap_or_else(|| format!("{imposed_at_unix_ms} Unix ms"))
            ),
        };
        let refs = if record.refs.is_empty() {
            String::new()
        } else {
            format!("; refs: {}", record.refs.join(", "))
        };
        out.push_str(&format!(
            "- Drain owner: {owner}; reason: {}{refs}; generation: {}; {provenance}; {release}\n",
            record.reason, record.generation
        ));
    }
    for fence in &state.removal_fences {
        out.push_str(&format!(
            "- Removal fence: {}; reason: {}; generation: {}; incarnation: {}\n",
            fence.owner,
            fence.reason,
            fence.generation,
            fence.incarnation.as_deref().unwrap_or("unknown")
        ));
    }
    out
}

fn drain_line(executor: &ExecutorInspection) -> String {
    if !executor.drain_state.effective_refusal {
        return "no".to_string();
    }
    let residents = cairn_fleet::residency_store::DrainResidents::of(&executor.occupancy);
    let holders = match residents.held.is_empty() {
        true => String::new(),
        false => format!(" ({})", residents.holders()),
    };
    let blockers = executor
        .drain_state
        .blockers
        .iter()
        .map(|blocker| blocker.describe())
        .collect::<Vec<_>>()
        .join("; ");
    format!(
        "yes — {}{holders}. Existing work continues; new admission, including pinned batches, is refused while any owned drain or fence stands. {blockers}",
        residents.headline()
    )
}

fn role_census(executors: &[&ExecutorInspection], enrolled: &[&EnrolledRemote]) -> String {
    let mut by_name = std::collections::BTreeMap::<&str, MachineRole>::new();
    for remote in enrolled {
        by_name.insert(remote.name.as_str(), remote.role);
    }
    for executor in executors {
        by_name.insert(executor.name.as_str(), executor.health.role);
    }
    if by_name.values().all(|role| *role == MachineRole::General) {
        return String::new();
    }
    let order = MachineRole::ALL
        .into_iter()
        .filter(|role| *role != MachineRole::General)
        .chain([MachineRole::General]);
    let groups = order
        .filter_map(|role| {
            let names = by_name
                .iter()
                .filter(|(_, held)| **held == role)
                .map(|(name, _)| *name)
                .collect::<Vec<_>>();
            (!names.is_empty()).then(|| format!("{}: {}", role.label(), names.join(", ")))
        })
        .collect::<Vec<_>>();
    format!("Roles: {}\n\n", groups.join(" · "))
}

fn reach_endpoint(endpoint: &str) -> String {
    one_line(
        endpoint
            .split_once("://")
            .map_or(endpoint, |(_, rest)| rest)
            .split('/')
            .next()
            .unwrap_or(endpoint),
    )
}

fn reach_warning(history: Option<&ReachHistory>) -> String {
    let Some(history) = history else {
        return String::new();
    };
    if history.answered_endpoints.len() != 1 {
        return String::new();
    }
    format!(
        "- single path: this machine reaches the runner only via {}; if that path fails it cannot reattach (only answering endpoint in stored reports; unmeasured alternatives are not proven failures)\n",
        reach_endpoint(&history.answered_endpoints[0])
    )
}

fn reach_candidate(candidate: &ReachCandidateReport) -> String {
    let mut endpoint = reach_endpoint(&candidate.endpoint);
    if !candidate.resolved_addresses.is_empty() {
        endpoint.push_str(&format!(
            " = {}",
            candidate
                .resolved_addresses
                .iter()
                .map(|address| one_line(address))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    let mut facts = Vec::new();
    if let Some(address) = candidate
        .resolved_addresses
        .first()
        .and_then(|address| address.parse::<std::net::SocketAddr>().ok())
    {
        facts.push(
            if cairn_common::link_transport::is_tunnel_address(address.ip()) {
                "tailnet".to_string()
            } else {
                "direct".to_string()
            },
        );
    }
    facts.push(match candidate.outcome {
        ReachCandidateOutcome::Connected if candidate.won || candidate.pinned => "connected".into(),
        ReachCandidateOutcome::Connected => "TCP connected; pinned runner not verified".into(),
        ReachCandidateOutcome::Refused => "refused".into(),
        ReachCandidateOutcome::TimedOut => candidate.bound_ms.map_or_else(
            || "connection or handshake did not complete within bound".into(),
            |bound| {
                format!(
                    "connection or handshake did not complete within {} s",
                    bound as f64 / 1000.0
                )
            },
        ),
        ReachCandidateOutcome::DidNotResolve => "did not resolve".into(),
        ReachCandidateOutcome::PinMismatch => "TLS pin mismatch".into(),
        ReachCandidateOutcome::Unmeasured => "unmeasured".into(),
        ReachCandidateOutcome::Failed => "failed".into(),
    });
    if let Some(latency) = candidate.latency_ms {
        facts.push(format!("{latency} ms"));
    }
    if candidate.won {
        facts.push("won".into());
    }
    if !candidate.detail.is_empty() {
        facts.push(one_line(&candidate.detail));
    }
    format!("{endpoint} ({})", facts.join(", "))
}

fn render_reach(history: Option<&ReachHistory>, captured_at_unix_ms: u64) -> String {
    let Some(history) = history else {
        return "- Reach: unmeasured (no reach report received)\n".into();
    };
    let latest = &history.latest;
    let when = i64::try_from(latest.received_at_unix_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| format!("{} ms since epoch", latest.received_at_unix_ms));
    let source = match latest.source {
        ReachReportSource::Attach => "last attach",
        ReachReportSource::Bootstrap => "bootstrap probe",
    };
    let mut out = format!(
        "- Reach reported: {source} {when} ({})\n",
        age(captured_at_unix_ms.saturating_sub(latest.received_at_unix_ms))
    );
    let mut candidates = latest
        .report
        .candidates
        .iter()
        .map(reach_candidate)
        .collect::<Vec<_>>();
    {
        use cairn_common::executor_protocol::ReachOutcome;
        candidates.extend(latest.legacy_bootstrap_verdicts.iter().map(|verdict| {
            format!(
                "{} ({}; addresses and latency unmeasured{})",
                reach_endpoint(&verdict.endpoint),
                match verdict.outcome {
                    ReachOutcome::Reached => "connected",
                    ReachOutcome::Unreachable => "unreachable",
                    ReachOutcome::PinRefused => "TLS pin mismatch",
                },
                if verdict.detail.is_empty() {
                    String::new()
                } else {
                    format!("; {}", one_line(&verdict.detail))
                }
            )
        }));
    }
    out.push_str(&format!(
        "- Reach: {}\n",
        if candidates.is_empty() {
            "unmeasured (report contains no candidate measurements)".into()
        } else {
            candidates.join(" · ")
        }
    ));
    out.push_str(&reach_warning(Some(history)));
    out
}

fn machine_role_line(role: MachineRole) -> String {
    format!("- Role: {} ({})\n", role.label(), role.describe_accepted())
}

pub(crate) fn render_enrolled_remote(
    remote: &EnrolledRemote,
    captured_at_unix_ms: u64,
    incident: Option<&str>,
) -> String {
    let mut out = format!("# Executor {}\n\n", remote.name);
    out.push_str("## Identity\n");
    out.push_str(&format!("- Name: {}\n", remote.name));
    out.push_str("- Attachment: enrolled (attached over the executor protocol)\n");
    out.push_str(&machine_role_line(remote.role));
    out.push_str(&format!("- Platform: {} / {}\n\n", remote.os, remote.arch));

    out.push_str("## Link\n");
    if let Some(incident) = incident {
        out.push_str(incident);
        out.push('\n');
    } else {
        out.push_str(&format!(
            "- Status: {}\n",
            enrolled_link_summary(remote, captured_at_unix_ms)
        ));
    }
    out.push_str(&render_reach(
        remote.reach_history.as_ref(),
        captured_at_unix_ms,
    ));
    if remote.drain_state.effective_refusal {
        out.push_str(&format!(
            "- Draining: yes — new admission refused by the runner. {}\n",
            remote
                .drain_state
                .blockers
                .iter()
                .map(|blocker| blocker.describe())
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    out.push_str(&owned_drain_lines(&remote.drain_state));
    if incident.is_none() {
        out.push_str(&format!(
            "- Last seen: {}\n",
            last_seen(remote, captured_at_unix_ms)
        ));
    }
    out.push_str(&format!(
        "- Last attempt: {}\n",
        last_attempt_age(remote, captured_at_unix_ms)
    ));
    if let Some(stranded) = &remote.stranded {
        out.push_str(&format!(
            "- Refused on protocol: {} over {} (received v{}, expected v{}; last {})\n",
            plural(stranded.refusals as usize, "refusal", "refusals"),
            held(captured_at_unix_ms.saturating_sub(stranded.refused_since_unix_ms)),
            stranded.received_protocol,
            stranded.expected_protocol,
            age(captured_at_unix_ms.saturating_sub(stranded.last_refused_unix_ms)),
        ));
        out.push_str(&format!(
            "- Why no artifact: {}\n",
            one_line(&stranded.reason)
        ));
    }
    out.push_str(&render_connection_timeline(
        &remote.connection_timeline,
        captured_at_unix_ms,
    ));
    if remote
        .last_attempt
        .as_ref()
        .is_some_and(|attempt| attempt.detail.is_some())
    {
        out.push_str(&format!(
            "- Full attach log: cairn://executors/{}?view=attach-log\n",
            remote.name
        ));
    }
    out.push('\n');

    if let Some(stranded) = &remote.stranded {
        out.push_str(&format!(
            "This machine dials in and is refused: it runs executor protocol v{received}, this runner speaks v{expected}, and the self-update the refusal directs it to cannot succeed, because this runner holds no {target} executor for v{expected}. It restarts and is refused again, backing off up to ten minutes between tries. Nothing on the host needs fixing and nothing here retries its way out: publish executor-protocol-v{expected} for {target} (publish-executor-protocol.yml), and the machine updates itself at its next dial; or roll the app back to a build that speaks v{received}.\n",
            received = stranded.received_protocol,
            expected = stranded.expected_protocol,
            target = stranded.target,
        ));
        out.push_str("\nNo load, admission, or occupancy is reported: those are measured on the machine, and this one is not reporting.\n");
        return out;
    }
    if let Some(update) = &remote.unreturned_update {
        out.push_str(&format!(
            "This machine was emptied and directed to install {build}, and did not dial back in within {minutes} minutes: the artifact download's own bound plus the replacement's rollback deadline. Its last words on the link (`executor updating to build …`) were true for the seconds of a restart, not since. The build is halted, so no other machine is sent it. {restart}\n",
            build = update.build_id,
            minutes = cairn_fleet::rollout::RETURN_BUDGET_MS / 60_000,
            restart = match &update.restart {
                None => "The runner restarts its daemon once over this machine's ssh bootstrap; the outcome appears above when it has one.",
                Some(cairn_common::executor_protocol::UpdateRestart { outcome: None, .. }) => "The runner is restarting its daemon once over this machine's ssh bootstrap now.",
                Some(cairn_common::executor_protocol::UpdateRestart { outcome: Some(_), .. }) => "The runner restarted its daemon once over this machine's ssh bootstrap, with the outcome above, and does not try again for this build: bringing it back is the operator's from here.",
            },
        ));
        out.push_str("\nNo load, admission, or occupancy is reported: those are measured on the machine, and this one is not reporting.\n");
        return out;
    }
    if incident.is_some() {
        out.push_str("The runner has not heard this machine return. Absence does not show whether the host is off or its network path is down; no reachability probe was made. The next attach clears this incident.\n");
        out.push_str("\nNo load, admission, or occupancy is reported: those are measured on the machine, and this one is not reporting.\n");
        return out;
    }
    if let (
        MachineRole::ServicesOnly,
        RemoteLinkState::Absent {
            last_beat_unix_ms, ..
        },
    ) = (remote.role, &remote.link)
    {
        let since = last_beat_unix_ms
            .and_then(|at| cairn_core::internal::clock::stamp_millis_with_seconds(at as i64))
            .unwrap_or_else(|| "this runner started".to_string());
        out.push_str(&format!(
            "{} runs services only and is expected to be always on; its link has been silent since {since}. That is an incident, not sleep: residents not pinned to it fall back to other machines until it returns.\n",
            remote.name
        ));
        out.push_str("\nNo load, admission, or occupancy is reported: those are measured on the machine, and this one is not reporting.\n");
        return out;
    }
    out.push_str(match &remote.link {
        RemoteLinkState::Bootstrapping { .. } => {
            "This machine is being bootstrapped: the runner is installing the executor and registering it as a service over SSH. That is a one-time ceremony; once it finishes the machine connects on its own and the runner stops reaching into it.\n"
        }
        RemoteLinkState::BootstrapFailed { .. }
            if remote
                .last_attempt
                .as_ref()
                .is_some_and(is_artifact_publish_wait) =>
        {
            "This machine is enrolled and waiting for the runner's checksummed executor release. Re-run the enrollment once publication completes; nothing about the host needs fixing.\n"
        }
        RemoteLinkState::BootstrapFailed { .. } => {
            "The bootstrap ceremony did not complete, so this machine has no resident executor to dial in with. The cause above is the runner's account of what stopped it; nothing retries on its own, because nothing is installed to retry. Re-run the enrollment once the cause is fixed.\n"
        }
        RemoteLinkState::BootstrapHeld { .. } => {
            "This machine's bootstrap ceremony is held by the runner, not by the machine. Nothing about this host needs fixing and no attempt has been spent on it: the ceremony runs by itself as soon as the runner's executor listener is serving an endpoint a machine can dial.\n"
        }
        RemoteLinkState::NeverConnected { .. } => {
            "This machine is installed and has not dialled in yet. That is not a failure: the executor service was registered and the machine reaches the runner on its own, so this ordinarily resolves within a minute of the service starting. If it persists, look at the executor's own log on that host — a refused certificate pin or an endpoint it cannot reach is reported there, not here.\n"
        }
        RemoteLinkState::Connected { .. } => {
            "This machine is connected but is not reporting executor facts yet.\n"
        }
        RemoteLinkState::Absent { last_beat_unix_ms, .. } if last_beat_unix_ms.is_none() => {
            "This machine is enrolled and has not been seen since this runner started. That is ordinary: the runner does not reach into it, so nothing has happened yet in either direction. It will appear when its executor dials in.\n"
        }
        RemoteLinkState::Absent { .. } => {
            "This machine is enrolled and is not connected right now. That is ordinary when it is powered off, asleep, or away from the network this runner lives on. Nothing here is waiting to be repaired: its executor reconnects on its own, and the runner takes no action to bring it back.\n"
        }
    });
    out.push_str("\nNo load, admission, or occupancy is reported: those are measured on the machine, and this one is not reporting.\n");
    out
}

fn enrolled_link_summary(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    if let Some(stranded) = &remote.stranded {
        return stranded.describe();
    }
    if let Some(update) = &remote.unreturned_update {
        return cairn_fleet::unreturned::describe(
            update,
            remote.last_seen_unix_ms,
            captured_at_unix_ms,
        );
    }
    let attempt = remote.last_attempt.as_ref();
    let summary = attempt.map(|attempt| attempt.summary.as_str());
    match &remote.link {
        RemoteLinkState::Bootstrapping { phase } => {
            format!("bootstrapping — {}", bootstrap_phase_label(*phase))
        }
        RemoteLinkState::BootstrapFailed { .. }
            if attempt.is_some_and(is_artifact_publish_wait) =>
        {
            summary.unwrap_or_default().to_string()
        }
        RemoteLinkState::BootstrapFailed { cause } => {
            let cause = if cause.is_empty() {
                summary.unwrap_or("the ceremony did not complete")
            } else {
                cause.as_str()
            };
            format!("bootstrap failed — {cause}")
        }
        RemoteLinkState::BootstrapHeld { precondition } => {
            format!("held by the runner — {}", precondition.describe())
        }
        RemoteLinkState::NeverConnected { .. } => summary
            .map(|summary| format!("installed; waiting for first dial — {summary}"))
            .unwrap_or_else(|| "installed; waiting for first dial".to_string()),
        RemoteLinkState::Connected { generation, .. } => {
            format!("connected — generation {generation}")
        }
        RemoteLinkState::Absent { last_reason, .. } => match attempt
            .and_then(|attempt| Some((attempt.held_for_ms?, attempt.summary.as_str())))
        {
            Some((held, summary)) => format!("{} — {summary}", link_loss_phrase(held)),
            None if last_reason.is_empty() => "absent".to_string(),
            None => format!("absent — {last_reason}"),
        },
    }
}

fn is_artifact_publish_wait(attempt: &RemoteAttachAttempt) -> bool {
    attempt.artifact_fault == Some(RemoteArtifactFault::Unpublished)
}

const LINK_STABILITY_MS: u64 = 60_000;

fn link_loss_phrase(held_for_ms: u64) -> String {
    if held_for_ms >= LINK_STABILITY_MS {
        format!("link lost after {} of healthy operation", held(held_for_ms))
    } else {
        format!("link lost {} after attaching", held(held_for_ms))
    }
}

fn bootstrap_phase_label(phase: cairn_common::executor_protocol::BootstrapPhase) -> &'static str {
    use cairn_common::executor_protocol::BootstrapPhase;
    match phase {
        BootstrapPhase::Probing => "asking the host what it is",
        BootstrapPhase::Installing => "installing the executor binary",
        BootstrapPhase::VerifyingReach => "verifying it can reach this runner",
        BootstrapPhase::Configuring => "writing its configuration and credential",
        BootstrapPhase::Registering => "registering its service",
        BootstrapPhase::AwaitingFirstDial => "waiting for it to dial in",
    }
}

fn last_seen(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    match remote.last_seen_unix_ms {
        Some(seen) => age(captured_at_unix_ms.saturating_sub(seen)),
        None => "never attached since the runner started".to_string(),
    }
}

fn last_attempt_age(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    match &remote.last_attempt {
        Some(attempt) => age(captured_at_unix_ms.saturating_sub(attempt.attempted_at_unix_ms)),
        None => "none completed yet".to_string(),
    }
}

fn held(ms: u64) -> String {
    age(ms).trim_end_matches(" ago").to_string()
}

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

fn render_build(executor: &ExecutorInspection) -> String {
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

fn render_self_update(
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

fn advertised_name_line(executor: &ExecutorInspection) -> String {
    let advertised = &executor.health.advertisement.identity.display_name;
    if executor.colocated
        || cairn_common::executor_protocol::executor_names_match(advertised, &executor.name)
    {
        return String::new();
    }
    format!(
        "- Advertised name: {advertised} (this machine's own executor.json; it predates a rename). This runner addresses it as {name}, the name its enrollment holds, and every selector, listing and refusal uses that name. To address it as {advertised} instead: `cairn executor rename {name} {advertised}`\n",
        name = executor.name
    )
}

fn render_cell_target_budget(
    budget: &cairn_common::executor_protocol::CellTargetBudgetReport,
) -> String {
    let divisor = budget.cells.max(1);
    let cells = if budget.cells == 0 {
        "1 sizing cell (empty pool)".to_owned()
    } else {
        format!(
            "{divisor} materialized build cell{}",
            if divisor == 1 { "" } else { "s" }
        )
    };
    let share = if budget.capacity.is_some() {
        "bounded target share"
    } else {
        "reported budget; capacity bounds unreported"
    };
    let mut out = format!(
        "- Cell target sizing: {} informational equal share ({share} across {cells}; not a per-cell limit; cold-build floor {}, informational)\n",
        bytes(budget.budget_bytes),
        bytes(budget.floor_bytes),
    );
    if budget.capacity.is_some() && budget.budget_bytes < budget.floor_bytes {
        out.push_str(&format!(
            "- Target sizing: equal share below the cold-build floor for {divisor} cells; informational share {}\n",
            bytes(budget.budget_bytes),
        ));
    }
    match &budget.capacity {
        None => out.push_str("- Target capacity: capacity not yet measured or reported; concurrent-lane fit unknown\n"),
        Some(capacity) => {
            out.push_str(&format!(
                "- Target capacity: {} target share, {} conservative outside-target and unaccounted estimate (last accounting walk)\n",
                bytes(capacity.target_share_bytes),
                bytes(capacity.outside_bytes),
            ));
            if !capacity.lanes_fit(budget.floor_bytes) {
                out.push_str(&format!(
                    "- Target capacity insufficient: volume cannot hold one cold build per concurrent compile lane ({} lanes at {} each, {} target share; configured compile lanes); budget escalation suspended; only stale incremental sessions collected by the budget pass\n",
                    capacity.concurrent_lanes,
                    bytes(budget.floor_bytes),
                    bytes(capacity.target_share_bytes),
                ));
            } else {
                out.push_str("- Budget maintenance: opportunistic pooled shortage from an uncontended accounting walk; stale sessions, then link outputs across eligible cells, then cold-cell incremental and whole-target fallback\n");
            }
        }
    }
    out
}

fn render_planning_memory(budget: Option<u64>) -> String {
    let value = match budget {
        Some(budget) => format!(
            "advertised {} bytes ({}); single-request ceiling {} bytes ({}) = 75% of advertised budget",
            budget,
            bytes(budget),
            cairn_common::executor_protocol::memory_reservation_cap(budget),
            bytes(cairn_common::executor_protocol::memory_reservation_cap(budget)),
        ),
        None => "unreported advertised budget; planning ceiling unknown".into(),
    };
    format!(
        "- Planning memory: {value}. Advertised budget = 85% of executor-admissible memory, bounded by its unit where present, not physical host capacity. The two retained fractions give 63.75% before integer rounding. This is not current available memory minus owed claims, standing use, or single-process capacity. Optimal sizing is unmeasured.\n"
    )
}

#[cfg(test)]
pub(crate) fn render_executor(executor: &ExecutorInspection) -> String {
    render_executor_with_kills(
        executor,
        None,
        &cairn_fleet::Fleet::default(),
        &[],
        &RunningAttributions::default(),
    )
}

fn render_object_mirror(executor: &ExecutorInspection) -> String {
    let Some(counters) = &executor.object_mirror else {
        return String::new();
    };
    let tally = |codes: &std::collections::BTreeMap<String, u64>| {
        if codes.is_empty() {
            "none".to_string()
        } else {
            codes
                .iter()
                .map(|(code, count)| format!("{code} {count}"))
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    let builds = match (counters.build_ms_p50, counters.build_ms_p95) {
        (Some(p50), Some(p95)) => format!("p50 {p50} ms, p95 {p95} ms"),
        _ => "none yet".to_string(),
    };
    format!(
        "## Object mirror\n- Grants issued: {}\n- Served: {} ({} built, {} coalesced, {} cached), {} bytes\n- Pack builds: {builds}\n- Refused: {}\n- Fallbacks to the runner: {}\n- Journal rows dropped: {}; failed writes: {}\n\n",
        counters.issued,
        counters.served,
        counters.built,
        counters.coalesced,
        counters.cached,
        counters.bytes,
        tally(&counters.refused),
        tally(&counters.fallbacks),
        tally(&counters.dropped),
        counters.write_failed,
    )
}

pub(crate) fn render_executor_storage(executor: &ExecutorInspection) -> String {
    let mut out = format!("# Executor {} storage\n\n", executor.name);
    out.push_str(&render_storage_block(executor));
    out.push_str(&render_quarantine_census(
        executor.health.quarantines.as_ref(),
        executor.captured_at_unix_ms,
    ));
    out
}

pub(crate) struct ProjectRustPin {
    pub project_id: String,
    pub project_key: String,
    pub channel: String,
}

pub(crate) fn render_executor_with_kills(
    executor: &ExecutorInspection,
    recorded_kills: Option<&RecordedKills>,
    fleet: &cairn_fleet::Fleet,
    rust_pins: &[ProjectRustPin],
    attributions: &RunningAttributions,
) -> String {
    let health = &executor.health;
    let capabilities = &health.advertisement.capabilities;
    let mut out = format!("# Executor {}\n\n", executor.name);

    out.push_str("## Identity\n");
    out.push_str(&format!("- Name: {}\n", executor.name));
    out.push_str(&advertised_name_line(executor));
    out.push_str(&format!(
        "- Attachment: {}\n",
        if executor.colocated {
            "colocated (supervised inside the runner's own process tree)"
        } else {
            "enrolled (attached over the executor protocol)"
        }
    ));
    out.push_str(&machine_role_line(health.role));
    out.push_str(&format!(
        "- Platform: {} / {}\n",
        capabilities.os, capabilities.arch
    ));
    out.push_str(&format!(
        "- Logical cores: {}\n",
        capabilities.logical_cores
    ));
    out.push_str(&format!(
        "- Toolchains: {}\n",
        list_or(&capabilities.toolchains, "none advertised")
    ));
    out.push_str(&render_toolchain_probes(
        capabilities,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_rust_default(executor, rust_pins));
    out.push_str(&format!(
        "- GitHub: {}\n",
        github_credential_summary(capabilities, executor.captured_at_unix_ms)
    ));
    if let Some(evidence) = &capabilities.github_credential {
        if evidence.repositories.is_empty() && !evidence.probed_repositories.is_empty() {
            out.push_str(&format!(
                "  - Probed against: {}\n",
                evidence.probed_repositories.join(", ")
            ));
        }
        for measured in &evidence.repositories {
            out.push_str(&format!(
                "  - {}: {}\n",
                measured.repository,
                github_access_summary(&measured.access)
            ));
        }
    }
    out.push_str(&publishes_line(health.role, &health.publish_kinds));
    if let Some(summary) = publish_isolation_summary(
        health.role,
        capabilities,
        health.effective_publish_isolation.as_ref(),
        executor.captured_at_unix_ms,
    ) {
        out.push_str(&format!("- Publish isolation: {summary}\n"));
        out.push_str(PUBLISH_CUSTODY_LINE);
        for line in capabilities
            .publish_isolation
            .iter()
            .flat_map(|evidence| &evidence.lines)
        {
            out.push_str(&format!("  - {}\n", one_line(line)));
        }
    }
    out.push_str(&render_build_prerequisites(capabilities));
    out.push_str(&render_project_eligibility(
        &executor.project_eligibility,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_node_profile(capabilities));
    out.push_str(&render_containment(
        capabilities,
        executor.colocated,
        health.advertisement.observed_at_unix_ms,
        health.heartbeat_age_ms,
    ));
    out.push_str(&withheld_login_line(capabilities));
    out.push_str(&render_macos_fence(
        capabilities,
        health.advertisement.observed_at_unix_ms,
        health.heartbeat_age_ms,
    ));
    out.push_str(&render_nested_sandbox(
        capabilities,
        health.advertisement.observed_at_unix_ms,
        health.heartbeat_age_ms,
    ));
    out.push_str(&format!(
        "- Projects served: {}\n\n",
        list_or(&capabilities.projects_served, "every project")
    ));

    out.push_str("## Link\n");
    out.push_str(&format!("- Status: {}\n", link_summary(executor)));
    if let Some(cooldown) = &executor.offer_cooldown {
        out.push_str(&format!("- Offers: {}\n", cooldown.describe()));
    }
    if let Some(path) = &executor.link_path {
        out.push_str(&format!(
            "- Path: {} ({} → {})\n",
            if path.through_tunnel() {
                "tailnet"
            } else {
                "direct"
            },
            path.executor.ip(),
            path.runner
        ));
    }
    if !executor.colocated {
        out.push_str(&render_reach(
            executor.reach_history.as_ref(),
            executor.captured_at_unix_ms,
        ));
    }
    out.push_str(&format!(
        "- Last heartbeat: {}\n",
        age(health.heartbeat_age_ms)
    ));
    out.push_str(&format!(
        "- Telemetry measured: {}\n",
        match health.liveness_age_ms {
            Some(value) => format!(
                "{}{}",
                age(value),
                if health.telemetry_stale {
                    " (stale: these numbers are history, the link is not)"
                } else {
                    ""
                }
            ),
            None => "not reported by this executor".to_string(),
        }
    ));
    if let Some(blocked) = &health.advertisement.facts_stale_refresh_blocked {
        out.push_str(&format!(
            "- Telemetry blocked: the refresh pass has been {} for {} (pass began {} ago) — every number above stands still until it returns\n",
            blocked.phase.label(),
            age(executor
                .captured_at_unix_ms
                .saturating_sub(blocked.phase_entered_unix_ms)),
            age(executor
                .captured_at_unix_ms
                .saturating_sub(blocked.pass_started_unix_ms)),
        ));
    }
    if let Some(refresh) = &health.advertisement.last_refresh {
        out.push_str(&format!(
            "- Last refresh: {}\n",
            render_refresh_timings(refresh)
        ));
        if !refresh.runtime_blocking.is_empty() {
            let sites: Vec<String> = refresh
                .runtime_blocking
                .iter()
                .map(|site| format!("{} at {} ×{}", site.what, site.location, site.count))
                .collect();
            out.push_str(&format!(
                "- Blocking work on runtime threads: {}\n",
                sites.join("; ")
            ));
        }
    }
    out.push_str(&format!(
        "- Connection generation: {}\n",
        health.connection_generation
    ));
    out.push_str(&render_connection_timeline(
        &executor.connection_timeline,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_update_report(
        executor.last_update.as_ref(),
        executor.captured_at_unix_ms,
    ));
    out.push_str(&format!("- Draining: {}\n", drain_line(executor)));
    out.push_str(&owned_drain_lines(&executor.drain_state));
    out.push_str(&model_residents_line(&executor.health.model_residents));
    out.push_str(&format!("- Build: {}", render_build(executor)));
    if let Some(version) = executor.protocol_version {
        out.push_str(&format!(
            "; protocol v{version} (runner v{})",
            cairn_common::executor_protocol::EXECUTOR_PROTOCOL_VERSION
        ));
    }
    out.push('\n');
    if let Some(status) = &executor.self_update {
        out.push_str(&format!(
            "- Self-update: {}\n",
            render_self_update(status, executor.captured_at_unix_ms)
        ));
    }
    out.push_str(&format!(
        "- CLI build: {}\n",
        render_cli_build(capabilities)
    ));
    out.push('\n');

    out.push_str("## Placement telemetry\n");
    let machine = &health.machine;
    out.push_str(&format!(
        "- CPU utilisation: {}\n",
        reading(&machine.cpu, executor.captured_at_unix_ms, |cpu| format!(
            "{:.0}% of {} cores ({:.0}% user, {:.0}% system){}",
            cpu.utilization * 100.0,
            cpu.logical_cores,
            cpu.user * 100.0,
            cpu.system * 100.0,
            cpu.clusters
                .map(|clusters| format!(
                    "; lower CPU tier {:.0}% of {}, highest CPU tier {:.0}% of {}",
                    clusters.lower.utilization * 100.0,
                    clusters.lower.logical_cpus,
                    clusters.highest.utilization * 100.0,
                    clusters.highest.logical_cpus
                ))
                .unwrap_or_default()
        ))
    ));
    out.push_str(&format!(
        "- CPU outside Cairn\'s accounting: {}\n",
        render_outside_cpu(
            &machine.outside_cpu,
            &machine.cpu,
            executor.captured_at_unix_ms
        )
    ));
    out.push_str(&format!(
        "- Lowered work: {}\n",
        render_lowered_work(&health.host.lowered_cpu, executor.captured_at_unix_ms)
    ));
    out.push_str(&format!(
        "- Memory: {}\n",
        reading(&machine.memory, executor.captured_at_unix_ms, |memory| {
            format!(
                "{} available of {}",
                bytes(memory.available_bytes),
                bytes(memory.total_bytes)
            )
        })
    ));
    out.push_str(&format!(
        "- Executor bound: {}\n",
        cairn_common::wire_vocabulary::describe_executor_bound(
            &capabilities.os,
            capabilities.service_bounds.as_ref()
        )
    ));
    if let Some(cgroups) = &capabilities.command_cgroups {
        out.push_str(&format!("- Command cgroups: {}\n", cgroups.describe()));
    }
    out.push_str(&render_planning_memory(capabilities.memory_budget_bytes));
    out.push_str(&format!(
        "- Memory pressure: {}\n",
        reading(
            &health.host.memory_pressure,
            executor.captured_at_unix_ms,
            render_memory_pressure
        )
    ));
    out.push_str(&format!(
        "- I/O pressure: {}\n",
        reading(
            &health.host.io_pressure,
            executor.captured_at_unix_ms,
            render_io_pressure
        )
    ));
    out.push_str(&render_standing_memory(executor));
    out.push_str(
        "- Kernel I/O timeouts: not measured; the kernel log is their only source, and whether it is readable varies by host\n",
    );
    out.push('\n');
    out.push_str(&render_oom_kills(
        &health.memory_record,
        executor.captured_at_unix_ms,
        &executor.recent_placements,
        recorded_kills,
    ));

    out.push_str(&render_gpus(
        &health.host.gpus,
        &machine.memory,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_interconnects(
        &health.host.interconnects,
        executor.captured_at_unix_ms,
    ));

    out.push_str(&render_storage_block(executor));
    out.push('\n');
    out.push_str(&render_object_mirror(executor));

    if let Some((configured, holdings)) = fleet.weight_roots_of(&executor.name) {
        out.push_str(&render_weight_roots(
            &executor.name,
            &configured,
            holdings.as_deref(),
        ));
    }
    out.push_str(&render_room(
        executor.room.as_ref(),
        executor.captured_at_unix_ms,
    ));
    out.push_str("## Admission\n");
    out.push_str(&pipe_floor_line(&executor_pipe_floor(
        &health.host,
        executor.captured_at_unix_ms,
    )));
    let admission = &health.admission;
    if !admission.headroom_reservations.is_empty() {
        out.push_str("\n### Standing headroom holds\n\nQueued work holding future room, not running occupancy or main's cadence line. Only the oldest eligible candidate protects room; other candidates are not additive. Interactive and running work are unaffected.\n\n");
        for hold in &admission.headroom_reservations {
            out.push_str(&format!(
                "- {} (entry {}, attempt {})\n",
                hold.describe(&executor.name, executor.captured_at_unix_ms),
                hold.entry_id,
                hold.attempt_id,
            ));
        }
        out.push('\n');
    }
    let reserved = admission.active_reservation.concurrency_units;
    match admission.concurrency_capacity {
        Some(u32::MAX) => out.push_str(&format!("- Concurrency: {reserved} reserved\n")),
        Some(capacity) => out.push_str(&format!(
            "- Concurrency: {reserved} of {capacity} units reserved\n"
        )),
        None => out.push_str(&format!(
            "- Concurrency: {reserved} units reserved (capacity unstated)\n"
        )),
    }
    out.push_str(&format!(
        "- Accepted {} / rejected {} / timed out {}\n",
        admission.accepted_count, admission.rejected_count, admission.timed_out_count
    ));
    for hold in &executor.occupancy.provisioning_holds {
        out.push_str(&format!(
            "- Provisioning hold: project {} held by request `{}`{}, taken {}\n",
            hold.project_id,
            hold.owner_request_id,
            hold.entry_id
                .as_deref()
                .map(|entry_id| format!(" (entry `{entry_id}`)"))
                .unwrap_or_default(),
            age(executor
                .captured_at_unix_ms
                .saturating_sub(hold.since_unix_ms)),
        ));
    }
    if executor.occupancy.orphaned_provisioning_releases > 0 {
        out.push_str(&format!(
            "- Orphaned provisioning holds released: {} (each is an admission exit that failed to release its hold; this is a defect to report)\n",
            executor.occupancy.orphaned_provisioning_releases
        ));
    }
    for instrument in StallInstrument::ALL {
        let summary = match instrument {
            StallInstrument::DiskWrite => disk_write_brake_summary(
                &health.host,
                &health.applied_policy,
                executor.captured_at_unix_ms,
            ),
            StallInstrument::Cpu => cpu_brake_summary(
                &health.host,
                &health.machine.cpu,
                &health.machine.outside_cpu,
                &health.applied_policy,
                executor.captured_at_unix_ms,
            ),
            StallInstrument::Memory => {
                let reading = health.host.stall(instrument);
                stall_brake_summary(
                    StallGauge::Memory,
                    &reading,
                    StallBlindness::of(
                        instrument,
                        &reading,
                        &health.host.cpu_arms(),
                        executor.captured_at_unix_ms,
                    ),
                    health.applied_policy.stall_policy(StallGauge::Memory),
                    executor.captured_at_unix_ms,
                )
            }
        };
        out.push_str(&format!("- {} brake: {summary}\n", instrument.label()));
    }
    if let Some(owed) = health.admission.owed_memory_bytes {
        let owing = &health.admission.owing;
        out.push_str(&format!(
            "- Owed memory: {} still to be taken by {} admitted {}{}\n",
            cairn_common::executor_protocol::describe_gib(owed),
            owing.len(),
            if owing.len() == 1 { "item" } else { "items" },
            if owing.is_empty() {
                String::new()
            } else {
                format!(
                    " ({})",
                    owing
                        .iter()
                        .map(|work| work.describe())
                        .collect::<Vec<_>>()
                        .join("; ")
                )
            }
        ));
    }
    if health.queues.is_empty() {
        out.push_str("- Queues: empty\n");
    } else {
        for queue in &health.queues {
            out.push_str(&format!(
                "- Queue {:?}: depth {}{}\n",
                queue.priority,
                queue.depth,
                queue
                    .oldest_age_ms
                    .map(|value| format!(", oldest waiting {}", age(value)))
                    .unwrap_or_default()
            ));
        }
    }
    out.push('\n');

    out.push_str(&render_executor_memory(executor));

    out.push_str("## Process ownership\n");
    out.push_str(&format!(
        "- Resident ownership: {} tracked, {} stale reaped, {} unverified{}\n",
        health.resident_processes.tracked_live_count,
        health.resident_processes.reaped_stale_count,
        health.resident_processes.unverified_stale_count,
        health
            .resident_processes
            .oldest_stale_age_ms
            .map(|value| format!(", oldest stale {}", age(value)))
            .unwrap_or_default()
    ));
    out.push_str(&format!(
        "- Command ownership: {} tracked, {} stale reaped, {} unverified{}\n",
        health.command_processes.tracked_live_count,
        health.command_processes.reaped_stale_count,
        health.command_processes.unverified_count,
        health
            .command_processes
            .oldest_age_ms
            .map(|value| format!(", oldest {}", age(value)))
            .unwrap_or_default()
    ));

    match &health.command_processes.decisions {
        None => out.push_str("- Process decisions: unmeasured\n"),
        Some(decisions) => {
            out.push_str("- Process decisions: executor process-lifetime totals; omitted rules are unmeasured\n\n");
            out.push_str("| Rule | Certified | Unknown | Held |\n|---|---:|---:|---:|\n");
            for (rule, counts) in decisions {
                out.push_str(&format!(
                    "| {rule:?} | {} | {} | {} |\n",
                    counts.certified, counts.unknown, counts.held
                ));
            }
            out.push('\n');
        }
    }
    out.push_str(&render_orphan_census(
        health.command_processes.orphan_census.as_ref(),
    ));
    out.push_str(&render_resident_settlement(
        health.command_processes.resident_settlement.as_ref(),
    ));

    if !health.evicted_cells.is_empty() {
        out.push_str("\n## Environments evicted at adoption\n");
        for evicted in &health.evicted_cells {
            out.push_str(&format!(
                "- {} ({}, {}): {}{}\n",
                evicted.cell_id,
                if evicted.holder.is_empty() {
                    "no recorded holder"
                } else {
                    evicted.holder.as_str()
                },
                age(executor
                    .captured_at_unix_ms
                    .saturating_sub(evicted.evicted_at_unix_ms)),
                evicted.reason,
                if evicted.retirement_failed {
                    " — STILL ON DISK: retirement failed, so this repeats on every restart until an operator clears it"
                } else {
                    ""
                }
            ));
        }
    }
    if !health.unadopted_cells.is_empty() {
        out.push_str(&format!(
            "\n## Not adopted at startup ({})\n",
            health.unadopted_cells.len()
        ));
        for unadopted in &health.unadopted_cells {
            let subject = match (&unadopted.stage, &unadopted.cell_id) {
                (UnadoptedStage::Migration, _) => format!(
                    "project root {} (not migrated; its cells are adopted where they stand, and no new cell is provisioned for the project until it migrates)",
                    unadopted.path
                ),
                (UnadoptedStage::Adoption, Some(cell_id)) => cell_id.clone(),
                (UnadoptedStage::Adoption, None) => format!("authority root {}", unadopted.path),
                (UnadoptedStage::Inventory, _) => format!(
                    "cell inventory {} (cannot be listed; no project's cells are adopted until it can be)",
                    unadopted.path
                ),
                (UnadoptedStage::Unknown, _) => format!(
                    "{} (not adopted; stage unknown to this runner)",
                    unadopted.cell_id.as_deref().unwrap_or(&unadopted.path)
                ),
            };
            let mut context = Vec::new();
            if !unadopted.project_id.is_empty() {
                context.push(unadopted.project_id.clone());
            }
            if !unadopted.holder.is_empty() {
                context.push(unadopted.holder.clone());
            }
            if let Some(lock_holder) = &unadopted.lock_holder {
                context.push(format!("lock held last by {lock_holder}"));
            }
            context.push(age(executor
                .captured_at_unix_ms
                .saturating_sub(unadopted.recorded_at_unix_ms)));
            out.push_str(&format!(
                "- {subject} ({}): {}\n",
                context.join(", "),
                unadopted.error
            ));
        }
    }
    if !health.busy_declined_cells.is_empty() {
        out.push_str("\n## Slots declined at claim\n");
        for declined in &health.busy_declined_cells {
            let cause = match &declined.lock_path {
                Some(lock) => format!(
                    "Git lock {lock}{}, {}",
                    declined
                        .lock_age_ms
                        .map(|ms| format!(", {} old", duration_ms(ms)))
                        .unwrap_or_default(),
                    declined
                        .holder
                        .as_deref()
                        .map(|holder| format!("held by {holder}"))
                        .unwrap_or_else(|| "no holder could be proven".to_string()),
                ),
                None => declined.diagnostic.clone(),
            };
            out.push_str(&format!(
                "- {} ({}): declined {} claims in a row, the first {}; {cause}. Still in the pool, not quarantined; a lock no process holds on a machine that cannot prove it abandoned is the likely cause, and removing it by hand clears this.\n",
                declined.cell_id,
                declined.project_id,
                declined.consecutive_declines,
                age(executor
                    .captured_at_unix_ms
                    .saturating_sub(declined.first_declined_at_unix_ms)),
            ));
        }
    }
    out.push_str(&render_repository_faults(
        &health.repository_faults,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_removed_cairn_refs(
        &health.removed_cairn_refs,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_quarantine_census(
        health.quarantines.as_ref(),
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_stopped_commands(
        &health.stopped_commands,
        &capabilities.os,
        executor.captured_at_unix_ms,
    ));
    out.push_str(&render_fenced_per_call_cells(
        &executor.occupancy.cells,
        executor.captured_at_unix_ms,
    ));
    out.push('\n');

    let services_only = health.role == MachineRole::ServicesOnly;
    out.push_str("## Occupancy\n");
    let occupancy = &executor.occupancy;
    if !services_only {
        out.push_str(&format!(
            "- Cells: {} materialized ({} held, {} running, {} idle reclaimable)\n",
            health.inventory.checked_out_count,
            health.inventory.held_count,
            health.inventory.transient_occupancy,
            health.inventory.idle_count
        ));
        out.push_str(&format!(
            "- Idle retention guard: up to {} idle per project, {} machine-wide{}\n",
            health.inventory.idle_retention_budget_per_project,
            health.inventory.idle_retention_budget_total,
            if health.inventory.idle_retention_pressured {
                " (volume at its pressure line: reclamation is byte-driven, coldest first)"
            } else {
                ""
            }
        ));
    }
    out.push_str(&format!(
        "- Running: {}\n",
        occupancy.executing_requests.len()
    ));
    out.push_str(&format!(
        "- Queued on this machine: {}\n",
        occupancy.queued_requests.len()
    ));
    if !occupancy.unacknowledged_results.is_empty() {
        let requests: Vec<String> = occupancy
            .unacknowledged_results
            .iter()
            .map(|attempt| format!("request {}", attempt.request_id))
            .collect();
        out.push_str(&format!(
            "- Results awaiting the runner's acknowledgement: {} ({}); kept on disk across a restart, so they hold no update\n",
            requests.len(),
            requests.join(", ")
        ));
    }
    out.push_str(&format!(
        "- Resident processes: {}\n",
        occupancy
            .resident_occupancy
            .as_ref()
            .map(|value| value.process_count)
            .unwrap_or(0)
    ));
    out.push_str(&render_running_now_with_attribution(
        occupancy,
        executor.live_usage_gap,
        executor.captured_at_unix_ms,
        fleet,
        attributions,
    ));
    out.push('\n');

    if !services_only {
        out.push_str(&render_pool_slots(executor));
    }

    if services_only {
        out.push_str(&format!(
            "Placement history: cairn://executors/{}?view=placements\n\nThis machine runs services only, so a `run` that names it is refused; a service declaration may name it with `executor: {{name: \"{}\"}}`. Renaming it is an operator action: `cairn executor rename {} <new-name>`.\n",
            executor.name, executor.name, executor.name
        ));
    } else {
        out.push_str(&format!(
            "Placement history: cairn://executors/{}?view=placements\n\nTarget this machine with `run({{executor:{{name:\"{}\"}}}})`. Renaming it is an operator action: `cairn executor rename {} <new-name>`.\n",
            executor.name, executor.name, executor.name
        ));
    }
    out
}

fn render_storage_block(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let mut out = String::new();
    if health.role == MachineRole::ServicesOnly {
        out.push_str(&render_services_only_storage(executor));
    } else {
        out.push_str(&render_storage(executor));
    }
    let reclamation = health.disk.reclamation.as_ref();
    let custodial = match reclamation {
        Some(reclamation) if reclamation.is_outstanding() => "Degraded",
        Some(_) => "Ok",
        None => "Unreported",
    };
    let skipped = health.disk.cleanup_skipped_entries.unwrap_or(0);
    let partial = match skipped {
        0 => String::new(),
        count => format!(
            ", partial: {count} skipped ({})",
            inline_skip_paths(&health.disk.cleanup_skipped, count)
        ),
    };
    let sweep = if health.disk.cleanup_blocked {
        format!(
            "{:?} with error — admission blocked",
            health.disk.sweep_status
        )
    } else {
        format!("{:?}", health.disk.sweep_status)
    };
    out.push_str(&format!(
        "- Verdict: volume {:?}{}, custody {custodial}, sweep {sweep}{partial}\n",
        health.disk.status,
        inode_verdict_reason(health.disk.status, &health.machine)
    ));
    if health.disk.cleanup_blocked {
        out.push_str(&format!(
            "- Cleanup blocking admission: {}{}\n",
            health
                .disk
                .cleanup_last_error
                .as_deref()
                .unwrap_or("no error recorded"),
            health
                .disk
                .cleanup_failing_path
                .as_deref()
                .map(|path| format!(" (failing path `{path}`)"))
                .unwrap_or_default()
        ));
    }
    out.push_str(&render_storage_pressure(executor));
    if skipped > 0 {
        out.push_str("- Sweep skipped:\n");
        for entry in &health.disk.cleanup_skipped {
            out.push_str(&format!(
                "  - `{}` ({:?}, {:?})\n",
                entry.path, entry.operation, entry.reason
            ));
        }
        let unlisted = skipped.saturating_sub(health.disk.cleanup_skipped.len());
        if unlisted > 0 {
            out.push_str(&format!("  - and {unlisted} more not listed\n"));
        }
    }
    if let Some(reclamation) = reclamation.filter(|reclamation| reclamation.is_outstanding()) {
        out.push_str(&format!(
            "- Reclamation alarms: {} outstanding\n",
            reclamation.outstanding
        ));
        for alarm in &reclamation.alarms {
            let age = executor
                .captured_at_unix_ms
                .saturating_sub(alarm.first_permanent_unix_ms);
            out.push_str(&format!(
                "  - `{}` — stuck {}, {} after {} attempts, {:?}; last error: {}\n",
                alarm.path,
                duration_ms(age),
                bytes(alarm.bytes),
                alarm.attempts,
                alarm.verification,
                alarm.last_error
            ));
            if !alarm.survivors.is_empty() {
                out.push_str(&format!("    survivors: {}\n", alarm.survivors));
            }
        }
        out.push_str(
            "  - Cairn has not modified these paths. Reclaiming them is destructive and requires operator confirmation.\n",
        );
    } else if reclamation.is_none() {
        out.push_str(
            "- Reclamation alarms: not reported by this executor (absence is not a clean bill of health)\n",
        );
    }
    if let Some(cadence) = health.disk.accounting_cadence.as_ref() {
        if let Some(interval_ms) = cadence.interval_ms {
            out.push_str(&format!(
                "- Storage accounting cadence: every {}{}\n",
                duration_ms(interval_ms),
                cadence
                    .last_pass_duration_ms
                    .map(|pass| format!(", last pass {}", duration_ms(pass)))
                    .unwrap_or_default()
            ));
        }
    }
    out.push_str(&render_volume_discards(executor));
    if let Some(budget) = &health.disk.cell_target_budget {
        out.push_str(&render_cell_target_budget(budget));
    }
    out
}

fn render_pool_slots(executor: &ExecutorInspection) -> String {
    let occupancy = &executor.occupancy;
    let mut out = String::from("## Pool slots\n");
    if occupancy.cells.is_empty() {
        out.push_str("No cached slot state.\n");
    }
    for cell in &occupancy.cells {
        let head = render_cell_head(cell);
        let lifecycle = serde_json::to_value(&cell.lifecycle)
            .ok()
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_else(|| "unknown".into());
        let footprint = executor
            .slots
            .iter()
            .find(|slot| slot.project_id == cell.project_id && slot.cell_id == cell.cell_id)
            .and_then(|slot| Some((slot.measured_bytes?, slot.measured_at_unix_ms?)))
            .map_or_else(
                || format!("~{} estimate", bytes(cell.size_bytes)),
                |(measured, at)| {
                    format!(
                        "{} measured {}",
                        bytes(measured),
                        age(executor.captured_at_unix_ms.saturating_sub(at))
                    )
                },
            );
        out.push_str(&format!(
            "- {}: project {}, head {}, {}, {}, last used {}; last distance: {}\n",
            cell.cell_id,
            slot_project_name(cell),
            head,
            lifecycle,
            footprint,
            age(executor
                .captured_at_unix_ms
                .saturating_sub(cell.last_used_unix_ms)),
            render_cache_distance(cell.last_distance.as_ref(), executor.captured_at_unix_ms)
        ));
        if let Some(reason) = cell.active_quarantine_reason() {
            out.push_str(&format!("  - Quarantine: {}\n", reason.replace('\n', " ")));
        }
        if let Some(seed) = &cell.seeded_from {
            out.push_str(&format!("  - Seeded: {}\n", seed.describe()));
        }
        if let Some(key) = &cell.last_affinity_key {
            out.push_str(&format!("  - Affinity: {key}\n"));
        }
        if let Some(budget) = &executor.health.disk.cell_target_budget {
            if let Some(usage) = budget
                .usages
                .iter()
                .find(|usage| usage.project_id == cell.project_id && usage.cell_id == cell.cell_id)
            {
                out.push_str(&format!(
                    "  - Target: {}, informational equal share {}, measured {}; incremental {} in {} universes\n",
                    bytes(usage.target_bytes),
                    bytes(budget.budget_bytes),
                    age(executor
                        .captured_at_unix_ms
                        .saturating_sub(usage.at_unix_ms)),
                    bytes(usage.incremental_bytes),
                    usage.incremental_universes,
                ));
            } else {
                out.push_str(&format!(
                    "  - Target: not yet measured in an idle pass, informational equal share {}\n",
                    bytes(budget.budget_bytes),
                ));
            }
            if let Some(trim) = budget
                .trims
                .iter()
                .find(|trim| trim.project_id == cell.project_id && trim.cell_id == cell.cell_id)
            {
                out.push_str(&format!(
                    "  - Last target trim: {} reclaimed {}, rung {}, {} stale sessions collected, {} universes collected; incremental logical bytes removed {}; logical bytes staged {}\n",
                    bytes(trim.removed_bytes),
                    age(executor.captured_at_unix_ms.saturating_sub(trim.at_unix_ms)),
                    trim.rung.as_deref().unwrap_or("unmeasured"),
                    trim.stale_sessions_collected,
                    trim.incremental_universes_collected,
                    trim.incremental_bytes_removed.map(bytes).unwrap_or_else(|| "unmeasured".into()),
                    trim.staged_bytes.map(bytes).unwrap_or_else(|| "unmeasured".into()),
                ));
                if let Some(loss) = &trim.last_incremental_loss {
                    out.push_str(&format!(
                        "  - Last incremental loss: {} logical bytes, rung {}, {}\n",
                        bytes(loss.bytes),
                        loss.rung,
                        age(executor.captured_at_unix_ms.saturating_sub(loss.at_unix_ms)),
                    ));
                }
            }
        }
        if let Some(transition) = occupancy.cell_transitions.iter().find(|transition| {
            transition.project_id == cell.project_id && transition.cell_id == cell.cell_id
        }) {
            out.push_str(&format!(
                "  - Record being written: {}, started {}\n",
                transition.kind.label(),
                age(executor
                    .captured_at_unix_ms
                    .saturating_sub(transition.since_unix_ms))
            ));
        }
    }
    out.push('\n');
    out
}

fn is_resident_scratch(cell: &cairn_common::executor_protocol::PersistentCellState) -> bool {
    cell.residency.as_ref().is_some_and(|residency| {
        matches!(
            residency.holder,
            cairn_common::executor_protocol::ResidencyHolder::Service { .. }
        )
    })
}

fn render_services_only_storage(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from("## Storage\n");
    out.push_str(&format!(
        "- Volume: {} — {:?}\n",
        reading(&health.machine.volume, captured, |volume| format!(
            "{} free of {}",
            bytes(volume.free_bytes),
            bytes(volume.total_bytes)
        )),
        health.disk.status,
    ));
    let (resident, leftover): (Vec<_>, Vec<_>) = executor
        .occupancy
        .cells
        .iter()
        .partition(|cell| is_resident_scratch(cell));
    let sum = |cells: &[&cairn_common::executor_protocol::PersistentCellState]| {
        cells
            .iter()
            .fold(0_u64, |total, cell| total.saturating_add(cell.size_bytes))
    };
    out.push_str(&format!(
        "- Storage: resident scratch only (services only keeps no build cells, dependency catalog or managed objects): {} across {}\n",
        bytes(sum(&resident)),
        plural(resident.len(), "resident", "residents"),
    ));
    let mut left = Vec::new();
    if !leftover.is_empty() {
        left.push(format!(
            "{}: {}",
            plural(leftover.len(), "build cell", "build cells"),
            bytes(sum(&leftover))
        ));
    }
    if let Some(accounting) = health.machine.disk_accounting.value() {
        let categories = &accounting.categories;
        let catalog = categories
            .external_caches
            .catalog_staging_bytes
            .saturating_add(categories.external_caches.catalog_generations_bytes);
        let tool_caches = categories
            .external_managed_caches_bytes
            .saturating_sub(catalog);
        for (name, size) in [
            ("dependency catalog", catalog),
            ("managed objects", categories.managed_objects_bytes),
            ("tool caches", tool_caches),
            ("warm caches", categories.warm_caches_bytes),
            ("quarantines", categories.quarantines_bytes),
            ("discards pending deletion", categories.discards_bytes),
        ] {
            if size > 0 {
                left.push(format!("{name}: {}", bytes(size)));
            }
        }
    }
    if !left.is_empty() {
        out.push_str("- Left from before this machine was services only (the storage ladder's idle retention reclaims these; nothing new is made here):\n");
        for line in left {
            out.push_str(&format!("  - {line}\n"));
        }
    }
    out
}

pub(crate) fn render_placements(executor: &ExecutorInspection) -> String {
    let mut out = format!("# Executor {} placement decisions\n\n", executor.name);
    if executor.recent_placements.is_empty() {
        out.push_str(
            "- No placement decision in the runner's recent window named this machine.\n\n",
        );
        return out;
    }
    let routine = executor
        .recent_placements
        .iter()
        .filter(|decision| is_routine_placement(decision))
        .count();
    if routine > 0 {
        out.push_str(&format!(
            "- {routine} routine {} (pinned, home, or sole candidate)\n",
            if routine == 1 {
                "placement"
            } else {
                "placements"
            }
        ));
        let requests = executor
            .recent_placements
            .iter()
            .filter(|decision| is_routine_placement(decision))
            .map(|decision| {
                format!(
                    "[`{}`](cairn://executors/{}?view=placement&request={})",
                    decision.request_id, executor.name, decision.request_id
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!("  - Requests: {requests}\n"));
    }
    for decision in executor
        .recent_placements
        .iter()
        .filter(|decision| !is_routine_placement(decision))
    {
        let asked = placement_ask(decision);
        let outcome = match (&decision.outcome, describe_binding(decision)) {
            (_, Some(binding)) => binding,
            (PlacementOutcome::Selected(selection), None) => format!(
                "chose {} because {}",
                selection.executor_name,
                selection.reason.as_str()
            ),
            (PlacementOutcome::Refused { diagnostic }, None) => format!("refused: {diagnostic}"),
            (PlacementOutcome::Waiting { diagnostic }, None) => format!("waiting: {diagnostic}"),
        };
        out.push_str(&format!(
            "- Request `{}` ({}, asked for {asked}): {outcome}\n  - Detail: cairn://executors/{}?view=placement&request={}\n",
            decision.request_id,
            decision.mobility.as_str(),
            executor.name,
            decision.request_id,
        ));
        out.push_str(&run_batch_line(&decision.request_id));
    }
    out.push('\n');
    out
}

fn is_routine_placement(decision: &PlacementDecision) -> bool {
    if decision.binding_elided > 0
        || decision
            .binding
            .iter()
            .any(|event| matches!(event, BindingEvent::Declined { .. }))
    {
        return false;
    }
    matches!(
        &decision.outcome,
        PlacementOutcome::Selected(selection)
            if matches!(
                selection.reason,
                PlacementReason::Pinned
                    | PlacementReason::Warm
                    | PlacementReason::ColocatedHome
                    | PlacementReason::OnlyCandidate
            )
    )
}

fn describe_binding(decision: &PlacementDecision) -> Option<String> {
    if decision.binding.is_empty() {
        return None;
    }
    let mut steps: Vec<String> = Vec::new();
    if decision.binding_elided > 0 {
        steps.push(format!("{} earlier steps", decision.binding_elided));
    }
    for event in &decision.binding {
        match event {
            BindingEvent::Offered { executor_name, .. } => steps.push(executor_name.clone()),
            BindingEvent::Claimed { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (claimed)");
                }
            }
            BindingEvent::Declined { reason, disk, .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(&format!(
                        " (declined: {}{})",
                        decline_reason_word(*reason),
                        disk.as_ref()
                            .map(|disk| format!(", {}", disk_outlook_word(&disk.outlook)))
                            .unwrap_or_default()
                    ));
                }
            }
            BindingEvent::Lost { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (claim lost)");
                }
            }
            BindingEvent::GenerationEnded { .. } => {
                if let Some(last) = steps.last_mut() {
                    last.push_str(" (link ended)");
                }
            }
        }
    }
    Some(format!("chose {}", steps.join(", then ")))
}

fn render_storage(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let disk = &health.disk;
    let machine = &health.machine;
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from("## Storage\n");
    let line_source = |fraction: Option<u32>| match fraction {
        Some(permille) => format!(" ({}% of volume)", permille / 10),
        None => String::new(),
    };
    let thresholds = if disk.pressure_free_bytes > 0 {
        format!(
            " (pressure line {}{}, critical {}{}, admission floor {})",
            bytes(disk.pressure_free_bytes),
            line_source(disk.pressure_line_fraction_permille),
            bytes(disk.critical_free_bytes),
            line_source(disk.critical_line_fraction_permille),
            bytes(disk.watermark_bytes)
        )
    } else {
        " (thresholds not reported by this executor)".to_string()
    };
    let free_of = |volume: &cairn_common::executor_protocol::MachineVolume| {
        format!(
            "{} free of {}{}, {}",
            bytes(volume.free_bytes),
            bytes(volume.total_bytes),
            percent_full(volume)
                .map(|full| format!(", {full}% full"))
                .unwrap_or_default(),
            inode_text(volume)
        )
    };
    let build_present = health
        .build_volume
        .as_ref()
        .is_some_and(|report| !report.is_absent());
    if let Some(report) = &health.build_volume {
        out.push_str(&build_root_line(
            report,
            machine.build_volume.as_ref(),
            captured,
            &format!("{:?}{thresholds}", disk.status),
        ));
        if let (true, Some(accounting), Some(volume)) = (
            build_present,
            &machine.build_disk_accounting,
            &machine.build_volume,
        ) {
            render_holdings(
                &mut out,
                "on the build volume",
                accounting,
                volume,
                None,
                false,
                captured,
            );
        }
    }
    if build_present {
        out.push_str(&format!(
            "- Volume: {} — the home: the runner, its database and the machine authority; every admission still needs its {} floor\n",
            reading(&machine.volume, captured, free_of),
            bytes(disk.watermark_bytes),
        ));
    } else {
        out.push_str(&format!(
            "- Volume: {} — {:?}{thresholds}\n",
            reading(&machine.volume, captured, free_of),
            disk.status,
        ));
    }
    if let Some(host_temp) = &machine.host_temp {
        out.push_str(&host_temp_line(host_temp, captured));
    }
    out.push_str(&storage_guard_lines(
        machine.storage_guard.as_ref(),
        captured,
    ));
    out.push_str(&device_line(
        disk.device.as_ref(),
        &health.host.io_pressure,
        captured,
    ));
    if let Some(recommendation) = write_saturation_recommendation(health, captured) {
        out.push_str(&format!("- Recommendation: {}\n", recommendation.text));
    }
    render_holdings(
        &mut out,
        "",
        &machine.disk_accounting,
        &machine.volume,
        machine.restored_holdings.as_ref(),
        !machine.former_build_roots.is_empty(),
        captured,
    );
    render_former_build_roots(&mut out, &machine.former_build_roots, captured);
    out
}

fn inode_text(volume: &cairn_common::executor_protocol::MachineVolume) -> String {
    use cairn_common::executor_protocol::describe_count;
    match (volume.free_inodes, volume.total_inodes, volume.inode_line()) {
        (Some(free), Some(total), Some(line)) => format!(
            "inodes {} free of {} (floor {}){}",
            describe_count(free),
            describe_count(total),
            describe_count(line),
            if free < line { ", UNDER ITS LINE" } else { "" }
        ),
        _ => "inodes not limited".to_string(),
    }
}

fn inode_verdict_reason(
    status: cairn_common::executor_protocol::DiskHealthStatus,
    machine: &cairn_common::executor_protocol::MachineTelemetry,
) -> String {
    use cairn_common::executor_protocol::{describe_count, DiskHealthStatus};
    if !matches!(status, DiskHealthStatus::Pressured | DiskHealthStatus::Full) {
        return String::new();
    }
    let volumes = match machine.build_volume.as_ref() {
        Some(build) => vec![
            ("build volume", build.value()),
            ("home volume", machine.volume.value()),
        ],
        None => vec![("volume", machine.volume.value())],
    };
    volumes
        .into_iter()
        .find_map(|(name, volume)| {
            let (free, line) = volume?.inodes_short()?;
            Some(format!(
                " ({name} under its inode line: {} free, floor {})",
                describe_count(free),
                describe_count(line)
            ))
        })
        .unwrap_or_default()
}

fn host_temp_line(
    measurement: &Measurement<cairn_common::executor_protocol::HostTempVolume>,
    captured: u64,
) -> String {
    use cairn_common::executor_protocol::{describe_count, FREE_DISK_WATERMARK_BYTES};
    let Some(temp) = measurement.value() else {
        return format!(
            "- Host temp: {}\n",
            reading(measurement, captured, |_| String::new())
        );
    };
    let identity = match &temp.filesystem {
        Some(filesystem) => format!("{} ({filesystem} {})", temp.path, bytes(temp.total_bytes)),
        None => format!("{} ({})", temp.path, bytes(temp.total_bytes)),
    };
    const UNATTRIBUTED: &str = "Its holders are unattributed: fenced Cairn work can write here beside the host's other users.";
    let volume = temp.volume();
    match (
        volume.free_inodes,
        volume.total_inodes,
        volume.inodes_short(),
    ) {
        (Some(0), Some(total), _) => {
            return format!(
                "- Host temp: {identity} is out of inodes: 0 free of {}. {UNATTRIBUTED}\n",
                describe_count(total)
            );
        }
        (Some(free), Some(total), Some(_)) => {
            return format!(
                "- Host temp: {identity} is nearly out of inodes: {} free of {}. {UNATTRIBUTED}\n",
                describe_count(free),
                describe_count(total)
            );
        }
        _ => {}
    }
    if temp.free_bytes < FREE_DISK_WATERMARK_BYTES {
        return format!(
            "- Host temp: {identity} is nearly out of space: {} free. {UNATTRIBUTED}\n",
            bytes(temp.free_bytes)
        );
    }
    format!(
        "- Host temp: {identity}: {} — the host's shared temp; fenced Cairn work can write here and its holders are unattributed\n",
        reading(measurement, captured, |temp| format!(
            "{} free, {}",
            bytes(temp.free_bytes),
            inode_text(&temp.volume())
        ))
    )
}

fn storage_guard_lines(
    report: Option<&cairn_common::executor_protocol::StorageGuardReport>,
    captured: u64,
) -> String {
    use cairn_common::executor_protocol::GuardAdmission;
    let Some(report) = report else {
        return "- Storage guard: not reported by this executor\n".into();
    };
    let idle = report.registrations == 0;
    let mut out = if idle {
        format!(
            "- Storage guard: idle — samples every {} only while work is registered, so these are its last readings\n",
            refresh_duration(report.sample_period_ms)
        )
    } else {
        format!(
            "- Storage guard: {} registration{}, sampling every {}; a reading older than {} holds admission\n",
            report.registrations,
            if report.registrations == 1 { "" } else { "s" },
            refresh_duration(report.sample_period_ms),
            refresh_duration(report.freshness_ms)
        )
    };
    let lag = captured.saturating_sub(report.observed_at_unix_ms);
    match (&report.inventory_error, report.inventory_age_ms) {
        (Some(error), _) => out.push_str(&format!("  - Volume inventory failed: {error}\n")),
        (None, None) => out.push_str("  - Volume inventory: not yet taken\n"),
        _ => {}
    }
    if report.volumes.is_empty() {
        out.push_str("  - No volume sampled yet\n");
    }
    for volume in &report.volumes {
        let mut roots = volume.roots.join(", ");
        if volume.roots_omitted > 0 {
            roots.push_str(&format!(" and {} more", volume.roots_omitted));
        }
        let admission = match volume.admission {
            GuardAdmission::Open => "admission open",
            GuardAdmission::Closed => "admission CLOSED",
            GuardAdmission::Unknown if idle => "no fresh sample; admission takes one first",
            GuardAdmission::Unknown => "admission held: no fresh sample",
        };
        let space = match (volume.free_bytes, volume.total_bytes) {
            (Some(free), Some(total)) => format!("{} free of {}", bytes(free), bytes(total)),
            _ => "free space not sampled".into(),
        };
        let floor = volume
            .threshold_bytes
            .map(|floor| {
                format!(
                    ", floor {}{}",
                    bytes(floor),
                    volume
                        .resume_bytes
                        .map(|resume| format!(" (reopens at {})", bytes(resume)))
                        .unwrap_or_default()
                )
            })
            .unwrap_or_default();
        let reserved = if volume.reserved_bytes > 0 {
            format!(", {} reserved", bytes(volume.reserved_bytes))
        } else {
            String::new()
        };
        let sample = match volume.sample_age_ms {
            Some(sample_age) => format!(
                "sampled {}{}{}",
                age(sample_age.saturating_add(lag)),
                volume
                    .sample_gap_ms
                    .map(|gap| format!(", gap {}", refresh_duration(gap)))
                    .unwrap_or_default(),
                volume
                    .scheduling_delay_ms
                    .filter(|delay| *delay > 0)
                    .map(|delay| format!(", {} late", refresh_duration(delay)))
                    .unwrap_or_default()
            ),
            None => "never sampled".into(),
        };
        let error = volume
            .error
            .as_ref()
            .map(|error| format!("; last probe failed: {error}"))
            .unwrap_or_default();
        out.push_str(&format!(
            "  - {roots}: {admission}; {space}{floor}{reserved}; {sample}{error}\n"
        ));
    }
    out
}

fn percent_full(volume: &cairn_common::executor_protocol::MachineVolume) -> Option<u64> {
    (volume.total_bytes > 0).then(|| {
        (u128::from(volume.total_bytes.saturating_sub(volume.free_bytes)) * 100
            / u128::from(volume.total_bytes)) as u64
    })
}

fn device_load_text(load: &cairn_common::executor_protocol::DeviceLoad) -> String {
    let mean = if load.stalled {
        format!(
            "stalled: nothing completed in {} while busy throughout",
            refresh_duration(load.window_ms)
        )
    } else {
        match load.mean_write_ms {
            Some(mean) => format!("mean write {}", refresh_duration(mean)),
            None => "no writes completed".to_string(),
        }
    };
    format!(
        "{}% busy, {} MB/s written, {mean} ({} window)",
        load.busy_permille / 10,
        load.write_bytes_per_sec / 1_000_000,
        refresh_duration(load.window_ms)
    )
}

fn device_name(device: &cairn_common::executor_protocol::VolumeDevice) -> String {
    match &device.model {
        Some(model) => format!("{} ({model})", device.name),
        None => device.name.clone(),
    }
}

fn device_line(
    device: Option<&cairn_common::executor_protocol::VolumeDevice>,
    io: &Measurement<cairn_common::executor_protocol::IoPressure>,
    captured: u64,
) -> String {
    let Some(device) = device else {
        return "- Device: unmeasured — the build volume's block device was not resolved (off Linux, or an unreadable mount table); its write instrument cannot engage\n".to_string();
    };
    let rotation = match device.rotational {
        Some(true) => "rotational",
        Some(false) => "non-rotational",
        None => "rotation unknown",
    };
    let identity = [
        Some(device.name.clone()),
        device.model.clone(),
        Some(device.transport.label().to_string()),
        Some(rotation.to_string()),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    let load = match io
        .value()
        .and_then(|pressure| pressure.build_device.as_ref())
    {
        Some(load) => format!(
            "{}, measured {}",
            device_load_text(load),
            age(io.age_ms(captured))
        ),
        None => "load not yet measured".to_string(),
    };
    format!("- Device: {identity}; {load}\n")
}

const WRITE_SATURATION_RECOMMENDATION_WINDOW_MS: u64 = 24 * 60 * 60 * 1_000;

struct WriteSaturationRecommendation {
    flag: String,
    text: String,
}

fn write_saturation_recommendation(
    health: &cairn_common::executor_protocol::ExecutorHealthSnapshot,
    captured: u64,
) -> Option<WriteSaturationRecommendation> {
    use cairn_common::executor_protocol::StoragePressureCause;
    let device = health.disk.device.as_ref()?;
    if device.rotational != Some(false) {
        return None;
    }
    let recently = health
        .host
        .disk_write_arms
        .last_pressured_unix_ms
        .is_some_and(|at| captured.saturating_sub(at) <= WRITE_SATURATION_RECOMMENDATION_WINDOW_MS);
    let cause = health
        .disk
        .pressure
        .as_ref()
        .map(|pass| &pass.cause)
        .filter(|cause| matches!(cause, StoragePressureCause::WriteSaturation { .. }));
    if !recently && cause.is_none() {
        return None;
    }
    let volume = health
        .machine
        .build_volume
        .as_ref()
        .and_then(|volume| volume.value())
        .or_else(|| health.machine.volume.value());
    let full = volume.and_then(percent_full);
    let live = health
        .host
        .io_pressure
        .value()
        .and_then(|pressure| pressure.build_device.clone());
    let (busy, rate) = match (&live, cause) {
        (Some(load), _) if load.busy_permille > 0 => {
            (Some(load.busy_permille), Some(load.write_bytes_per_sec))
        }
        (
            _,
            Some(StoragePressureCause::WriteSaturation {
                busy_permille,
                write_bytes_per_sec,
                ..
            }),
        ) => (*busy_permille, *write_bytes_per_sec),
        _ => (None, None),
    };
    let load = match (rate, busy) {
        (Some(rate), Some(busy)) => format!(
            " ({} MB/s sustained at {}% busy)",
            rate / 1_000_000,
            busy / 10
        ),
        _ => String::new(),
    };
    let fullness = full
        .map(|full| format!(" at {full}% full"))
        .unwrap_or_default();
    Some(WriteSaturationRecommendation {
        flag: match full {
            Some(full) => format!("{}, {full}% full", device.name),
            None => device.name.clone(),
        },
        text: format!(
            "the build volume {} {} write-saturated{fullness}{load}. Consumer drives with a shrinking SLC cache (QLC) collapse like this near full: keep this volume under about 80% full, or move the build root to a TLC or enterprise device.",
            device_name(device),
            if health
                .host
                .stall(StallInstrument::DiskWrite)
                .holds(captured)
            {
                "is"
            } else {
                "was recently"
            },
        ),
    })
}

fn build_root_line(
    report: &cairn_common::executor_protocol::BuildVolumeReport,
    volume: Option<&Measurement<cairn_common::executor_protocol::MachineVolume>>,
    captured: u64,
    verdict: &str,
) -> String {
    use cairn_common::executor_protocol::BuildVolumeState;
    let since = age(captured.saturating_sub(report.since_unix_ms));
    match &report.state {
        BuildVolumeState::Present { mount_point } => {
            let free = volume.map_or_else(
                || "free space not reported".to_string(),
                |volume| {
                    reading(volume, captured, |volume| {
                        format!(
                            "{} free of {}, {}",
                            bytes(volume.free_bytes),
                            bytes(volume.total_bytes),
                            inode_text(volume)
                        )
                    })
                },
            );
            let returned = if report.readopted_cells > 0 {
                format!(
                    "; {} held cells adopted again when it last returned",
                    report.readopted_cells
                )
            } else {
                String::new()
            };
            format!(
                "- Build root: {} — present on volume {}: {free} — {verdict}{returned}\n",
                report.root,
                mount_point
                    .as_deref()
                    .unwrap_or("(mount point not reported)"),
            )
        }
        BuildVolumeState::Absent { reason } => format!(
            "- Build root: {} — ABSENT for {since}: {reason}; this machine accepts no work that needs a cell until it returns; {} cells suspended\n",
            report.root,
            report.suspended_cells.len(),
        ),
    }
}

fn external_cache_breakdown(caches: &ExternalCacheBreakdown) -> String {
    let parts = [
        ("catalog staging", caches.catalog_staging_bytes),
        ("catalog generations", caches.catalog_generations_bytes),
        ("dev targets", caches.dev_targets_bytes),
        ("CI targets", caches.ci_targets_bytes),
        ("asset cache", caches.asset_cache_bytes),
        ("sccache", caches.sccache_bytes),
    ]
    .into_iter()
    .filter(|(_, size)| *size > 0)
    .map(|(name, size)| format!("{name} {}", bytes(size)))
    .collect::<Vec<_>>();
    if parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", parts.join(", "))
    }
}

const NODE_STORAGE_LISTED: usize = 12;

const NODE_CLEANUP_TARGET_MS: u64 = 24 * 60 * 60 * 1000;

fn render_node_storage(
    out: &mut String,
    on: &str,
    nodes: Option<&[cairn_common::executor_protocol::NodeStorageUsage]>,
    captured: u64,
) {
    let Some(nodes) = nodes.filter(|nodes| !nodes.is_empty()) else {
        return;
    };
    let sum = |pick: fn(&cairn_common::executor_protocol::NodeStorageUsage) -> Option<u64>| {
        nodes
            .iter()
            .filter_map(pick)
            .fold(0_u64, u64::saturating_add)
    };
    let unmeasured = nodes
        .iter()
        .filter(|node| node.scratch_bytes.is_none() || node.cache_bytes.is_none())
        .count();
    out.push_str(&format!(
        "- Node storage{on} (logical bytes): {} node{} · scratch {} · node caches {}{}\n",
        nodes.len(),
        if nodes.len() == 1 { "" } else { "s" },
        bytes(sum(|node| node.scratch_bytes)),
        bytes(sum(|node| node.cache_bytes)),
        if unmeasured > 0 {
            format!(" · {unmeasured} not yet measured")
        } else {
            String::new()
        },
    ));
    let mut listed: Vec<_> = nodes.iter().collect();
    listed.sort_by_key(|node| {
        std::cmp::Reverse(
            node.scratch_bytes
                .unwrap_or(0)
                .saturating_add(node.cache_bytes.unwrap_or(0)),
        )
    });
    for node in listed.iter().take(NODE_STORAGE_LISTED) {
        out.push_str(&format!("  - {}\n", node_storage_line(node, captured)));
    }
    if nodes.len() > NODE_STORAGE_LISTED {
        out.push_str(&format!(
            "  - and {} more\n",
            nodes.len() - NODE_STORAGE_LISTED
        ));
    }
}

fn render_standing_memory(executor: &ExecutorInspection) -> String {
    let health = &executor.health;
    let capabilities = &executor.health.advertisement.capabilities;
    let raw = health.memory_record.standing_bytes;
    let standing = executor
        .shared_host_memory
        .as_ref()
        .and_then(|shared| shared.effective_standing_bytes)
        .or(raw);
    let capacity = health.machine.memory.value().map(|memory| {
        cairn_fleet::placement_facts::single_process_capacity(
            memory.total_bytes,
            standing,
            capabilities.memory_budget_bytes,
            capabilities
                .service_bounds
                .and_then(|bounds| bounds.memory_max_bytes),
        )
    });
    let mut out = format!(
        "- One process can have: {} (including the executor service bound)\n",
        capacity
            .map(bytes)
            .unwrap_or_else(|| "an unknown amount".into())
    );
    if let Some(shared) = &executor.shared_host_memory {
        out.push_str(&format!("- Effective standing memory: {}; shared group `{}`; hourly coverage {}; newest grouped sample {}\n",
            standing.map(bytes).unwrap_or_else(|| "unavailable".into()), shared.group_id,
            duration_words(shared.coverage_ms),
            shared.newest_sample_age_ms.map(|age| format!("{} ago", duration_words(age)))
                .unwrap_or_else(|| "not yet collected".into())));
        let members = shared
            .member_executor_ids
            .iter()
            .map(|id| {
                let name = shared.member_names.get(id).unwrap_or(id);
                format!("[{name}](cairn://executors/{name})")
            })
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
            "  - Participating executors: {members}\n  - Reconciliation basis: {} (sampled, not an atomic ownership census)\n",
            shared.basis
        ));
        if let Some(reason) = &shared.fallback_reason {
            out.push_str(&format!("  - Conservative fallback: {reason}. Raw account-local standing applies and may be raised by a measured gap peak. Shared commitments can hold new work independently.\n"));
        }
    }
    match (raw, &executor.shared_host_memory) {
        (Some(raw), Some(_)) => out.push_str(&format!(
            "- Standing memory use (raw account-local): {} over {}; may include sibling Cairn work\n",
            bytes(raw),
            duration_words(health.memory_record.standing_window_ms)
        )),
        (Some(raw), None) => out.push_str(&format!(
            "- Standing memory use: {} (the most over the last {} that was neither Cairn's work nor the executor)\n",
            bytes(raw),
            duration_words(health.memory_record.standing_window_ms)
        )),
        (None, _) => {}
    }
    out
}

#[cfg(test)]
mod shared_standing_tests {
    use super::*;
    use cairn_common::executor_protocol::{MachineMemory, SharedHostMemory};
    use cairn_common::wire_vocabulary::{Measurement, ServiceBounds};
    #[test]
    fn rendered_effective_standing_uses_the_placement_capacity_and_bound() {
        const GIB: u64 = 1 << 30;
        let mut executor = super::tests::inspection("publisher", false);
        executor.health.machine.memory = Measurement::measured(
            1,
            MachineMemory {
                total_bytes: 128 * GIB,
                available_bytes: 100 * GIB,
            },
        );
        executor.health.memory_record.standing_bytes = Some(110 * GIB);
        executor.health.advertisement.capabilities.service_bounds = Some(ServiceBounds {
            memory_max_bytes: Some(64 * GIB),
            ..Default::default()
        });
        executor.shared_host_memory = Some(SharedHostMemory {
            group_id: "host".into(),
            member_executor_ids: vec!["general-id".into(), "publisher-id".into()],
            member_names: std::collections::BTreeMap::from([
                ("general-id".into(), "general".into()),
                ("publisher-id".into(), "publisher".into()),
            ]),
            effective_standing_bytes: Some(10 * GIB),
            coverage_ms: 3_600_000,
            newest_sample_age_ms: Some(20),
            basis: "private anonymous sampled".into(),
            fallback_reason: None,
        });
        let rendered = render_standing_memory(&executor);
        let capacity = cairn_fleet::placement_facts::single_process_capacity(
            128 * GIB,
            Some(10 * GIB),
            None,
            Some(64 * GIB),
        );
        assert!(
            rendered.contains(&format!("One process can have: {}", bytes(capacity))),
            "{rendered}"
        );
        assert!(rendered.contains("110.0 GiB"), "{rendered}");
        assert!(
            rendered.contains("[general](cairn://executors/general)"),
            "{rendered}"
        );
        assert!(
            rendered.contains("may include sibling Cairn work"),
            "{rendered}"
        );
        let shared = executor.shared_host_memory.as_mut().unwrap();
        shared.effective_standing_bytes = Some(110 * GIB);
        shared.fallback_reason = Some("member disconnected".into());
        let rendered = render_standing_memory(&executor);
        assert!(rendered.contains("member disconnected"), "{rendered}");
        assert!(rendered.contains(&bytes(18 * GIB)), "{rendered}");
        for platform in ["macos", "windows"] {
            let reason = format!(
                "member publisher-id uses {platform}; the shared-memory collector is Linux-only"
            );
            executor
                .shared_host_memory
                .as_mut()
                .unwrap()
                .fallback_reason = Some(reason.clone());
            let rendered = render_standing_memory(&executor);
            assert!(rendered.contains(&reason), "{rendered}");
        }
    }

    #[test]
    fn ungrouped_standing_keeps_its_meaning_without_a_sibling_clause() {
        const GIB: u64 = 1 << 30;
        let mut executor = super::tests::inspection("solo", false);
        executor.health.machine.memory = Measurement::measured(
            1,
            MachineMemory {
                total_bytes: 64 * GIB,
                available_bytes: 40 * GIB,
            },
        );
        executor.health.memory_record.standing_bytes = Some(12 * GIB);
        executor.shared_host_memory = None;
        let rendered = render_standing_memory(&executor);
        assert!(
            rendered.contains(&format!("One process can have: {}", bytes(52 * GIB))),
            "{rendered}"
        );
        assert!(
            rendered.contains("12.0 GiB (the most over the last"),
            "{rendered}"
        );
        assert!(
            rendered.contains("neither Cairn's work nor the executor"),
            "{rendered}"
        );
        assert!(!rendered.contains("sibling"), "{rendered}");
    }
}

fn node_storage_line(
    node: &cairn_common::executor_protocol::NodeStorageUsage,
    captured: u64,
) -> String {
    let measured = |value: Option<u64>| value.map_or_else(|| "not yet measured".into(), bytes);
    let owner = if node.owner_uri.is_empty() {
        format!("scratch {} (owner not recorded)", node.scratch_id)
    } else {
        node.owner_uri.clone()
    };
    let mut parts = vec![
        format!("scratch {}", measured(node.scratch_bytes)),
        format!("cache {}", measured(node.cache_bytes)),
    ];
    if node.dirty {
        parts.push("scratch holds writes not yet sent to the runner".into());
    }
    if node.holds > 0 {
        parts.push(format!(
            "held by {} live process{}",
            node.holds,
            if node.holds == 1 { "" } else { "es" }
        ));
    }
    if let Some(closed) = node.close_requested_at_unix_ms {
        let waited = captured.saturating_sub(closed);
        parts.push(format!(
            "node closed {}; deletion pending{}",
            age(waited),
            if waited > NODE_CLEANUP_TARGET_MS {
                ", past its 24 h cleanup target and still retried"
            } else {
                ""
            }
        ));
    }
    format!("{owner}: {}", parts.join(" · "))
}

fn render_holdings(
    out: &mut String,
    on: &str,
    accounting_reading: &Measurement<cairn_common::executor_protocol::DiskAccounting>,
    volume_reading: &Measurement<cairn_common::executor_protocol::MachineVolume>,
    restored: Option<&cairn_common::executor_protocol::RestoredHoldings>,
    former_roots_reported: bool,
    captured: u64,
) {
    let aggregate_former_root = |former_build_root_bytes| {
        if former_roots_reported {
            String::new()
        } else {
            former_build_root_line(former_build_root_bytes)
        }
    };
    let on = if on.is_empty() {
        String::new()
    } else {
        format!(" {on}")
    };
    match accounting_reading.value() {
        Some(accounting) => {
            let categories = &accounting.categories;
            let other_top = if accounting.other_top.is_empty() {
                String::new()
            } else {
                format!(
                    " ({})",
                    accounting
                        .other_top
                        .iter()
                        .map(|entry| format!("{} {}", entry.path, bytes(entry.bytes)))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let retired_homes = if categories.retired_homes_bytes > 0 {
                format!(
                    " · retired executor homes {}",
                    bytes(categories.retired_homes_bytes)
                )
            } else {
                String::new()
            };
            let external_caches = external_cache_breakdown(&categories.external_caches);
            let discards = if categories.discards_bytes > 0 {
                format!(
                    " · discards pending deletion {}",
                    bytes(categories.discards_bytes)
                )
            } else {
                String::new()
            };
            out.push_str(&format!(
                "- Cairn holds{on} {} (logical bytes, accounting {}): live cells {} · external caches {}{external_caches} · quarantines {}{discards} · managed objects {} · warm caches {} · other {}{other_top}{retired_homes}\n",
                bytes(accounting.used_bytes),
                age(captured.saturating_sub(accounting_reading.measured_at_unix_ms)),
                bytes(categories.live_cells_bytes),
                bytes(categories.external_managed_caches_bytes),
                bytes(categories.quarantines_bytes),
                bytes(categories.managed_objects_bytes),
                bytes(categories.warm_caches_bytes),
                bytes(categories.temporary_other_bytes),
            ));
            out.push_str(&aggregate_former_root(categories.former_build_root_bytes));
            render_node_storage(out, &on, accounting.nodes.as_deref(), captured);
            render_unreclaimable(
                out,
                &accounting.unreclaimable,
                accounting.unreclaimable_truncated,
                captured,
            );
            for home in &accounting.retired_homes {
                out.push_str(&retired_home_line(home));
            }
            if accounting.is_partial() {
                out.push_str("- Accounting skipped:\n");
                for entry in &accounting.skipped {
                    out.push_str(&format!(
                        "  - `{}` ({:?}, {:?})\n",
                        entry.path, entry.operation, entry.reason
                    ));
                }
                let unlisted = accounting
                    .skipped_count()
                    .saturating_sub(accounting.skipped.len());
                if unlisted > 0 {
                    out.push_str(&format!("  - and {unlisted} more not listed\n"));
                }
            }
            if let Some(volume) = volume_reading.value() {
                // WHY: Unaccounted, never "not Cairn's": the walk covers what Cairn manages, and
                // Cairn's processes write outside it too.
                if accounting.is_partial() {
                    out.push_str(&format!(
                        "- Outside Cairn's accounting: not inferred — accounting is partial ({} entries skipped)\n",
                        accounting.skipped_count()
                    ));
                } else {
                    let used = volume.total_bytes.saturating_sub(volume.free_bytes);
                    out.push_str(&format!(
                        "- Outside Cairn's accounting (inferred: volume used minus Cairn's accounting): ~{} of the volume's {} used. Not necessarily another owner's: the walk does not count an earlier executor installation's home, deleted files a running process still holds open, toolchain and package caches Cairn does not manage, system temporary directories, or filesystem snapshots\n",
                        bytes(used.saturating_sub(accounting.used_bytes)),
                        bytes(used)
                    ));
                }
            }
        }
        None => {
            out.push_str(&format!(
                "- Cairn holds{on}: {}\n",
                reading(accounting_reading, captured, |_| String::new())
            ));
            if let Some(restored) = restored {
                let other_top = restored
                    .other_top
                    .iter()
                    .map(|entry| format!("{} {}", entry.path, bytes(entry.bytes)))
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(
                    "- As of the last walk (restored), {}: {}largest other {}\n",
                    age(captured.saturating_sub(restored.measured_at_unix_ms)),
                    if restored.quarantines_bytes == 0 {
                        String::new()
                    } else {
                        format!("quarantines {}; ", bytes(restored.quarantines_bytes))
                    },
                    if other_top.is_empty() {
                        "none".to_string()
                    } else {
                        other_top
                    },
                ));
                out.push_str(&aggregate_former_root(restored.former_build_root_bytes));
                render_unreclaimable(out, &restored.unreclaimable, 0, captured);
            }
        }
    }
}

fn former_build_root_line(former_build_root_bytes: u64) -> String {
    if former_build_root_bytes == 0 {
        return String::new();
    }
    format!(
        "- Former build root: {} under the home (its build-slots, managed-objects, dependency-catalog and tool-cache, left when the build root moved), reclaimed by retirement (cairn/6762), not by the storage ladder\n",
        bytes(former_build_root_bytes)
    )
}

fn render_former_build_roots(
    out: &mut String,
    roots: &[cairn_common::executor_protocol::FormerBuildRootReport],
    captured: u64,
) {
    use cairn_common::executor_protocol::FormerBuildRootState;
    for root in roots {
        let name = if root.home {
            format!("{} (the home; its machine authority stays)", root.root)
        } else {
            root.root.clone()
        };
        let amount = match root.measured_at_unix_ms {
            None => "not yet measured".to_string(),
            Some(at) => {
                let held = &root.bytes;
                let parts = [
                    ("cells", held.cells_bytes),
                    ("forensic holds", held.quarantines_bytes),
                    ("catalog", held.catalog_bytes),
                    ("tool cache", held.tool_cache_bytes),
                    ("managed objects", held.managed_objects_bytes),
                    ("warm caches", held.warm_caches_bytes),
                    ("external caches", held.external_caches_bytes),
                ]
                .into_iter()
                .filter(|(_, size)| *size > 0)
                .map(|(what, size)| format!("{what} {}", bytes(size)))
                .collect::<Vec<_>>();
                format!(
                    "{}{} awaiting retirement{} (measured {}{})",
                    if root.measurement_complete {
                        ""
                    } else {
                        "at least "
                    },
                    bytes(held.total()),
                    if parts.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", parts.join(", "))
                    },
                    age(captured.saturating_sub(at)),
                    if root.last_pass_at_unix_ms.is_some_and(|pass| pass > at) {
                        ", last known"
                    } else {
                        ""
                    },
                )
            }
        };
        let state = match root.state {
            FormerBuildRootState::Pending => {
                "retirement begins with the next storage sweep".to_string()
            }
            FormerBuildRootState::Retiring => "retiring".to_string(),
            FormerBuildRootState::Held => match root.held_until_unix_ms {
                Some(until) if until > captured => format!(
                    "held as forensic evidence for {} more",
                    span(until - captured)
                ),
                _ => "held; its window has ended and the next sweep removes it".to_string(),
            },
            FormerBuildRootState::Occupied => {
                "occupied; deferred, and retried each sweep".to_string()
            }
            FormerBuildRootState::Unavailable => {
                "unavailable; nothing under it is touched until it is reachable as itself"
                    .to_string()
            }
            FormerBuildRootState::Retrying => "retrying".to_string(),
            FormerBuildRootState::Unknown => "in a state this runner does not know".to_string(),
        };
        let detail = root
            .detail
            .as_deref()
            .map_or_else(String::new, |detail| format!(" ({detail})"));
        let reclaimed = if root.reclaimed_bytes > 0 {
            format!(" · {} reclaimed so far", bytes(root.reclaimed_bytes))
        } else {
            String::new()
        };
        out.push_str(&format!(
            "- Former build root {name}: {amount}; {state}{detail}{reclaimed}. Reclaimed by retirement (cairn/6762), not by the storage ladder\n"
        ));
    }
    if roots.iter().any(|root| !root.home) {
        out.push_str("  - A separate former root on a volume other than the home's or the build root's, or any separate former root on Windows, is counted on its line above only: its bytes are in no volume's Cairn total, so those totals are not the whole of what retirement still holds\n");
    }
}

fn render_unreclaimable(
    out: &mut String,
    holdings: &[cairn_common::executor_protocol::UnreclaimableHolding],
    truncated: usize,
    captured: u64,
) {
    if holdings.is_empty() {
        return;
    }
    let total = holdings
        .iter()
        .fold(0_u64, |sum, holding| sum.saturating_add(holding.bytes));
    out.push_str(&format!(
        "- Unreclaimable holdings: {} ({}; no retention rule reaches these bytes)\n",
        holdings.len() + truncated,
        bytes(total),
    ));
    for holding in holdings {
        let written = holding.newest_modified_unix_ms.map_or_else(
            || "last written unknown".to_string(),
            |at| format!("last written {}", age(captured.saturating_sub(at))),
        );
        let owner = holding
            .owner
            .as_deref()
            .map_or_else(String::new, |owner| format!(", owner {owner}"));
        let issue = holding
            .issue
            .as_deref()
            .map_or_else(String::new, |issue| format!(", rule owed by {issue}"));
        out.push_str(&format!(
            "  - `{}`: {}, {written}, {}{owner}{issue}\n",
            holding.path,
            bytes(holding.bytes),
            holding.reason.label(),
        ));
    }
    if truncated > 0 {
        out.push_str(&format!("  - and {truncated} more not listed\n"));
    }
}

pub(crate) fn render_runner_scratch(
    report: &cairn_core::scratch::residences::Report,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_core::scratch::residences::{
        Footprint, Owner, UNOWNED_QUIET_OUTSIDE_PRESSURE, UNOWNED_SIZE_FLOOR,
    };
    let stamp = |unix_ms: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(unix_ms as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let footprint_text = |footprint: &Footprint| {
        format!(
            "{}, frees at least {}",
            bytes(footprint.logical_bytes),
            bytes(footprint.exclusive_bytes)
        )
    };
    let mut out = String::from(
        "## Runner scratch\n- `scratch/` in the runner's Cairn home: each job's residence (its agent's working directory, removed when its node ends) and anything else agents made beside one. A node's `$TMPDIR` is its node scratch replica, counted under Storage\n",
    );
    match &report.census {
        None => out.push_str("- Not measured yet: the first maintenance pass has not finished\n"),
        Some(census) => {
            let mut live = (0_usize, 0_u64, 0_u64);
            let mut ended = 0_usize;
            let mut unowned = (0_usize, 0_u64, 0_u64);
            for entry in &census.entries {
                let footprint = entry.footprint.unwrap_or_default();
                let tally = match entry.owner {
                    Owner::Live { .. } => &mut live,
                    Owner::Unowned => &mut unowned,
                    Owner::Ended { .. } => {
                        ended += 1;
                        continue;
                    }
                };
                tally.0 += 1;
                tally.1 = tally.1.saturating_add(footprint.logical_bytes);
                tally.2 = tally.2.saturating_add(footprint.exclusive_bytes);
            }
            out.push_str(&format!(
                "- Measured {}: {} live ({}, frees at least {}) · {} unowned ({}, frees at least {}) · {} ended awaiting removal\n",
                age(captured_at_unix_ms.saturating_sub(census.measured_at_unix_ms)),
                live.0,
                bytes(live.1),
                bytes(live.2),
                unowned.0,
                bytes(unowned.1),
                bytes(unowned.2),
                ended,
            ));
            let largest = |wanted: fn(&Owner) -> bool| {
                let mut entries = census
                    .entries
                    .iter()
                    .filter(|entry| wanted(&entry.owner) && entry.footprint.is_some())
                    .collect::<Vec<_>>();
                entries.sort_by(|a, b| {
                    let (a, b) = (a.footprint.unwrap(), b.footprint.unwrap());
                    b.exclusive_bytes
                        .cmp(&a.exclusive_bytes)
                        .then(b.logical_bytes.cmp(&a.logical_bytes))
                });
                entries.truncate(5);
                entries
            };
            let unowned_largest = largest(|owner| matches!(owner, Owner::Unowned));
            if !unowned_largest.is_empty() {
                out.push_str(&format!(
                    "- Unowned, reclaimed once nothing has been written for seven days, and sooner under disk pressure (largest first, after 24h; 1h at the critical line); one freeing under {} is never taken:\n",
                    bytes(UNOWNED_SIZE_FLOOR)
                ));
                for entry in unowned_largest {
                    let footprint = entry.footprint.unwrap_or_default();
                    let due = footprint
                        .newest_write_unix_ms
                        .saturating_add(UNOWNED_QUIET_OUTSIDE_PRESSURE.as_millis() as u64);
                    let due = if footprint.exclusive_bytes < UNOWNED_SIZE_FLOOR {
                        "never taken: frees under the size floor".to_string()
                    } else if due <= captured_at_unix_ms {
                        "due at the next measuring pass".to_string()
                    } else {
                        format!("due {}", stamp(due))
                    };
                    out.push_str(&format!(
                        "  - `{}`: {}, last written {} ({}), {due}\n",
                        entry.name,
                        footprint_text(&footprint),
                        age(captured_at_unix_ms.saturating_sub(footprint.newest_write_unix_ms)),
                        stamp(footprint.newest_write_unix_ms),
                    ));
                }
            }
            let live_largest = largest(|owner| matches!(owner, Owner::Live { .. }));
            if !live_largest.is_empty() {
                out.push_str("- Largest live, never taken:\n");
                for entry in live_largest {
                    out.push_str(&format!(
                        "  - `{}`: {}\n",
                        entry.name,
                        footprint_text(&entry.footprint.unwrap_or_default())
                    ));
                }
            }
        }
    }
    if !report.removals.is_empty() {
        out.push_str("- Removed as their node ended, newest last:\n");
        for removal in report.removals.iter().rev().take(5).rev() {
            out.push_str(&format!(
                "  - `{}` {}: {}, {}\n",
                removal.name,
                age(captured_at_unix_ms.saturating_sub(removal.at_unix_ms)),
                footprint_text(&removal.footprint),
                removal.why
            ));
        }
    }
    if !report.quiet_removals.is_empty() {
        let tally = &report.quiet_reclaimed;
        out.push_str(&format!(
            "- Reclaimed after seven quiet days, newest last ({} since the runner started: {}, frees at least {}):\n",
            tally.count,
            bytes(tally.logical_bytes),
            bytes(tally.exclusive_bytes),
        ));
        for removal in report.quiet_removals.iter().rev().take(5).rev() {
            out.push_str(&format!(
                "  - `{}` removed {}: {}, last written {}\n",
                removal.name,
                stamp(removal.at_unix_ms),
                footprint_text(&removal.footprint),
                stamp(removal.footprint.newest_write_unix_ms),
            ));
        }
    }
    if let Some(pass) = &report.pressure {
        out.push_str(&format!(
            "- Last pressure pass {}: band {:?}, asked {}, credited {} from {} unowned entr{}; free {} → {}; kept {} live ({}), {} unowned written inside the quiet floor ({}) and {} unowned freeing under {} each ({})\n",
            age(captured_at_unix_ms.saturating_sub(pass.at_unix_ms)),
            pass.band,
            bytes(pass.asked_bytes),
            bytes(pass.credited_bytes),
            pass.removed.len(),
            if pass.removed.len() == 1 { "y" } else { "ies" },
            bytes(pass.free_bytes_before),
            bytes(pass.free_bytes_after),
            pass.kept_live.count,
            bytes(pass.kept_live.logical_bytes),
            pass.kept_quiet.count,
            bytes(pass.kept_quiet.logical_bytes),
            pass.kept_small.count,
            bytes(UNOWNED_SIZE_FLOOR),
            bytes(pass.kept_small.logical_bytes),
        ));
        for removal in &pass.removed {
            out.push_str(&format!(
                "  - Took `{}`: {}\n",
                removal.name,
                footprint_text(&removal.footprint)
            ));
        }
    }
    out
}

pub(crate) fn render_pending_build_root(
    configured: Option<&std::path::Path>,
    in_effect: Option<&str>,
) -> String {
    let configured = configured.map(|path| path.to_string_lossy().into_owned());
    if configured.as_deref() == in_effect {
        return String::new();
    }
    format!(
        "- Build root change pending: configured {}, in effect {} until the runner restarts\n",
        configured.as_deref().unwrap_or("the home"),
        in_effect.unwrap_or("the home"),
    )
}

fn retired_home_line(home: &RetiredHomeAccounting) -> String {
    let at = |unix_ms: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(unix_ms as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let what = match &home.state {
        RetiredHomeState::Reclaiming => format!("{}, reclaiming", bytes(home.bytes)),
        RetiredHomeState::Held {
            pids,
            unknown,
            detail,
        } => {
            let who = if *unknown {
                "left in place: whether a process uses it could not be determined".to_string()
            } else {
                match pids.as_slice() {
                    [] => "left in place: held by a live process".to_string(),
                    [pid] => format!("held by 1 process (pid {pid})"),
                    pids => format!(
                        "held by {} processes (pids {})",
                        pids.len(),
                        pids.iter()
                            .map(u32::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                }
            };
            let detail = detail
                .as_deref()
                .map(|detail| format!(" — {detail}"))
                .unwrap_or_default();
            format!(
                "{}, {who}; reclaimed once it is released{detail}",
                bytes(home.bytes)
            )
        }
        RetiredHomeState::RetainedRunnerState {
            bytes_freed,
            at_unix_ms,
        } => format!(
            "reclaimed {} at {}; {} retained: runner state (cairn.db), the operator's to remove",
            bytes(*bytes_freed),
            at(*at_unix_ms),
            bytes(home.bytes)
        ),
        RetiredHomeState::Refused { reason } => {
            format!("{}, left alone: {reason}", bytes(home.bytes))
        }
        RetiredHomeState::Reclaimed {
            bytes_freed,
            at_unix_ms,
        } => format!("reclaimed {} at {}", bytes(*bytes_freed), at(*at_unix_ms)),
    };
    format!(
        "- Retired executor home {} (retired {}): {what}\n",
        home.path,
        at(home.retired_at_unix_ms)
    )
}

fn lane_floor_line(executor: &ExecutorInspection) -> Option<String> {
    let disk = &executor.health.disk;
    let lane = disk.lane_disk_floor?;
    let machine = &executor.health.machine;
    let free = match &machine.build_volume {
        Some(build) => build.value(),
        None => machine.volume.value(),
    }
    .map(|volume| volume.free_bytes)
    .filter(|free| *free < lane.floor_bytes)?;
    let pass = match disk.pressure.as_ref() {
        None => "no pass has run".to_string(),
        Some(pressure) => format!(
            "the last pass, {}, was {:?}",
            age(executor
                .captured_at_unix_ms
                .saturating_sub(pressure.at_unix_ms)),
            pressure.outcome
        ),
    };
    let band = if free > lane.pressure_line_bytes {
        format!(
            " and above the {} pressure line, so only idle build output is reclaimed for it",
            bytes(lane.pressure_line_bytes)
        )
    } else {
        String::new()
    };
    Some(format!(
        "- Lane floor: free {} is below the {} a {} lane needs{band}; {pass}\n",
        bytes(free),
        bytes(lane.floor_bytes),
        lane.command_class.as_str(),
    ))
}

fn render_storage_pressure(executor: &ExecutorInspection) -> String {
    let disk = &executor.health.disk;
    let captured = executor.captured_at_unix_ms;
    let mut out = lane_floor_line(executor).unwrap_or_default();
    match disk.pressure.as_ref() {
        Some(pressure) => {
            let by_rung = |rung: StorageReclaimRung| {
                pressure
                    .reclaimed_by_rung
                    .iter()
                    .find(|entry| entry.rung == rung)
                    .copied()
                    .unwrap_or(StorageRungReclaim {
                        rung,
                        bytes: 0,
                        count: 0,
                    })
            };
            let total = pressure
                .reclaimed_by_rung
                .iter()
                .fold(0_u64, |sum, entry| sum.saturating_add(entry.bytes));
            let retired = by_rung(StorageReclaimRung::RetiredCells);
            let retired_homes = by_rung(StorageReclaimRung::RetiredHomes);
            if executor.health.role == MachineRole::ServicesOnly {
                let gave = [
                    ("retired executor homes", StorageReclaimRung::RetiredHomes),
                    ("retired trees", StorageReclaimRung::RetiredTrees),
                    ("catalog staging", StorageReclaimRung::CatalogStaging),
                    ("managed caches", StorageReclaimRung::ManagedCaches),
                    ("quarantine targets", StorageReclaimRung::QuarantineTargets),
                    ("resident scratch", StorageReclaimRung::IdleCellScratch),
                    ("idle targets", StorageReclaimRung::IdleTargets),
                    ("retired cells", StorageReclaimRung::RetiredCells),
                ]
                .into_iter()
                .map(|(label, rung)| (label, by_rung(rung).bytes))
                .filter(|(_, size)| *size > 0)
                .map(|(label, size)| format!("{label} {}", bytes(size)))
                .collect::<Vec<_>>();
                out.push_str(&format!(
                    "- Last pressure pass {}: band {:?}, asked {}, reclaimed {}{} — {:?}\n",
                    age(captured.saturating_sub(pressure.at_unix_ms)),
                    pressure.band,
                    bytes(pressure.target_bytes),
                    bytes(total),
                    if gave.is_empty() {
                        String::new()
                    } else {
                        format!(" ({})", gave.join(" · "))
                    },
                    pressure.outcome,
                ));
            } else {
                out.push_str(&format!(
                "- Last pressure pass {}: band {:?}, asked {}, reclaimed {} ({}retired trees {} · catalog staging {} · managed caches {} · quarantine targets {} · idle cell scratch {} · idle targets {} · {} cells retired {}) — {:?}{}\n",
                age(captured.saturating_sub(pressure.at_unix_ms)),
                pressure.band,
                bytes(pressure.target_bytes),
                bytes(total),
                if retired_homes.bytes > 0 {
                    format!("retired executor homes {} · ", bytes(retired_homes.bytes))
                } else {
                    String::new()
                },
                bytes(by_rung(StorageReclaimRung::RetiredTrees).bytes),
                bytes(by_rung(StorageReclaimRung::CatalogStaging).bytes),
                bytes(by_rung(StorageReclaimRung::ManagedCaches).bytes),
                bytes(by_rung(StorageReclaimRung::QuarantineTargets).bytes),
                bytes(by_rung(StorageReclaimRung::IdleCellScratch).bytes),
                bytes(by_rung(StorageReclaimRung::IdleTargets).bytes),
                retired.count,
                bytes(retired.bytes),
                pressure.outcome,
                pressure
                    .rearm_below_free_bytes
                    .map(|rearm| format!(
                        "; {} held by policy; next pressure pass when free < {}{} or after the housekeeping interval",
                        bytes(pressure.held_bytes),
                        bytes(rearm),
                        if leased_cells(pressure).is_some() {
                            ", when enough of the space in cells in use goes idle,"
                        } else {
                            ""
                        }
                    ))
                    .unwrap_or_default()
            ));
            }
            if let cairn_common::executor_protocol::StoragePressureCause::WriteSaturation {
                device,
                arm,
                busy_permille,
                write_bytes_per_sec,
                mean_write_ms,
                full_avg60_millis,
            } = &pressure.cause
            {
                let figures = [
                    full_avg60_millis
                        .map(|millis| format!("{:.1}% full avg60", f64::from(millis) / 10.0)),
                    busy_permille.map(|busy| format!("{}% busy", busy / 10)),
                    write_bytes_per_sec.map(|rate| format!("{} MB/s written", rate / 1_000_000)),
                    mean_write_ms.map(|mean| format!("mean write {}", refresh_duration(mean))),
                ]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(", ");
                out.push_str(&format!(
                    "- Pressure cause: the build volume {} is write-saturated ({} arm: {figures}); the pass reclaimed toward a fifth of the volume free, above the byte lines\n",
                    device_name(device),
                    arm.label(),
                ));
            }
            for withheld in &pressure.withheld {
                out.push_str(&format!("- Not reclaimed: {}\n", withheld_line(withheld)));
            }
            if let Some(lever) = next_action_line(pressure) {
                out.push_str(&lever);
            }
            for skip in &pressure.occupied_skips {
                out.push_str(&format!(
                    "- Skipped: `{}` {}\n",
                    skip.path,
                    occupied_skip_reason(skip)
                ));
            }
        }
        None if disk.pressure_free_bytes > 0 => {
            out.push_str("- Last pressure pass: none since this executor started\n")
        }
        None => {}
    }
    if !disk.quarantine_targets_stripped.is_empty() {
        out.push_str("- Quarantine build output stripped under pressure:\n");
        for strip in &disk.quarantine_targets_stripped {
            out.push_str(&format!(
                "  - `{}` {} {}{}\n",
                strip.path,
                bytes(strip.bytes),
                age(captured.saturating_sub(strip.at_unix_ms)),
                not_consulted_clause(strip)
            ));
        }
    }
    if let Some(lineage) = &disk.occupancy_lineage {
        out.push_str(&occupancy_lineage_line(lineage));
    }
    out
}

fn withheld_bytes(
    pressure: &StoragePressureReport,
    reason: StorageWithheldReason,
) -> Option<&StorageWithheld> {
    pressure
        .withheld
        .iter()
        .find(|withheld| withheld.reason == reason && (withheld.bytes > 0 || withheld.unmeasured))
}

fn leased_cells(pressure: &StoragePressureReport) -> Option<&StorageWithheld> {
    withheld_bytes(pressure, StorageWithheldReason::LeasedCells)
}

fn lower_bound(withheld: &StorageWithheld) -> String {
    if withheld.unmeasured {
        format!("at least {}", bytes(withheld.bytes))
    } else {
        bytes(withheld.bytes)
    }
}

fn next_action_line(pressure: &StoragePressureReport) -> Option<String> {
    if pressure.outcome != StoragePressureOutcome::Unrelieved {
        return None;
    }
    let caches =
        withheld_bytes(pressure, StorageWithheldReason::CachesOwnerRetained).map(|caches| {
            format!(
                "{} in external caches (CI targets, the asset cache, the sccache store)",
                lower_bound(caches)
            )
        });
    match (leased_cells(pressure), caches) {
        (Some(_), Some(caches)) => Some(format!(
            "- Next action: the operator can trim {caches}, which the executor never deletes; the executor also runs another pass early if enough of the space in cells in use goes idle\n"
        )),
        (Some(_), None) => Some(
            "- Next action: none for the operator here; the executor also runs another pass early if enough of the space in cells in use goes idle\n"
                .to_string(),
        ),
        (None, Some(caches)) => Some(format!(
            "- Next action: {caches} is the lever left; the executor never deletes them, so trimming them is the operator's\n"
        )),
        (None, None) => None,
    }
}

fn withheld_line(withheld: &StorageWithheld) -> String {
    let count = |one: &str, many: &str| {
        format!(
            "{} {}",
            withheld.count,
            if withheld.count == 1 { one } else { many }
        )
    };
    let size = if withheld.unmeasured {
        "an unmeasured amount".to_string()
    } else {
        bytes(withheld.bytes)
    };
    match withheld.reason {
        StorageWithheldReason::ForensicWindow => format!(
            "{size} in {} inside the forensic window; released when the window expires",
            count("quarantine", "quarantines")
        ),
        StorageWithheldReason::FencedCells => format!(
            "{size} in {} fenced behind processes from an ended epoch, which the executor will not signal because nothing proves it launched them; released when they exit, so ending them is the operator's (each cell's Quarantine line under Pool slots names them)",
            count("cell", "cells")
        ),
        StorageWithheldReason::LeasedCells => format!(
            "{} in {} in use when the pass reached build output; released when their work ends",
            lower_bound(withheld),
            count("cell", "cells")
        ),
        StorageWithheldReason::CachesInUse => format!(
            "{size} in {} in use (written in the last ten minutes, or held by a build, a reader, or a publication); released when that use ends",
            count("managed cache", "managed caches")
        ),
        StorageWithheldReason::CachesKept => format!(
            "{size} in {} the pass did not take (its ask was met first, or the pressure band's floor kept them); the critical band reaches below the floor",
            count("managed cache", "managed caches")
        ),
        StorageWithheldReason::CachesOwnerRetained => format!(
            "{size} in {} whose writers keep their own retention (CI targets, the asset cache, the sccache store), {}; the executor accounts them but never deletes them, so trimming them is their owner's or the operator's",
            count("managed cache root", "managed cache roots"),
            if withheld.unmeasured {
                "not yet sized by an accounting walk"
            } else {
                "as of the last accounting walk"
            }
        ),
    }
}

fn occupied_skip_reason(skip: &OccupiedTreeSkip) -> String {
    let who = |pid: u32| match (&skip.process, &skip.executable) {
        (Some(name), Some(executable)) => format!("pid {pid} ({name}, {executable})"),
        (Some(name), None) => format!("pid {pid} ({name})"),
        (None, Some(executable)) => format!("pid {pid} ({executable})"),
        (None, None) => format!("pid {pid}"),
    };
    let held = skip.held_path.as_deref().unwrap_or("inside it");
    match (skip.rule, skip.pid) {
        (Some(OccupancyRule::Cwd), Some(pid)) => format!(
            "occupied by {}: working directory inside it; released when it leaves or exits",
            who(pid)
        ),
        (Some(OccupancyRule::Executable), Some(pid)) => format!(
            "occupied by {}: running executable {held}; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::OpenFile), Some(pid)) => format!(
            "occupied by {}: open file {held}; released when it closes or exits",
            who(pid)
        ),
        (Some(OccupancyRule::WithheldInLineage), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and runs in the executor's own {}; released when it exits",
            who(pid),
            skip.container.as_deref().unwrap_or("lineage")
        ),
        (Some(OccupancyRule::WithheldContainerUnreadable), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and its lineage container could not be read; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::LineageUnknown), Some(pid)) => format!(
            "occupancy unknown: {} withholds its descriptors and the executor's own lineage could not be read; released when it exits or the executor can read its lineage",
            who(pid)
        ),
        (Some(OccupancyRule::ReadFailed), Some(pid)) => format!(
            "occupancy unknown: the holdings of {} could not be read; released when it exits",
            who(pid)
        ),
        (Some(OccupancyRule::ProcessTableUnreadable), _) => {
            "occupancy unknown: the process table could not be read; released when it can be"
                .into()
        }
        (Some(OccupancyRule::PlatformUnsupported), _) => {
            "occupancy unknown: this platform cannot say which processes hold files, so this rung never strips here"
                .into()
        }
        (None, Some(pid)) if !skip.unknown => format!("occupied by pid {pid}"),
        (None, Some(pid)) => format!("occupancy unknown: pid {pid}'s holdings could not be read"),
        _ => "occupancy unknown".into(),
    }
}

fn not_consulted_clause(strip: &QuarantineTargetStrip) -> String {
    if strip.withheld_outside_lineage.is_empty() {
        return String::new();
    }
    let named = strip
        .withheld_outside_lineage
        .iter()
        .map(|process| {
            let name = process
                .name
                .as_deref()
                .map(|name| format!(" {name}"))
                .unwrap_or_default();
            match &process.executable {
                Some(executable) => {
                    format!(
                        "pid {}{name} ({executable}, {})",
                        process.pid, process.container
                    )
                }
                None => format!("pid {}{name} ({})", process.pid, process.container),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let more = match strip.withheld_outside_lineage_truncated {
        0 => String::new(),
        more => format!(" and {more} more"),
    };
    format!(
        "; not consulted: {named}{more}, withheld by the kernel, and outside the executor's lineage or in another cell's command cgroup"
    )
}

fn occupancy_lineage_line(lineage: &OccupancyLineageReport) -> String {
    if let Some(why) = &lineage.unknown {
        return format!(
            "- Occupancy lineage: unknown ({why}); any process whose holdings the kernel withholds makes a quarantine's occupancy unknown\n"
        );
    }
    let earlier = lineage
        .containers
        .iter()
        .filter(|container| Some(*container) != lineage.current.as_ref())
        .map(String::as_str)
        .collect::<Vec<_>>();
    let current = lineage.current.as_deref().unwrap_or("unread");
    let earlier = if earlier.is_empty() {
        String::new()
    } else {
        format!("; earlier launches this boot: {}", earlier.join(", "))
    };
    format!(
        "- Occupancy lineage: {current}{earlier} (a withheld process outside these is not consulted; inside them it makes occupancy unknown)\n"
    )
}

fn disk_outlook_word(outlook: &DiskReliefOutlook) -> &'static str {
    match outlook {
        DiskReliefOutlook::InFlight => "sweep in flight",
        DiskReliefOutlook::Relieved => "new growth since a relieved pass",
        DiskReliefOutlook::Unrelieved { .. } => "pressure unrelieved, waiting will not help",
        DiskReliefOutlook::CleanupFailed => "storage cleanup failed",
        DiskReliefOutlook::NotAttempted => "no pressure pass yet",
        DiskReliefOutlook::Deferred => "pressure pass yielded, next one continues",
    }
}

fn disk_decline_line(disk: &DiskDecline) -> String {
    let held = match disk.outlook {
        DiskReliefOutlook::Unrelieved { held_bytes } => {
            format!(" ({} held by policy)", bytes(held_bytes))
        }
        _ => String::new(),
    };
    format!(
        "{} free against a {} floor; {}{held}",
        bytes(disk.free_bytes),
        bytes(disk.floor_bytes),
        disk_outlook_word(&disk.outlook)
    )
}

fn decline_reason_word(reason: DeclineReason) -> &'static str {
    match reason {
        DeclineReason::Capacity => "capacity",
        DeclineReason::Pressure => "host pressure",
        DeclineReason::Disk => "disk",
        DeclineReason::Constraint => "constraint",
        DeclineReason::Unknown => "unstated",
        DeclineReason::ProjectProvisioning => "project provisioning hold",
        DeclineReason::BuildVolumeAbsent => "build volume absent",
    }
}

const JOURNAL_PLACEMENT_PAGE: i64 = 32;

#[derive(Debug, Default)]
pub(crate) struct JournaledPlacement {
    pub(crate) found: Option<JournaledDecision>,
    pub(crate) unreadable: usize,
    pub(crate) error: Option<String>,
}

#[derive(Debug)]
pub(crate) struct JournaledDecision {
    pub(crate) decision: PlacementDecision,
    retired_role_rejections: Vec<usize>,
    pub(crate) entry_id: String,
    pub(crate) sequence: i64,
    pub(crate) recorded_at_unix_ms: u64,
    pub(crate) unchanged_evaluations: u64,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct JournaledScoring {
    placement_decision: serde_json::Value,
    #[serde(default)]
    unchanged_evaluations: u64,
}

impl JournaledScoring {
    fn decode(self) -> serde_json::Result<(PlacementDecision, Vec<usize>)> {
        let mut decision = self.placement_decision;
        if decision
            .pointer("/policy/workClass")
            .and_then(serde_json::Value::as_str)
            == Some("mergeQueue")
        {
            decision["policy"] = serde_json::Value::Null;
        }
        let mut retired_role_rejections = Vec::new();
        if let Some(rejections) = decision
            .get_mut("rejected")
            .and_then(serde_json::Value::as_array_mut)
        {
            for (index, rejection) in rejections.iter_mut().enumerate() {
                if rejection
                    .pointer("/reason/kind")
                    .and_then(serde_json::Value::as_str)
                    == Some("roleExcluded")
                    && rejection
                        .pointer("/reason/workClass")
                        .and_then(serde_json::Value::as_str)
                        == Some("mergeQueue")
                {
                    rejection["reason"]["workClass"] = serde_json::json!("reviewChecks");
                    retired_role_rejections.push(index);
                }
            }
        }
        Ok((serde_json::from_value(decision)?, retired_role_rejections))
    }
}

pub(crate) async fn read_placement(
    db: &cairn_core_base::storage::LocalDb,
    executor: &ExecutorInspection,
    request_id: &str,
    queued: Option<cairn_fleet::placement_state::CheckDispatchPhase>,
) -> String {
    let in_window = executor
        .recent_placements
        .iter()
        .any(|decision| decision.request_id == request_id);
    let journal = if in_window {
        None
    } else {
        Some(journaled_placement(db, request_id, &executor.health.identity.executor_id).await)
    };
    let Some(queued) = queued else {
        return render_placement(executor, request_id, journal.as_ref());
    };
    let mut out = render_queued_account(executor, request_id, &queued);
    let decided = in_window
        || journal
            .as_ref()
            .is_some_and(|journal| journal.found.is_some());
    if decided {
        out.push_str("\n## The latest placement decision naming this machine\n\n");
        out.push_str(&render_placement(executor, request_id, journal.as_ref()));
    }
    out
}

pub(crate) fn render_queued_account(
    executor: &ExecutorInspection,
    request_id: &str,
    queued: &cairn_fleet::placement_state::CheckDispatchPhase,
) -> String {
    let cairn_fleet::placement_state::CheckDispatchPhase::Placing {
        since_unix_ms,
        declines,
        placement,
        turn,
    } = queued
    else {
        return String::new();
    };
    let mut out = format!(
        "# Executor {} placement `{request_id}`\n\n- Queued and unclaimed since {}\n",
        executor.name,
        age(executor.captured_at_unix_ms.saturating_sub(*since_unix_ms))
    );
    match declines
        .iter()
        .find(|decline| decline.executor_name == executor.name)
    {
        Some(decline) => out.push_str(&format!(
            "- Its latest refusal here, {}: {}\n",
            age(executor
                .captured_at_unix_ms
                .saturating_sub(decline.at_unix_ms)),
            cairn_fleet::placement_account::describe_decline(decline)
        )),
        None => match placement.as_ref().and_then(|account| {
            cairn_fleet::placement_account::describe_machine_standing(account, &executor.name)
        }) {
            Some(standing) => out.push_str(&format!(
                "- {} has not refused it; where it stands here: {standing}\n",
                executor.name
            )),
            None => out.push_str(&format!("- {} has not refused it\n", executor.name)),
        },
    }
    out.push_str(&format!(
        "- What holds it: {}\n",
        cairn_fleet::placement_account::describe_queued_hold(
            declines,
            placement.as_ref(),
            turn.as_ref()
        )
        .unwrap_or_else(|| {
            "nothing yet: no machine has refused it and no placement pass has run".into()
        })
    ));
    out
}

// WHY: Pages run newest first; a row journaled mid-lookup lands ahead of the cursor and can only
// repeat a row, never skip one.
async fn journaled_placement(
    db: &cairn_core_base::storage::LocalDb,
    request_id: &str,
    executor_id: &str,
) -> JournaledPlacement {
    use cairn_core_base::storage::RowExt;

    let mut journal = JournaledPlacement::default();
    let mut offset = 0;
    loop {
        let page = db
            .query_all(
                "SELECT entry_id, sequence, created_at, scoring_json
                 FROM execution_queue
                 WHERE request_id = ?1 AND scoring_json LIKE '{\"placementDecision\":%'
                 ORDER BY created_at DESC, sequence DESC
                 LIMIT ?2 OFFSET ?3",
                (request_id.to_string(), JOURNAL_PLACEMENT_PAGE, offset),
                |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?, row.text(3)?)),
            )
            .await;
        let page = match page {
            Ok(page) => page,
            Err(error) => {
                journal.error = Some(error.to_string());
                return journal;
            }
        };
        let exhausted = (page.len() as i64) < JOURNAL_PLACEMENT_PAGE;
        for (entry_id, sequence, created_at, scoring) in page {
            let decoded = serde_json::from_str::<JournaledScoring>(&scoring).and_then(|row| {
                let unchanged_evaluations = row.unchanged_evaluations;
                row.decode()
                    .map(|(decision, retired)| (decision, retired, unchanged_evaluations))
            });
            match decoded {
                Ok((decision, retired_role_rejections, unchanged_evaluations))
                    if decision.request_id == request_id
                        && decision.mentions_executor(executor_id) =>
                {
                    journal.found = Some(JournaledDecision {
                        decision,
                        retired_role_rejections,
                        entry_id,
                        sequence,
                        recorded_at_unix_ms: u64::try_from(created_at).unwrap_or(0),
                        unchanged_evaluations,
                    });
                    return journal;
                }
                Ok(_) => {}
                Err(_) => journal.unreadable += 1,
            }
        }
        if exhausted {
            return journal;
        }
        offset += JOURNAL_PLACEMENT_PAGE;
    }
}

pub(crate) fn render_placement(
    executor: &ExecutorInspection,
    request_id: &str,
    journal: Option<&JournaledPlacement>,
) -> String {
    let recent = executor
        .recent_placements
        .iter()
        .find(|decision| decision.request_id == request_id);
    let journaled = journal.and_then(|journal| journal.found.as_ref());
    let Some(decision) = recent.or(journaled.map(|journaled| &journaled.decision)) else {
        return placement_not_found(executor, request_id, journal);
    };
    let mut out = format!(
        "# Executor {} placement `{}`\n\n",
        executor.name, decision.request_id
    );
    if let (None, Some(journaled)) = (recent, journaled) {
        out.push_str(&format!(
            "- From the queue journal: the runner's recent window no longer holds this decision; read from entry `{}` sequence {}, recorded {}, and its figures are as of then{}\n",
            journaled.entry_id,
            journaled.sequence,
            age(executor
                .captured_at_unix_ms
                .saturating_sub(journaled.recorded_at_unix_ms)),
            match journaled.unchanged_evaluations {
                0 => String::new(),
                n => format!("; {n} evaluation(s) before it repeated an already-journaled decision and were not written"),
            }
        ));
    }
    if let Some(journal) = journal.filter(|journal| journal.unreadable > 0) {
        out.push_str(&format!(
            "- {} newer journal decision row(s) could not be decoded; this is the newest readable matching decision, not proof that no newer decision exists.\n",
            journal.unreadable
        ));
    }
    out.push_str(&format!(
        "- Attempt `{}` of request `{}`\n",
        decision.attempt_id, decision.request_id
    ));
    let retired_role_rejections = match (recent, journaled) {
        (None, Some(journaled)) => journaled.retired_role_rejections.as_slice(),
        _ => &[],
    };
    render_placement_detail(&mut out, decision, retired_role_rejections);
    out.push_str(&run_batch_line(&decision.request_id));
    out
}

fn placement_not_found(
    executor: &ExecutorInspection,
    request_id: &str,
    journal: Option<&JournaledPlacement>,
) -> String {
    let name = &executor.name;
    let searched = match journal {
        None => "in the runner's recent window".to_string(),
        Some(JournaledPlacement {
            error: Some(error), ..
        }) => format!(
            "in the runner's recent window, and the queue journal could not be read ({error})"
        ),
        Some(JournaledPlacement { unreadable: 0, .. }) => {
            "in the runner's recent window or the queue journal".to_string()
        }
        Some(JournaledPlacement { unreadable, .. }) => format!(
            "in the runner's recent window or the queue journal; {unreadable} journaled decision row(s) for the request could not be parsed, so an older decision may exist unread"
        ),
    };
    format!(
        "No placement decision for request `{request_id}` names executor `{name}` {searched}. Read cairn://executors/{name}?view=placements for the available request ids.\n"
    )
}

fn run_batch_line(request_id: &str) -> String {
    use cairn_core::internal::runs::batches::detached;
    match detached::live_owner(request_id).and_then(|owner| owner.home) {
        Some(home) if !detached::home_has_batches(&home) => format!(
            "  - Run batch: `{}`, which reads its whole lifecycle\n",
            detached::batch_uri_under(&home, None, request_id)
        ),
        Some(home) => {
            let batch =
                detached::batch_uri_under(&home, detached::live_number(request_id), request_id);
            format!(
                "  - Run batch: `{batch}`, which reads its whole lifecycle; cancel it with `write({{changes:[{{target:\"{batch}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})`\n"
            )
        }
        None => String::new(),
    }
}

fn placement_ask(decision: &PlacementDecision) -> String {
    let selector = decision
        .selector
        .as_ref()
        .filter(|selector| !selector.is_empty());
    match (selector, &decision.pinned_executor_id) {
        (Some(selector), Some(_)) if decision.pin_warmth => format!(
            "{}, preferring the machine holding its working tree",
            selector.describe()
        ),
        (None, Some(_)) if decision.pin_warmth => {
            "any executor, preferring the machine holding its working tree".to_string()
        }
        (Some(selector), Some(_)) => format!(
            "pinned to the machine holding its working tree, and {}",
            selector.describe()
        ),
        (None, Some(_)) => "pinned to the machine holding its working tree".to_string(),
        (Some(selector), None) => selector.describe(),
        (None, None) => "any executor".to_string(),
    }
}

fn render_placement_detail(
    out: &mut String,
    decision: &PlacementDecision,
    retired_role_rejections: &[usize],
) {
    let asked = placement_ask(decision);
    out.push_str(&format!(
        "- Request `{}` ({}, asked for {asked})\n",
        decision.request_id,
        decision.mobility.as_str()
    ));
    match &decision.outcome {
        PlacementOutcome::Selected(selection) => {
            out.push_str(&format!(
                "  - Chose {} because {}\n",
                selection.executor_name,
                selection.reason.as_str()
            ));
            out.push_str(&format!(
                "  - Cache distance: {}\n",
                render_cache_distance(
                    selection.cache_distance.as_ref(),
                    decision.decided_at_unix_ms
                )
            ));
            if let Some(tie_break) = &selection.tie_break {
                out.push_str(&format!(
                    "  - Tie-break: {} ({})\n",
                    tie_break.deciding_reason,
                    tie_break.candidates.join(", ")
                ));
            }
            out.push_str(&format!(
                "  - CPU: {}\n",
                reading(
                    &selection.readings.cpu,
                    decision.decided_at_unix_ms,
                    |cpu| {
                        format!(
                            "{:.0}% busy across {} cores",
                            cpu.utilization * 100.0,
                            cpu.logical_cores
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Memory: {}\n",
                reading(
                    &selection.readings.memory,
                    decision.decided_at_unix_ms,
                    |memory| {
                        format!(
                            "{} available of {}",
                            bytes(memory.available_bytes),
                            bytes(memory.total_bytes)
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Volume: {}\n",
                reading(
                    &selection.readings.volume,
                    decision.decided_at_unix_ms,
                    |volume| {
                        format!(
                            "{} free of {}",
                            bytes(volume.free_bytes),
                            bytes(volume.total_bytes)
                        )
                    }
                )
            ));
            out.push_str(&format!(
                "  - Reserved: {} memory, {} disk, {} concurrency ({:?}); {}\n",
                bytes(selection.reservation.memory_bytes),
                bytes(selection.reservation.disk_growth_bytes),
                selection.reservation.concurrency_units,
                selection.reservation.source,
                describe_rationale(&selection.reservation_rationale)
            ));
            if let Some(demand) = &selection.process_demand {
                out.push_str(&format!("  - Single process: {}\n", demand.describe()));
            }
            if let Some(waiver) = &selection.process_fit_waived {
                out.push_str(&format!("  - Single-process fit: {}\n", waiver.describe()));
            }
            if let Some(waiver) = &selection.nested_sandbox_waived {
                out.push_str(&format!("  - Nested Seatbelt: {}\n", waiver.describe()));
            }
            out.push_str(&format!(
                "  - Repository sync: {}\n",
                match selection.sync_cost {
                    PlacementSyncCost::Known { bytes: value } =>
                        format!("{} of objects to send", bytes(value)),
                    PlacementSyncCost::Unknown => "not estimable".to_string(),
                }
            ));
            if let Some(coordinate) = &selection.object_transfer {
                out.push_str(&format!(
                    "  - Objects travel as request {} attempt {} on connection generation {}\n",
                    coordinate.request_id, coordinate.attempt_id, coordinate.connection_generation
                ));
            }
            out.push_str(&format!("  - {}\n", selection.observation_reuse.describe()));
            if let Some(prediction) = &selection.prediction {
                render_prediction(out, "Predicted", prediction);
            }
        }
        PlacementOutcome::Refused { diagnostic } => {
            out.push_str(&format!("  - Refused: {diagnostic}\n"));
        }
        PlacementOutcome::Waiting { diagnostic } => {
            out.push_str(&format!("  - Waiting: {diagnostic}\n"));
        }
    }
    if let Some(winner) = &decision.unpinned_winner {
        out.push_str(&format!(
            "  - Without the execution-home constraints: {} because {}\n",
            winner.executor_name,
            winner.reason.as_str()
        ));
        if let Some(prediction) = &winner.prediction {
            render_prediction(out, "    Predicted", prediction);
        }
    }
    if !decision.binding.is_empty() {
        out.push_str("  - Binding:\n");
        if decision.binding_elided > 0 {
            out.push_str(&format!(
                "    - {} earlier offer/decline steps: see the entry's journal rows\n",
                decision.binding_elided
            ));
        }
        for event in &decision.binding {
            let line = match event {
                BindingEvent::Offered {
                    executor_name,
                    generation,
                    at_unix_ms,
                    ..
                } => format!(
                    "    - at {at_unix_ms}: offered to {executor_name} on connection generation {generation}\n"
                ),
                BindingEvent::Claimed {
                    executor_id,
                    at_unix_ms,
                    ..
                } => format!("    - at {at_unix_ms}: claimed by {executor_id}\n"),
                BindingEvent::Declined {
                    executor_id,
                    reason,
                    detail,
                    disk,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: declined by {executor_id} ({}){}{}\n",
                    decline_reason_word(*reason),
                    detail
                        .as_deref()
                        .map(|detail| format!(": {detail}"))
                        .unwrap_or_default(),
                    disk.as_ref()
                        .map(|disk| format!(" — {}", disk_decline_line(disk)))
                        .unwrap_or_default()
                ),
                BindingEvent::Lost {
                    executor_id,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: claim from {executor_id} arrived after the entry moved on\n"
                ),
                BindingEvent::GenerationEnded {
                    executor_id,
                    generation,
                    at_unix_ms,
                } => format!(
                    "    - at {at_unix_ms}: connection generation {generation} on {executor_id} ended\n"
                ),
            };
            out.push_str(&line);
        }
    }
    for (index, rejection) in decision.rejected.iter().enumerate() {
        let mut reason = rejection.reason.describe();
        if retired_role_rejections.contains(&index) {
            reason = reason.replace("this request is reviewChecks", "this request is mergeQueue");
        }
        out.push_str(&format!(
            "  - Passed over {}: {}{}\n",
            rejection.executor_name,
            reason,
            rejection
                .prediction
                .as_ref()
                .and_then(|prediction| prediction.reliability.as_ref())
                .map(|reliability| format!(" — Priced: {}", reliability.describe()))
                .unwrap_or_default()
        ));
        for failure in &rejection.unreadable_memory {
            out.push_str(&format!("    - {}\n", failure.describe()));
        }
        for blocker in &rejection.drain_blockers {
            let reason = if blocker.refs.is_empty() {
                blocker.reason.clone()
            } else {
                format!("{} (refs: {})", blocker.reason, blocker.refs.join(", "))
            };
            out.push_str(&format!("    - Admission blocker: {}; reason: {}; generation: {}; incarnation: {}; estimate: {}\n", blocker.owner, reason, blocker.generation, blocker.incarnation.as_deref().unwrap_or("none"), blocker.estimate.as_deref().unwrap_or("not applicable")));
        }
        if let Some(prediction) = &rejection.prediction {
            render_prediction(out, "    Predicted", prediction);
        }
    }
    out.push('\n');
}

fn render_prediction(out: &mut String, label: &str, prediction: &PlacementPrediction) {
    out.push_str(&format!(
        "  - {label}: {} to a verdict\n",
        duration_ms(prediction.predicted_verdict_ms)
    ));
    out.push_str(&format!(
        "    - Queue: {}\n",
        match prediction.queue.predicted_ms() {
            Some(value) => format!("{} · {}", duration_ms(value), prediction.queue.describe()),
            None => prediction.queue.describe(),
        }
    ));
    out.push_str(&format!(
        "    - Run: {} base, {} after contention · {}\n",
        duration_ms(prediction.base_run_ms),
        duration_ms(prediction.adjusted_run_ms),
        prediction.run.describe()
    ));
    out.push_str(&format!(
        "    - Contention: {}{}\n",
        prediction.contention.describe(),
        match prediction.contention.sample_count {
            0 => String::new(),
            1 => " (1 sample)".to_string(),
            count => format!(" ({count} samples)"),
        }
    ));
    out.push_str(&format!("    - Cache: {}\n", prediction.warmth.describe()));
    if let Some(reliability) = &prediction.reliability {
        out.push_str(&format!("    - Priced: {}\n", reliability.describe()));
    }
    if let Some(memory) = &prediction.memory_pressure {
        out.push_str(&format!("    - Memory: {}\n", memory.describe("memory")));
    }
    if let Some(io) = &prediction.io_pressure {
        out.push_str(&format!("    - I/O: {}\n", io.describe("I/O")));
    }
    if let Some(decline) = prediction.declined_here {
        out.push_str(&format!(
            "    - Declined here: {}\n",
            cairn_common::executor_protocol::describe_prior_decline(decline)
        ));
    }
    out.push_str(&format!(
        "    - Preparation: {}\n",
        prediction.preparation.describe()
    ));
    out.push_str(&format!(
        "    - Profile: `{}` on {}\n",
        prediction
            .run
            .profile_key
            .as_deref()
            .unwrap_or("no command identity"),
        prediction.run.profile_context
    ));
}

fn describe_rationale(rationale: &ReservationRationale) -> String {
    let declared = match rationale.declared_concurrency_units {
        Some(1) => Some("1 concurrency unit declared by the caller".to_string()),
        Some(units) => Some(format!("{units} concurrency units declared by the caller")),
        None => None,
    };
    let evidence = match rationale.sample_count {
        0 => "no observation yet".to_string(),
        1 => "1 observation".to_string(),
        count => format!("{count} observations"),
    };
    let confidence = if rationale.sample_count > 0
        && rationale.sample_count < MIN_CONFIDENT_RESERVATION_SAMPLES
    {
        format!(
            " (low confidence: under {MIN_CONFIDENT_RESERVATION_SAMPLES} observations, the safety prior still governs)"
        )
    } else {
        String::new()
    };
    let key = rationale
        .profile_key
        .as_deref()
        .unwrap_or("no command identity");
    let fallback = rationale
        .fallback
        .map(|fallback| format!(", fell back because {}", fallback.as_str()))
        .unwrap_or_default();
    let killed = rationale
        .memory_kill
        .map(|kill| {
            let bound = kill
                .event
                .map_or_else(|| "bound unknown".into(), |event| event.describe_bound());
            format!(
                "; historical maximum kill-victim floor {}; latest retained kill event: {bound}; aggregate pressure is not proof of host misfit; a representative clean run reassesses kill policy, while measured process and effective memory bounds still apply",
                bytes(kill.victim_resident_bytes)
            )
        })
        .unwrap_or_default();
    let priced = rationale
        .slot_price
        .as_ref()
        .map(|price| {
            format!(
                "; memory priced at its compile slot: the tree measured here at {} build jobs, {}",
                price.jobs,
                bytes(price.tree_bytes),
            )
        })
        .unwrap_or_default();
    let class_prior = rationale
        .class_prior
        .as_ref()
        .map(|charge| format!("; {}", charge.describe()))
        .unwrap_or_default();
    let unreadable = rationale
        .unreadable_memory
        .iter()
        .map(|failure| format!("; {}", failure.describe()))
        .collect::<String>();
    let learned = format!(
        "memory/disk learned from {evidence}{confidence} of `{key}` on {} with {}% headroom over a {} prior{fallback}{killed}{priced}{class_prior}{unreadable}",
        rationale.profile_context,
        rationale.headroom_percent,
        bytes(rationale.prior.memory_bytes)
    );
    match declared {
        Some(declared) => format!("{declared}; {learned}"),
        None => learned,
    }
}

#[cfg(test)]
mod rationale_tests {
    use super::*;
    use cairn_common::executor_protocol::{ReservationFallback, ResourceReservation};

    fn rationale(sample_count: u64, declared: Option<u32>) -> ReservationRationale {
        ReservationRationale {
            stated_admission: None,
            declared_concurrency_units: declared,
            profile_key: Some("check:rust".into()),
            profile_context: "device:executor on macos/aarch64 with toolchains [rust]".into(),
            sample_count,
            upper_peak_rss_bytes: Some(1_600),
            upper_disk_growth_bytes: Some(3_200),
            upper_duration_ms: Some(5_000),
            prior: ResourceReservation::default(),
            headroom_percent: 25,
            fallback: (sample_count < MIN_CONFIDENT_RESERVATION_SAMPLES)
                .then_some(ReservationFallback::BelowConfidenceFloor),
            memory_kill: None,
            slot_price: None,
            class_prior: None,
            unreadable_memory: Vec::new(),
        }
    }

    #[test]
    fn placement_rationale_names_unreadable_memory_evidence() {
        let mut rationale = rationale(0, None);
        rationale
            .unreadable_memory
            .push(cairn_common::executor_protocol::MemoryEvidenceFailure {
                query: "fleet_prior".into(),
                error_class: "schema".into(),
                error: "no such column: upper_disk_delta_bytes".into(),
            });
        let rendered = describe_rationale(&rationale);
        assert!(
            rendered.contains("memory evidence unreadable: fleet_prior (schema:"),
            "{rendered}"
        );
    }

    #[test]
    fn a_queued_requests_account_names_this_machines_refusal_and_its_room() {
        let mut executor = super::tests::inspection("bgsrv-ub", false);
        executor.captured_at_unix_ms = 60_000;
        let refusal = "memory short: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
        let refused = cairn_fleet::placement_state::CheckDispatchPhase::Placing {
            since_unix_ms: 0,
            declines: vec![cairn_fleet::placement_state::CheckDispatchDecline {
                executor_name: "bgsrv-ub".into(),
                reason: DeclineReason::Pressure,
                detail: Some(refusal.into()),
                at_unix_ms: 30_000,
                room_seq: Some(41),
            }],
            placement: None,
            turn: None,
        };
        let rendered = render_queued_account(&executor, "78a872da", &refused);
        assert!(
            rendered.contains(&format!(
                "- Its latest refusal here, 30s ago: bgsrv-ub (host pressure: {refusal}; under its room #41)\n"
            )),
            "{rendered}"
        );
    }
}

pub(crate) fn unknown_executor(
    name: &str,
    executors: &[ExecutorInspection],
    enrolled: &[EnrolledRemote],
) -> String {
    let known = if executors.is_empty() {
        "no executor is currently attached".to_string()
    } else {
        executors
            .iter()
            .map(|executor| executor.name.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let enrolled = if enrolled.is_empty() {
        String::new()
    } else {
        format!(
            " Enrolled but not attached: {}.",
            enrolled
                .iter()
                .map(|remote| remote.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    format!(
        "No executor is named {name}. Known executors: {known}.{enrolled} Read cairn://executors for live state."
    )
}

fn render_executor_memory(executor: &ExecutorInspection) -> String {
    let process = &executor.health.machine.process;
    let mut out = String::from("## Executor memory\n");
    out.push_str(&format!(
        "- Resident: {}\n",
        reading(
            &process.resident_bytes,
            executor.captured_at_unix_ms,
            |value| bytes(*value)
        )
    ));
    out.push_str(&format!(
        "- Physical footprint: {}\n",
        reading(
            &process.physical_footprint_bytes,
            executor.captured_at_unix_ms,
            |value| bytes(*value)
        )
    ));
    out.push_str(&format!(
        "- Mapped address space: {}\n",
        reading(
            &process.virtual_bytes,
            executor.captured_at_unix_ms,
            |value| bytes(*value)
        )
    ));
    out.push_str(&format!(
        "- Allocator: {}\n",
        reading(&process.allocator, executor.captured_at_unix_ms, |value| {
            allocator_split(value)
        })
    ));

    let retained = &process.retained;
    if retained.is_unreported() {
        out.push_str(
            "- Retained state: not reported by this executor (it predates retained-state \
             telemetry)\n\n",
        );
        return out;
    }
    out.push_str(&format!(
        "- Retained state measured: {}\n",
        age(executor
            .captured_at_unix_ms
            .saturating_sub(retained.measured_at_unix_ms))
    ));
    out.push_str(&format!(
        "- Attributed total: {} across every owner below (estimated from owned string and \
         vector capacities, so it is a floor rather than a reconciliation of resident size)\n",
        bytes(retained.total_estimated_bytes())
    ));

    let owners: Vec<_> = retained
        .owners()
        .into_iter()
        .filter(|(_, owner)| !owner.is_untouched())
        .collect();
    if owners.is_empty() {
        out.push_str("- Owners: every owner is empty and has never held anything\n\n");
        return out;
    }
    out.push_str("\n| Owner | Now | Bytes now | Peak | Peak bytes |\n");
    out.push_str("| --- | --: | --: | --: | --: |\n");
    for (kind, owner) in owners {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} |\n",
            kind.label(),
            owner.entries,
            bytes(owner.estimated_bytes),
            owner.peak_entries,
            bytes(owner.peak_estimated_bytes),
        ));
    }
    out.push('\n');
    out
}

fn allocator_split(state: &AllocatorState) -> String {
    format!(
        "{} in use, {} free but retained (arena {}, mmapped {} across {} chunks)",
        bytes(state.in_use_bytes),
        bytes(state.free_retained_bytes),
        bytes(state.arena_bytes),
        bytes(state.mmapped_bytes),
        state.mmap_chunk_count,
    )
}

// WHY: Blindness is judged against the clock, not read off the reported state: the state only
// advances when the sampler runs, and a sampler that has stopped cannot report that it stopped.
fn stall_brake_summary(
    gauge: StallGauge,
    health: &StallInstrumentHealth,
    blindness: Option<StallBlindness>,
    policy: StallInstrumentPolicy,
    captured_at_unix_ms: u64,
) -> String {
    let held = if gauge.instrument() == StallInstrument::DiskWrite {
        "compile-class"
    } else {
        "non-interactive"
    };
    let Some(measured_at) = health.measured_at_unix_ms else {
        return match gauge {
            StallGauge::DiskWrite(DiskWriteArm::Latency) => {
                "unmeasured — this arm reads a non-rotational build device only".to_string()
            }
            StallGauge::Cpu(CpuArm::LoweredWait) => {
                "not measured on this executor — it reads lowered work on a colocated macOS executor only".to_string()
            }
            _ => "never measured on this machine — the brake cannot engage".to_string(),
        };
    };
    let age_ms = captured_at_unix_ms.saturating_sub(measured_at);
    match blindness {
        Some(StallBlindness::SamplerBlind { age_ms, .. }) => {
            return format!(
                "BLIND — last reading {}, past the {}s bound; {held} admission is held",
                age(age_ms),
                MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000
            );
        }
        Some(StallBlindness::InstrumentFault {
            age_ms,
            sampler_age_ms,
            ..
        }) => {
            return format!(
                "FAULT — last reading {}, past the {}s bound, while the machine sampler is current (CPU measured {}); this instrument is broken, not the machine, and does not hold admission",
                age(age_ms),
                MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000,
                age(sampler_age_ms)
            );
        }
        None => {}
    }
    let percent = |value: f64| match gauge {
        StallGauge::Memory | StallGauge::DiskWrite(DiskWriteArm::Stall) => {
            format!("{:.1}%", value * 100.0)
        }
        StallGauge::Cpu(_) => format!("{:.0}%", value * 100.0),
        StallGauge::DiskWrite(DiskWriteArm::Latency) => format!("{value:.0} ms"),
    };
    let reading = match (health.reading, gauge) {
        (Some(value), StallGauge::Cpu(CpuArm::Utilization)) => percent(value),
        (Some(value), StallGauge::Cpu(CpuArm::LoweredWait)) => {
            format!("{} of lowered demand waiting", percent(value))
        }
        (Some(value), StallGauge::Memory) => format!("{} full (avg10)", percent(value)),
        (Some(value), StallGauge::DiskWrite(DiskWriteArm::Stall)) => {
            format!("{} full (avg60)", percent(value))
        }
        (Some(value), StallGauge::DiskWrite(DiskWriteArm::Latency)) => {
            format!("{} mean write", percent(value))
        }
        (None, _) => "unreported".to_string(),
    };
    let seconds = |ms: u64| format!("{} s", ms / 1_000);
    let entry = format!(
        "enters ≥{} for {}",
        percent(policy.entry),
        seconds(policy.entry_window_ms)
    );
    let clear = format!(
        "clears ≤{} for {}",
        percent(policy.clear),
        seconds(policy.clear_window_ms)
    );
    match health.state {
        StallInstrumentState::Pressured => {
            let verb = match gauge {
                StallGauge::Cpu(_) => "pressured",
                StallGauge::Memory | StallGauge::DiskWrite(DiskWriteArm::Stall) => "stalled",
                StallGauge::DiskWrite(DiskWriteArm::Latency) => "slow",
            };
            let since = health
                .state_since_unix_ms
                .map(|since| format!(" for {}", age(captured_at_unix_ms.saturating_sub(since))))
                .unwrap_or_default();
            format!(
                "{verb} at {reading}{since} — holding new {held} work (measured {}; {entry}, {clear})",
                age(age_ms)
            )
        }
        _ => format!("accepting at {reading} (measured {}; {entry})", age(age_ms)),
    }
}

fn outside_cpu_text(value: &str) -> String {
    value
        .chars()
        .take(200)
        .map(|character| match character {
            '`' => '\'',
            character if character.is_control() => ' ',
            character => character,
        })
        .collect()
}

fn render_outside_cpu(
    outside: &Measurement<cairn_common::executor_protocol::OutsideCpu>,
    cpu: &Measurement<cairn_common::executor_protocol::CpuPressure>,
    captured_at_unix_ms: u64,
) -> String {
    match &outside.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            let detail = detail
                .as_deref()
                .map(|detail| format!(" ({detail})"))
                .unwrap_or_default();
            format!("unreadable: {}{detail}", reason.describe())
        }
        MeasurementReading::Measured { value } => {
            let mut out = format!(
                "{:.1} cores ({:.1} user, {:.1} system) over {:.1}s; measured {}",
                value.total_cores,
                value.user_cores,
                value.system_cores,
                value.window_ms as f64 / 1_000.0,
                age(captured_at_unix_ms.saturating_sub(outside.measured_at_unix_ms)),
            );
            if cpu
                .measured_at_unix_ms
                .abs_diff(outside.measured_at_unix_ms)
                <= value.window_ms
            {
                if let Some(cpu) = cpu.value() {
                    let residual = cpu.utilization * cpu.logical_cores as f64
                        - value.cairn_cores
                        - value.total_cores;
                    if residual.is_finite() {
                        out.push_str(&format!(
                            "; ~{:.1} host cores unattributed (other accounts/kernel, exited processes or window timing)",
                            residual.max(0.0),
                        ));
                    }
                }
            }
            if let Some(pid) = value.runner_pid {
                out.push_str(&format!(
                    "; runner descendants (runner pid {pid}): {} processes, {:.1} cores",
                    value.runner_processes, value.runner_cores,
                ));
            }
            if value.unreadable_processes > 0 || value.enumeration_incomplete {
                out.push_str(&format!(
                    "; partial: {} processes unreadable{}",
                    value.unreadable_processes,
                    if value.enumeration_incomplete {
                        ", process enumeration incomplete"
                    } else {
                        ""
                    },
                ));
            }
            out.push_str(". Readable processes only, not host CPU minus Cairn: other accounts and kernel work may be missing. Processes that exited inside the window are not counted; newly observed processes need a baseline; threads are attributed to their process.\n");
            for process in &value.top {
                let nice = process
                    .nice
                    .map(|nice| nice.to_string())
                    .unwrap_or_else(|| "unreadable".into());
                let qos = process
                    .qos
                    .as_deref()
                    .map(|qos| format!(", QoS {qos}"))
                    .unwrap_or_default();
                let argv = process
                    .argv
                    .as_deref()
                    .map(|argv| format!("; argv `{}`", outside_cpu_text(argv)))
                    .unwrap_or_default();
                let scheduling = process
                    .scheduling_class
                    .as_deref()
                    .map(|class| format!(", scheduling {class}"))
                    .unwrap_or_default();
                let gaps = if process.detail_unreadable.is_empty() {
                    String::new()
                } else {
                    format!("; unreadable: {}", process.detail_unreadable.join(", "))
                };
                out.push_str(&format!(
                    "  - `{}` (pid {}, parent {}, nice {nice}{qos}{scheduling}): {:.1} cores ({:.1} user, {:.1} system){}{argv}{gaps}\n",
                    outside_cpu_text(&process.command), process.pid, process.parent_pid,
                    process.cores, process.user_cores, process.system_cores,
                    if process.runner_child { "; runner descendant" } else { "" },
                ));
            }
            out.trim_end().to_string()
        }
    }
}

fn render_lowered_work(lowered: &Measurement<LoweredCpu>, captured_at_unix_ms: u64) -> String {
    if let MeasurementReading::Unavailable {
        reason: cairn_common::wire_vocabulary::MeasurementGap::UnsupportedPlatform,
        detail: Some(detail),
    } = &lowered.reading
    {
        return format!("not measured ({detail})");
    }
    reading(lowered, captured_at_unix_ms, |lowered| {
        let (Some(running), Some(waiting), Some(share)) = (
            lowered.running_cores(),
            lowered.waiting_threads(),
            lowered.wait_share(),
        ) else {
            return "none running".to_string();
        };
        if lowered.trees == 0 {
            return "none running".to_string();
        }
        format!(
            "{running:.1} cores running, {waiting:.1} threads waiting runnable across {} {} ({:.0}% of its demand waits){}",
            lowered.trees,
            if lowered.trees == 1 { "tree" } else { "trees" },
            share * 100.0,
            lowered
                .performance_share()
                .map(|share| format!("; {:.0}% of its CPU on performance cores", share * 100.0))
                .unwrap_or_default()
        )
    })
}

fn cpu_brake_summary(
    host: &HostHealth,
    cpu: &Measurement<cairn_common::executor_protocol::CpuPressure>,
    outside: &Measurement<cairn_common::executor_protocol::OutsideCpu>,
    policy: &ExecutorRuntimePolicy,
    captured_at_unix_ms: u64,
) -> String {
    let arms = host.cpu_arms();
    let combined = arms.combined();
    let blindness = arms.blindness(captured_at_unix_ms);
    let utilization = StallGauge::Cpu(CpuArm::Utilization);
    let attribution = if arms.holding_arm(captured_at_unix_ms) == Some(CpuArm::Utilization) {
        cairn_common::executor_protocol::describe_cpu_attribution(cpu, outside, captured_at_unix_ms)
            .map(|detail| format!("; {detail}"))
            .unwrap_or_default()
    } else {
        String::new()
    };
    let utilization_line = stall_brake_summary(
        utilization,
        &arms.utilization,
        blindness.filter(|blind| blind.holds()),
        policy.stall_policy(utilization),
        captured_at_unix_ms,
    );
    if arms.lowered_wait.state == StallInstrumentState::Unknown {
        let summary = stall_brake_summary(
            utilization,
            &combined,
            blindness,
            policy.stall_policy(utilization),
            captured_at_unix_ms,
        );
        return format!("{summary}{attribution}");
    }
    let lowered_wait = StallGauge::Cpu(CpuArm::LoweredWait);
    let wait_line = stall_brake_summary(
        lowered_wait,
        &arms.lowered_wait,
        blindness.filter(|blind| !blind.holds()),
        policy.stall_policy(lowered_wait),
        captured_at_unix_ms,
    );
    let holding = arms.holding_arm(captured_at_unix_ms);
    let head = match blindness {
        Some(StallBlindness::SamplerBlind { .. }) => {
            "BLIND — the machine sampler has stopped; non-interactive admission is held".to_string()
        }
        _ if holding.is_some() => {
            let reason = (holding == Some(CpuArm::LoweredWait))
                .then(|| {
                    LoweredWaitHold::of(
                        arms.lowered_wait.reading.unwrap_or(0.0),
                        host.lowered_cpu.value(),
                        cpu.value(),
                        policy.stall_policy(lowered_wait),
                    )
                })
                .map(|hold| format!(": {}", hold.describe()))
                .unwrap_or_default();
            format!(
                "pressured{} — holding new non-interactive work{reason}",
                holding
                    .map(|arm| format!(" ({} arm)", arm.label()))
                    .unwrap_or_default()
            )
        }
        Some(StallBlindness::InstrumentFault { .. }) => {
            "accepting (lowered-wait arm stopped reading — not holding)".to_string()
        }
        _ => "accepting".to_string(),
    };
    format!(
        "{head}{attribution}\n  - Utilisation arm: {utilization_line}\n  - Lowered-wait arm: {wait_line}"
    )
}

fn disk_write_brake_summary(
    host: &HostHealth,
    policy: &ExecutorRuntimePolicy,
    captured_at_unix_ms: u64,
) -> String {
    let arms = &host.disk_write_arms;
    let classify = |health: &StallInstrumentHealth| {
        StallBlindness::classify(
            StallInstrument::DiskWrite,
            health,
            &host.cpu_admission,
            captured_at_unix_ms,
        )
    };
    let instrument = host
        .stall_blindness(captured_at_unix_ms)
        .into_iter()
        .find(|blindness| blindness.instrument() == StallInstrument::DiskWrite);
    let instrument_sampler_blind = instrument.is_some_and(StallBlindness::holds);
    let arm_line = |arm: DiskWriteArm| {
        let gauge = StallGauge::DiskWrite(arm);
        let blindness = classify(arms.arm(arm));
        if let Some(StallBlindness::SamplerBlind { age_ms, .. }) = blindness {
            if !instrument_sampler_blind {
                return format!(
                    "BLIND — last reading {}, past the {}s bound; the other arm is current, so this arm holds nothing",
                    age(age_ms),
                    MACHINE_SAMPLE_BLIND_AFTER_MS / 1_000
                );
            }
        }
        stall_brake_summary(
            gauge,
            arms.arm(arm),
            blindness,
            policy.stall_policy(gauge),
            captured_at_unix_ms,
        )
    };
    let combined = arms.combined();
    let measured_arms: Vec<DiskWriteArm> = DiskWriteArm::ALL
        .into_iter()
        .filter(|arm| arms.arm(*arm).state != StallInstrumentState::Unknown)
        .collect();
    let stopped_arms: Vec<&str> = measured_arms
        .iter()
        .filter(|arm| classify(arms.arm(**arm)).is_some())
        .map(|arm| arm.label())
        .collect();
    let head = if combined.state == StallInstrumentState::Unknown {
        "never measured on this machine (no build device resolved, or no PSI) — the brake cannot engage"
            .to_string()
    } else if instrument_sampler_blind {
        "BLIND — the machine sampler has stopped; compile-class admission is held".to_string()
    } else if instrument.is_some() && stopped_arms.len() == measured_arms.len() {
        "instrument fault — not holding; it stopped reading while the machine sampler is current"
            .to_string()
    } else if combined.holds(captured_at_unix_ms) {
        let tripped = arms
            .pressured_arm()
            .map(|arm| format!(" ({} arm)", arm.label()))
            .unwrap_or_default();
        format!(
            "pressured{tripped} — holding new compile-class work; spill-eligible work places elsewhere"
        )
    } else if stopped_arms.is_empty() {
        "accepting".to_string()
    } else {
        format!(
            "accepting ({} arm stopped reading — not holding)",
            stopped_arms.join(" and ")
        )
    };
    format!(
        "{head}\n  - Write stall arm: {}\n  - Write latency arm: {}",
        arm_line(DiskWriteArm::Stall),
        arm_line(DiskWriteArm::Latency)
    )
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

pub(crate) fn render_compile_cache_fitness(sentences: &[String]) -> String {
    if sentences.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Compile cache\n\n");
    for sentence in sentences {
        out.push_str("- ");
        out.push_str(sentence);
        out.push('\n');
    }
    out
}

fn render_weight_roots(
    name: &str,
    configured: &[String],
    holdings: Option<&cairn_fleet::model_room::Holdings>,
) -> String {
    let reported = holdings.map_or(&[][..], |held| held.roots.as_slice());
    if configured.is_empty() && reported.is_empty() {
        return String::new();
    }
    let mut out = String::from("## Weight roots\n");
    out.push_str(&format!(
        "- Where inference starts on {name} look for a pinned file before any peer or download; a file is reused only once its hash verifies. Extra roots: {}. Set with `weightRoots` on this resource.\n",
        if configured.is_empty() {
            "none".to_string()
        } else {
            configured.join(", ")
        }
    ));
    use cairn_common::executor_protocol::WeightRootKind;
    for root in reported {
        let kind = match root.kind {
            WeightRootKind::HfCache => "its Hugging Face cache",
            WeightRootKind::Omlx => "oMLX",
            WeightRootKind::LmStudio => "LM Studio",
            WeightRootKind::Configured => "configured",
        };
        match &root.unreadable {
            Some(why) => out.push_str(&format!(
                "  - {} ({kind}): NOT READABLE by the executor's account: {why}; nothing under it is reused\n",
                root.path
            )),
            None => out.push_str(&format!(
                "  - {} ({kind}): {} file(s)\n",
                root.path, root.files
            )),
        }
    }
    if holdings.is_none() && !configured.is_empty() {
        out.push_str(
            "  - not reported yet: the machine has not sent its holdings since attaching\n",
        );
    }
    out.push('\n');
    out
}

pub(crate) fn render_room(
    announced: Option<&cairn_common::executor_protocol::RoomAnnouncement>,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::RoomScope;
    let mut out = String::from("## Room\n");
    let Some(announced) = announced else {
        out.push_str("- Not announced: a machine announces its room once its link is ready\n\n");
        return out;
    };
    let room = &announced.room;
    out.push_str(&format!(
        "- Announced: seq {}, {} ago\n",
        announced.seq,
        age(captured_at_unix_ms.saturating_sub(announced.received_at_unix_ms))
    ));
    out.push_str(&format!(
        "- Compile slots: {} of {} free, each {} build jobs wide\n",
        room.free_slots(),
        room.slots.slots,
        room.slots.width
    ));
    out.push_str(&format!(
        "- Cores: {} of {} free ({} committed, {} by test-phase lanes)\n",
        room.cores.free(),
        room.cores.limit,
        room.cores.committed,
        room.test_cores
    ));
    out.push_str(&match room.memory {
        Some(memory) => format!(
            "- Memory: {} free ({} available less {} owed) of {}\n",
            bytes(memory.free_bytes()),
            bytes(memory.available_bytes),
            bytes(memory.owed_bytes),
            bytes(memory.total_bytes)
        ),
        None => "- Memory: no reading\n".to_string(),
    });
    if let Some(budget) = room.memory_budget {
        out.push_str(&format!(
            "- Memory budget: {} of {} free\n",
            bytes(budget.free()),
            bytes(budget.limit)
        ));
    }
    out.push_str(&match &room.disk {
        Some(disk) => format!(
            "- Disk: {} free above the floor ({} free, {} floor, {} reserved){}\n",
            bytes(disk.free_above_floor()),
            bytes(disk.free_bytes),
            bytes(disk.watermark_bytes),
            bytes(disk.reserved_bytes),
            disk.inodes
                .as_ref()
                .map(|inodes| format!("; {}", inodes.describe()))
                .unwrap_or_default()
        ),
        None => "- Disk: not read\n".to_string(),
    });
    if let Some(alone) = &room.alone {
        out.push_str(&format!("- Alone: {}\n", alone.hold.describe()));
    }
    for hold in &room.provisioning {
        out.push_str(&format!(
            "- Provisioning project {} for request {}\n",
            hold.project_id, hold.request_id
        ));
    }
    for hold in &room.holds {
        out.push_str(&format!(
            "- Holding headroom{} for request {} (entry {}): {} memory, {} cores, {} disk\n",
            if hold.protected { ", protected," } else { "" },
            hold.request_id,
            hold.entry_id,
            bytes(hold.memory_bytes),
            hold.cores,
            bytes(hold.disk_bytes)
        ));
    }
    for closure in &room.closures {
        let to = match closure.scope {
            RoomScope::Everything => "all work",
            RoomScope::NonInteractive => "non-interactive work",
            RoomScope::NonInteractiveCompile => "non-interactive compiles",
            RoomScope::ShortCommands => "short agent commands",
            RoomScope::Processes => "new processes",
            RoomScope::BuildVolume => "work that needs the build volume",
        };
        let why = closure
            .detail
            .clone()
            .unwrap_or_else(|| format!("{} host-pressure condition(s)", closure.conditions.len()));
        out.push_str(&format!("- Closed to {to}: {why}\n"));
    }
    out.push('\n');
    out
}

pub(crate) fn render_placement_work(
    totals: cairn_fleet::counters::PlacementCounts,
    last_minute: Option<cairn_fleet::counters::CountedWindow>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("\n## Placement work\n\n");
    match last_minute {
        Some(window) => out.push_str(&format!(
            "- Last minute (closed {} ago): {}\n",
            age(captured_at_unix_ms.saturating_sub(window.ended_at_unix_ms)),
            window.sentence()
        )),
        None => {
            out.push_str("- Last minute: not yet closed; the first closes a minute after start\n")
        }
    }
    out.push_str(&format!(
        "- Since start: {} placement passes, {} fit evaluations, {} offers, {} refusals, {} reservations, {} needs worked out, {} room announcements\n",
        totals.placement_passes,
        totals.fit_evaluations,
        totals.offers,
        totals.refusals,
        totals.reservations,
        totals.needs_worked_out,
        totals.announcements
    ));
    out
}

pub(crate) fn render_runner_events(
    window: &Result<cairn_fleet::runner_events::RunnerEventsWindow, String>,
    journal: &cairn_fleet::runner_events::JournalState,
    executor_name: impl Fn(&str) -> String,
    captured_at_unix_ms: u64,
    degraded_reason: Option<&str>,
) -> String {
    use cairn_fleet::runner_events::{RECENT_EVENTS_SHOWN, RETENTION_MS, RETENTION_ROWS};
    const CAUSE_SHOWN_CHARS: usize = 240;
    let stamp = |at: u64| {
        cairn_core::internal::clock::stamp_millis_with_seconds(at as i64)
            .unwrap_or_else(|| "an unknown time".to_string())
    };
    let mut out = String::from("\n## Runner events (last hour)\n\n");
    if let Some(reason) = degraded_reason {
        out.push_str(&format!("Runner degraded: {reason}\n\n"));
    }
    let window = match window {
        Ok(window) => window,
        Err(error) => {
            out.push_str(&format!(
                "Unavailable: could not read the runner event journal ({error}).\n"
            ));
            return out;
        }
    };
    let total: u64 = window.counts.iter().map(|(_, count)| count).sum();
    if total == 0 {
        out.push_str("No runner events in the last hour.\n");
    } else {
        let counts: Vec<String> = window
            .counts
            .iter()
            .map(|(kind, count)| format!("{count} {kind}"))
            .collect();
        out.push_str(&format!("{}.\n", counts.join(", ")));
        for refusal in &window.protocol_refusals {
            out.push_str(&format!(
                "{} {} refused on protocol: expected {}, received {}.\n",
                refusal.machines,
                if refusal.machines == 1 {
                    "machine"
                } else {
                    "machines"
                },
                refusal.expected,
                refusal.received,
            ));
        }
        out.push('\n');
        for event in &window.recent {
            let mut line = format!("- {} {}", stamp(event.occurred_at_ms), event.kind);
            if let Some(executor_id) = &event.executor_id {
                line.push(' ');
                line.push_str(&executor_name(executor_id));
            }
            if let Some(generation) = event.generation {
                line.push_str(&format!(" gen {generation}"));
            }
            if let Some(cause) = &event.cause {
                let shown: String = cause.chars().take(CAUSE_SHOWN_CHARS).collect();
                let ellipsis = if shown.len() < cause.len() { "…" } else { "" };
                line.push_str(&format!(": {shown}{ellipsis}"));
            }
            if let Some(lanes) = window.lanes_lost.get(&event.id).filter(|lanes| **lanes > 0) {
                line.push_str(&format!(
                    "; {lanes} check {} ended on this generation",
                    if *lanes == 1 { "lane" } else { "lanes" }
                ));
            }
            out.push_str(&line);
            out.push('\n');
        }
        if total > window.recent.len() as u64 {
            out.push_str(&format!(
                "\nShowing the newest {} of {total}.\n",
                window.recent.len().min(RECENT_EVENTS_SHOWN)
            ));
        }
    }
    let oldest = window
        .oldest_retained_ms
        .map(|at| format!("oldest row {}", stamp(at)))
        .unwrap_or_else(|| "the table is empty".to_string());
    let gap = match &window.last_gap {
        Some(gap) => format!(
            "last gap {}, {} rows, {}",
            gap.detail["reason"].as_str().unwrap_or("unknown"),
            gap.detail["count"].as_u64().unwrap_or(0),
            stamp(gap.occurred_at_ms)
        ),
        None => "no gap recorded".to_string(),
    };
    out.push_str(&format!(
        "\nRetained {} days or {} rows; {oldest}; {gap}.\n",
        RETENTION_MS / (24 * 60 * 60 * 1_000),
        cairn_common::executor_protocol::describe_count(RETENTION_ROWS),
    ));
    if !journal.attached {
        out.push_str("The journal is not attached: events are held in memory only.\n");
    }
    if journal.dropped > 0 {
        out.push_str(&format!(
            "{} events dropped and not yet recorded as a gap.\n",
            journal.dropped
        ));
    }
    if let Some(error) = &journal.last_error {
        out.push_str(&format!("Journal writer: {error}.\n"));
    }
    out.push_str(&format!(
        "Full history: `cairn://db?sql=SELECT occurred_at_ms, kind, executor_id, generation, cause, detail_json FROM runner_events WHERE occurred_at_ms >= {} ORDER BY occurred_at_ms DESC`\n",
        window.since_ms.min(captured_at_unix_ms)
    ));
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

fn link_summary(executor: &ExecutorInspection) -> String {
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

fn reading<T>(
    measurement: &Measurement<T>,
    captured_at_unix_ms: u64,
    render: impl Fn(&T) -> String,
) -> String {
    match &measurement.reading {
        MeasurementReading::Measured { value } => format!(
            "{} (measured {})",
            render(value),
            age(captured_at_unix_ms.saturating_sub(measurement.measured_at_unix_ms))
        ),
        MeasurementReading::Unavailable { reason, detail } => {
            let named = format!("unavailable: {}", reason.describe());
            match detail {
                Some(detail) => format!("{named} ({detail})"),
                None => named.to_string(),
            }
        }
    }
}

fn short_commit(commit: &str) -> String {
    commit.chars().take(8).collect()
}

fn render_cache_distance(
    measurement: Option<&cairn_common::cache_distance::MeasuredDistance>,
    now: u64,
) -> String {
    let Some(measurement) = measurement else {
        return "unmeasured".into();
    };
    let distance = &measurement.distance;
    format!(
        "{} files / {} crates ({} transitive) / {} JS workspaces to {}, {}",
        distance.files,
        distance.crates,
        distance.crates_transitive,
        distance.js_workspaces,
        short_commit(&measurement.target_commit),
        age(now.saturating_sub(measurement.measured_at_unix_ms))
    )
}

fn render_cell_head(cell: &cairn_common::executor_protocol::PersistentCellState) -> String {
    let recorded = cell.last_sealed_commit.as_deref();
    let Some(observed) = &cell.observed_head else {
        return recorded.map_or_else(
            || "unmeasured".into(),
            |commit| format!("{} (recorded)", short_commit(commit)),
        );
    };
    let named = observed
        .commit
        .as_deref()
        .map_or_else(|| "unreadable".into(), short_commit);
    if !observed.resolvable {
        let failure = observed
            .failure
            .as_deref()
            .and_then(|failure| failure.lines().find(|line| !line.trim().is_empty()))
            .unwrap_or("does not resolve");
        return format!("{named} UNRESOLVABLE: {}", failure.trim());
    }
    match recorded {
        Some(commit) if observed.commit.as_deref() != Some(commit) => {
            format!("{named} (recorded {})", short_commit(commit))
        }
        _ => named,
    }
}

fn slot_project_name(cell: &cairn_common::executor_protocol::PersistentCellState) -> String {
    if let Some(key) = cell
        .occupancy
        .command
        .as_ref()
        .and_then(|command| command.owner.as_ref())
        .and_then(|owner| owner.project_key.as_ref())
    {
        return key.clone();
    }
    let path = cell.path.replace('\\', "/");
    let parts = path.split('/').collect::<Vec<_>>();
    parts
        .windows(3)
        .find(|parts| parts[0] == "build-slots" && parts[1] != ".authority")
        .map(|parts| parts[1].to_string())
        .unwrap_or_else(|| "name unavailable".into())
}

const OOM_KILLS_SHOWN_MS: u64 = 24 * 60 * 60 * 1_000;

fn duration_words(ms: u64) -> String {
    let minutes = ms / 60_000;
    match minutes {
        0 => format!("{}s", ms / 1_000),
        1..60 => format!("{minutes}m"),
        _ => format!("{}h {}m", minutes / 60, minutes % 60),
    }
}

fn render_oom_kills(
    record: &cairn_common::executor_protocol::MemoryRecord,
    captured_at_unix_ms: u64,
    placements: &[PlacementDecision],
    recorded: Option<&RecordedKills>,
) -> String {
    let recent: Vec<&cairn_common::executor_protocol::OomKillReport> = record
        .oom_kills
        .iter()
        .filter(|kill| {
            captured_at_unix_ms.saturating_sub(kill.killed_at_unix_ms) <= OOM_KILLS_SHOWN_MS
        })
        .collect();
    let any = !recent.is_empty()
        || record.unattributed_kills > 0
        || record.cgroup_oom_kills.is_some_and(|count| count > 0)
        || record.machine_oom_kills.is_some_and(|count| count > 0)
        || recorded.is_some_and(|recorded| recorded.as_ref().map_or(true, |s| !s.is_empty()));
    if !any {
        return String::new();
    }
    let mut summary: Vec<String> = Vec::new();
    if let Some(machine) = record.machine_oom_kills {
        summary.push(format!("the kernel killed {machine} processes since boot"));
    }
    if let Some(cgroup) = record.cgroup_oom_kills {
        summary.push(format!(
            "{cgroup} in Cairn's cgroup since the executor service started"
        ));
    }
    summary.push(format!("{} attributed in the last 24 h", recent.len()));
    if record.unattributed_kills > 0 {
        summary.push(format!(
            "{} counted but not attributed since the executor started",
            record.unattributed_kills
        ));
    }
    if let Some(method) = &record.attribution {
        summary.push(format!("victims chosen by {method}"));
    }
    let mut out = String::from("## Out-of-memory kills\n");
    out.push_str(&format!("- {}\n", summary.join("; ")));
    if let Some(recorded) = recorded {
        out.push_str(&render_recorded_kills(recorded, captured_at_unix_ms));
    }
    for kill in recent.iter().rev() {
        out.push_str(&format!(
            "- {}: {}{}\n",
            age(captured_at_unix_ms.saturating_sub(kill.killed_at_unix_ms)),
            kill.describe(),
            placed_blind(kill, placements).unwrap_or_default()
        ));
    }
    out.push('\n');
    out
}

pub(crate) const RECORDED_KILLS_WINDOW_MS: u64 = 7 * 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SuiteKillTally {
    pub suite: String,
    pub records: u64,
    pub causes: std::collections::BTreeMap<String, u64>,
    pub latest_unix_ms: u64,
}

pub(crate) type RecordedKills = Result<Vec<SuiteKillTally>, String>;

pub(crate) async fn recorded_suite_kills(
    db: &cairn_core_base::storage::LocalDb,
    executor: &ExecutorInspection,
    now_unix_ms: u64,
) -> RecordedKills {
    use cairn_core_base::storage::RowExt;

    let [executor_class, os, arch, toolchain_fingerprint] =
        cairn_fleet::health_snapshot::evidence_context(executor);
    let since = now_unix_ms.saturating_sub(RECORDED_KILLS_WINDOW_MS);
    let rows = db
        .query_all(
            "SELECT scope_key, killed_at_unix_ms, event_json
             FROM memory_kill_events
             WHERE scope_kind = 'suite' AND executor_class = ?1 AND os = ?2 AND arch = ?3
               AND toolchain_fingerprint = ?4
               AND killed_at_unix_ms >= ?5 AND killed_at_unix_ms <= ?6",
            (
                executor_class,
                os,
                arch,
                toolchain_fingerprint,
                i64::try_from(since).unwrap_or(i64::MAX),
                i64::try_from(now_unix_ms).unwrap_or(i64::MAX),
            ),
            |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut suites: std::collections::BTreeMap<String, SuiteKillTally> = Default::default();
    for (suite, killed_at, json) in rows {
        let cause = serde_json::from_str::<serde_json::Value>(&json)
            .ok()
            .and_then(|event| event.get("cause")?.as_str().map(str::to_owned))
            .unwrap_or_else(|| "unreadable".into());
        let tally = suites
            .entry(suite.clone())
            .or_insert_with(|| SuiteKillTally {
                suite,
                ..Default::default()
            });
        tally.records += 1;
        *tally.causes.entry(cause).or_default() += 1;
        tally.latest_unix_ms = tally
            .latest_unix_ms
            .max(u64::try_from(killed_at).unwrap_or(0));
    }
    let mut tallies: Vec<SuiteKillTally> = suites.into_values().collect();
    tallies.sort_by(|a, b| {
        b.records
            .cmp(&a.records)
            .then_with(|| a.suite.cmp(&b.suite))
    });
    Ok(tallies)
}

fn recorded_cause(cause: &str) -> String {
    match cause {
        "executorCgroup" => "executor cgroup memory.max".into(),
        "unknown" => "cause unknown".into(),
        "unreadable" => "unreadable record".into(),
        other => format!("recorded as `{other}`"),
    }
}

fn render_recorded_kills(recorded: &RecordedKills, captured_at_unix_ms: u64) -> String {
    const LEAD: &str = "- Kill records the runner holds for this machine in the last 7 days";
    const RECORDS: &str = "one per completion or resident kill report; a completion is recorded at its finish time and a resident's report at the kernel's, and nothing joins them, so these count records, not distinct kernel kills";
    match recorded {
        Err(error) => format!("{LEAD}: unreadable ({error})\n"),
        Ok(tallies) if tallies.is_empty() => format!("{LEAD}: none\n"),
        Ok(tallies) => {
            let mut out = format!("{LEAD}, by suite ({RECORDS}):\n");
            for tally in tallies {
                let causes = tally
                    .causes
                    .iter()
                    .map(|(cause, count)| format!("{count} {}", recorded_cause(cause)))
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(
                    "  - `{}`: {} record{} ({causes}); latest {}\n",
                    tally.suite,
                    tally.records,
                    if tally.records == 1 { "" } else { "s" },
                    age(captured_at_unix_ms.saturating_sub(tally.latest_unix_ms)),
                ));
            }
            out
        }
    }
}

fn placed_blind(
    kill: &cairn_common::executor_protocol::OomKillReport,
    placements: &[PlacementDecision],
) -> Option<String> {
    use cairn_common::executor_protocol::{LiveUsageSubject, ProcessDemandRecord};
    let Some(LiveUsageSubject::Command { request_id, .. }) = &kill.owner else {
        return None;
    };
    let demand = placements.iter().find_map(|decision| {
        match (&decision.outcome, decision.request_id == *request_id) {
            (PlacementOutcome::Selected(selection), true) => selection.process_demand.as_ref(),
            _ => None,
        }
    })?;
    let placed = match demand {
        _ if demand.measured_on_this_platform() => return None,
        ProcessDemandRecord::Unmeasured { .. } => "placed unmeasured".to_string(),
        ProcessDemandRecord::Estimated(_) => format!("placed on {}", demand.describe()),
    };
    Some(format!(
        "; {placed}; the first measurement on this platform was this kill"
    ))
}

fn render_stopped_commands(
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

fn render_fenced_per_call_cells(
    cells: &[cairn_common::executor_protocol::PersistentCellState],
    captured_at_unix_ms: u64,
) -> String {
    let mut fenced = cells
        .iter()
        .filter_map(|cell| {
            let draining = cell.occupancy.draining.as_ref()?;
            let owner = draining.ownership.per_call_owner.as_deref()?;
            Some((owner, cell, draining))
        })
        .collect::<Vec<_>>();
    if fenced.is_empty() {
        return String::new();
    }
    fenced.sort_by(|left, right| {
        left.0
            .cmp(right.0)
            .then_with(|| left.1.cell_id.cmp(&right.1.cell_id))
    });
    let mut out = String::from("\n## Fenced per-call cells\n");
    for (owner, cell, draining) in fenced {
        let pids = draining
            .ownership
            .items
            .iter()
            .flat_map(|item| &item.attempts)
            .flat_map(|attempt| &attempt.processes)
            .map(|process| process.pid.to_string())
            .collect::<Vec<_>>();
        let alive = if pids.is_empty() {
            "no recorded process left; waiting on what a scan of its directory finds".to_string()
        } else {
            format!("pids {} recorded alive", pids.join(", "))
        };
        let directory = draining
            .ownership
            .per_call_dir_name()
            .and_then(|name| {
                let scratch = cairn_common::executor_paths::cell_scratch_dir(
                    std::path::Path::new(&cell.authority_path),
                )?;
                Some(format!(
                    "{}/{}/{name}",
                    cairn_common::executor_paths::SCRATCH_TREES_DIR,
                    scratch.file_name()?.to_string_lossy()
                ))
            })
            .unwrap_or_else(|| "its per-call directory".into());
        out.push_str(&format!(
            "- `{owner}`: {} (project {}), request {}, released {}; its tree did not fully end: {alive}. The cell takes no work until they are gone; `{directory}` goes with them, or to the storage ladder first under disk pressure\n",
            cell.cell_id,
            slot_project_name(cell),
            draining.ownership.request_id,
            age(captured_at_unix_ms.saturating_sub(draining.released_at_unix_ms)),
        ));
    }
    out
}

fn render_refresh_timings(
    refresh: &cairn_common::executor_protocol::LivenessRefreshTimings,
) -> String {
    const SHOWN_FROM_MS: u64 = 100;
    let phases: Vec<String> = refresh
        .phases
        .iter()
        .filter(|timing| timing.elapsed_ms >= SHOWN_FROM_MS)
        .map(|timing| {
            let waited = timing
                .pool_state_wait_ms
                .filter(|waited| *waited >= SHOWN_FROM_MS)
                .map(|waited| {
                    format!(
                        ", of which {} waiting for pool state",
                        refresh_duration(waited)
                    )
                })
                .unwrap_or_default();
            format!(
                "{} {}{waited}",
                timing.phase.label(),
                refresh_duration(timing.elapsed_ms)
            )
        })
        .collect();
    if phases.is_empty() {
        refresh_duration(refresh.pass_ms)
    } else {
        format!(
            "{} ({})",
            refresh_duration(refresh.pass_ms),
            phases.join("; ")
        )
    }
}

fn render_memory_pressure(pressure: &cairn_common::executor_protocol::MemoryPressure) -> String {
    let share = |millis: u32| format!("{:.1}%", f64::from(millis) / 10.0);
    format!(
        "{} of time fully stalled (10 s), {} (60 s)",
        share(pressure.full_avg10_millis),
        share(pressure.full_avg60_millis)
    )
}

fn render_io_pressure(pressure: &cairn_common::executor_protocol::IoPressure) -> String {
    let share = |millis: u32| format!("{:.1}%", f64::from(millis) / 10.0);
    let mut line = format!(
        "{} of time fully stalled (10 s), {} (60 s)",
        share(pressure.full_avg10_millis),
        share(pressure.full_avg60_millis)
    );
    if let Some(device) = &pressure.slowest_device {
        line.push_str(&match device.mean_write_ms {
            Some(mean) => format!(
                "; slowest device {} mean write {}, {} I/Os in flight",
                device.device,
                refresh_duration(mean),
                device.in_flight
            ),
            None => format!(
                "; {} stalled: no I/O completed in {} while busy throughout, {} I/Os in flight",
                device.device,
                refresh_duration(device.window_ms),
                device.in_flight
            ),
        });
    }
    if let Some(load) = &pressure.build_device {
        line.push_str(&format!(
            "; build device {} {}",
            load.device,
            device_load_text(load)
        ));
    }
    line
}

fn render_gpus(
    gpus: &Measurement<Vec<GpuDevice>>,
    memory: &Measurement<MachineMemory>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("## GPU\n");
    let devices = match &gpus.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            out.push_str(&format!("- UNMEASURED: {}", reason.describe()));
            if let Some(detail) = detail {
                out.push_str(&format!(" ({detail})"));
            }
            out.push_str("\n\n");
            return out;
        }
        MeasurementReading::Measured { value } => value,
    };
    let reading_age_ms = gpus.age_ms(captured_at_unix_ms);
    let duration = |ms: u64| age(ms).trim_end_matches(" ago").to_string();
    if reading_age_ms > MACHINE_READING_STALE_AFTER_MS {
        out.push_str(&format!(
            "- STALE: last reading {} ago, past the {} sampler bound; these are history, and \
             anything that acts on GPU headroom must treat them as unmeasured\n",
            duration(reading_age_ms),
            duration(MACHINE_READING_STALE_AFTER_MS),
        ));
    }
    let measured = format!("(measured {})", age(reading_age_ms));
    if devices.is_empty() {
        out.push_str(&format!(
            "- No GPU devices: the reader works and found none {measured}\n\n"
        ));
        return out;
    }
    for device in devices {
        let identity = match (&device.uuid, device.cores) {
            (Some(uuid), Some(cores)) => format!(" ({uuid}, {cores} cores)"),
            (Some(uuid), None) => format!(" ({uuid})"),
            (None, Some(cores)) => format!(" ({cores} cores)"),
            (None, None) => String::new(),
        };
        out.push_str(&format!(
            "- GPU {} {}{identity}: {}; {} {measured}\n",
            device.index,
            device.model,
            render_gpu_memory(&device.memory, memory),
            gpu_field("utilisation", &device.utilization_millis, |millis| {
                format!("utilisation {:.0}%", f64::from(*millis) / 10.0)
            }),
        ));
    }
    out.push('\n');
    out
}

fn render_interconnects(
    ports: &Measurement<Vec<Interconnect>>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("## Interconnects\n");
    let listed = match &ports.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            out.push_str(&format!("- UNMEASURED: {}", reason.describe()));
            if let Some(detail) = detail {
                out.push_str(&format!(" ({detail})"));
            }
            out.push_str("\n\n");
            return out;
        }
        MeasurementReading::Measured { value } => value,
    };
    let measured = format!("(measured {})", age(ports.age_ms(captured_at_unix_ms)));
    if listed.is_empty() {
        out.push_str(&format!(
            "- No InfiniBand or RoCE ports: the reader works and found none {measured}\n\n"
        ));
        return out;
    }
    for port in listed {
        let carries = match (&port.netdev, port.addresses.as_slice()) {
            (None, _) => "no network interface".to_string(),
            (Some(netdev), []) => format!("{netdev}, no IPv4 address"),
            (Some(netdev), addresses) => format!("{netdev} {}", addresses.join(", ")),
        };
        out.push_str(&format!(
            "- {} port {} ({}): {}, {} Gb/s, {carries} {measured}\n",
            port.device,
            port.port,
            port.kind.label(),
            if port.active { "active" } else { "down" },
            port.rate_gbps,
        ));
    }
    out.push('\n');
    out
}

fn render_model_pools(executors: &[&ExecutorInspection]) -> String {
    let pools = derive_pools(
        executors
            .iter()
            .map(|executor| (executor.name.as_str(), &executor.health.host)),
    );
    if pools.is_empty() {
        return String::new();
    }
    let mut out = format!(
        "## Model pools\n\nThe machines one model can be split across. Every machine reporting a GPU is in exactly one; two are joined when both report an active RDMA port of at least {FAST_LINK_FLOOR_GBPS} Gb/s on an IPv4 subnet they share. Derived from the machines' own reports, never configured.\n\n"
    );
    for pool in &pools {
        match pool.rate_gbps {
            Some(rate) => {
                let members: Vec<String> = pool
                    .members
                    .iter()
                    .map(|member| match member.link_address {
                        Some(address) => format!("{} at {address}", member.machine),
                        None => member.machine.clone(),
                    })
                    .collect();
                out.push_str(&format!(
                    "- {}: linked at {rate} Gb/s; {}\n",
                    pool.key,
                    members.join(", ")
                ));
            }
            None => {
                let why = executors
                    .iter()
                    .find(|executor| pool.members.iter().any(|m| m.machine == executor.name))
                    .map(|executor| standing_alone_because(&executor.health.host))
                    .unwrap_or_default();
                out.push_str(&format!("- {}: one machine; {why}\n", pool.key));
            }
        }
    }
    out.push('\n');
    out
}

fn standing_alone_because(host: &HostHealth) -> String {
    match &host.interconnects.reading {
        MeasurementReading::Unavailable { reason, .. } => {
            format!("its RDMA ports are unmeasured: {}", reason.describe())
        }
        MeasurementReading::Measured { value }
            if !value
                .iter()
                .any(|port| port.active && port.rate_gbps >= FAST_LINK_FLOOR_GBPS) =>
        {
            format!("it reports no active RDMA port of {FAST_LINK_FLOOR_GBPS} Gb/s or more")
        }
        MeasurementReading::Measured { .. } => {
            "no other GPU machine reports a fast port on a subnet it shares".to_string()
        }
    }
}

fn render_gpu_memory(
    reading: &MeasurementReading<GpuMemory>,
    system_memory: &Measurement<MachineMemory>,
) -> String {
    gpu_field("memory", reading, |memory| match memory {
        GpuMemory::Discrete {
            used_bytes,
            total_bytes,
        } => format!(
            "discrete memory {} used of {}, not part of system memory",
            bytes(*used_bytes),
            bytes(*total_bytes)
        ),
        GpuMemory::Unified {
            gpu_allocated_bytes,
            source,
            pool,
            apertures,
            wired_limit_bytes,
        } => {
            // WHY: The Memory reading is quoted as the pool only where the executor says it
            // measures the host. Under a cgroup limit it is the limit, which bounds the executor's
            // processes but not the GPU's allocations.
            let pool = match pool {
                MeasurementReading::Measured {
                    value: UnifiedPool::HostMemory,
                } => match system_memory.value() {
                    Some(pool) => format!(
                        "{} available of {}, the Memory reading above, not a second number",
                        bytes(pool.available_bytes),
                        bytes(pool.total_bytes)
                    ),
                    None => "the Memory reading above is unavailable, so the pool's size is too"
                        .to_string(),
                },
                MeasurementReading::Measured {
                    value: UnifiedPool::CgroupLimited { limit_bytes },
                } => format!(
                    "pool UNMEASURED: the Memory reading above is this executor's cgroup limit of {}, which bounds its own processes but not the GPU's allocations",
                    bytes(*limit_bytes)
                ),
                MeasurementReading::Unavailable { reason, detail } => match detail {
                    Some(detail) => format!("pool unavailable: {} ({detail})", reason.describe()),
                    None => format!("pool unavailable: {}", reason.describe()),
                },
            };
            let allocated = match source {
                UnifiedAllocationSource::NvmlComputeProcesses => {
                    gpu_field("GPU-allocated", gpu_allocated_bytes, |allocated| {
                        format!("GPU-allocated {} by compute processes", bytes(*allocated))
                    })
                }
                UnifiedAllocationSource::AppleDriverInUse => {
                    gpu_field("GPU driver in use", gpu_allocated_bytes, |allocated| {
                        format!("GPU driver in use {}", bytes(*allocated))
                    })
                }
                UnifiedAllocationSource::AmdgpuGtt => gpu_field(
                    "GPU-mapped system memory",
                    gpu_allocated_bytes,
                    |allocated| format!("GPU-mapped system memory (GTT) {}", bytes(*allocated)),
                ),
            };
            // WHY: `rocm-smi` and the firmware print both of these as the GPU's memory, so each is named
            // for what it is: neither is room a model can be fitted into.
            let apertures = apertures.as_ref().map_or(String::new(), |apertures| {
                format!(
                    "; {}; {}",
                    gpu_field("carve-out", &apertures.carve_out, |carve_out| format!(
                        "dedicated carve-out {} used of {}, reserved from RAM outside the pool and not a model budget",
                        bytes(carve_out.used_bytes),
                        bytes(carve_out.total_bytes)
                    )),
                    gpu_field("GTT limit", &apertures.mappable_limit_bytes, |limit| format!(
                        "GTT limit {}, the most system memory the driver lets the GPU map, not memory it has",
                        bytes(*limit)
                    )),
                )
            });
            let wired_limit = wired_limit_bytes.as_ref().map_or(String::new(), |reading| {
                format!(
                    "; {}",
                    gpu_field("Metal wired limit", reading, |limit| format!(
                        "Metal wired limit {} (recommendedMaxWorkingSetSize), the most of the pool the GPU may hold",
                        bytes(*limit)
                    ))
                )
            });
            format!(
                "unified memory, one pool with system memory: {pool}; {allocated}{apertures}{wired_limit}"
            )
        }
    })
}

fn gpu_field<T>(
    label: &str,
    reading: &MeasurementReading<T>,
    render: impl Fn(&T) -> String,
) -> String {
    match reading {
        MeasurementReading::Measured { value } => render(value),
        MeasurementReading::Unavailable { reason, detail } => match detail {
            Some(detail) => format!("{label} unavailable: {} ({detail})", reason.describe()),
            None => format!("{label} unavailable: {}", reason.describe()),
        },
    }
}

fn refresh_duration(ms: u64) -> String {
    if ms >= 1_000 {
        format!("{:.1} s", ms as f64 / 1_000.0)
    } else {
        format!("{ms} ms")
    }
}

fn render_repository_faults(
    faults: &[cairn_common::executor_protocol::RepositoryFaultReport],
    captured_at_unix_ms: u64,
) -> String {
    if faults.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Shared repository faults\n");
    for fault in faults {
        let met = match &fault.cell_id {
            Some(cell_id) => format!("met by a claim on {cell_id}"),
            None => "found by the storage sweep's ref audit".to_string(),
        };
        out.push_str(&format!(
            "- `{}` ({met}, {}): {}. Every claim against this repository fails until it is repaired, and none quarantines a slot; refs under `refs/cairn/` the executor repairs itself, so what stands here is someone else's to fix.\n",
            fault.repository,
            age(captured_at_unix_ms.saturating_sub(fault.observed_at_unix_ms)),
            fault.fault,
        ));
    }
    out
}

fn render_removed_cairn_refs(
    removed: &[cairn_common::executor_protocol::RemovedCairnRefReport],
    captured_at_unix_ms: u64,
) -> String {
    if removed.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n## Cairn refs removed\n");
    out.push_str(
        "Refs under `refs/cairn/` git could not resolve, deleted where they lay by the walk that met them. Each preserved nothing, and no slot was quarantined for any. Newest last, since the executor started.\n",
    );
    for reference in removed {
        let met = match &reference.cell_id {
            Some(cell_id) => format!("met by a claim on {cell_id}"),
            None => "found by the storage sweep's ref audit".to_string(),
        };
        out.push_str(&format!(
            "- `{}` in `{}`: {} ({met}, {})\n",
            reference.reference,
            reference.repository,
            reference.defect,
            age(captured_at_unix_ms.saturating_sub(reference.removed_at_unix_ms)),
        ));
    }
    out
}

fn render_quarantine_census(
    census: Option<&cairn_common::executor_protocol::QuarantineCensus>,
    captured_at_unix_ms: u64,
) -> String {
    let Some(census) = census.filter(|census| census.records > 0 || census.trees > 0) else {
        return String::new();
    };
    let mut out = String::from("\n## Quarantines by cause\n");
    out.push_str(&format!(
        "- {} quarantine records on disk ({} quarantined trees), counted {}; each is held for the forensic window, then reclaimed\n",
        census.records,
        census.trees,
        age(captured_at_unix_ms.saturating_sub(census.counted_at_unix_ms)),
    ));
    for cause in &census.causes {
        out.push_str(&format!(
            "- {} × {}: newest {} ({}): {}\n",
            cause.count,
            cause.cause,
            age(captured_at_unix_ms.saturating_sub(cause.newest_at_unix_ms)),
            cause.newest_cell_id,
            cause.newest_reason,
        ));
    }
    let listed = census.causes.iter().map(|cause| cause.count).sum::<u64>();
    if listed < census.records {
        out.push_str(&format!(
            "- {} more under causes not listed\n",
            census.records - listed
        ));
    }
    out
}

#[cfg(test)]
fn render_running_now(
    occupancy: &cairn_common::executor_protocol::FleetSnapshot,
    gap: Option<cairn_common::wire_vocabulary::MeasurementGap>,
    now: u64,
    fleet: &cairn_fleet::Fleet,
) -> String {
    render_running_now_with_attribution(occupancy, gap, now, fleet, &RunningAttributions::default())
}

fn render_running_now_with_attribution(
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

fn render_resident_settlement(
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

fn render_orphan_census(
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

fn age(ms: u64) -> String {
    if ms < 1_000 {
        return format!("{ms}ms ago");
    }
    let seconds = ms / 1_000;
    if seconds < 60 {
        return format!("{seconds}s ago");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m ago");
    }
    format!("{}h ago", minutes / 60)
}

fn span(ms: u64) -> String {
    let minutes = ms / 60_000;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 48 {
        return format!("{hours}h");
    }
    format!("{}d", hours / 24)
}

fn render_volume_discards(executor: &ExecutorInspection) -> String {
    use cairn_common::executor_protocol::{VolumeDiscardOwner, VolumeDiscardRefusalKind};
    let Some(report) = executor.health.disk.volume_discards.as_ref() else {
        return "- Volume discards: not reported by this executor (on Linux the host's own fstrim.timer still trims its volumes)\n".into();
    };
    if report.owner == VolumeDiscardOwner::Platform {
        return "- Volume discards: left to the operating system's filesystem, which discards on its own\n".into();
    }
    let captured = executor.captured_at_unix_ms;
    let mut out = String::from(
        "- Volume discards: owned by this executor, in bounded ranges while it is idle, in place of the host's fstrim.timer\n",
    );
    if report.volumes.is_empty() {
        out.push_str("  - No pass has started yet; the first begins at the next idle window\n");
    }
    for volume in &report.volumes {
        let mut parts = Vec::new();
        match &volume.last_pass {
            Some(pass) => parts.push(format!(
                "last trimmed {}, {} discarded in {} of trimming over {}",
                age(captured.saturating_sub(pass.finished_at_unix_ms)),
                bytes(pass.trimmed_bytes),
                duration_ms(pass.busy_ms),
                span(
                    pass.finished_at_unix_ms
                        .saturating_sub(pass.started_at_unix_ms)
                ),
            )),
            None => parts.push("no pass has reached the end yet".to_string()),
        }
        if let Some(progress) = &volume.in_progress {
            parts.push(format!(
                "pass started {} at {} of {}, {} discarded so far, resuming at the next idle window",
                age(captured.saturating_sub(progress.started_at_unix_ms)),
                bytes(progress.next_offset_bytes),
                bytes(progress.total_bytes),
                bytes(progress.trimmed_bytes),
            ));
        }
        if let Some(refusal) = &volume.refusal {
            let (kind, again) = match refusal.kind {
                VolumeDiscardRefusalKind::NotPermitted => {
                    ("NOT PERMITTED", "at the next attach or in")
                }
                VolumeDiscardRefusalKind::Unsupported => ("unsupported", "in"),
                VolumeDiscardRefusalKind::Failed => ("failed", "in"),
            };
            let retry = if refusal.retry_after_unix_ms <= captured {
                "retry eligible; pending the next idle opportunity".to_string()
            } else {
                format!(
                    "asks again {again} {}",
                    span(refusal.retry_after_unix_ms - captured),
                )
            };
            parts.push(format!(
                "{kind} {}: {} ({retry})",
                age(captured.saturating_sub(refusal.at_unix_ms)),
                refusal.detail,
            ));
        } else if let Some(due) = volume.next_due_unix_ms {
            parts.push(format!(
                "next pass due in {}",
                span(due.saturating_sub(captured))
            ));
        }
        out.push_str(&format!("  - `{}`: {}\n", volume.path, parts.join("; ")));
    }
    out
}

fn bytes(value: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut size = value as f64;
    let mut unit = 0;
    while size >= 1024.0 && unit + 1 < UNITS.len() {
        size /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{value} B")
    } else {
        format!("{size:.1} {}", UNITS[unit])
    }
}

fn toolchain_summary(capabilities: &ExecutorCapabilities) -> String {
    if !capabilities.toolchains.is_empty() {
        let list = capabilities.toolchains.join(", ");
        return match toolchain_gaps(capabilities) {
            gaps if gaps.is_empty() => list,
            gaps => format!("{list} ({})", gaps.join("; ")),
        };
    }
    let Some(detection) = &capabilities.toolchain_detection else {
        return "none advertised".to_string();
    };
    let failures = detection
        .probes
        .iter()
        .filter(|probe| !probe.detected)
        .map(|probe| format!("{}: `{}` {}", probe.toolchain, probe.command, probe.detail))
        .collect::<Vec<_>>();
    if failures.is_empty() {
        return format!(
            "none advertised (probed for none, as account {})",
            detection.account
        );
    }
    format!(
        "none advertised (as account {} — {})",
        detection.account,
        failures.join("; ")
    )
}

fn toolchain_gaps(capabilities: &ExecutorCapabilities) -> Vec<String> {
    use cairn_common::executor_protocol::ToolchainProbeState;
    let Some(detection) = &capabilities.toolchain_detection else {
        return Vec::new();
    };
    detection
        .probes
        .iter()
        .filter_map(|probe| {
            let failure = probe.not_measured.as_ref()?;
            Some(match probe.state() {
                ToolchainProbeState::NotMeasured => {
                    format!("{} not measured: {}", probe.toolchain, failure.cause)
                }
                state => format!(
                    "{} held {}: latest probe {}",
                    probe.toolchain,
                    state.label(),
                    failure.cause
                ),
            })
        })
        .collect()
}

fn build_prerequisite_summary(capabilities: &ExecutorCapabilities) -> Option<String> {
    let Some(check) = &capabilities.build_prerequisites else {
        return Some("not reported (this machine's executor predates the check)".to_string());
    };
    match check.effective_status() {
        BuildPrerequisiteStatus::Satisfied => None,
        BuildPrerequisiteStatus::Missing => Some(format!("MISSING — {}", one_line(&check.detail))),
        BuildPrerequisiteStatus::Unchecked if check.is_probe_failure_reported_as_missing() => {
            Some(format!(
                "not checked — reported as MISSING by a probe that could not run its script: {}",
                one_line(&check.detail)
            ))
        }
        BuildPrerequisiteStatus::Unchecked => {
            Some(format!("not checked — {}", one_line(&check.detail)))
        }
    }
}

fn render_build_prerequisites(capabilities: &ExecutorCapabilities) -> String {
    let Some(check) = &capabilities.build_prerequisites else {
        return "- Build prerequisites: not reported by this executor\n".to_string();
    };
    let status = match check.effective_status() {
        BuildPrerequisiteStatus::Satisfied => "satisfied",
        BuildPrerequisiteStatus::Missing => "MISSING",
        BuildPrerequisiteStatus::Unchecked => "could not be checked",
    };
    let source = if check.script.is_empty() {
        "no script is declared for this platform".to_string()
    } else {
        format!("`{}`", check.script)
    };
    let mut out =
        format!("- Build prerequisites: {status} — {source}, as of this machine's last attach\n");
    if check.is_probe_failure_reported_as_missing() {
        out.push_str("  - This executor reported MISSING, but its probe could not run the script: it ended on the shell's own error about the copy it staged, below, so it says nothing about this machine and placement does not enforce it. An executor carrying the staging fix asks again when it next attaches.\n");
    }
    for line in check
        .detail
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        out.push_str(&format!("  - {line}\n"));
    }
    out
}

fn render_project_eligibility(
    eligibility: &[cairn_common::executor_protocol::ProjectEligibility],
    captured_at_unix_ms: u64,
) -> String {
    if eligibility.is_empty() {
        return String::new();
    }
    let mut out = String::from("- Project eligibility:\n");
    for project in eligibility {
        if project.refusals.is_empty() {
            out.push_str(&format!("  - {}: eligible\n", project.project_id));
        }
        for refusal in &project.unapplied_refusals {
            out.push_str(&format!(
                "  - {}: {}\n",
                project.project_id,
                unapplied_refusal(&project.project_id, refusal, captured_at_unix_ms)
            ));
        }
        for refusal in &project.refusals {
            let hint = match refusal {
                PlacementRejectionReason::BuildPrerequisitesMissing { .. } => {
                    " (lifted when the machine re-attaches with the prerequisites installed)"
                }
                _ => "",
            };
            out.push_str(&format!(
                "  - {}: not eligible — {}{hint}\n",
                project.project_id,
                one_line(&refusal.describe())
            ));
        }
    }
    out
}

fn unapplied_refusal(
    project_id: &str,
    refusal: &PlacementRejectionReason,
    captured_at_unix_ms: u64,
) -> String {
    match refusal {
        PlacementRejectionReason::PreparationRefused {
            command,
            program,
            recorded_at_unix_ms,
            ..
        } => format!(
            "setup refusal recorded {} for an earlier setup, not applied: `{command}` failed because `{program}` was not on this machine's PATH, but this runner cannot match that setup to the one {project_id} runs now, so placement still sends {project_id}'s work here. If the fault remains, the next preparation refuses again and records it against the current setup",
            age(captured_at_unix_ms.saturating_sub(*recorded_at_unix_ms))
        ),
        other => format!("recorded, not applied: {}", one_line(&other.describe())),
    }
}

fn github_credential_summary(
    capabilities: &ExecutorCapabilities,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::GithubCredentialState;
    let Some(evidence) = &capabilities.github_credential else {
        return "unmeasured (this executor has not reported a probe; an executor build that \
                predates the probe never will)"
            .to_string();
    };
    let measured = age(captured_at_unix_ms.saturating_sub(evidence.measured_at_unix_ms));
    match &evidence.state {
        GithubCredentialState::Available {
            account,
            verified_against,
            note,
        } => {
            let account = account
                .as_ref()
                .map(|account| format!(" as {account}"))
                .unwrap_or_default();
            let checked = match (verified_against, note) {
                (Some(repository), _) => format!("verified against {repository}, {measured}"),
                (None, Some(note)) => format!("{}, {measured}", one_line(note)),
                (None, None) => format!("a credential helper answers, {measured}"),
            };
            format!("available{account} ({checked})")
        }
        GithubCredentialState::Absent { reason } => {
            format!("no credential ({}, {measured})", one_line(reason))
        }
        GithubCredentialState::Unmeasured { reason } => {
            format!("unmeasured ({}, {measured})", one_line(reason))
        }
    }
}

fn github_access_summary(
    access: &cairn_common::executor_protocol::GithubRepositoryAccess,
) -> String {
    use cairn_common::executor_protocol::GithubRepositoryAccess;
    match access {
        GithubRepositoryAccess::Public { note: None } => "public".into(),
        GithubRepositoryAccess::Public { note: Some(note) } => {
            format!("public, but fetching it fails now ({})", one_line(note))
        }
        GithubRepositoryAccess::Readable => "private, readable".into(),
        GithubRepositoryAccess::Refused { reason } => {
            format!("not readable by this account ({})", one_line(reason))
        }
        GithubRepositoryAccess::Unsettled { reason } => {
            format!("not settled ({})", one_line(reason))
        }
    }
}

const PUBLISH_CUSTODY_LINE: &str = "  - Custody: the release secret lives in this account's home (~/.config/cairn-publish/release.env). A publication leg runs in an ordinary cell whose fence restricts writes, not reads, so the account boundary measured here, not the fence, is what keeps the secret\n";

fn publishes_line(
    role: MachineRole,
    kinds: &[cairn_common::executor_protocol::PublicationKind],
) -> String {
    use cairn_common::executor_protocol::PublicationKind;
    if role != MachineRole::PublishOnly {
        return String::new();
    }
    let kinds = if kinds.is_empty() {
        &PublicationKind::PUBLISHER_DEFAULT[..]
    } else {
        kinds
    };
    let names: Vec<&str> = kinds.iter().map(|kind| kind.as_str()).collect();
    format!("- Publishes: {}\n", names.join(", "))
}

fn publish_isolation_summary(
    role: MachineRole,
    capabilities: &ExecutorCapabilities,
    effective: Option<&cairn_common::executor_protocol::EffectivePublishIsolation>,
    captured_at_unix_ms: u64,
) -> Option<String> {
    use cairn_common::executor_protocol::{EffectivePublishIsolation, PublishIsolationVerdict};
    match effective {
        Some(EffectivePublishIsolation::WindowsCrossCheckPass) => {
            return Some("PASS (same-host cross-check; local probe UNMEASURED)".into());
        }
        Some(EffectivePublishIsolation::Refused(why)) => {
            return Some(format!(
                "UNMEASURED (local probe); refused: {}",
                one_line(why)
            ));
        }
        _ => {}
    }
    let evidence = capabilities.publish_isolation.as_ref();
    if role != MachineRole::PublishOnly && evidence.is_none() {
        return None;
    }
    let Some(evidence) = evidence else {
        return Some("unmeasured: executor not started as a publisher".to_string());
    };
    let measured = age(captured_at_unix_ms.saturating_sub(evidence.measured_at_unix_ms));
    let mut summary = match &evidence.verdict {
        PublishIsolationVerdict::Pass => format!("PASS (measured {measured})"),
        PublishIsolationVerdict::Fail { reason } => {
            format!("FAIL: {} (measured {measured})", one_line(reason))
        }
        PublishIsolationVerdict::Unmeasured { reason } => {
            format!("unmeasured: {} (measured {measured})", one_line(reason))
        }
    };
    if role != MachineRole::PublishOnly {
        summary.push_str(&format!(
            "; refused all work: started as a publisher but enrolled as {}",
            role.as_str()
        ));
    } else if matches!(evidence.verdict, PublishIsolationVerdict::Pass) {
        if let Some(why) = cairn_fleet::eligibility::publisher_ineligibility(
            role,
            Some(evidence),
            captured_at_unix_ms,
        ) {
            summary.push_str(&format!("; refused: {why}"));
        }
    }
    Some(summary)
}

pub(crate) fn render_project_requirements(
    declared: &[(String, Vec<ProjectCapability>)],
    learned: &[cairn_fleet::learned_requirements::LearnedRequirement],
    captured_at_unix_ms: u64,
) -> String {
    let mut lines = Vec::new();
    for requirement in learned {
        let repository = requirement
            .evidence_repository
            .as_ref()
            .map(|repository| format!("; {repository}"))
            .unwrap_or_default();
        lines.push(format!(
            "- {}: {} (learned {} from check observation {} on {}{repository})",
            requirement.project_id,
            requirement.capability,
            age(captured_at_unix_ms.saturating_sub(requirement.first_learned_at_ms)),
            requirement.observation_id,
            requirement.executor_id,
        ));
    }
    for (project_id, capabilities) in declared {
        for capability in capabilities {
            let also_learned = learned.iter().any(|requirement| {
                &requirement.project_id == project_id && requirement.capability == *capability
            });
            if !also_learned {
                lines.push(format!(
                    "- {project_id}: {capability} (declared in .cairn/config.yaml)"
                ));
            }
        }
    }
    if lines.is_empty() {
        return String::new();
    }
    lines.sort();
    format!(
        "## Project requirements\n\nWhat each project's work needs of a machine beyond its toolchains. A machine that cannot read a repository named here is not eligible for that project; one that has not measured it is. A repository measured public is dropped from this list, and `forgetLearnedRequirement` drops one by hand.\n\n{}\n\n",
        lines.join("\n")
    )
}

fn ineligibility_summary(refusals: &[PlacementRejectionReason]) -> Option<String> {
    let parts: Vec<String> = refusals
        .iter()
        .map(|refusal| match refusal {
            PlacementRejectionReason::PreparationToolchainMissing { missing, .. } => {
                format!("setup needs {}", missing.join(", "))
            }
            PlacementRejectionReason::PreparationRefused { program, .. } => {
                format!("setup needs `{program}`, which is not on its PATH")
            }
            PlacementRejectionReason::BuildPrerequisitesMissing { .. } => {
                "Rust work, agents' execution environments included (build prerequisites MISSING)"
                    .to_string()
            }
            PlacementRejectionReason::GithubCredentialMissing { .. } => {
                "it fetches a GitHub repository this machine has no credential for".to_string()
            }
            other => other.describe(),
        })
        .collect();
    (!parts.is_empty()).then(|| parts.join("; "))
}

fn one_line(detail: &str) -> String {
    let joined = detail
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" — ");
    if joined.is_empty() {
        "no detail reported".to_string()
    } else {
        joined
    }
}

fn render_containment(
    capabilities: &ExecutorCapabilities,
    colocated: bool,
    beat_observed_at_unix_ms: u64,
    heartbeat_age_ms: u64,
) -> String {
    use cairn_common::executor_protocol::{ContainmentDeficiency, EdgeDisposition};
    let Some(containment) = &capabilities.containment else {
        return "- Containment: not reported by this executor (it predates containment reporting, so every envelope is refused)\n"
            .to_string();
    };
    let platform = containment.platform.map_or_else(
        || "no published platform identity".to_string(),
        |platform| platform.target().to_string(),
    );
    let mut out = format!(
        "- Containment: {} measurement, build {}, boot {}, platform {}\n",
        if colocated {
            "colocated (probed inside the process tree that spawns this machine's work)"
        } else {
            "enrolled (this machine's own authenticated claim about itself)"
        },
        containment.executor_build_id,
        containment.boot_generation,
        platform
    );
    if let Some(reason) = capabilities.fence_unavailable.as_deref() {
        out.push_str(&no_fence_summary(reason));
    } else if capabilities.os.eq_ignore_ascii_case("linux") {
        out.push_str(&linux_fence_summary(containment));
    }
    if containment.observations.is_empty() {
        out.push_str("  - this executor measured no edge\n");
        return out;
    }
    for observation in &containment.observations {
        let measured = age(beat_observed_at_unix_ms
            .saturating_sub(observation.observed_at_unix_ms)
            .saturating_add(heartbeat_age_ms));
        let currency = match (
            &observation.disposition,
            containment.edge_currency(observation.edge),
        ) {
            (EdgeDisposition::Unmeasured { .. }, _) | (_, Ok(())) => String::new(),
            (_, Err(ContainmentDeficiency::FingerprintChanged)) => format!(
                " [STALE: a declared invalidation input changed since the probe {measured}; it satisfies no envelope until the executor re-probes]"
            ),
            (_, Err(ContainmentDeficiency::FingerprintUncomputable)) => {
                " [no current fingerprint: an input that could widen this edge cannot be read, so no positive evidence stands]".to_string()
            }
            (_, Err(deficiency)) => format!(
                " [NOT CURRENT: {}; it satisfies no envelope]",
                deficiency.describe()
            ),
        };
        out.push_str(&format!(
            "  - {:?}: {} (measured {measured}){currency}\n",
            observation.edge,
            describe_disposition(&observation.disposition)
        ));
    }
    out
}

fn render_node_profile(capabilities: &ExecutorCapabilities) -> String {
    use cairn_common::node_profile::{CommandIdentity, FenceState, Measured};
    let Some(node) = capabilities.node.as_deref() else {
        return "- Host profile: shared (this executor reported no node profile)\n".to_string();
    };
    let answer = |measured: Measured| match measured {
        Measured::Yes => "yes",
        Measured::No => "no",
        Measured::Unmeasured => "unmeasured",
    };
    let mut out = String::from("- Host profile: dedicated\n");
    if let Some(error) = &node.profile_error {
        out.push_str(&format!("  - Node profile REFUSED: {}\n", one_line(error)));
    }
    let active = node.command_identity == CommandIdentity::Active;
    if let Some(profile) = &node.profile {
        out.push_str(&format!(
            "  - Executor account: {} (UID {}); command account: {} (UID {}), {}\n",
            profile.executor.account,
            profile.executor.uid,
            profile.command.account,
            profile.command.uid,
            if active {
                "active"
            } else if profile.command_launcher {
                "unverified: dedicated workloads are refused"
            } else {
                "provisioned but NOT active: agent commands still run as the executor account"
            }
        ));
        if let Some(orchestrator) = &profile.orchestrator {
            out.push_str(&format!(
                "  - Orchestrator account: {} (UID {})\n",
                orchestrator.account, orchestrator.uid
            ));
        }
        if let Some(policy) = &profile.resource_isolation {
            let allowed_cpus = policy
                .work_allowed_cpus
                .as_deref()
                .map_or_else(|| "no configured restriction".into(), one_line);
            out.push_str(&format!(
                "  - Resource isolation (configured):\n    - cairn-control.slice: MemoryMin {}, MemoryLow {}\n    - cairn-work.slice: MemoryHigh {}, MemoryMax {}, AllowedCPUs {}, TasksMax {}; GPU memory reservation {} GiB\n",
                bytes(policy.control_memory_min_bytes),
                bytes(policy.control_memory_low_bytes),
                bytes(policy.work_memory_high_bytes),
                bytes(policy.work_memory_max_bytes),
                allowed_cpus,
                policy.work_tasks_max,
                policy.gpu_memory_reserve_gib,
            ));
        }
    }
    out.push_str(&format!(
        "  - Commands can read the executor's credential: {}\n",
        answer(node.commands_read_executor_credential)
    ));
    out.push_str(&format!(
        "  - reflink: {}\n",
        match &node.reflink {
            cairn_common::cow::CowSupport::Supported { filesystem } =>
                format!("available ({filesystem})"),
            cairn_common::cow::CowSupport::Unsupported { filesystem, .. } =>
                format!("unavailable ({filesystem})"),
        }
    ));
    let Some(report) = &node.report else {
        out.push_str(&format!(
            "  - Root measurements: unmeasured ({})\n",
            one_line(node.report_error.as_deref().unwrap_or("no report"))
        ));
        return out;
    };
    out.push_str(&format!(
        "  - Command-account egress: {} ({}){}\n",
        match report.egress.state {
            FenceState::Enforced => "fenced",
            FenceState::Open => "OPEN",
            FenceState::Unmeasured => "unmeasured",
        },
        one_line(&report.egress.detail),
        if active {
            ""
        } else {
            "; ordinary agent commands do not use this account yet and are not fenced by it"
        }
    ));
    for privilege in &report.privileges {
        out.push_str(&format!(
            "  - {}: sudo {}; admin groups {}\n",
            privilege.account,
            answer(privilege.sudo),
            list_or(&privilege.admin_groups, "none")
        ));
    }
    for reach in &report.local_ssh_reach {
        out.push_str(&format!(
            "  - {}SSH key {} can log in to {} on this machine\n",
            reach
                .holder
                .as_ref()
                .map(|holder| format!("{holder}'s "))
                .unwrap_or_default(),
            reach.key,
            reach.account
        ));
    }
    for reason in &report.ssh_unmeasured {
        out.push_str(&format!("  - SSH reach unmeasured: {}\n", one_line(reason)));
    }
    if !report.settings.is_empty() {
        out.push_str("  - Host settings (root probe):\n");
    }
    for setting in &report.settings {
        out.push_str(&format!(
            "    - {}: {} ({})\n",
            one_line(&setting.name),
            answer(setting.applied),
            one_line(&setting.detail)
        ));
    }
    out
}

fn withheld_login_line(capabilities: &ExecutorCapabilities) -> String {
    use cairn_common::executor_protocol::{EdgeDisposition, EdgeId};
    const LINE: &str = "- Operator GitHub login from fenced runs";
    let edge = EdgeId::OperatorLoginReachable;
    let Some(containment) = capabilities.containment.as_ref() else {
        return format!("{LINE}: not measured yet\n");
    };
    let measured = containment
        .observations
        .iter()
        .find(|observation| observation.edge == edge);
    let state = match measured.map(|observation| &observation.disposition) {
        None => "not measured yet".to_string(),
        Some(EdgeDisposition::Refused { .. }) => match containment.edge_currency(edge) {
            Ok(()) => "refused".to_string(),
            Err(deficiency) => format!(
                "not current: refused when last probed, but {}; it reads refused again only once the executor re-probes",
                deficiency.describe()
            ),
        },
        Some(EdgeDisposition::Ambient { observed, .. })
        | Some(EdgeDisposition::Constrained { observed, .. }) => {
            format!("REACHABLE ({})", observed.detail)
        }
        Some(EdgeDisposition::Unmeasured { reason }) => format!("not measured: {reason}"),
    };
    format!("{LINE}: {state}\n")
}

fn render_nested_sandbox(
    capabilities: &ExecutorCapabilities,
    beat_observed_at_unix_ms: u64,
    heartbeat_age_ms: u64,
) -> String {
    use cairn_common::executor_protocol::SandboxLauncherClass;
    if !capabilities.os.eq_ignore_ascii_case("macos") {
        return String::new();
    }
    let Some(evidence) = &capabilities.sandbox else {
        return "- Nested Seatbelt (check lanes): not reported by this executor, so it takes no work that requires it\n".to_string();
    };
    let Some(context) = &evidence.nested_sandbox_write_context else {
        return format!(
            "- Nested Seatbelt (check lanes): unverified — this executor measured from its own process, which no check lane runs in, so it takes no work that requires it until it updates (it reported {}: {})\n",
            if evidence.nested_sandbox_write_available {
                "available"
            } else {
                "unavailable"
            },
            evidence.nested_sandbox_write_detail
        );
    };
    let short = |digest: &str| digest.chars().take(12).collect::<String>();
    let mut out = format!(
        "- Nested Seatbelt (check lanes): {} — {}\n",
        if evidence.nested_sandbox_write_available {
            "available"
        } else {
            "UNAVAILABLE"
        },
        evidence.nested_sandbox_write_detail
    );
    out.push_str(&format!(
        "  - Measured {}: launcher {}; credential floor {}; outer profile {}\n",
        age(beat_observed_at_unix_ms
            .saturating_sub(context.measured_at_unix_ms)
            .saturating_add(heartbeat_age_ms)),
        match context.launcher {
            SandboxLauncherClass::Unconfined => "unconfined (no inherited profile)",
            SandboxLauncherClass::ConfinedDescendant =>
                "confined descendant (the executor itself runs under an inherited profile)",
            SandboxLauncherClass::Unknown => "unknown (sandbox-exec did not launch)",
        },
        context.credential_floor_sha256.as_deref().map_or_else(
            || "not carried by check lanes".to_string(),
            |digest| format!("carried by check lanes, rules sha256 {}", short(digest))
        ),
        context.outer_profile_sha256.as_deref().map_or_else(
            || "none applied".to_string(),
            |digest| format!("sha256 {}", short(digest))
        ),
    ));
    out.push_str(&match &context.fingerprint {
        Some(fingerprint) => format!(
            "  - Fingerprint {}: the probe re-runs whenever it moves\n",
            short(fingerprint)
        ),
        None => "  - No fingerprint: an input could not be read, so the probe re-runs on every refresh rather than reuse this\n".to_string(),
    });
    out
}

fn render_macos_fence(
    capabilities: &ExecutorCapabilities,
    beat_observed_at_unix_ms: u64,
    heartbeat_age_ms: u64,
) -> String {
    use cairn_common::executor_protocol::{
        EdgeDisposition, EdgeId, ViolationRecoveryOutcome, ViolationStreamAccess,
    };
    if !capabilities.os.eq_ignore_ascii_case("macos") {
        return String::new();
    }
    let denials = capabilities
        .containment
        .as_ref()
        .and_then(|containment| {
            containment
                .observations
                .iter()
                .find(|observation| observation.edge == EdgeId::BatchSpawnFilesystemConfined)
        })
        .map(|observation| &observation.disposition);
    let denials = match denials {
        Some(EdgeDisposition::Refused { .. } | EdgeDisposition::Constrained { .. }) => {
            "denials fire".to_string()
        }
        Some(EdgeDisposition::Ambient { observed, .. }) => {
            format!("writes are not confined ({})", observed.detail)
        }
        Some(EdgeDisposition::Unmeasured { reason }) => format!("denials unmeasured ({reason})"),
        None => "denials not reported".to_string(),
    };
    let evidence = capabilities
        .sandbox
        .as_ref()
        .and_then(|evidence| evidence.violation_recovery.as_ref());
    // WHY: Each watcher is a `log stream` the executor runs only while fenced work needs it, so a
    // count that stays above 0 on an idle machine is a leak.
    let watchers = evidence
        .and_then(|evidence| evidence.live_watchers)
        .map(|count| {
            format!(
                "; {count} violation watcher{} running",
                if count == 1 { "" } else { "s" }
            )
        })
        .unwrap_or_default();
    let recovery = match evidence {
        None => "recovery not reported by this executor".to_string(),
        Some(evidence) => {
            let measured = age(beat_observed_at_unix_ms
                .saturating_sub(evidence.measured_at_unix_ms)
                .saturating_add(heartbeat_age_ms));
            match &evidence.outcome {
                ViolationRecoveryOutcome::Measured { detail } => format!(
                    "recovery measured {measured} {}: {detail}",
                    match evidence.access {
                        ViolationStreamAccess::Admin => "as an admin account",
                        ViolationStreamAccess::SudoRule => "through the operator's sudo rule",
                    }
                ),
                ViolationRecoveryOutcome::Unmeasured { reason } => {
                    format!("recovery unmeasured: {reason} (measured {measured})")
                }
            }
        }
    };
    format!("- Fence: {denials}; {recovery}{watchers}\n")
}

fn no_fence_summary(reason: &str) -> String {
    format!(
        "- Fence: none; this machine can't run fenced batches ({reason}), so placement offers it only work its fence dial leaves unfenced\n"
    )
}

fn linux_fence_summary(
    containment: &cairn_common::executor_protocol::ContainmentObservations,
) -> String {
    use cairn_common::executor_protocol::{EdgeDisposition, EdgeId};
    let socket = containment
        .observations
        .iter()
        .find(|observation| observation.edge == EdgeId::BatchSpawnHostSocketConfined)
        .map(|observation| &observation.disposition);
    let sockets = match socket {
        Some(EdgeDisposition::Refused { .. }) => "- Fence: writes and host sockets\n".to_string(),
        Some(EdgeDisposition::Ambient { observed, .. }) => format!(
            "- Fence: writes only; NOT socket-fenced; host sockets reachable ({})\n",
            observed.detail
        ),
        Some(EdgeDisposition::Constrained { observed, .. }) => format!(
            "- Fence: writes; host sockets constrained ({})\n",
            observed.detail
        ),
        Some(EdgeDisposition::Unmeasured { reason }) => {
            format!("- Fence: writes; host sockets unmeasured ({reason})\n")
        }
        None => "- Fence: writes; host sockets not reported by this executor\n".to_string(),
    };
    format!("{sockets}{}", credential_read_line(containment))
}

fn credential_read_line(
    containment: &cairn_common::executor_protocol::ContainmentObservations,
) -> String {
    use cairn_common::executor_protocol::{EdgeDisposition, EdgeId};
    let edge = EdgeId::FencedCredentialRead;
    let measured = containment
        .observations
        .iter()
        .find(|observation| observation.edge == edge)
        .map(|observation| &observation.disposition);
    let state = match measured {
        None => "not reported by this executor, so assume they are readable".to_string(),
        Some(EdgeDisposition::Refused { .. }) => match containment.edge_currency(edge) {
            Ok(()) => "refused when a command starts; one already running can read a single-file credential replaced since".to_string(),
            Err(deficiency) => format!(
                "not current: refused when last probed, but {}",
                deficiency.describe()
            ),
        },
        Some(
            EdgeDisposition::Ambient { observed, .. }
            | EdgeDisposition::Constrained { observed, .. },
        ) => format!("READABLE ({})", observed.detail),
        Some(EdgeDisposition::Unmeasured { reason }) => format!("not measured: {reason}"),
    };
    format!(
        "- Credential files from fenced runs: {state}. A run with `fence: allow` can read whatever its account can\n"
    )
}

fn describe_disposition(disposition: &cairn_common::executor_protocol::EdgeDisposition) -> String {
    use cairn_common::executor_protocol::EdgeDisposition;
    match disposition {
        EdgeDisposition::Refused { observed, .. } => {
            format!("Refused — {}", observed.detail)
        }
        EdgeDisposition::Constrained {
            envelope, observed, ..
        } => format!("Constrained to {envelope:?} — {}", observed.detail),
        EdgeDisposition::Ambient { observed, .. } => {
            format!("Ambient — {}", observed.detail)
        }
        EdgeDisposition::Unmeasured { reason } => format!("Unmeasured — {reason}"),
    }
}

// WHY: By digest because the version string cannot tell two builds apart: a month-stale CLI
// reported the same version as the runner's selection.
fn render_cli_build(capabilities: &ExecutorCapabilities) -> String {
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

fn render_rust_default(executor: &ExecutorInspection, pins: &[ProjectRustPin]) -> String {
    let capabilities = &executor.health.advertisement.capabilities;
    let probe = capabilities
        .toolchain_detection
        .as_ref()
        .and_then(|detection| {
            detection
                .probes
                .iter()
                .find(|probe| probe.toolchain == "rust")
        });
    let evidence = probe.and_then(|probe| probe.rust_default.as_ref());
    let Some(default) = evidence.and_then(|evidence| evidence.toolchain.as_deref()) else {
        let reason = evidence
            .and_then(|evidence| evidence.not_measured.as_ref())
            .map(|failure| failure.cause.as_str())
            .unwrap_or("this executor reported no rustup default evidence");
        return format!("  - rust default: unmeasured — {reason}\n");
    };
    // WHY: Rustup appends the host triple to a channel; a pin may name either form.
    let host = format!("-{}-", capabilities.arch);
    let channel = default
        .split_once(&host)
        .map_or(default, |(channel, _)| channel);
    let measured = evidence
        .and_then(|evidence| evidence.measured_at_unix_ms)
        .map(|at| {
            format!(
                ", measured {}",
                age(executor.captured_at_unix_ms.saturating_sub(at))
            )
        })
        .unwrap_or_default();
    let mut out = format!("  - rust default: {default} (`rustup default`{measured})\n");
    let cargo = probe
        .filter(|probe| probe.detected && probe.not_measured.is_none())
        .and_then(|probe| probe.detail.strip_prefix("cargo "))
        .and_then(|detail| detail.split_whitespace().next());
    for pin in pins {
        if !executor
            .project_eligibility
            .iter()
            .any(|project| project.project_id == pin.project_id && project.refusals.is_empty())
        {
            continue;
        }
        if pin.channel == channel || pin.channel == default {
            out.push_str(&format!(
                "    - rust default {channel} matches {}'s pinned {}\n",
                pin.project_key, pin.channel
            ));
        } else {
            let outside = cargo.map_or_else(
                || "cargo run outside a checkout has an unmeasured version".to_string(),
                |version| format!("cargo run outside a checkout uses {version}"),
            );
            out.push_str(&format!(
                "    - rust default {channel} differs from {}'s pinned {}: {outside}\n",
                pin.project_key, pin.channel
            ));
        }
    }
    if let Some(failure) = evidence.and_then(|evidence| evidence.not_measured.as_ref()) {
        out.push_str(&format!(
            "    - Latest rust default probe measured nothing: {}\n",
            failure.cause
        ));
    }
    out
}

fn render_toolchain_probes(
    capabilities: &ExecutorCapabilities,
    captured_at_unix_ms: u64,
) -> String {
    use cairn_common::executor_protocol::ToolchainProbeState;
    let Some(detection) = &capabilities.toolchain_detection else {
        return "- Toolchain probes: not reported by this executor\n".to_string();
    };
    let mut out = format!(
        "- Toolchain probes: run as account {} (home {})\n",
        detection.account, detection.home
    );
    if detection.probes.is_empty() {
        out.push_str("  - this executor probed for no toolchains\n");
        return out;
    }
    let ago = |at: u64| age(captured_at_unix_ms.saturating_sub(at));
    for probe in &detection.probes {
        let state = probe.state();
        let measured = probe
            .measured_at_unix_ms
            .map(|at| format!(", measured {}", ago(at)))
            .unwrap_or_default();
        let latest = match (&probe.not_measured, state) {
            (Some(failure), ToolchainProbeState::NotMeasured) => format!(
                " ({}); no probe has completed, so this is a gap, not an absence",
                ago(failure.at_unix_ms)
            ),
            (Some(failure), state) => format!(
                "; the latest probe, {}, measured nothing ({}), so the {} verdict stands",
                ago(failure.at_unix_ms),
                failure.cause,
                state.label()
            ),
            (None, _) => String::new(),
        };
        out.push_str(&format!(
            "  - {}: {} — `{}` at {} — {}{measured}{latest}\n",
            probe.toolchain,
            state.label(),
            probe.command,
            probe.resolved_path.as_deref().unwrap_or("not on PATH"),
            probe.detail
        ));
    }
    out
}

#[cfg(test)]
mod storage_section_tests {
    use super::{render_executor, render_node_storage};

    use super::tests::inspection;
    use cairn_common::executor_protocol::{
        DiskAccounting, DiskCategoryAccounting, DiskHealthStatus, DiskPathUsage,
        ExternalCacheBreakdown, MachineVolume, OccupiedTreeSkip, QuarantineTargetStrip,
        SkippedEntry, SkippedEntryOperation, SkippedEntryReason, StoragePressureBand,
        StoragePressureOutcome, StoragePressureReport,
    };
    use cairn_common::wire_vocabulary::Measurement;

    const GIB: u64 = 1024 * 1024 * 1024;

    fn tight_local() -> cairn_common::executor_protocol::ExecutorInspection {
        let mut executor = inspection("local", true);
        let at = executor.captured_at_unix_ms;
        executor.health.disk.status = DiskHealthStatus::Tight;
        executor.health.disk.watermark_bytes = 2 * GIB;
        executor.health.disk.critical_free_bytes = 16 * GIB;
        executor.health.disk.pressure_free_bytes = 64 * GIB;
        executor.health.machine.volume = Measurement::measured(
            at,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1_800 * GIB,
                free_bytes: 54 * GIB,
            },
        );
        executor.health.machine.disk_accounting = Measurement::measured(
            at.saturating_sub(120_000),
            DiskAccounting {
                used_bytes: 346 * GIB,
                categories: DiskCategoryAccounting {
                    retired_homes_bytes: 0,
                    managed_objects_bytes: 0,
                    live_cells_bytes: 24 * GIB,
                    warm_caches_bytes: 0,
                    external_managed_caches_bytes: 93 * GIB,
                    quarantines_bytes: 104 * GIB,
                    discards_bytes: 0,
                    temporary_other_bytes: 125 * GIB,
                    node_scratch_bytes: 0,
                    execution_output_bytes: 0,
                    former_build_root_bytes: 0,
                    external_caches: ExternalCacheBreakdown::default(),
                },
                other_top: vec![DiskPathUsage {
                    path: "cairn.db".into(),
                    bytes: 16 * GIB,
                }],
                ..DiskAccounting::default()
            },
        );
        executor
    }

    #[test]
    fn node_storage_names_each_node_and_never_reads_unmeasured_as_zero() {
        use cairn_common::executor_protocol::NodeStorageUsage;
        const GIB: u64 = 1 << 30;
        const HOUR: u64 = 60 * 60 * 1000;
        let captured = 100 * HOUR;
        let nodes = vec![
            NodeStorageUsage {
                scratch_id: "a".into(),
                owner_uri: "cairn://p/cairn/7909/1/builder".into(),
                scratch_bytes: Some(2 * GIB),
                cache_bytes: Some(40 * GIB),
                dirty: true,
                holds: 1,
                close_requested_at_unix_ms: Some(captured - 30 * HOUR),
            },
            NodeStorageUsage {
                scratch_id: "b".into(),
                ..NodeStorageUsage::default()
            },
        ];
        let mut out = String::new();
        render_node_storage(&mut out, " on the build volume", Some(&nodes), captured);
        assert!(
            out.contains("- Node storage on the build volume (logical bytes): 2 nodes · scratch 2.0 GiB · node caches 40.0 GiB · 1 not yet measured"),
            "{out}"
        );
        assert!(
            out.contains("cairn://p/cairn/7909/1/builder: scratch 2.0 GiB · cache 40.0 GiB · scratch holds writes not yet sent to the runner · held by 1 live process · node closed"),
            "{out}"
        );
        assert!(
            out.contains("past its 24 h cleanup target and still retried"),
            "{out}"
        );
        assert!(
            out.contains(
                "scratch b (owner not recorded): scratch not yet measured · cache not yet measured"
            ),
            "{out}"
        );
        let mut silent = String::new();
        render_node_storage(&mut silent, "", None, captured);
        assert!(silent.is_empty(), "an older executor reports no nodes");
    }

    #[test]
    #[allow(clippy::redundant_closure_call)]
    fn storage_names_inodes_and_a_full_host_temp_filesystem() {
        use cairn_common::executor_protocol::{DiskHealthStatus, HostTempVolume};
        const TABLE: u64 = 1_048_576;
        let mut executor = tight_local();
        let captured = executor.captured_at_unix_ms;
        let volume = |free_inodes: Option<u64>| {
            Measurement::measured(
                captured,
                MachineVolume {
                    total_bytes: 1_800 * GIB,
                    free_bytes: 540 * GIB,
                    total_inodes: free_inodes.map(|_| TABLE),
                    free_inodes,
                },
            )
        };
        executor.health.machine.volume = volume(Some(0));
        executor.health.disk.status = DiskHealthStatus::Full;
        executor.health.machine.host_temp = Some(Measurement::measured(
            captured,
            HostTempVolume {
                path: "/tmp".into(),
                filesystem: Some("tmpfs".into()),
                total_bytes: 63 * GIB,
                free_bytes: 60 * GIB,
                total_inodes: Some(TABLE),
                free_inodes: Some(0),
            },
        ));
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("- Host temp: /tmp (tmpfs 63.0 GiB) is out of inodes: 0 free of 1,048,576. Its holders are unattributed: fenced Cairn work can write here beside the host's other users."),
            "{rendered}"
        );
        assert!(!rendered.contains("other tenants"), "{rendered}");
    }

    #[test]
    fn storage_guard_lines_name_floor_latch_and_freshness_without_inventing_zero() {
        use cairn_common::executor_protocol::{GuardAdmission, GuardedVolume, StorageGuardReport};
        let mut executor = tight_local();
        let captured = executor.captured_at_unix_ms;
        assert!(
            render_executor(&executor).contains("- Storage guard: not reported by this executor\n")
        );
        executor.health.machine.storage_guard = Some(StorageGuardReport {
            write_coverage: Vec::new(),
            observed_at_unix_ms: captured - 1_000,
            registrations: 2,
            sample_period_ms: 1_000,
            freshness_ms: 5_000,
            inventory_age_ms: Some(400),
            inventory_error: None,
            quiet_resident_episodes: Vec::new(),
            volumes: vec![
                GuardedVolume {
                    volume: Some("dev:64769".into()),
                    roots: vec!["/tmp".into()],
                    admission: GuardAdmission::Closed,
                    total_bytes: Some(63 * GIB),
                    free_bytes: Some(5 * GIB),
                    threshold_bytes: Some(6 * GIB),
                    resume_bytes: Some(7 * GIB),
                    reserved_bytes: 2 * GIB,
                    sample_age_ms: Some(1_000),
                    sample_gap_ms: Some(1_300),
                    scheduling_delay_ms: Some(300),
                    ..GuardedVolume::default()
                },
                GuardedVolume {
                    roots: vec!["/mnt/stuck".into()],
                    error: Some("capacity worker disconnected".into()),
                    ..GuardedVolume::default()
                },
            ],
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("- Storage guard: 2 registrations, sampling every 1.0 s; a reading older than 5.0 s holds admission\n")
                && rendered.contains("  - /tmp: admission CLOSED; 5.0 GiB free of 63.0 GiB, floor 6.0 GiB (reopens at 7.0 GiB), 2.0 GiB reserved; sampled 2s ago, gap 1.3 s, 300 ms late\n")
                && rendered.contains("  - /mnt/stuck: admission held: no fresh sample; free space not sampled; never sampled; last probe failed: capacity worker disconnected\n"),
            "{rendered}"
        );
    }

    #[test]
    fn the_storage_section_names_thresholds_categories_and_what_is_not_cairns() {
        let rendered = render_executor(&tight_local());
        assert!(
            rendered.contains(
                "Cairn holds 346.0 GiB (logical bytes, accounting 2m ago): live cells 24.0 GiB"
            ) && rendered.contains("external caches 93.0 GiB")
                && rendered.contains("quarantines 104.0 GiB")
                && rendered.contains("other 125.0 GiB (cairn.db 16.0 GiB)"),
            "{rendered}"
        );
    }

    #[test]
    fn unreclaimable_holdings_and_a_former_build_root_are_named() {
        use cairn_common::executor_protocol::{UnreclaimableHolding, UnreclaimableReason};
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let mut accounting = executor
            .health
            .machine
            .disk_accounting
            .value()
            .unwrap()
            .clone();
        accounting.categories.former_build_root_bytes = 252 * GIB;
        accounting.unreclaimable = vec![
            UnreclaimableHolding {
                path: "jj-stores".into(),
                bytes: 129 * GIB,
                newest_modified_unix_ms: Some(at - 5 * 60_000),
                reason: UnreclaimableReason::Undecided,
                owner: Some("performance".into()),
                issue: Some("cairn://p/cairn/6757".into()),
            },
            UnreclaimableHolding {
                path: "mystery".into(),
                bytes: 2 * GIB,
                newest_modified_unix_ms: None,
                reason: UnreclaimableReason::Unclaimed,
                owner: None,
                issue: None,
            },
        ];
        accounting.unreclaimable_truncated = 1;
        executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Unreclaimable holdings: 3 (131.0 GiB; no retention rule reaches these bytes)\n\
                 \x20 - `jj-stores`: 129.0 GiB, last written 5m ago, undecided, owner performance, rule owed by cairn://p/cairn/6757\n\
                 \x20 - `mystery`: 2.0 GiB, last written unknown, unclaimed\n\
                 \x20 - and 1 more not listed\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn each_former_build_root_is_named_with_where_its_retirement_stands() {
        use cairn_common::executor_protocol::{
            FormerBuildRootBytes, FormerBuildRootReport, FormerBuildRootState,
        };
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let mut accounting = executor
            .health
            .machine
            .disk_accounting
            .value()
            .unwrap()
            .clone();
        accounting.categories.former_build_root_bytes = 12 * GIB;
        executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
        executor.health.machine.former_build_roots = vec![
            FormerBuildRootReport {
                root: "/Users/m/.cairn".into(),
                home: true,
                state: FormerBuildRootState::Held,
                first_retired_at_unix_ms: at - 10 * 60_000,
                last_pass_at_unix_ms: Some(at - 5 * 60_000),
                measured_at_unix_ms: Some(at - 5 * 60_000),
                measurement_complete: true,
                bytes: FormerBuildRootBytes {
                    quarantines_bytes: 3 * GIB,
                    ..FormerBuildRootBytes::default()
                },
                held_until_unix_ms: Some(at + 3 * 86_400_000),
                detail: None,
                reclaimed_bytes: 250 * GIB,
            },
            FormerBuildRootReport {
                root: "/Volumes/Old".into(),
                home: false,
                state: FormerBuildRootState::Unavailable,
                first_retired_at_unix_ms: at - 60_000,
                last_pass_at_unix_ms: Some(at - 60_000),
                measured_at_unix_ms: None,
                measurement_complete: false,
                bytes: FormerBuildRootBytes::default(),
                held_until_unix_ms: None,
                detail: Some("/Volumes/Old is not reachable".into()),
                reclaimed_bytes: 0,
            },
        ];
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Former build root /Volumes/Old: not yet measured; unavailable; nothing under it is touched until it is reachable as itself (/Volumes/Old is not reachable). Reclaimed"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn a_restarted_executor_shows_the_last_walks_names_as_restored() {
        use cairn_common::executor_protocol::{
            RestoredHoldings, UnreclaimableHolding, UnreclaimableReason,
        };
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        executor.health.machine.disk_accounting = Measurement::default();
        executor.health.machine.restored_holdings = Some(RestoredHoldings {
            measured_at_unix_ms: at - 10 * 60_000,
            other_top: vec![DiskPathUsage {
                path: "jj-stores".into(),
                bytes: 129 * GIB,
            }],
            unreclaimable: vec![UnreclaimableHolding {
                path: "jj-stores".into(),
                bytes: 129 * GIB,
                newest_modified_unix_ms: None,
                reason: UnreclaimableReason::Undecided,
                owner: Some("performance".into()),
                issue: Some("cairn://p/cairn/6757".into()),
            }],
            former_build_root_bytes: 0,
            quarantines_bytes: 0,
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- As of the last walk (restored), 10m ago: largest other jj-stores 129.0 GiB\n"
            ),
            "{rendered}"
        );
        executor
            .health
            .machine
            .restored_holdings
            .as_mut()
            .unwrap()
            .quarantines_bytes = 3 * GIB;
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- As of the last walk (restored), 10m ago: quarantines 3.0 GiB; largest other jj-stores 129.0 GiB\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn the_storage_section_names_the_build_root_present_absent_and_pending() {
        use cairn_common::executor_protocol::{
            BuildVolumeReport, BuildVolumeState, SuspendedCellReport,
        };
        use cairn_common::wire_vocabulary::Measurement;
        const TIB: u64 = 1024 * GIB;
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        executor.health.build_volume = Some(BuildVolumeReport {
            root: "/Volumes/Builds/cairn".into(),
            state: BuildVolumeState::Present {
                mount_point: Some("/Volumes/Builds".into()),
            },
            since_unix_ms: at,
            suspended_cells: Vec::new(),
            readopted_cells: 2,
        });
        executor.health.machine.build_volume = Some(Measurement::measured(
            at,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 36 * TIB / 10,
                free_bytes: 32 * TIB / 10,
            },
        ));
        let present = render_executor(&executor);
        #[allow(clippy::single_element_loop)]
        for expected in [
            "- Build root: /Volumes/Builds/cairn — present on volume /Volumes/Builds: 3.2 TiB free of 3.6 TiB",
        ] {
            assert!(present.contains(expected), "{expected}\n{present}");
        }

        executor.health.build_volume = Some(BuildVolumeReport {
            root: "/Volumes/Builds/cairn".into(),
            state: BuildVolumeState::Absent {
                reason: "the build volume is not mounted (marker not found)".into(),
            },
            since_unix_ms: at,
            suspended_cells: (0..7)
                .map(|index| SuspendedCellReport {
                    project_id: "p".into(),
                    cell_id: format!("slot-{index}"),
                    holder: String::new(),
                })
                .collect(),
            readopted_cells: 0,
        });
        executor.health.machine.build_volume = None;
        let absent = render_executor(&executor);
        assert!(
            absent.contains("the build volume is not mounted (marker not found); this machine accepts no work that needs a cell until it returns; 7 cells suspended"),
            "{absent}"
        );

        assert_eq!(
            super::render_pending_build_root(
                Some(std::path::Path::new("/Volumes/Builds/cairn")),
                None
            ),
            "- Build root change pending: configured /Volumes/Builds/cairn, in effect the home until the runner restarts\n"
        );
        assert_eq!(
            super::render_pending_build_root(
                Some(std::path::Path::new("/Volumes/Builds/cairn")),
                Some("/Volumes/Builds/cairn")
            ),
            ""
        );
    }

    #[test]
    fn partial_accounting_suppresses_the_not_cairns_inference() {
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let mut accounting = executor
            .health
            .machine
            .disk_accounting
            .value()
            .unwrap()
            .clone();
        accounting.skipped = vec![SkippedEntry {
            path: "build-slots/p/slot-3".into(),
            operation: SkippedEntryOperation::ReadMetadata,
            reason: SkippedEntryReason::PermissionDenied,
        }];
        executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Accounting skipped:\n  - `build-slots/p/slot-3` (ReadMetadata, PermissionDenied)\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn each_retired_executor_home_is_named_with_its_bytes_and_state() {
        use cairn_common::executor_protocol::{RetiredHomeAccounting, RetiredHomeState};
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let mut accounting = executor
            .health
            .machine
            .disk_accounting
            .value()
            .unwrap()
            .clone();
        let home = |path: &str, bytes: u64, state| RetiredHomeAccounting {
            path: path.into(),
            bytes,
            retired_at_unix_ms: at,
            state,
        };
        accounting.categories.retired_homes_bytes = 225 * GIB;
        accounting.retired_homes = vec![
            home(
                "/home/bleu/.cairn-executor",
                224 * GIB,
                RetiredHomeState::Reclaiming,
            ),
            home(
                "/home/bleu/.cairn-b",
                3 * GIB,
                RetiredHomeState::Held {
                    pids: vec![1, 2, 3],
                    unknown: false,
                    detail: None,
                },
            ),
            home(
                "/home/bleu/.cairn",
                GIB,
                RetiredHomeState::RetainedRunnerState {
                    bytes_freed: 37 * GIB,
                    at_unix_ms: at,
                },
            ),
            home(
                "/Users/dev/.cairn-executor",
                0,
                RetiredHomeState::Reclaimed {
                    bytes_freed: 193 * GIB,
                    at_unix_ms: at,
                },
            ),
            home(
                "/srv/odd",
                GIB,
                RetiredHomeState::Refused {
                    reason: "it is a symbolic link".into(),
                },
            ),
        ];
        executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
        let rendered = render_executor(&executor);
        for expected in [
            "- Retired executor home /home/bleu/.cairn-executor (retired ",
            "1.0 GiB, left alone: it is a symbolic link",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in {rendered}"
            );
        }
    }

    #[test]
    fn volume_discards_name_their_owner_last_pass_resume_point_and_refusal() {
        use cairn_common::executor_protocol::{
            VolumeDiscardOwner, VolumeDiscardPass, VolumeDiscardProgress, VolumeDiscardRefusal,
            VolumeDiscardRefusalKind, VolumeDiscardReport, VolumeDiscardVolume,
        };
        const HOUR: u64 = 60 * 60 * 1_000;
        let mut executor = tight_local();
        let at = 1_800_000_000_000;
        executor.captured_at_unix_ms = at;
        executor.health.disk.volume_discards = Some(VolumeDiscardReport {
            owner: VolumeDiscardOwner::Executor,
            volumes: vec![
                VolumeDiscardVolume {
                    path: "/home/bleu/.cairn-exec".into(),
                    in_progress: None,
                    last_pass: Some(VolumeDiscardPass {
                        started_at_unix_ms: at - 3 * HOUR,
                        finished_at_unix_ms: at - 2 * HOUR,
                        total_bytes: 3_400 * GIB,
                        trimmed_bytes: 3_000 * GIB,
                        busy_ms: 480_000,
                    }),
                    refusal: None,
                    next_due_unix_ms: Some(at + 166 * HOUR),
                },
                VolumeDiscardVolume {
                    path: "/cairn-data".into(),
                    in_progress: Some(VolumeDiscardProgress {
                        started_at_unix_ms: at - HOUR,
                        next_offset_bytes: 64 * GIB,
                        total_bytes: 1_024 * GIB,
                        trimmed_bytes: 60 * GIB,
                        busy_ms: 30_000,
                    }),
                    last_pass: None,
                    refusal: Some(VolumeDiscardRefusal {
                        kind: VolumeDiscardRefusalKind::NotPermitted,
                        detail: "Fix, as root: `sudo scripts/setup-self-hosted-runner-linux.sh --executor-user bleu`".into(),
                        at_unix_ms: at - 60_000,
                        retry_after_unix_ms: at + 23 * HOUR,
                    }),
                    next_due_unix_ms: Some(at + 23 * HOUR),
                },
            ],
        });
        let rendered = render_executor(&executor);
        #[allow(clippy::single_element_loop)]
        for expected in [
            "  - `/cairn-data`: no pass has reached the end yet; pass started 1h ago at 64.0 GiB of 1.0 TiB, 60.0 GiB discarded so far, resuming at the next idle window; NOT PERMITTED 1m ago: Fix, as root: `sudo scripts/setup-self-hosted-runner-linux.sh --executor-user bleu` (asks again at the next attach or in 23h)\n",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in {rendered}"
            );
        }
    }

    #[test]
    fn external_caches_are_the_lever_left_only_when_no_cell_in_use_holds_space() {
        use cairn_common::executor_protocol::{StorageWithheld, StorageWithheldReason};
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let withheld = |reason, bytes, unmeasured| StorageWithheld {
            reason,
            bytes,
            count: 1,
            unmeasured,
        };
        let caches = withheld(StorageWithheldReason::CachesOwnerRetained, 3 * GIB, false);
        let cell =
            |bytes, unmeasured| withheld(StorageWithheldReason::LeasedCells, bytes, unmeasured);
        let mut render = |withheld: Vec<StorageWithheld>| {
            executor.health.disk.pressure = Some(StoragePressureReport {
                cause: Default::default(),
                at_unix_ms: at - 60_000,
                band: StoragePressureBand::Pressure,
                target_bytes: 10 * GIB,
                free_bytes_before: 38 * GIB,
                free_bytes_after: 38 * GIB,
                reclaimed_by_rung: Vec::new(),
                outcome: StoragePressureOutcome::Unrelieved,
                rearm_below_free_bytes: Some(30 * GIB),
                held_bytes: withheld.iter().map(|held| held.bytes).sum(),
                withheld,
                occupied_skips: Vec::new(),
            });
            render_executor(&executor)
        };

        let idle = render(vec![caches]);
        assert!(
            idle.contains("- Next action: 3.0 GiB in external caches"),
            "{idle}"
        );
        assert!(idle.contains("is the lever left"), "{idle}");

        let measured = render(vec![cell(163 * GIB, false), caches]);
        assert!(!measured.contains("is the lever left"), "{measured}");
        for expected in [
            "- Not reclaimed: 163.0 GiB in 1 cell in use",
            "- Next action: the operator can trim 3.0 GiB in external caches",
            "another pass early if enough of the space in cells in use goes idle",
            "when enough of the space in cells in use goes idle",
        ] {
            assert!(
                measured.contains(expected),
                "missing {expected:?}:\n{measured}"
            );
        }

        let small = render(vec![cell(GIB, false), caches]);
        assert!(
            small.contains("- Next action: the operator can trim 3.0 GiB"),
            "a cell too small to re-arm the pass is not worth waiting for:\n{small}"
        );

        let unmeasured = render(vec![cell(0, true)]);
        assert!(
            unmeasured.contains("- Not reclaimed: at least 0 B in 1 cell in use"),
            "{unmeasured}"
        );
        assert!(
            !unmeasured.contains("the operator can trim"),
            "{unmeasured}"
        );
    }

    #[test]
    fn occupancy_skips_name_their_rule_and_strips_name_what_they_did_not_consult() {
        use cairn_common::executor_protocol::{
            OccupancyLineageReport, OccupancyRule, WithheldProcess,
        };
        let mut executor = tight_local();
        let at = executor.captured_at_unix_ms;
        let skip = |rule, pid: Option<u32>, process: Option<&str>| OccupiedTreeSkip {
            path: "build-slots/cairn/slot-1.quarantine-1".into(),
            pid,
            unknown: !matches!(
                rule,
                OccupancyRule::Cwd | OccupancyRule::Executable | OccupancyRule::OpenFile
            ),
            rule: Some(rule),
            process: process.map(Into::into),
            executable: None,
            held_path: None,
            container: None,
        };
        let skips = vec![
            (
                OccupiedTreeSkip {
                    held_path: Some("target/debug/deps/libcairn.rlib".into()),
                    ..skip(OccupancyRule::OpenFile, Some(4411), Some("cargo"))
                },
                "occupied by pid 4411 (cargo): open file target/debug/deps/libcairn.rlib; released when it closes or exits",
            ),
            (
                OccupiedTreeSkip {
                    executable: Some("/usr/bin/sudo".into()),
                    container: Some("coalition 19563".into()),
                    ..skip(OccupancyRule::WithheldInLineage, Some(4414), Some("sudo"))
                },
                "occupancy unknown: pid 4414 (sudo, /usr/bin/sudo) withholds its descriptors and runs in the executor's own coalition 19563; released when it exits",
            ),
        ];
        executor.health.disk.pressure = Some(StoragePressureReport {
            cause: Default::default(),
            at_unix_ms: at - 60_000,
            band: StoragePressureBand::Pressure,
            target_bytes: 10 * GIB,
            free_bytes_before: 58 * GIB,
            free_bytes_after: 58 * GIB,
            reclaimed_by_rung: Vec::new(),
            outcome: StoragePressureOutcome::Unrelieved,
            rearm_below_free_bytes: None,
            held_bytes: 0,
            withheld: Vec::new(),
            occupied_skips: skips.iter().map(|(skip, _)| skip.clone()).collect(),
        });
        let login = |pid| WithheldProcess {
            pid,
            name: Some("login".into()),
            executable: Some("/usr/bin/login".into()),
            container: "coalition 803".into(),
        };
        executor.health.disk.quarantine_targets_stripped = vec![QuarantineTargetStrip {
            path: "build-slots/cairn/slot-1268.quarantine-1".into(),
            bytes: 22 * GIB,
            at_unix_ms: at - 60_000,
            withheld_outside_lineage: vec![login(20461), login(6751)],
            withheld_outside_lineage_truncated: 0,
        }];
        executor.health.disk.occupancy_lineage = Some(OccupancyLineageReport {
            current: Some("coalition 19563".into()),
            containers: vec!["coalition 4759".into(), "coalition 19563".into()],
            unknown: None,
        });

        let rendered = render_executor(&executor);
        for (_, line) in &skips {
            assert!(
                rendered.contains(&format!("`build-slots/cairn/slot-1.quarantine-1` {line}")),
                "missing {line:?}:\n{rendered}"
            );
        }
        assert!(
            rendered.contains(
                "`build-slots/cairn/slot-1268.quarantine-1` 22.0 GiB 1m ago; not consulted: pid 20461 login (/usr/bin/login, coalition 803), pid 6751 login (/usr/bin/login, coalition 803), withheld by the kernel, and outside the executor's lineage or in another cell's command cgroup"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "- Occupancy lineage: coalition 19563; earlier launches this boot: coalition 4759"
            ),
            "{rendered}"
        );

        executor.health.disk.occupancy_lineage = Some(OccupancyLineageReport {
            unknown: Some("coalition info: Operation not permitted".into()),
            ..OccupancyLineageReport::default()
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Occupancy lineage: unknown (coalition info: Operation not permitted); any process whose holdings the kernel withholds makes a quarantine's occupancy unknown"
            ),
            "{rendered}"
        );
    }
}

#[cfg(test)]
mod storage_verdict_tests {
    use super::render_executor;
    use super::tests::inspection;
    use cairn_common::executor_protocol::{
        DiskHealthStatus, SkippedEntry, SkippedEntryOperation, SkippedEntryReason,
        StorageAlarmVerification, StorageReclamationAlarm, StorageReclamationHealth,
        StorageSweepStatus,
    };

    fn alarm(verification: StorageAlarmVerification) -> StorageReclamationAlarm {
        StorageReclamationAlarm {
            path: "/cairn/build-slots/acme/slot-3.quarantine-1750000000000".into(),
            first_permanent_unix_ms: 100_000,
            attempts: 7,
            bytes: 18 * 1024 * 1024 * 1024,
            last_error: "Permission denied (os error 13)".into(),
            survivors: "target/debug/build, .cargo-lock".into(),
            verification,
        }
    }

    #[test]
    fn an_outstanding_alarm_degrades_an_otherwise_healthy_volume() {
        let mut executor = inspection("local", true);
        executor.health.disk.status = DiskHealthStatus::Ok;
        executor.health.disk.reclamation = Some(StorageReclamationHealth {
            outstanding: 2,
            alarms: vec![alarm(StorageAlarmVerification::Observed)],
        });

        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("slot-3.quarantine-1750000000000"),
            "the operator needs the path to act on: {rendered}"
        );
        assert!(
            rendered.contains("Permission denied (os error 13)"),
            "the last error is what says why it is stuck: {rendered}"
        );
        assert!(rendered.contains("target/debug/build"), "{rendered}");
    }

    #[test]
    fn a_partial_sweep_names_what_it_skipped() {
        let mut executor = inspection("local", true);
        executor.health.disk.status = DiskHealthStatus::Ok;
        executor.health.disk.sweep_status = StorageSweepStatus::Completed;
        executor.health.disk.reclamation = Some(StorageReclamationHealth::default());
        executor.health.disk.cleanup_skipped_entries = Some(3);
        executor.health.disk.cleanup_skipped = vec![
            SkippedEntry {
                path: "build-slots/p/slot-7.quarantine-1".into(),
                operation: SkippedEntryOperation::Remove,
                reason: SkippedEntryReason::PermissionDenied,
            },
            SkippedEntry {
                path: "build-slots/p/slot-8.quarantine-2".into(),
                operation: SkippedEntryOperation::Measure,
                reason: SkippedEntryReason::Other,
            },
        ];
        executor.health.disk.cleanup_skipped_truncated = 1;

        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "sweep Completed, partial: 3 skipped (`build-slots/p/slot-7.quarantine-1`, `build-slots/p/slot-8.quarantine-2`, …)\n"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("`build-slots/p/slot-7.quarantine-1` (Remove, PermissionDenied)"),
            "{rendered}"
        );
        assert!(
            rendered.contains("`build-slots/p/slot-8.quarantine-2` (Measure, Other)"),
            "{rendered}"
        );
    }

    #[test]
    fn a_latched_sweep_names_what_is_blocking_admission() {
        let mut executor = inspection("local", true);
        executor.health.disk.status = DiskHealthStatus::Ok;
        executor.health.disk.sweep_status = StorageSweepStatus::Completed;
        executor.health.disk.cleanup_blocked = true;
        executor.health.disk.cleanup_last_error = Some(
            "write executor state failed for /h/build-slots/.authority/slot-1/state.json: No space left on device"
                .into(),
        );
        executor.health.disk.cleanup_failing_path =
            Some("/h/build-slots/.authority/slot-1/state.json".into());

        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Cleanup blocking admission: write executor state failed for /h/build-slots/.authority/slot-1/state.json: No space left on device (failing path `/h/build-slots/.authority/slot-1/state.json`)"
            ),
            "{rendered}"
        );
    }
}

fn inline_skip_paths(skipped: &[SkippedEntry], count: usize) -> String {
    const INLINE_SKIP_PATHS: usize = 3;
    let mut paths = skipped
        .iter()
        .take(INLINE_SKIP_PATHS)
        .map(|entry| format!("`{}`", entry.path))
        .collect::<Vec<_>>();
    if count > paths.len() {
        paths.push("…".to_string());
    }
    paths.join(", ")
}

fn list_or(values: &[String], empty: &str) -> String {
    if values.is_empty() {
        empty.to_string()
    } else {
        values.join(", ")
    }
}

fn plural(count: usize, one: &str, many: &str) -> String {
    if count == 1 {
        format!("{count} {one}")
    } else {
        format!("{count} {many}")
    }
}

#[cfg(test)]
mod blocked_question_tests {
    use super::render_blocked_questions;
    use cairn_fleet::purpose::PurposeKey;
    use cairn_fleet::purpose::{
        Confirmation, DebtPlacement, DebtRowState, ItemPhase, PurposeDebtRow, RetirementCause,
    };

    #[test]
    fn blocked_questions_name_unplaced_and_reloaded_debts() {
        let fleet = cairn_fleet::Fleet::<()>::default();
        let unplaced = PurposeKey::main_cadence("p", "rust-tests", "linux");
        fleet.admit_purpose_for_test(&unplaced, &("queued".into(), "q".into()), 10);
        fleet.admit_purpose_for_test(&unplaced, &("newer".into(), "n".into()), 20);
        let reloaded = PurposeKey::main_cadence("p", "rust-tests", "macos");
        fleet.reload_purpose_debts_for_test(
            vec![PurposeDebtRow {
                key: reloaded.clone(),
                request: ("stranded".into(), "s".into()),
                state: DebtRowState::Live,
                phase: ItemPhase::Dispatched,
                placement: DebtPlacement {
                    executor_id: "remote-mac".into(),
                    generation: 4,
                    dispatched_at_unix_ms: 5,
                    awaiting_post_boot_account: false,
                },
                cause: None::<RetirementCause>,
                confirmation: None::<Confirmation>,
                retired_at_unix_ms: None,
            }],
            1_000,
        );

        let all = render_blocked_questions(&fleet.blocked_questions(None, 2_000), None);
        assert!(all.contains(&format!("### {unplaced}")), "{all}");
        assert!(
            all.contains("- Machine: never placed on a machine"),
            "{all}"
        );
        assert!(all.contains(&format!("### {reloaded}")), "{all}");
        assert!(all.contains("- Machine: on remote-mac"), "{all}");

        let one =
            render_blocked_questions(&fleet.blocked_questions(Some("remote-mac"), 2_000), None);
        assert!(!one.contains("never placed"), "{one}");
        assert_eq!(
            render_blocked_questions(&fleet.blocked_questions(Some("elsewhere"), 2_000), None),
            "",
            "a machine holding no debt renders nothing"
        );
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use cairn_common::wire_vocabulary::MeasurementGap;

    use super::*;
    use cairn_common::executor_protocol::{
        BuildPrerequisiteCheck, CpuPressure, EvictedCellReport, MachineMemory, MachineVolume,
        RemoteAttachAttempt, ResidentOccupancyEvidence, ResourceReservation, ToolchainDetection,
        ToolchainProbe,
    };

    pub(crate) use cairn_fleet::testing::executors::inspection;
    use cairn_fleet::testing::executors::CAPTURED_AT;

    fn runner_event(
        id: &str,
        kind: &str,
        at: u64,
        executor_id: Option<&str>,
        generation: Option<u64>,
        cause: Option<&str>,
    ) -> cairn_fleet::runner_events::StoredRunnerEvent {
        cairn_fleet::runner_events::StoredRunnerEvent {
            id: id.into(),
            kind: kind.into(),
            occurred_at_ms: at,
            executor_id: executor_id.map(Into::into),
            generation,
            cause: cause.map(Into::into),
            detail: serde_json::json!({}),
        }
    }

    fn attached_journal() -> cairn_fleet::runner_events::JournalState {
        cairn_fleet::runner_events::JournalState {
            attached: true,
            ..Default::default()
        }
    }

    fn executor_name(id: &str) -> String {
        match id {
            "colocated" => "local".into(),
            "fedora-id" => "fedora".into(),
            other => other.into(),
        }
    }

    #[test]
    fn runner_events_name_machines_generations_and_the_lanes_each_end_took() {
        let mut gap = runner_event("gap", "journal_gap", 400_000, None, None, None);
        gap.detail = serde_json::json!({"reason": "pruned_age", "count": 12});
        let window = cairn_fleet::runner_events::RunnerEventsWindow {
            since_ms: CAPTURED_AT.saturating_sub(3_600_000),
            recent: vec![
                runner_event(
                    "detach",
                    "executor_detached",
                    CAPTURED_AT - 1_000,
                    Some("fedora-id"),
                    Some(5),
                    Some("read executor message failed: Connection reset by peer"),
                ),
                runner_event(
                    "reset",
                    "executor_link_reset",
                    CAPTURED_AT - 2_000,
                    Some("colocated"),
                    Some(2),
                    Some(
                        "heartbeats kept arriving but the facts they carry were last measured 1009658ms ago",
                    ),
                ),
                runner_event(
                    "stall",
                    "runtime_stall",
                    CAPTURED_AT - 3_000,
                    None,
                    None,
                    Some("Runner Tokio runtime stall detected"),
                ),
            ],
            counts: vec![
                ("executor_detached".into(), 1),
                ("executor_link_reset".into(), 1),
                ("executor_protocol_incompatible".into(), 9),
                ("runtime_stall".into(), 1),
            ],
            protocol_refusals: vec![cairn_fleet::runner_events::ProtocolRefusals {
                expected: 151,
                received: 150,
                machines: 4,
            }],
            lanes_lost: [("detach".to_string(), 3), ("reset".to_string(), 1)].into(),
            oldest_retained_ms: Some(300_000),
            last_gap: Some(gap),
        };
        let rendered = render_runner_events(
            &Ok(window),
            &attached_journal(),
            executor_name,
            CAPTURED_AT,
            None,
        );
        assert!(rendered.contains("executor_detached fedora gen 5: read executor message failed: Connection reset by peer; 3 check lanes ended on this generation"), "{rendered}");
        assert!(
            rendered.contains("last gap pruned_age, 12 rows, "),
            "{rendered}"
        );
    }

    #[test]
    fn a_quiet_hour_still_says_what_clears_the_table() {
        let window = cairn_fleet::runner_events::RunnerEventsWindow {
            since_ms: CAPTURED_AT.saturating_sub(3_600_000),
            ..Default::default()
        };
        let journal = cairn_fleet::runner_events::JournalState {
            attached: true,
            dropped: 7,
            last_error: Some("runner event journal write failed: disk full".into()),
        };
        let rendered =
            render_runner_events(&Ok(window), &journal, executor_name, CAPTURED_AT, None);
        assert!(
            rendered.contains("Journal writer: runner event journal write failed: disk full."),
            "{rendered}"
        );
    }

    #[test]
    fn an_unreadable_journal_renders_as_unavailable() {
        let rendered = render_runner_events(
            &Err("no such table: runner_events".into()),
            &attached_journal(),
            executor_name,
            CAPTURED_AT,
            Some("database writes stuck: pooled write held 61 s"),
        );
        assert!(rendered.starts_with(
            "\n## Runner events (last hour)\n\nRunner degraded: database writes stuck:"
        ));
        assert!(rendered.contains(
            "Unavailable: could not read the runner event journal (no such table: runner_events)."
        ));
    }

    pub(super) fn cached_slot() -> cairn_common::executor_protocol::PersistentCellState {
        serde_json::from_value(serde_json::json!({
            "executorId": "executor-private-uuid", "projectId": "project-private-uuid",
            "slotId": "slot-1", "path": "/private/machine/build-slots/CAIRN/slot-1",
            "repository": "/private/repository", "authorityPath": "/private/authority",
            "lifecycle": "idle", "cellEpoch": 2, "lastSealedCommit": "abcdef1234567890",
            "lastUsedUnixMs": CAPTURED_AT - 120_000, "sizeBytes": 2048,
            "occupancy": {}
        }))
        .unwrap()
    }

    #[test]
    fn a_fenced_per_call_cell_is_named_by_its_owner() {
        use cairn_common::executor_protocol::{
            CommandAttemptOwnership, CommandBatchOwnership, CommandItemOwnership,
            CommandPhysicalProcessIdentity, CommandProcessParentEvidence, DrainingCommandOwnership,
        };
        let mut executor = inspection("local", true);
        let mut fenced = cached_slot();
        fenced.authority_path = "/private/machine/build-slots/CAIRN/.authority/slot-1".into();
        fenced.occupancy.draining = Some(DrainingCommandOwnership {
            cell_epoch: 3,
            released_at_unix_ms: CAPTURED_AT - 300_000,
            ownership: CommandBatchOwnership {
                request_id: "request-7".into(),
                attempt_id: "attempt-7".into(),
                per_call_owner: Some("page-calls-cairn".into()),
                items: vec![CommandItemOwnership {
                    attempts: vec![CommandAttemptOwnership {
                        processes: vec![CommandPhysicalProcessIdentity {
                            pid: 4242,
                            process_group_id: Some(4242),
                            session_id: None,
                            start_token: "token".into(),
                            launch_nonce: "nonce".into(),
                            observed_at_unix_ms: 1,
                            parent: CommandProcessParentEvidence::Leader,
                        }],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            },
        });
        executor.occupancy.cells = vec![fenced];
        let rendered = render_executor(&executor);
        let directory = format!(
            "tmp/{}/{}",
            cairn_common::executor_paths::cell_scratch_dir(std::path::Path::new(
                "/private/machine/build-slots/CAIRN/.authority/slot-1"
            ))
            .unwrap()
            .file_name()
            .unwrap()
            .to_string_lossy(),
            cairn_common::executor_paths::per_call_dir_name("request-7", "attempt-7")
        );
        assert!(
            rendered.contains(&format!(
                "- `page-calls-cairn`: slot-1 (project CAIRN), request request-7, released 5m ago; its tree did not fully end: pids 4242 recorded alive. The cell takes no work until they are gone; `{directory}` goes with them"
            )),
            "{rendered}"
        );
        assert!(!rendered.contains("/private/"), "{rendered}");
    }

    #[test]
    fn a_quarantine_line_is_shown_only_while_the_cell_is_quarantined() {
        use cairn_common::executor_protocol::PersistentCellLifecycle;
        let reason = "cell slot-1 still has 1 process(es) alive from a prior epoch: [302625]";
        let mut quarantined = cached_slot();
        quarantined.lifecycle = PersistentCellLifecycle::Quarantined;
        quarantined.quarantine_reason = Some(reason.into());
        let mut returned = cached_slot();
        returned.cell_id = "slot-2".into();
        returned.lifecycle = PersistentCellLifecycle::Active;
        returned.quarantine_reason = Some(reason.replace("slot-1", "slot-2"));

        let mut executor = inspection("local", true);
        executor.occupancy.cells = vec![quarantined, returned];
        let rendered = render_executor(&executor);

        assert!(
            rendered.contains(&format!("  - Quarantine: {reason}")),
            "{rendered}"
        );
        assert!(
            !rendered.contains("cell slot-2 still has"),
            "a cell back in service still shows its old quarantine: {rendered}"
        );
    }

    #[test]
    fn pool_slot_head_is_what_the_checkout_resolves_not_what_the_cell_recorded() {
        use cairn_common::executor_protocol::ObservedCellHead;
        let observed = |commit: &str, resolvable: bool, failure: Option<&str>| {
            let mut cell = cached_slot();
            cell.observed_head = Some(ObservedCellHead {
                commit: Some(commit.into()),
                resolvable,
                observed_at_unix_ms: CAPTURED_AT,
                failure: failure.map(str::to_string),
            });
            cell
        };

        assert_eq!(
            render_cell_head(&observed("847f2d1d00000000", true, None)),
            "847f2d1d (recorded abcdef12)"
        );
        assert_eq!(
            render_cell_head(&observed(
                "847f2d1d00000000",
                false,
                Some("verify cell HEAD commit: fatal: Needed a single revision\n"),
            )),
            "847f2d1d UNRESOLVABLE: verify cell HEAD commit: fatal: Needed a single revision"
        );
    }

    #[test]
    fn pool_slot_rendering_shows_project_head_lifecycle_size_age_and_distance_without_private_identity(
    ) {
        let mut executor = inspection("local", true);
        executor.occupancy.cells = vec![cached_slot()];
        let rendered = render_executor(&executor);
        assert!(rendered.contains("slot-1: project CAIRN, head abcdef12 (recorded), idle, ~2.0 KiB estimate, last used 2m ago; last distance: unmeasured"), "{rendered}");
        for private in [
            "project-private-uuid",
            "executor-private-uuid",
            "device-9f3c1a",
            "executor-7b21ce",
            "/private/",
            "abcdef1234567890",
        ] {
            assert!(!rendered.contains(private), "leaked {private}: {rendered}");
        }
    }

    #[test]
    fn slot_project_name_handles_windows_paths_and_never_falls_back_to_private_project_id() {
        let mut cell = cached_slot();
        assert_eq!(slot_project_name(&cell), "CAIRN");
        cell.occupancy.command = Some(
            serde_json::from_value(serde_json::json!({
                "requestId": "r", "attemptId": "a", "command": "true",
                "priority": "reviewCheck", "queuedAtUnixMs": 1,
                "owner": { "projectId": "private-project-uuid", "projectKey": "OWNER" }
            }))
            .unwrap(),
        );
        assert_eq!(
            slot_project_name(&cell),
            "OWNER",
            "owner metadata precedes the path"
        );
        cell.occupancy
            .command
            .as_mut()
            .unwrap()
            .owner
            .as_mut()
            .unwrap()
            .project_key = None;
        assert_eq!(
            slot_project_name(&cell),
            "CAIRN",
            "absent owner key falls back to the public path key"
        );
        cell.path = r"C:\private\build-slots\PROJECT\slot-1".into();
        assert_eq!(slot_project_name(&cell), "PROJECT");
        for path in [
            "/private/opaque-slot",
            "/private/build-slots/.authority/slot-1",
        ] {
            cell.path = path.into();
            assert_eq!(slot_project_name(&cell), "name unavailable");
        }
    }

    #[test]
    fn a_failed_resident_update_names_the_transition_age_and_exact_cause() {
        let mut executor = inspection("bglab-ub", false);
        executor.last_update = Some(UpdateReport {
            state: UpdateState::Failed,
            from_build: "build-old".into(),
            to_distribution_id: "executor-protocol-v92-linux-x86-64".into(),
            to_build: "build-new".into(),
            cause: Some("digest mismatch: expected abc, observed def".into()),
            at_unix_ms: CAPTURED_AT - 120_000,
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("Update failure: digest mismatch: expected abc, observed def"),
            "{rendered}"
        );
    }

    #[test]
    fn the_linux_fence_summary_names_what_the_kernel_enforces() {
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation, ObservedEffect,
        };
        let observations = |disposition| ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "build".into(),
            boot_generation: "boot".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: vec![EdgeObservation {
                edge: EdgeId::BatchSpawnHostSocketConfined,
                disposition,
                observed_at_unix_ms: 0,
            }],
        };
        let ambient = linux_fence_summary(&observations(EdgeDisposition::Ambient {
            observed: ObservedEffect {
                effect: cairn_common::executor_protocol::EffectClass::Invoke,
                positive_control_passed: true,
                detail: "kernel Landlock ABI 7 < 9: pathname sockets served from outside the fence are reachable".into(),
            },
            scope: None,
        }));
        assert!(
            ambient.starts_with(
                "- Fence: writes only; NOT socket-fenced; host sockets reachable (kernel Landlock ABI 7 < 9"
            ),
            "{ambient}"
        );
        let unmeasured = linux_fence_summary(&observations(EdgeDisposition::Unmeasured {
            reason: "no probe".into(),
        }));
        assert!(
            unmeasured.contains("host sockets unmeasured (no probe)"),
            "{unmeasured}"
        );
        assert!(
            unmeasured.contains("Credential files from fenced runs: not reported"),
            "{unmeasured}"
        );

        let mut readable = observations(EdgeDisposition::Unmeasured {
            reason: "no probe".into(),
        });
        readable.observations.push(EdgeObservation {
            edge: EdgeId::FencedCredentialRead,
            disposition: EdgeDisposition::Ambient {
                observed: ObservedEffect {
                    effect: cairn_common::executor_protocol::EffectClass::Read,
                    positive_control_passed: true,
                    detail: "a fenced spawn read ~/.ssh".into(),
                },
                scope: None,
            },
            observed_at_unix_ms: 0,
        });
        let readable = linux_fence_summary(&readable);
        assert!(
            readable.contains("READABLE (a fenced spawn read ~/.ssh)"),
            "{readable}"
        );
    }

    #[test]
    fn a_machine_that_cannot_fence_is_not_described_as_fencing_writes() {
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation,
        };
        let mut executor = inspection("bgcar", false);
        let capabilities = &mut executor.health.advertisement.capabilities;
        assert_eq!(capabilities.os, "linux");
        capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "build".into(),
            boot_generation: "boot".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: vec![EdgeObservation {
                edge: EdgeId::BatchSpawnHostSocketConfined,
                disposition: EdgeDisposition::Unmeasured {
                    reason: "spawn the host-socket probe: this machine can't run fenced processes: its kernel has no Landlock (ABI none)".into(),
                },
                observed_at_unix_ms: 0,
            }],
        });
        capabilities.fence_unavailable = Some("its kernel has no Landlock (ABI none)".into());
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Fence: none; this machine can't run fenced batches (its kernel has no Landlock (ABI none))"
            ),
            "{rendered}"
        );
        assert!(!rendered.contains("- Fence: writes"), "{rendered}");
    }

    #[test]
    fn the_login_line_says_refused_only_while_the_refusal_is_current() {
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId, EdgeObservation,
            EffectClass, Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope,
            ProbeVersion, RemotePlatform,
        };
        let edge = EdgeId::OperatorLoginReachable;
        let definition = edge.definition();
        let fingerprint = |digest: &str| Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: digest.into(),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        let matrix = |current: &str| ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint(current)),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "b".into(),
                        boot_generation: "g".into(),
                        platform: RemotePlatform::DarwinArm64,
                        process_class: definition.key.process_class,
                        carrier: definition.key.carrier,
                        policy_mode: definition.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: definition.claim_revision,
                        invalidation_fingerprint: fingerprint("probed"),
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "reached none".into(),
                    },
                },
                observed_at_unix_ms: 0,
            }],
        };
        let mut executor = inspection("studio", false);
        let capabilities = &mut executor.health.advertisement.capabilities;
        capabilities.containment = Some(matrix("probed"));
        assert_eq!(
            withheld_login_line(capabilities),
            "- Operator GitHub login from fenced runs: refused\n"
        );
        capabilities.containment = Some(matrix("a login reappeared"));
        let stale = withheld_login_line(capabilities);
        assert!(
            stale.starts_with("- Operator GitHub login from fenced runs: not current:")
                && !stale.contains(": refused\n"),
            "{stale}"
        );
    }

    #[test]
    fn a_containment_row_whose_fingerprint_moved_is_marked_stale() {
        use super::projection::{executor_json, ExecutorEntry};
        let edge_current = |executor: &ExecutorInspection| {
            let json: serde_json::Value =
                serde_json::from_str(&executor_json(ExecutorEntry::attached(executor), 0))
                    .expect("projection is JSON");
            json["executor"]["containment"]["edges"][0]["current"].clone()
        };
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId, EdgeObservation,
            EffectClass, Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope,
            ProbeVersion, RemotePlatform,
        };
        let edge = EdgeId::OperatorCredentialRead;
        let definition = edge.definition();
        let fingerprint = |digest: &str| Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: digest.into(),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        let matrix = |current: &str| ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint(current)),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "b".into(),
                        boot_generation: "g".into(),
                        platform: RemotePlatform::DarwinArm64,
                        process_class: definition.key.process_class,
                        carrier: definition.key.carrier,
                        policy_mode: definition.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: definition.claim_revision,
                        invalidation_fingerprint: fingerprint("probed"),
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "refused the credential".into(),
                    },
                },
                observed_at_unix_ms: 10_000_000 - 37 * 60_000,
            }],
        };
        let mut executor = inspection("studio", false);
        executor.health.advertisement.observed_at_unix_ms = 10_000_000;

        executor.health.advertisement.capabilities.containment = Some(matrix("probed"));
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "  - OperatorCredentialRead: Refused — refused the credential (measured 37m ago)\n"
            ),
            "{rendered}"
        );
        assert_eq!(edge_current(&executor), true);

        executor.health.advertisement.capabilities.containment = Some(matrix("a volume mounted"));
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "  - OperatorCredentialRead: Refused — refused the credential (measured 37m ago) [STALE: a declared invalidation input changed since the probe 37m ago; it satisfies no envelope until the executor re-probes]\n"
            ),
            "{rendered}"
        );
        assert_eq!(edge_current(&executor), false);
    }

    #[test]
    fn the_machine_page_shows_the_check_lane_nested_seatbelt_answer() {
        use cairn_common::executor_protocol::{
            NestedSandboxProbeContext, SandboxCapabilityEvidence, SandboxLauncherClass,
        };
        let mut executor = inspection("local", true);
        executor.health.advertisement.capabilities.os = "macos".into();
        executor.health.advertisement.observed_at_unix_ms = 1_000_000;

        let mut evidence = SandboxCapabilityEvidence {
            cairn_sandboxed_marker: false,
            nested_sandbox_write_available: true,
            nested_sandbox_write_detail:
                "an in-bounds temp write succeeded under a nested Seatbelt profile".into(),
            nested_sandbox_write_context: None,
            violation_recovery: None,
        };

        let machine_secret_only = "outer profile inherited: a confined process cannot apply a second profile (check-lane commands carry the non-relaxable operator credential floor, which also covers privileged rebuild state; this machine holds the machine secret mcp_auth_secret in /Users/dev/.cairn); nested Seatbelt in-bounds temp write refused (exit Some(71))";
        evidence.nested_sandbox_write_available = false;
        evidence.nested_sandbox_write_detail = machine_secret_only.into();
        evidence.nested_sandbox_write_context = Some(NestedSandboxProbeContext {
            launcher: SandboxLauncherClass::Unconfined,
            credential_floor_sha256: Some("ab".repeat(32)),
            outer_profile_sha256: Some("cd".repeat(32)),
            fingerprint: Some("ef".repeat(32)),
            measured_at_unix_ms: 1_000_000 - 116_000,
        });
        executor.health.advertisement.capabilities.sandbox = Some(evidence.clone());
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(&format!(
                "- Nested Seatbelt (check lanes): UNAVAILABLE — {machine_secret_only}\n"
            )),
            "{rendered}"
        );
    }

    #[test]
    fn the_macos_fence_line_separates_denials_from_recovery() {
        use cairn_common::executor_protocol::{
            ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation, EffectClass,
            Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion,
            RemotePlatform, SandboxCapabilityEvidence, ViolationRecoveryEvidence,
            ViolationRecoveryOutcome, ViolationStreamAccess,
        };
        let mut executor = inspection("bgsrv-mac", false);
        let capabilities = &mut executor.health.advertisement.capabilities;
        capabilities.os = "macos".into();
        executor.health.advertisement.observed_at_unix_ms = 1_000_000;

        let definition = EdgeId::BatchSpawnFilesystemConfined.definition();
        let disposition = EdgeDisposition::Refused {
            scope: PositiveScope {
                executor_build_id: "b".into(),
                boot_generation: "g".into(),
                platform: RemotePlatform::DarwinArm64,
                process_class: definition.key.process_class,
                carrier: definition.key.carrier,
                policy_mode: definition.key.policy_mode,
                probe_version: ProbeVersion::V1,
                claim_revision: definition.claim_revision,
                invalidation_fingerprint: Fingerprint {
                    algorithm: FingerprintAlgorithm::Sha256,
                    digest: "digest".into(),
                    inputs: definition.invalidation_inputs.to_vec(),
                },
            },
            observed: ObservedEffect {
                effect: EffectClass::Write,
                positive_control_passed: true,
                detail: "a write into the home directory was refused".into(),
            },
        };
        let denials = "denials fire";
        let capabilities = &mut executor.health.advertisement.capabilities;
        capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: vec![EdgeObservation {
                edge: EdgeId::BatchSpawnFilesystemConfined,
                disposition,
                observed_at_unix_ms: 0,
            }],
        });
        let evidence = SandboxCapabilityEvidence {
            cairn_sandboxed_marker: false,
            nested_sandbox_write_available: true,
            nested_sandbox_write_detail: "ok".into(),
            nested_sandbox_write_context: None,
            violation_recovery: Some(ViolationRecoveryEvidence {
                access: ViolationStreamAccess::SudoRule,
                outcome: ViolationRecoveryOutcome::Unmeasured {
                    reason: "sudo rule absent: this executor account is not in admin".into(),
                },
                measured_at_unix_ms: 1_000_000 - 30_000,
                live_watchers: None,
            }),
        };
        capabilities.sandbox = Some(evidence.clone());
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(&format!(
                "- Fence: {denials}; recovery unmeasured: sudo rule absent: this executor account is not in admin (measured 34s ago)\n"
            )),
            "{rendered}"
        );
    }

    fn probed_and_absent() -> ToolchainDetection {
        ToolchainDetection {
            account: "mitch".into(),
            home: "C:\\Users\\mitch".into(),
            probes: vec![ToolchainProbe {
                toolchain: "rust".into(),
                command: "cargo --version".into(),
                detected: false,
                resolved_path: None,
                detail: "could not run: program not found".into(),
                build_sha256: None,
                ..Default::default()
            }],
        }
    }

    fn probed_and_present() -> ToolchainDetection {
        ToolchainDetection {
            account: "mitch".into(),
            home: "C:\\Users\\mitch".into(),
            probes: vec![ToolchainProbe {
                toolchain: "rust".into(),
                command: "cargo --version".into(),
                detected: true,
                resolved_path: Some("C:\\Users\\mitch\\.cargo\\bin\\cargo.exe".into()),
                detail: "cargo 1.97.1 (c980f4866 2026-06-30)".into(),
                build_sha256: None,
                ..Default::default()
            }],
        }
    }

    fn cli_probe(detected: bool, detail: &str) -> ToolchainDetection {
        ToolchainDetection {
            account: "dev".into(),
            home: "/home/dev".into(),
            probes: vec![ToolchainProbe {
                toolchain: "cairn-cli".into(),
                command: "cairn --version".into(),
                detected,
                resolved_path: Some("/home/dev/.cairn-exec/bin/cairn".into()),
                detail: detail.into(),
                build_sha256: Some("7704f2fdbef1b931".into()),
                ..Default::default()
            }],
        }
    }

    #[test]
    fn the_cli_build_is_rendered_beside_the_executor_build() {
        let stale = render_executor(&with_toolchains(
            "fedora",
            Vec::new(),
            Some(cli_probe(
                false,
                "reports `cairn-cmd 0.12.34` as build 7704f2fdbef1b931, but the runner selected CLI build 58a011d42952966c",
            )),
        ));
        assert!(
            stale.contains(
                "- CLI build: 7704f2fdbef1b931 at /home/dev/.cairn-exec/bin/cairn — NOT the runner's selected CLI, so `cairn-cli` is not advertised: reports `cairn-cmd 0.12.34` as build 7704f2fdbef1b931, but the runner selected CLI build 58a011d42952966c\n"
            ),
            "{stale}"
        );
    }

    fn with_toolchains(
        name: &str,
        toolchains: Vec<String>,
        detection: Option<ToolchainDetection>,
    ) -> ExecutorInspection {
        let mut executor = inspection(name, false);
        let capabilities = &mut executor.health.advertisement.capabilities;
        capabilities.toolchains = toolchains;
        capabilities.toolchain_detection = detection;
        executor
    }

    #[test]
    fn a_machine_advertising_nothing_names_the_account_and_the_failure() {
        let rendered = render_executors(
            &[with_toolchains(
                "bglab-win",
                Vec::new(),
                Some(probed_and_absent()),
            )],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            rendered.contains(
                "- Toolchains: none advertised (as account mitch — rust: `cargo --version` could not run: program not found)"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn the_machine_page_records_the_probe_behind_a_detected_toolchain() {
        let rendered = render_executor(&with_toolchains(
            "bglab-win",
            vec!["rust".into()],
            Some(probed_and_present()),
        ));
        assert!(
            rendered.contains(
                "  - rust: verified — `cargo --version` at C:\\Users\\mitch\\.cargo\\bin\\cargo.exe — cargo 1.97.1 (c980f4866 2026-06-30)"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn rust_default_without_rustup_or_old_evidence_is_unmeasured() {
        use cairn_common::executor_protocol::{RustDefaultProbe, ToolchainProbeUnmeasured};
        let mut executor =
            with_toolchains("windows", vec!["rust".into()], Some(probed_and_present()));
        executor
            .health
            .advertisement
            .capabilities
            .toolchain_detection
            .as_mut()
            .unwrap()
            .probes[0]
            .rust_default = Some(RustDefaultProbe {
            not_measured: Some(ToolchainProbeUnmeasured {
                at_unix_ms: CAPTURED_AT,
                cause: "rustup is not on PATH".into(),
            }),
            ..Default::default()
        });
        let standalone = render_executor(&executor);
        assert!(
            standalone.contains("rust default: unmeasured — rustup is not on PATH"),
            "{standalone}"
        );
    }

    fn npm_probe(
        detected: bool,
        detail: &str,
        measured_at: Option<u64>,
        timed_out_at: Option<u64>,
    ) -> ToolchainProbe {
        ToolchainProbe {
            toolchain: "npm".into(),
            command: "npm --version".into(),
            detected,
            resolved_path: Some("/home/dev/.cairn-exec/bin/npm".into()),
            detail: detail.into(),
            measured_at_unix_ms: measured_at,
            not_measured: timed_out_at.map(|at_unix_ms| {
                cairn_common::executor_protocol::ToolchainProbeUnmeasured {
                    at_unix_ms,
                    cause: "did not finish within 30s and was killed".into(),
                }
            }),
            ..Default::default()
        }
    }

    fn npm_machine(probe: ToolchainProbe) -> ExecutorInspection {
        let advertised = if probe.detected {
            vec!["npm".to_string()]
        } else {
            Vec::new()
        };
        with_toolchains(
            "bginf-sp1",
            advertised,
            Some(ToolchainDetection {
                account: "dev".into(),
                home: "/home/dev".into(),
                probes: vec![probe],
            }),
        )
    }

    #[test]
    fn the_machine_page_renders_three_toolchain_states() {
        let held = npm_machine(npm_probe(
            true,
            "10.9.2 (manifest)",
            Some(CAPTURED_AT - 900_000),
            Some(CAPTURED_AT - 600_000),
        ));
        let page = render_executor(&held);
        assert!(
            page.contains("  - npm: verified — `npm --version` at /home/dev/.cairn-exec/bin/npm — 10.9.2 (manifest), measured 15m ago; the latest probe, 10m ago, measured nothing (did not finish within 30s and was killed), so the verified verdict stands\n"),
            "{page}"
        );
    }

    #[test]
    fn a_program_that_resolves_and_then_fails_reports_both_facts() {
        let detection = ToolchainDetection {
            account: "mitch".into(),
            home: "C:\\Users\\mitch".into(),
            probes: vec![ToolchainProbe {
                toolchain: "rust".into(),
                command: "cargo --version".into(),
                detected: false,
                resolved_path: Some("C:\\Users\\other\\.cargo\\bin\\cargo.exe".into()),
                detail: "exited 1: error: rustup could not choose a version of cargo to run".into(),
                build_sha256: None,
                ..Default::default()
            }],
        };
        let rendered = render_executor(&with_toolchains("bglab-win", Vec::new(), Some(detection)));
        assert!(
            rendered.contains("C:\\Users\\other\\.cargo\\bin\\cargo.exe"),
            "{rendered}"
        );
        assert!(
            rendered.contains("rustup could not choose a version of cargo to run"),
            "{rendered}"
        );
    }

    fn with_prerequisites(name: &str, check: Option<BuildPrerequisiteCheck>) -> ExecutorInspection {
        let mut executor = inspection(name, false);
        executor
            .health
            .advertisement
            .capabilities
            .build_prerequisites = check;
        executor
    }

    fn missing_webkit() -> BuildPrerequisiteCheck {
        BuildPrerequisiteCheck {
            script: "scripts/setup-self-hosted-runner-linux.sh --check".into(),
            status: BuildPrerequisiteStatus::Missing,
            detail: "Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev\nProvision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh".into(),
        }
    }

    #[test]
    fn a_machine_that_cannot_build_says_so_beside_the_toolchain_it_advertises() {
        let rendered = render_executors(
            &[with_prerequisites("bglab-sp1", Some(missing_webkit()))],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            rendered.contains("- Build prerequisites: MISSING — Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev — Provision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh\n"),
            "{rendered}"
        );
    }

    #[test]
    fn a_windows_publishers_effective_cross_check_does_not_replace_its_local_report() {
        use cairn_common::executor_protocol::{
            EffectivePublishIsolation, PublishIsolationEvidence, PublishIsolationVerdict,
        };
        let mut executor = inspection("cairn-publish-win", false);
        executor.health.role = MachineRole::PublishOnly;
        executor.health.advertisement.capabilities.publish_isolation =
            Some(PublishIsolationEvidence {
                verdict: PublishIsolationVerdict::Unmeasured {
                    reason: "pid 17 owner unreadable".into(),
                },
                measured_at_unix_ms: CAPTURED_AT,
                windows_owner_gap: None,
                lines: vec!["verdict: host UNMEASURED: pid 17 owner unreadable".into()],
            });
        executor.health.effective_publish_isolation =
            Some(EffectivePublishIsolation::WindowsCrossCheckPass);
        let pass = render_executor(&executor);
        assert!(
            pass.contains("PASS (same-host cross-check; local probe UNMEASURED)"),
            "{pass}"
        );
        assert!(
            pass.contains("verdict: host UNMEASURED: pid 17 owner unreadable"),
            "{pass}"
        );
        executor.health.effective_publish_isolation = Some(EffectivePublishIsolation::Refused(
            "pid 17 has no claimant".into(),
        ));
        assert!(render_executor(&executor)
            .contains("UNMEASURED (local probe); refused: pid 17 has no claimant"));
    }

    #[test]
    fn a_publisher_page_names_its_isolation_verdict_and_where_the_secret_is_guarded() {
        use cairn_common::executor_protocol::{PublishIsolationEvidence, PublishIsolationVerdict};
        const NOW: u64 = 10_000_000_000;
        let publisher = |verdict: Option<PublishIsolationVerdict>, age_ms: u64| {
            let mut executor = inspection("cairn-publish", false);
            executor.captured_at_unix_ms = NOW;
            executor.health.role = MachineRole::PublishOnly;
            executor.health.advertisement.capabilities.publish_isolation =
                verdict.map(|verdict| PublishIsolationEvidence {
                    verdict,
                    measured_at_unix_ms: NOW - age_ms,
                    windows_owner_gap: None,
                    lines: vec![
                        "sudo: fedora user cairn-publish uid 1002: cannot escalate".into(),
                        "verdict: fedora PASS: publisher uid 1002".into(),
                    ],
                });
            render_executor(&executor)
        };
        let pass = publisher(Some(PublishIsolationVerdict::Pass), 4 * 60_000);
        assert!(pass.contains("  - verdict: fedora PASS: publisher uid 1002\n"));
        let fail = publisher(
            Some(PublishIsolationVerdict::Fail {
                reason: "home /home/cairn-publish is open".into(),
            }),
            60_000,
        );
        assert!(fail.contains("- Publish isolation: FAIL: home /home/cairn-publish is open"));
        assert!(
            pass.contains("- Publishes: executor, toolPin\n"),
            "a publisher enrolled without kinds publishes the default set"
        );
        let mut desktop = inspection("cairn-release", false);
        desktop.health.role = MachineRole::PublishOnly;
        desktop.health.publish_kinds =
            vec![cairn_common::executor_protocol::PublicationKind::DesktopRelease];
        assert!(render_executor(&desktop).contains("- Publishes: desktopRelease\n"));
        assert!(!render_executor(&inspection("dev", false)).contains("- Publishes:"));
    }

    #[test]
    fn each_machine_says_whether_it_can_authenticate_to_github() {
        use cairn_common::executor_protocol::{GithubCredentialEvidence, GithubCredentialState};
        let tm_cards = "https://github.com/bleugreen/tm-cards";
        let measured = |name: &str, state: Option<GithubCredentialState>| {
            let mut executor = inspection(name, false);
            executor.captured_at_unix_ms = CAPTURED_AT;
            executor.health.advertisement.capabilities.github_credential =
                state.map(|state| GithubCredentialEvidence {
                    state,
                    measured_at_unix_ms: CAPTURED_AT - 12 * 60_000,
                    probed_repositories: vec![tm_cards.into()],
                    repositories: Vec::new(),
                    accepts_requests: false,
                });
            executor
        };
        let ub = measured(
            "bgsrv-ub",
            Some(GithubCredentialState::Available {
                account: Some("bleugreen".into()),
                verified_against: Some(tm_cards.into()),
                note: None,
            }),
        );
        let sp1 = measured(
            "bginf-sp1",
            Some(GithubCredentialState::Absent {
                reason: "no credential helper answers for https://github.com: fatal: could not read Username for 'https://github.com': terminal prompts disabled".into(),
            }),
        );
        let mac = measured(
            "bgsrv-mac",
            Some(GithubCredentialState::Unmeasured {
                reason: "git not found".into(),
            }),
        );
        let old = measured("fedora", None);
        let listed = render_executors(
            &[ub.clone(), sp1.clone(), mac, old],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        #[allow(clippy::single_element_loop)]
        for line in [
            "- GitHub: no credential (no credential helper answers for https://github.com: fatal: could not read Username for 'https://github.com': terminal prompts disabled, 12m ago)\n".to_string(),
        ] {
            assert!(listed.contains(&line), "{line}\n{listed}");
        }
        let page = render_executor(&sp1);
        assert!(
            page.contains(&format!("  - Probed against: {tm_cards}\n")),
            "{page}"
        );
        let mut each = sp1;
        each.health
            .advertisement
            .capabilities
            .github_credential
            .as_mut()
            .unwrap()
            .repositories = vec![cairn_common::executor_protocol::GithubRepositoryEvidence {
            repository: tm_cards.into(),
            access: cairn_common::executor_protocol::GithubRepositoryAccess::Refused {
                reason: "no access".into(),
            },
        }];
        let page = render_executor(&each);
        assert!(
            page.contains(&format!(
                "  - {tm_cards}: not readable by this account (no access)\n"
            )),
            "{page}"
        );
    }

    #[test]
    fn a_machine_placement_will_not_use_for_a_project_says_so() {
        let mut executor = with_prerequisites("bgsrv-ub2", Some(missing_webkit()));
        executor.project_eligibility = vec![
            cairn_common::executor_protocol::ProjectEligibility {
                project_id: "cairn".into(),
                refusals: vec![
                    PlacementRejectionReason::PreparationToolchainMissing {
                        project_id: "cairn".into(),
                        missing: vec!["bun".into()],
                        advertised: Vec::new(),
                        evidence: Vec::new(),
                    },
                    PlacementRejectionReason::BuildPrerequisitesMissing {
                        project_id: "cairn".into(),
                        script: "scripts/setup-self-hosted-runner-linux.sh".into(),
                        detail: missing_webkit().detail,
                    },
                ],
                unapplied_refusals: Vec::new(),
            },
            cairn_common::executor_protocol::ProjectEligibility {
                project_id: "other".into(),
                refusals: Vec::new(),
                unapplied_refusals: Vec::new(),
            },
        ];
        let listed = render_executors(
            std::slice::from_ref(&executor),
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            listed.contains(
                "- Not eligible for cairn: setup needs bun; Rust work, agents' execution environments included (build prerequisites MISSING)\n"
            ),
            "{listed}"
        );
        assert!(!listed.contains("Not eligible for other"), "{listed}");

        let page = render_executor(&executor);
        assert!(page.contains("Provision bglab-sp1 once with"), "{page}");
    }

    #[test]
    fn a_setup_refusal_placement_does_not_apply_reads_as_recorded_not_applied() {
        let mut executor = with_prerequisites("bgsrv-ub2", None);
        executor.project_eligibility = vec![cairn_common::executor_protocol::ProjectEligibility {
            project_id: "cairn".into(),
            refusals: Vec::new(),
            unapplied_refusals: vec![PlacementRejectionReason::PreparationRefused {
                project_id: "cairn".into(),
                command: "bun install".into(),
                program: "bun".into(),
                recorded_at_unix_ms: CAPTURED_AT - 600_000,
            }],
        }];
        let page = render_executor(&executor);
        assert!(
            page.contains(
                "  - cairn: setup refusal recorded 10m ago for an earlier setup, not applied: `bun install` failed because `bun` was not on this machine's PATH, but this runner cannot match that setup to the one cairn runs now, so placement still sends cairn's work here. If the fault remains, the next preparation refuses again and records it against the current setup\n"
            ),
            "{page}"
        );
    }

    #[test]
    fn the_machine_page_reproduces_the_scripts_own_diagnostic() {
        let rendered = render_executor(&with_prerequisites("bglab-sp1", Some(missing_webkit())));
        assert!(
            rendered.contains("- Build prerequisites: MISSING — `scripts/setup-self-hosted-runner-linux.sh --check`, as of this machine's last attach\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("  - Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev\n"),
            "{rendered}"
        );
        assert!(
            rendered.contains("  - Provision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh\n"),
            "{rendered}"
        );
    }

    #[test]
    fn a_machine_that_was_never_asked_reads_as_neither_equipped_nor_missing() {
        let unchecked = BuildPrerequisiteCheck {
            script: "scripts/setup-self-hosted-runner-windows.ps1 -Check".into(),
            status: BuildPrerequisiteStatus::Unchecked,
            detail: "could not run pwsh: program not found".into(),
        };
        let listed = render_executors(
            &[with_prerequisites("bglab-win", Some(unchecked.clone()))],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            listed.contains(
                "- Build prerequisites: not checked — could not run pwsh: program not found\n"
            ),
            "{listed}"
        );
    }

    fn measured(executor: &mut ExecutorInspection) {
        executor.health.machine.cpu = Measurement::measured(
            CAPTURED_AT - 2_000,
            CpuPressure {
                utilization: 0.42,
                user: 0.30,
                system: 0.12,
                logical_cores: 16,
                clusters: None,
            },
        );
        executor.health.machine.memory = Measurement::measured(
            CAPTURED_AT - 2_000,
            MachineMemory {
                total_bytes: 64 * 1024 * 1024 * 1024,
                available_bytes: 8 * 1024 * 1024 * 1024,
            },
        );
        executor.health.machine.volume = Measurement::measured(
            CAPTURED_AT - 2_000,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 2 * 1024 * 1024 * 1024 * 1024,
                free_bytes: 512 * 1024 * 1024 * 1024,
            },
        );
    }

    #[test]
    fn the_write_brake_headline_and_arms_render_one_state() {
        let mut executor = inspection("arms", false);
        let now = executor.captured_at_unix_ms;
        let stale = now - MACHINE_SAMPLE_BLIND_AFTER_MS - 1;
        let reading = |state, value, measured_at| StallInstrumentHealth {
            state,
            reading: Some(value),
            state_since_unix_ms: Some(now - 200_000),
            measured_at_unix_ms: Some(measured_at),
        };
        let host = &mut executor.health.host;
        host.cpu_admission = reading(StallInstrumentState::Accepting, 0.1, now - 1_000);
        host.disk_write_arms.stall = reading(StallInstrumentState::Accepting, 0.0, now - 2_000);
        host.disk_write_arms.latency = reading(StallInstrumentState::Accepting, 3.0, now - 2_000);

        executor.health.host.cpu_admission.measured_at_unix_ms = Some(stale);

        executor.health.host.disk_write_arms.stall =
            reading(StallInstrumentState::Accepting, 0.0, now - 20_000);
        executor.health.host.disk_write_arms.latency =
            reading(StallInstrumentState::Accepting, 3.0, now - 1_000);
        for cpu in [StallInstrumentHealth::default(), {
            let mut blind = executor.health.host.cpu_admission.clone();
            blind.measured_at_unix_ms = Some(stale);
            blind
        }] {
            executor.health.host.cpu_admission = cpu;
            assert_eq!(
                executor
                    .health
                    .host
                    .sampler_blind_instrument(now)
                    .map(|(instrument, _)| instrument)
                    .filter(|instrument| *instrument == StallInstrument::DiskWrite),
                None,
                "placement holds nothing on the write instrument here"
            );
        }
    }

    #[test]
    fn the_collection_lists_every_machine_by_the_name_placement_accepts() {
        let rendered = render_executors(
            &[inspection("bglab-ub", false), inspection("local", true)],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(rendered.contains("## bglab-ub"), "{rendered}");
        assert!(rendered.contains("## local"), "{rendered}");
    }

    #[test]
    fn held_lanes_are_listed_by_name_and_quiet_when_there_are_none() {
        let rendered = render_held_lanes(&Ok(vec![
            cairn_core::internal::execution::lane_breaker::HeldLane {
                project: "cairn".to_string(),
                check_name: "frontend-tests".to_string(),
                job_id: Some("e5d80163-aaaa".to_string()),
                sentence: "tripped after 3 identical infrastructure failures (sig 1a2b3c: \"x\")"
                    .to_string(),
            },
        ]));
        assert!(
            rendered.contains("- cairn / frontend-tests (job e5d80163): tripped after 3"),
            "{rendered}"
        );
    }

    #[test]
    fn a_runner_that_aborted_itself_reports_it_after_the_restart() {
        let exit = AbnormalExit {
            at_unix_ms: CAPTURED_AT - 90_000,
            pid: 74402,
            reason: "the transport liveness watchdog aborted the runner after 16 consecutive failed loopback probes over 62s (the listener was bound but its accept queue never drained)".to_string(),
        };
        let rendered = render_executors(
            &[],
            &[],
            &[],
            Some(&exit),
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            rendered.contains("transport liveness watchdog"),
            "{rendered}"
        );
        assert!(rendered.contains("74402"), "{rendered}");
    }

    const REMOTE_CAPTURED_AT: u64 = 10_000_000;

    fn enrolled(name: &str, link: RemoteLinkState) -> EnrolledRemote {
        EnrolledRemote {
            drain_state: Default::default(),
            executor_id: name.into(),
            name: name.into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            link,
            last_attempt: Some(RemoteAttachAttempt::bootstrap_failure(
                REMOTE_CAPTURED_AT - 120_000,
                "ssh unreachable (ssh: connect to host bglab-ub port 22: No route to host)",
            )),
            last_seen_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
            reach_history: None,
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            drained: false,
            role: Default::default(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: None,
            update_returns_by_unix_ms: None,
            lease: None,
        }
    }

    fn updating_specimen(
        unreturned_update: Option<cairn_common::executor_protocol::UnreturnedUpdate>,
    ) -> EnrolledRemote {
        EnrolledRemote {
            last_attempt: None,
            unreturned_update,
            ..enrolled(
                "bgsrv-win",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
                    last_reason:
                        "the executor closed this link: executor updating to build content-v2:3ee6fabd"
                            .into(),
                },
            )
        }
    }

    fn unreturned(
        restart: Option<cairn_common::executor_protocol::UpdateRestart>,
    ) -> cairn_common::executor_protocol::UnreturnedUpdate {
        cairn_common::executor_protocol::UnreturnedUpdate {
            build_id: "content-v2:3ee6fabd".into(),
            directed_at_unix_ms: REMOTE_CAPTURED_AT - 7_200_000,
            concluded_at_unix_ms: REMOTE_CAPTURED_AT - 5_700_000,
            restart,
        }
    }

    #[test]
    fn an_unreturned_update_reads_as_did_not_return_not_as_updating() {
        let remote = updating_specimen(Some(unreturned(None)));
        let sentence = "did not return from the self-update to content-v2:3ee6fabd directed at 1970-01-01 00:46 UTC; last seen 2h ago";

        let fleet = render_executors(
            &[],
            std::slice::from_ref(&remote),
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(fleet.contains(&format!("- Link: {sentence}\n")), "{fleet}");
        assert!(!fleet.contains("executor updating to build"), "{fleet}");
    }

    #[test]
    fn the_restart_attempt_and_its_outcome_are_on_the_page() {
        let remote = updating_specimen(Some(unreturned(Some(
            cairn_common::executor_protocol::UpdateRestart {
                attempted_at_unix_ms: REMOTE_CAPTURED_AT - 5_640_000,
                outcome: Some(
                    "ssh could not reach it, so its daemon was not restarted: ssh unreachable"
                        .into(),
                ),
            },
        ))));
        let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(
            page.contains("; restart attempted at 1970-01-01 01:12 UTC: ssh could not reach it, so its daemon was not restarted: ssh unreachable\n"),
            "{page}"
        );
    }

    #[test]
    fn a_machine_with_no_unreturned_update_renders_its_link_as_before() {
        let remote = updating_specimen(None);
        let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(
            page.contains("- Status: absent — the executor closed this link: executor updating to build content-v2:3ee6fabd\n"),
            "{page}"
        );
    }

    #[test]
    fn a_generation_without_a_retained_reading_claims_no_size() {
        let mut remote = enrolled(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        remote.connection_timeline = vec![RemoteConnectionTransition {
            occurred_at_unix_ms: REMOTE_CAPTURED_AT - 3_600_000,
            phase: RemoteConnectionPhase::RemoteProcessExited,
            generation: Some(4),
            reason: Some("the remote executor exited".into()),
            remote_process_exit_status: Some(9),
            last_stderr: None,
            memory_at_generation_end: None,
        }];

        let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(rendered.contains("remote executor exited"), "{rendered}");
        assert!(rendered.contains("remote process exit 9"), "{rendered}");
        assert!(
            !rendered.contains("memory at generation end"),
            "a reading that was never retained must not render as one that \
             was: {rendered}"
        );
        assert!(!rendered.contains("resident 0 B"), "{rendered}");
    }

    #[test]
    fn a_machine_page_states_its_role_and_its_attachment_attached_or_not() {
        let mut executor = inspection("sp1", false);
        let general = render_executor(&executor);
        assert!(
            general.contains("- Attachment: enrolled (attached over the executor protocol)\n"),
            "{general}"
        );
        assert!(
            general.contains("- Role: general (accepts every batch class)\n"),
            "{general}"
        );
        executor.health.role = MachineRole::ExplicitOnly;
        let reserved = render_executor(&executor);
        assert!(
            reserved
                .contains("- Role: explicit only (accepts only work that names this machine)\n"),
            "{reserved}"
        );
        let listed = render_executors(
            std::slice::from_ref(&executor),
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(listed.contains("- Role: explicit only"), "{listed}");

        let mut remote = enrolled(
            "sp2",
            RemoteLinkState::Absent {
                last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 60_000),
                last_reason: String::new(),
            },
        );
        remote.role = MachineRole::ExplicitOnly;
        let detached = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(detached.contains("- Attachment: enrolled"), "{detached}");
        assert!(
            detached.contains("- Role: explicit only (accepts only work that names this machine)"),
            "{detached}"
        );
        let overview = render_executors(
            &[],
            &[remote],
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(overview.contains("- Role: explicit only"), "{overview}");
    }

    #[test]
    fn the_fleet_listing_carries_a_role_census_once_any_machine_has_a_role() {
        let local = inspection("local", true);
        let mut ub2 = inspection("bgsrv-ub2", false);
        let general_only = render_executors(
            &[local.clone(), ub2.clone()],
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(!general_only.contains("Roles:"), "{general_only}");

        ub2.health.role = MachineRole::ServicesOnly;
        let mut sp1 = enrolled(
            "sp1",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        sp1.role = MachineRole::InferenceOnly;
        let listed = render_executors(
            &[local, ub2],
            &[sp1],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            listed.contains(
                "Roles: inference only: sp1 · services only: bgsrv-ub2 · general: local\n"
            ),
            "{listed}"
        );
    }

    #[test]
    fn a_co_hosted_publisher_is_a_line_on_its_hosts_row_not_a_machine() {
        use cairn_common::executor_protocol::{PublishIsolationEvidence, PublishIsolationVerdict};
        let mut fedora = inspection("fedora", false);
        fedora.health.identity.executor_id = "fedora".into();
        let mut publisher = inspection("cairn-publish", false);
        publisher.health.identity.executor_id = "cairn-publish".into();
        publisher.health.role = MachineRole::PublishOnly;
        let hosts =
            std::collections::HashMap::from([("cairn-publish".to_string(), "fedora".to_string())]);
        let listing = |attached: &[ExecutorInspection], enrolled: &[EnrolledRemote]| {
            let publishers = cairn_fleet::publishers::fleet_publishers(
                attached.iter().map(|executor| &executor.health),
                enrolled,
                &hosts,
                CAPTURED_AT,
            );
            render_fleet(
                attached,
                enrolled,
                &[],
                None,
                CAPTURED_AT,
                false,
                &Default::default(),
                &publishers,
            )
        };
        let not_a_machine = |listed: &str| {
            assert!(
                listed.contains("1 executor attached to this runner."),
                "{listed}"
            );
            assert!(!listed.contains("## cairn-publish"), "{listed}");
            assert!(!listed.contains("### cairn-publish"), "{listed}");
            assert!(!listed.contains("Roles:"), "{listed}");
            assert!(!listed.contains("Enrolled, not attached"), "{listed}");
        };

        let unmeasured = listing(&[fedora.clone(), publisher.clone()], &[]);
        not_a_machine(&unmeasured);
        assert!(
            unmeasured.contains("## fedora\n")
                && unmeasured.contains("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-publish, under its own account on this machine; read cairn://executors/cairn-publish)\n"),
            "{unmeasured}"
        );

        publisher
            .health
            .advertisement
            .capabilities
            .publish_isolation = Some(PublishIsolationEvidence {
            verdict: PublishIsolationVerdict::Pass,
            measured_at_unix_ms: CAPTURED_AT,
            windows_owner_gap: None,
            lines: Vec::new(),
        });
        let ready = listing(&[fedora.clone(), publisher], &[]);
        not_a_machine(&ready);
        assert!(
            ready.contains("- Publisher: ready (cairn-publish, under its own account"),
            "{ready}"
        );

        let mut detached = enrolled(
            "cairn-publish",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        detached.role = MachineRole::PublishOnly;
        let absent = listing(&[fedora], &[detached]);
        not_a_machine(&absent);
        assert!(
            absent.contains("- Publisher: not ready — not attached (cairn-publish"),
            "{absent}"
        );
    }

    #[test]
    fn two_publishers_on_one_host_are_two_lines_on_its_row() {
        let mut fedora = inspection("fedora", false);
        fedora.health.identity.executor_id = "fedora".into();
        let publisher = |id: &str| {
            let mut publisher = inspection(id, false);
            publisher.health.identity.executor_id = id.into();
            publisher.health.role = MachineRole::PublishOnly;
            publisher
        };
        let attached = [
            fedora,
            publisher("cairn-release"),
            publisher("cairn-publish"),
        ];
        let hosts = std::collections::HashMap::from([
            ("cairn-publish".to_string(), "fedora".to_string()),
            ("cairn-release".to_string(), "fedora".to_string()),
        ]);
        let publishers = cairn_fleet::publishers::fleet_publishers(
            attached.iter().map(|executor| &executor.health),
            &[],
            &hosts,
            CAPTURED_AT,
        );
        let listed = render_fleet(
            &attached,
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
            &publishers,
        );
        assert!(
            listed.contains("1 executor attached to this runner."),
            "{listed}"
        );
        assert_eq!(listed.matches("## fedora\n").count(), 1, "{listed}");
        for name in ["cairn-publish", "cairn-release"] {
            assert!(!listed.contains(&format!("## {name}")), "{listed}");
        }
        let publish_line = listed.find("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-publish,");
        let release_line = listed.find("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-release,");
        assert!(
            matches!((publish_line, release_line), (Some(a), Some(b)) if a < b),
            "{listed}"
        );

        let page = render_host_publisher("fedora", &publishers);
        assert!(page.starts_with("\n## Publishers\n\n"), "{page}");
        assert_eq!(page.matches("## Publisher").count(), 1, "{page}");
        assert!(
            page.contains("(cairn-publish; read cairn://executors/cairn-publish)\n- Publisher: "),
            "{page}"
        );
        assert!(
            page.contains("(cairn-release; read cairn://executors/cairn-release)\n"),
            "{page}"
        );

        let one = render_host_publisher("fedora", &publishers[..1]);
        assert!(one.starts_with("\n## Publisher\n\n- Publisher: "), "{one}");
        assert!(render_host_publisher("elsewhere", &publishers).is_empty());
    }

    #[test]
    fn publishers_of_one_machine_without_an_ordinary_executor_are_listed_together() {
        let mut local = inspection("local", true);
        local.health.identity.executor_id = "local".into();
        let publisher = |id: &str| {
            let mut publisher = inspection(id, false);
            publisher.health.identity.executor_id = id.into();
            publisher.health.role = MachineRole::PublishOnly;
            publisher
        };
        let attached = [
            local,
            publisher("cairn-release"),
            publisher("cairn-publish"),
        ];
        let hosts = std::collections::HashMap::from([(
            "cairn-release".to_string(),
            "cairn-publish".to_string(),
        )]);
        let publishers = cairn_fleet::publishers::fleet_publishers(
            attached.iter().map(|executor| &executor.health),
            &[],
            &hosts,
            CAPTURED_AT,
        );
        let listed = render_fleet(
            &attached,
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
            &publishers,
        );
        assert!(
            listed.contains("1 executor attached to this runner."),
            "{listed}"
        );
        for name in ["cairn-publish", "cairn-release"] {
            assert!(!listed.contains(&format!("## {name}")), "{listed}");
        }
        assert!(
            listed.contains("- cairn-publish: publisher not ready — isolation unmeasured: executor not started as a publisher; read cairn://executors/cairn-publish\n  - cairn-release, on the same machine: publisher not ready"),
            "{listed}"
        );
        assert_eq!(listed.matches("- cairn-release").count(), 1, "{listed}");
    }

    #[test]
    fn a_silent_services_only_machine_reads_as_an_incident_not_sleep() {
        let mut remote = enrolled(
            "pi1",
            RemoteLinkState::Absent {
                last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 60_000),
                last_reason: String::new(),
            },
        );
        let ordinary = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(ordinary.contains("powered off, asleep"), "{ordinary}");
        remote.role = MachineRole::ServicesOnly;
        let incident = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(
            incident.contains("pi1 runs services only and is expected to be always on; its link has been silent since "),
            "{incident}"
        );
        assert!(
            incident.contains("That is an incident, not sleep: residents not pinned to it fall back to other machines until it returns."),
            "{incident}"
        );
        assert!(!incident.contains("asleep"), "{incident}");

        let mut attached = inspection("pi1", false);
        attached.health.status = ExecutorHealthStatus::Stale;
        attached.health.heartbeat_age_ms = 180_000;
        attached.health.role = MachineRole::ServicesOnly;
        assert_eq!(
            link_summary(&attached),
            "stale — no heartbeat for 3m; pi1 runs services only and is expected to be always on, so that is an incident, not sleep: residents not pinned to it fall back to other machines until it returns"
        );
    }

    #[test]
    fn a_detached_machine_states_the_drain_it_is_under() {
        let mut remote = enrolled(
            "bglab-sp1",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        assert!(
            !render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None,).contains("Draining"),
            "a machine under no drain says nothing about one"
        );
        remote.drained = true;
        remote.drain_state.effective_refusal = true;
        let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(rendered.contains("Draining: yes"), "{rendered}");
        assert!(
            rendered.contains("new admission refused by the runner"),
            "the drain has to say what it will do, not just that it exists: {rendered}"
        );
    }

    fn enrolled_after(name: &str, link: RemoteLinkState, account: &str) -> EnrolledRemote {
        let mut remote = enrolled(name, link);
        remote.last_attempt = Some(RemoteAttachAttempt::bootstrap_failure(
            REMOTE_CAPTURED_AT - 120_000,
            account,
        ));
        remote
    }

    fn lost_link_specimen(held_for_ms: u64) -> EnrolledRemote {
        let account = "the SSH session carrying the link exited after 433s (exit status: 255); composing bootstrap PATH\nprobe 7: toolchain present\nfatal: Not a valid commit name";
        let mut remote = enrolled(
            "bglab-mac",
            RemoteLinkState::Absent {
                last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 120_000),
                last_reason: "the link went away".to_string(),
            },
        );
        remote.last_attempt = Some(RemoteAttachAttempt::link_lost(
            REMOTE_CAPTURED_AT - 120_000,
            account,
            held_for_ms,
        ));
        remote
    }

    #[test]
    fn lost_link_summary_is_bounded_and_full_log_remains_reachable() {
        let remote = lost_link_specimen(433_000);
        let overview = render_executors(
            &[],
            std::slice::from_ref(&remote),
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(!overview.contains("probe 7"), "{overview}");
        let log = render_attach_log(&remote, REMOTE_CAPTURED_AT);
        assert!(log.contains("probe 7"), "{log}");
        assert!(log.contains("fatal: Not a valid commit name"), "{log}");
    }

    #[test]
    fn an_attach_log_states_what_retiring_the_legacy_executor_did() {
        let mut remote = enrolled_after(
            "bbs",
            RemoteLinkState::NeverConnected {
                since_bootstrap_unix_ms: REMOTE_CAPTURED_AT - 60_000,
            },
            "installed; not dialled in",
        );
        remote.retired = vec![
            "supervisor cairn-runner.service (pid 812) running /usr/bin/cairn-executor: stopped and removed".into(),
            "home /home/bleu/.cairn-executor: generation released".into(),
        ];
        let log = render_attach_log(&remote, REMOTE_CAPTURED_AT);
        assert!(
            log.contains("  - home /home/bleu/.cairn-executor: generation released\n"),
            "{log}"
        );
    }

    #[test]
    fn an_enrolled_machine_that_is_not_attached_is_still_listed() {
        let rendered = render_executors(
            &[inspection("local", true)],
            &[enrolled(
                "bglab-ub",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: None,
                    last_reason: String::new(),
                },
            )],
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(rendered.contains("### bglab-ub"), "{rendered}");

        let remote = enrolled(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        let incident = "machine-absence-evidence";
        let incidents =
            std::collections::HashMap::from([(remote.executor_id.clone(), incident.to_string())]);
        let collection = render_executors(
            &[],
            std::slice::from_ref(&remote),
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &incidents,
        );
        let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, Some(incident));
        for rendered in [&collection, &page] {
            assert!(rendered.contains(incident), "{rendered}");
            assert!(
                !rendered.contains(&enrolled_link_summary(&remote, REMOTE_CAPTURED_AT)),
                "{rendered}"
            );
        }
    }

    #[test]
    fn every_machine_unattached_is_not_rendered_as_an_empty_fleet() {
        let rendered = render_executors(
            &[],
            &[
                enrolled(
                    "bglab-mac",
                    RemoteLinkState::BootstrapFailed {
                        cause: String::new(),
                    },
                ),
                enrolled(
                    "bglab-ub",
                    RemoteLinkState::Absent {
                        last_beat_unix_ms: None,
                        last_reason: String::new(),
                    },
                ),
            ],
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(rendered.contains("### bglab-ub"), "{rendered}");
    }

    #[test]
    fn a_stranded_machine_is_named_and_counted_rather_than_read_as_absent() {
        let stranded = |name: &str, target: &str| {
            let mut remote = enrolled(
                name,
                RemoteLinkState::Absent {
                    last_beat_unix_ms: None,
                    last_reason: "this runner has not seen it since starting".into(),
                },
            );
            remote.last_attempt = None;
            remote.last_seen_unix_ms = None;
            remote.stranded = Some(cairn_common::executor_protocol::StrandedExecutor {
                target: target.into(),
                expected_protocol: 159,
                received_protocol: 157,
                newest_held_protocol: Some(157),
                reason: "no x86_64-unknown-linux-gnu executor artifact published for executor protocol v159".into(),
                refused_since_unix_ms: REMOTE_CAPTURED_AT - 3_600_000,
                last_refused_unix_ms: REMOTE_CAPTURED_AT - 30_000,
                refusals: 12,
            });
            remote
        };
        let fleet = [
            stranded("bbs", "x86_64-unknown-linux-gnu"),
            stranded("bginf-sp1", "aarch64-unknown-linux-gnu"),
            stranded("fedora", "x86_64-unknown-linux-gnu"),
            enrolled(
                "bglab-win",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: None,
                    last_reason: String::new(),
                },
            ),
        ];
        let rendered = render_executors(
            &[],
            &fleet,
            &[],
            None,
            REMOTE_CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert!(
            rendered.contains(
                "no executor for protocol 159 on aarch64-unknown-linux-gnu, x86_64-unknown-linux-gnu"
            ),
            "each target is named once: {rendered}"
        );

        let page = render_enrolled_remote(&fleet[2], REMOTE_CAPTURED_AT, None);
        assert!(
            page.contains(
                "- Why no artifact: no x86_64-unknown-linux-gnu executor artifact published"
            ),
            "{page}"
        );
    }

    #[test]
    fn the_two_down_states_are_told_apart_in_words() {
        let absent = render_enrolled_remote(
            &enrolled(
                "bglab-ub",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
                    last_reason: "the link went away; the machine reconnects on its own"
                        .to_string(),
                },
            ),
            REMOTE_CAPTURED_AT,
            None,
        );
        assert!(absent.contains("absent — the link went away"), "{absent}");

        let mut refused = enrolled(
            "bglab-mac",
            RemoteLinkState::BootstrapFailed {
                cause: "ssh authentication refused (root@host: Permission denied (publickey).)"
                    .to_string(),
            },
        );
        refused.last_attempt = Some(RemoteAttachAttempt::bootstrap_failure(
            REMOTE_CAPTURED_AT - 120_000,
            "ssh authentication refused (root@host: Permission denied (publickey).)",
        ));
        let failed = render_enrolled_remote(&refused, REMOTE_CAPTURED_AT, None);
        assert!(failed.contains("Permission denied (publickey)"), "{failed}");
    }

    #[test]
    fn an_expected_artifact_publish_wait_uses_the_calm_register() {
        let account =
            "no aarch64-apple-darwin cairn-cmd artifact published for executor protocol v48";
        let mut waiting = enrolled(
            "bglab-mac",
            RemoteLinkState::BootstrapFailed {
                cause: String::new(),
            },
        );
        waiting.last_attempt = Some(
            RemoteAttachAttempt::bootstrap_failure(REMOTE_CAPTURED_AT - 120_000, account)
                .with_artifact_fault(Some(RemoteArtifactFault::Unpublished)),
        );
        let rendered = render_enrolled_remote(&waiting, REMOTE_CAPTURED_AT, None);

        assert!(
            rendered.contains(&format!("Status: {account}")),
            "{rendered}"
        );
    }

    #[test]
    fn a_runner_held_bootstrap_names_the_runner_and_never_the_machine() {
        let mut remote = enrolled(
            "bglab-ub",
            RemoteLinkState::BootstrapHeld {
                precondition:
                    cairn_common::executor_protocol::RunnerPrecondition::ListenerNotServing {
                        reason: "bind 0.0.0.0:3846: address in use".into(),
                    },
            },
        );
        remote.last_attempt = None;
        let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
        assert!(rendered.contains("address in use"), "{rendered}");
    }

    #[test]
    fn outside_cpu_names_cannot_add_page_lines_or_unbounded_arguments() {
        assert_eq!(outside_cpu_text("node\n\r\t`spoof`"), "node   'spoof'");
        assert_eq!(outside_cpu_text(&"x".repeat(500)).len(), 200);
    }

    #[test]
    fn outside_cpu_page_names_consumers_runner_and_kernel_gap() {
        use cairn_common::executor_protocol::{OutsideCpu, OutsideCpuProcess};
        let mut executor = inspection("local", false);
        measured(&mut executor);
        executor.health.host.cpu_admission = StallInstrumentHealth {
            state: StallInstrumentState::Pressured,
            reading: Some(0.42),
            state_since_unix_ms: Some(CAPTURED_AT - 60_000),
            measured_at_unix_ms: Some(CAPTURED_AT - 2_000),
        };
        executor.health.machine.outside_cpu = Measurement::measured(
            CAPTURED_AT - 2_000,
            OutsideCpu {
                window_ms: 5_000,
                total_cores: 4.0,
                user_cores: 3.0,
                system_cores: 1.0,
                cairn_cores: 0.3,
                command_cores: 0.1,
                command_accounting_complete: true,
                runner_pid: Some(10),
                runner_processes: 2,
                runner_cores: 3.0,
                unreadable_processes: 1,
                enumeration_incomplete: false,
                top: vec![
                    OutsideCpuProcess {
                        command: "codex".into(),
                        argv: Some("codex app-server".into()),
                        pid: 42,
                        parent_pid: 10,
                        nice: Some(5),
                        qos: Some("background".into()),
                        cores: 3.0,
                        user_cores: 2.0,
                        system_cores: 1.0,
                        runner_child: true,
                        ..Default::default()
                    },
                    OutsideCpuProcess {
                        command: "stranger".into(),
                        scheduling_class: Some("below-normal".into()),
                        pid: 43,
                        parent_pid: 1,
                        nice: Some(0),
                        cores: 1.0,
                        user_cores: 1.0,
                        detail_unreadable: vec!["argv: permission denied".into()],
                        ..Default::default()
                    },
                ],
            },
        );
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("`codex` (pid 42, parent 10, nice 5, QoS background): 3.0 cores"),
            "{rendered}"
        );
        assert!(
            rendered.contains("; runner descendant; argv `codex app-server`"),
            "{rendered}"
        );
        assert!(
            rendered.contains("unreadable: argv: permission denied"),
            "{rendered}"
        );
        assert!(rendered.contains("scheduling below-normal"), "{rendered}");
        assert!(rendered.find("`codex` (pid").unwrap() < rendered.find("`stranger` (pid").unwrap());
        let brake = rendered
            .lines()
            .find(|line| line.contains("CPU brake:"))
            .unwrap();
        assert!(brake.contains("pid 42"), "{brake}");
        executor.health.machine.outside_cpu = Measurement {
            measured_at_unix_ms: CAPTURED_AT,
            reading: MeasurementReading::Unavailable {
                reason: MeasurementGap::PermissionDenied,
                detail: Some("process snapshot refused".into()),
            },
        };
        let rendered = render_executor(&executor);
        assert!(rendered.contains("CPU outside Cairn's accounting: unreadable: permission denied (process snapshot refused)"), "{rendered}");
    }

    #[test]
    fn an_unavailable_reading_renders_its_named_gap_and_never_a_zero() {
        let mut executor = inspection("bglab-ub", false);
        executor.health.machine.cpu = Measurement {
            measured_at_unix_ms: CAPTURED_AT,
            reading: MeasurementReading::Unavailable {
                reason: MeasurementGap::UnsupportedPlatform,
                detail: None,
            },
        };
        executor.health.machine.memory = Measurement {
            measured_at_unix_ms: CAPTURED_AT,
            reading: MeasurementReading::Unavailable {
                reason: MeasurementGap::SamplingFailed,
                detail: Some("sysinfo refresh returned no rows".into()),
            },
        };
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "Memory: unavailable: sampling failed (sysinfo refresh returned no rows)"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn the_last_refresh_pass_renders_its_slow_phases_and_their_pool_state_waits() {
        use cairn_common::executor_protocol::{
            LivenessRefreshPhase, LivenessRefreshPhaseTiming, LivenessRefreshTimings,
        };
        let mut executor = inspection("bbs", false);
        let timing = |phase, elapsed_ms, pool_state_wait_ms| LivenessRefreshPhaseTiming {
            phase,
            elapsed_ms,
            pool_state_wait_ms,
        };
        executor.health.advertisement.last_refresh = Some(LivenessRefreshTimings {
            pass_started_unix_ms: CAPTURED_AT - 100_000,
            pass_ms: 88_192,
            phases: vec![
                timing(LivenessRefreshPhase::ExpireResidencies, 30_001, None),
                timing(LivenessRefreshPhase::EvictIdleManifests, 2, None),
                timing(LivenessRefreshPhase::Snapshot, 40, Some(38)),
                timing(LivenessRefreshPhase::SubstrateReport, 58_190, Some(58_100)),
                timing(LivenessRefreshPhase::WarmRoots, 1, None),
            ],
            runtime_blocking: vec![cairn_common::executor_protocol::RuntimeBlockingSite {
                what: "take pool state".into(),
                location: "cairn-exec/src/lib.rs:14789:32".into(),
                count: 3,
            }],
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- Blocking work on runtime threads: take pool state at cairn-exec/src/lib.rs:14789:32 ×3\n"
            ),
            "{rendered}"
        );
    }

    fn reach_specimen() -> ReachHistory {
        use cairn_common::executor_protocol::{ReachReport, RecordedReachReport};
        ReachHistory {
            latest: RecordedReachReport {
                received_at_unix_ms: CAPTURED_AT - 60_000,
                source: ReachReportSource::Attach,
                report: ReachReport {
                    candidates: vec![
                        ReachCandidateReport {
                            endpoint: "wss://10.10.10.51:3846/api/executor".into(),
                            resolved_addresses: vec!["10.10.10.51:3846".into()],
                            outcome: ReachCandidateOutcome::Connected,
                            latency_ms: Some(1),
                            bound_ms: Some(10_000),
                            won: true,
                            pinned: true,
                            detail: String::new(),
                        },
                        ReachCandidateReport {
                            endpoint: "wss://bbl.tigon-trout.ts.net:3846/api/executor".into(),
                            resolved_addresses: vec!["100.75.184.96:3846".into()],
                            outcome: ReachCandidateOutcome::TimedOut,
                            latency_ms: Some(10_000),
                            bound_ms: Some(10_000),
                            won: false,
                            pinned: false,
                            detail: String::new(),
                        },
                    ],
                },
                legacy_bootstrap_verdicts: Vec::new(),
            },
            answered_endpoints: vec!["wss://10.10.10.51:3846/api/executor".into()],
        }
    }

    #[test]
    fn reach_renders_the_winner_and_failed_alternative_beside_the_path() {
        let mut executor = inspection("bginf-sp2", false);
        executor.reach_history = Some(reach_specimen());
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("10.10.10.51:3846 = 10.10.10.51:3846 (direct, connected, 1 ms, won)"),
            "{rendered}"
        );
        assert!(rendered.contains("bbl.tigon-trout.ts.net:3846 = 100.75.184.96:3846 (tailnet, connection or handshake did not complete within 10 s"), "{rendered}");
    }

    #[test]
    fn a_remote_link_names_its_path() {
        use cairn_common::executor_protocol::ExecutorLinkPath;
        let mut executor = inspection("bbs", false);
        executor.link_path = Some(ExecutorLinkPath {
            executor: "100.99.188.99:51234".parse().unwrap(),
            runner: "100.75.184.96:3846".parse().unwrap(),
        });
        assert!(
            render_executor(&executor)
                .contains("- Path: tailnet (100.99.188.99 → 100.75.184.96:3846)\n"),
            "{}",
            render_executor(&executor)
        );
    }

    fn gpu(
        model: &str,
        uuid: Option<&str>,
        cores: Option<u32>,
        memory: GpuMemory,
        utilization_millis: MeasurementReading<u32>,
    ) -> GpuDevice {
        use cairn_common::executor_protocol::GpuVendor;
        GpuDevice {
            index: 0,
            vendor: if model.starts_with("Apple") {
                GpuVendor::Apple
            } else if model.starts_with("AMD") {
                GpuVendor::Amd
            } else {
                GpuVendor::Nvidia
            },
            model: model.into(),
            uuid: uuid.map(Into::into),
            cores,
            memory: MeasurementReading::Measured { value: memory },
            utilization_millis,
        }
    }

    fn host_pool() -> MeasurementReading<UnifiedPool> {
        MeasurementReading::Measured {
            value: UnifiedPool::HostMemory,
        }
    }

    fn gb10_with_pool(pool: MeasurementReading<UnifiedPool>) -> GpuDevice {
        gpu(
            "NVIDIA GB10",
            Some("GPU-cd34"),
            None,
            GpuMemory::Unified {
                gpu_allocated_bytes: MeasurementReading::Measured {
                    value: 107_632_132_096,
                },
                source: UnifiedAllocationSource::NvmlComputeProcesses,
                pool,
                apertures: None,
                wired_limit_bytes: None,
            },
            MeasurementReading::Measured { value: 350 },
        )
    }

    fn gb10() -> GpuDevice {
        gb10_with_pool(host_pool())
    }

    fn roce(device: &str, active: bool, netdev: Option<&str>, addresses: &[&str]) -> Interconnect {
        Interconnect {
            kind: cairn_common::executor_protocol::InterconnectKind::Roce,
            device: device.into(),
            port: 1,
            active,
            rate_gbps: 200,
            netdev: netdev.map(Into::into),
            addresses: addresses
                .iter()
                .map(|address| address.to_string())
                .collect(),
        }
    }

    fn spark_inspection(name: &str, host: u8) -> ExecutorInspection {
        let mut executor = inspection(name, false);
        measured(&mut executor);
        executor.health.host.gpus = Measurement::measured(CAPTURED_AT - 2_000, vec![gb10()]);
        executor.health.host.interconnects = Measurement::measured(
            CAPTURED_AT - 2_000,
            vec![
                roce(
                    "rocep1s0f0",
                    true,
                    Some("enp1s0f0np0"),
                    &[&format!("10.0.3.{host}/24")],
                ),
                roce(
                    "rocep1s0f1",
                    true,
                    Some("enp1s0f1np1"),
                    &[&format!("10.0.1.{host}/24")],
                ),
            ],
        );
        executor
    }

    #[test]
    fn interconnects_render_each_port_or_the_gap() {
        let mut executor = spark_inspection("bginf-sp1", 1);
        executor.health.host.interconnects = Measurement::measured(
            CAPTURED_AT - 2_000,
            vec![
                roce("rocep1s0f1", true, Some("enp1s0f1np1"), &["10.0.1.1/24"]),
                roce("roceP2p1s0f0", false, Some("enP2p1s0f0np0"), &[]),
                roce("mlx5_0", true, None, &[]),
            ],
        );
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "## Interconnects\n\
                 - rocep1s0f1 port 1 (RoCE): active, 200 Gb/s, enp1s0f1np1 10.0.1.1/24 (measured 2s ago)\n\
                 - roceP2p1s0f0 port 1 (RoCE): down, 200 Gb/s, enP2p1s0f0np0, no IPv4 address (measured 2s ago)\n\
                 - mlx5_0 port 1 (RoCE): active, 200 Gb/s, no network interface (measured 2s ago)\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn a_node_profile_never_reads_as_protection_agent_commands_do_not_have() {
        use cairn_common::node_profile::{CommandIdentity, Measured, NodeStatus};

        let mut executor = inspection("halo", false);
        assert!(render_executor(&executor).contains("- Host profile: shared"));

        let mut node = NodeStatus {
            profile: Some(
                serde_json::from_value(serde_json::json!({
                    "version": 1,
                    "executor": {"account": "dev", "uid": 1000, "gid": 1000},
                    "command": {"account": "cairn-cmd", "uid": 971, "gid": 970},
                    "checkoutGroup": {"name": "cairn-checkout", "gid": 969}
                }))
                .unwrap(),
            ),
            profile_error: None,
            command_identity: CommandIdentity::Provisioned,
            commands_read_executor_credential: Measured::Yes,
            reflink: cairn_common::cow::CowSupport::Unsupported {
                filesystem: "ext4".into(),
                reason: "no reflink".into(),
            },
            report: Some(
                serde_json::from_value(serde_json::json!({
                    "version": 1, "bootId": "now", "measuredAtUnixMs": 1,
                    "egress": {"state": "enforced", "detail": "relay reached"},
                    "privileges": [{"account": "dev", "sudo": "yes"}],
                    "localSshReach": [
                        {"key": "old", "account": "root"},
                        {"key": "hop", "account": "cairn-publish", "holder": "cairn-cmd"}
                    ]
                }))
                .unwrap(),
            ),
            report_error: None,
        };
        executor.health.advertisement.capabilities.node = Some(Box::new(node.clone()));
        let rendered = render_executor(&executor);
        for line in [
            "- Host profile: dedicated\n",
            "command account: cairn-cmd (UID 971), provisioned but NOT active",
            "Commands can read the executor's credential: yes\n",
            "reflink: unavailable (ext4)\n",
            "egress: fenced (relay reached); ordinary agent commands do not use this account yet",
            "dev: sudo yes; admin groups none\n",
            "  - SSH key old can log in to root on this machine\n",
            "  - cairn-cmd's SSH key hop can log in to cairn-publish on this machine\n",
        ] {
            assert!(rendered.contains(line), "{line:?} missing from {rendered}");
        }

        assert!(!rendered.contains("Resource isolation"), "{rendered}");
        node.profile.as_mut().unwrap().resource_isolation =
            Some(cairn_common::node_profile::ResourceIsolation {
                control_memory_min_bytes: 1 << 30,
                control_memory_low_bytes: 2 << 30,
                work_memory_high_bytes: 8 << 30,
                work_memory_max_bytes: 10 << 30,
                work_allowed_cpus: Some("2-5,8".into()),
                gpu_memory_reserve_gib: 3,
                work_tasks_max: 4096,
            });
        node.report
            .as_mut()
            .unwrap()
            .settings
            .push(cairn_common::node_profile::HostSetting {
                name: "cairn-work.slice MemoryMax".into(),
                applied: Measured::No,
                detail: "live limit is max".into(),
            });
        executor.health.advertisement.capabilities.node = Some(Box::new(node.clone()));
        let rendered = render_executor(&executor);
        for line in [
            "Resource isolation (configured):",
            "cairn-control.slice: MemoryMin 1.0 GiB, MemoryLow 2.0 GiB",
            "cairn-work.slice: MemoryHigh 8.0 GiB, MemoryMax 10.0 GiB, AllowedCPUs 2-5,8, TasksMax 4096; GPU memory reservation 3 GiB",
            "Host settings (root probe):\n    - cairn-work.slice MemoryMax: no (live limit is max)",
        ] {
            assert!(rendered.contains(line), "{line:?} missing from {rendered}");
        }

        node.command_identity = CommandIdentity::Active;
        node.commands_read_executor_credential = Measured::No;
        node.report = None;
        node.report_error = Some("the report is from an earlier boot".into());
        executor.health.advertisement.capabilities.node = Some(Box::new(node));
        let rendered = render_executor(&executor);
        assert!(rendered.contains("(UID 971), active\n"), "{rendered}");
        assert!(
            rendered.contains("unmeasured (the report is from an earlier boot)"),
            "{rendered}"
        );
        assert!(!rendered.contains("fenced ("), "{rendered}");
        assert!(
            rendered.contains("Resource isolation (configured):"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("Host settings (root probe):"),
            "{rendered}"
        );
    }

    #[test]
    fn gpus_render_discrete_and_unified_memory_per_device() {
        let mut executor = inspection("bbs", false);
        measured(&mut executor);
        executor.health.host.gpus = Measurement::measured(
            CAPTURED_AT - 2_000,
            vec![gpu(
                "Apple M4 Pro",
                None,
                Some(16),
                GpuMemory::Unified {
                    gpu_allocated_bytes: MeasurementReading::Measured { value: 172_130_304 },
                    source: UnifiedAllocationSource::AppleDriverInUse,
                    pool: host_pool(),
                    apertures: None,
                    wired_limit_bytes: None,
                },
                MeasurementReading::Unavailable {
                    reason: MeasurementGap::SamplingFailed,
                    detail: Some("PerformanceStatistics has no \"Device Utilization %\"".into()),
                },
            )],
        );
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- GPU 0 Apple M4 Pro (16 cores): unified memory, one pool with system memory: 8.0 GiB available of 64.0 GiB, the Memory reading above, not a second number; GPU driver in use 164.2 MiB; utilisation unavailable: sampling failed (PerformanceStatistics has no \"Device Utilization %\") (measured 2s ago)\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn a_cgroup_limited_executor_does_not_present_its_limit_as_the_gpu_pool() {
        let mut executor = inspection("spark", false);
        let limit_bytes = 32 * 1024 * 1024 * 1024;
        executor.health.machine.memory = Measurement::measured(
            CAPTURED_AT - 2_000,
            MachineMemory {
                total_bytes: limit_bytes,
                available_bytes: 4 * 1024 * 1024 * 1024,
            },
        );
        executor.health.host.gpus = Measurement::measured(
            CAPTURED_AT - 2_000,
            vec![gb10_with_pool(MeasurementReading::Measured {
                value: UnifiedPool::CgroupLimited { limit_bytes },
            })],
        );
        executor.health.host.gpus = Measurement::measured(
            CAPTURED_AT - 2_000,
            vec![gb10_with_pool(MeasurementReading::Unavailable {
                reason: MeasurementGap::SamplingFailed,
                detail: Some("the system memory probe returned no reading".into()),
            })],
        );
        assert!(
            render_executor(&executor).contains(
                "one pool with system memory: pool unavailable: sampling failed (the system memory probe returned no reading); GPU-allocated"
            ),
            "{}",
            render_executor(&executor)
        );
    }

    #[test]
    fn gpu_gaps_render_unmeasured_and_an_empty_list_renders_as_none_found() {
        let mut executor = inspection("bgsrv-ub", false);
        executor.health.host.gpus = Measurement::unavailable_with(
            CAPTURED_AT - 1_000,
            MeasurementGap::UnsupportedPlatform,
            "NVML not loadable: libnvidia-ml.so.1: cannot open shared object file",
        );
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "## GPU\n- UNMEASURED: this platform has no reading (NVML not loadable: libnvidia-ml.so.1: cannot open shared object file)\n"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn neither_representation_leaks_an_opaque_identity() {
        let mut executor = inspection("bglab-ub", false);
        measured(&mut executor);
        executor.occupancy.resident_occupancy = Some(ResidentOccupancyEvidence {
            process_count: 2,
            reservation: ResourceReservation::default(),
        });
        for rendered in [
            render_executor(&executor),
            render_executors(
                std::slice::from_ref(&executor),
                &[],
                &[],
                None,
                CAPTURED_AT,
                false,
                &Default::default(),
            ),
        ] {
            assert!(!rendered.contains("executor-7b21ce"), "{rendered}");
            assert!(!rendered.contains("device-9f3c1a"), "{rendered}");
            assert!(!rendered.contains("/Users/"), "{rendered}");
            assert!(!rendered.contains("credential"), "{rendered}");
        }
        assert!(render_executor(&executor).contains("Resident processes: 2"));
    }

    #[test]
    fn an_evicted_environment_names_its_holder_and_the_reason() {
        let mut executor = inspection("bglab-mac", false);
        executor.health.evicted_cells = vec![EvictedCellReport {
            project_id: "cairn".into(),
            cell_id: "slot-42".into(),
            holder: "job:wedged".into(),
            reason: "checkout stands on commit fc46de87, which this machine's object store cannot supply".into(),
            evicted_at_unix_ms: CAPTURED_AT - 60_000,
            retirement_failed: false,
        }];
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- slot-42 (job:wedged, 1m ago): checkout stands on commit fc46de87, which this machine's object store cannot supply"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn an_unadopted_cell_names_its_slot_holder_and_error() {
        use cairn_common::executor_protocol::UnadoptedCellReport;
        let mut executor = inspection("bgsrv-win", false);
        executor.health.unadopted_cells = vec![
            UnadoptedCellReport {
                stage: UnadoptedStage::Adoption,
                project_id: "cairn".into(),
                cell_id: Some("slot-1".into()),
                path: r"C:\cairn\build-slots\cairn\.authority\slot-1".into(),
                holder: "job:held".into(),
                lock_holder: Some("pid 4242 (this executor)".into()),
                error: "quarantine cell slot-1's authority: Access is denied. (os error 5)".into(),
                recorded_at_unix_ms: CAPTURED_AT - 60_000,
            },
            UnadoptedCellReport {
                stage: UnadoptedStage::Migration,
                project_id: "other".into(),
                cell_id: None,
                path: "/cairn/build-slots/OTHER".into(),
                holder: String::new(),
                lock_holder: None,
                error: "ambiguous project cell inventory".into(),
                recorded_at_unix_ms: CAPTURED_AT - 60_000,
            },
            UnadoptedCellReport {
                stage: UnadoptedStage::Inventory,
                project_id: String::new(),
                cell_id: None,
                path: "/cairn/build-slots".into(),
                holder: String::new(),
                lock_holder: None,
                error:
                    "list the cell inventory /cairn/build-slots: Permission denied (os error 13)"
                        .into(),
                recorded_at_unix_ms: CAPTURED_AT - 60_000,
            },
        ];
        executor.health.unadopted_cells.push(UnadoptedCellReport {
            stage: UnadoptedStage::Unknown,
            project_id: "cairn".into(),
            cell_id: None,
            path: "/cairn/build-slots/LATER".into(),
            holder: String::new(),
            lock_holder: None,
            error: "a stage from a newer executor".into(),
            recorded_at_unix_ms: CAPTURED_AT - 60_000,
        });
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains(
                "- /cairn/build-slots/LATER (not adopted; stage unknown to this runner) (cairn, 1m ago): a stage from a newer executor"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "- cell inventory /cairn/build-slots (cannot be listed; no project's cells are adopted until it can be) (1m ago): list the cell inventory /cairn/build-slots: Permission denied (os error 13)"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "- slot-1 (cairn, job:held, lock held last by pid 4242 (this executor), 1m ago): quarantine cell slot-1's authority: Access is denied. (os error 5)"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains(
                "- project root /cairn/build-slots/OTHER (not migrated; its cells are adopted where they stand, and no new cell is provisioned for the project until it migrates) (other, 1m ago): ambiguous project cell inventory"
            ),
            "{rendered}"
        );
    }

    #[test]
    fn quarantines_render_by_cause_and_a_repository_fault_as_the_machines() {
        use cairn_common::executor_protocol::{
            QuarantineCauseReport, QuarantineCensus, RepositoryFaultReport,
        };
        let mut executor = inspection("bbs", false);
        executor.captured_at_unix_ms = 10 * 3_600_000;
        let at = executor.captured_at_unix_ms;
        let reason =
            "switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-100/1792385741831";
        executor.health.quarantines = Some(QuarantineCensus {
            counted_at_unix_ms: at - 120_000,
            records: 300,
            trees: 298,
            causes: vec![QuarantineCauseReport {
                cause: "switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-…/…"
                    .into(),
                count: 288,
                newest_at_unix_ms: at - 3_600_000,
                newest_cell_id: "slot-595".into(),
                newest_project_id: "cairn".into(),
                newest_reason: reason.into(),
            }],
        });
        executor.health.repository_faults = vec![RepositoryFaultReport {
            repository: "/home/bleu/.cairn-exec/managed-objects/e2e0/repository.git".into(),
            fault: "shared repository is faulty: 1 refs name objects it does not hold (refs/heads/foreign -> 0001)".into(),
            cell_id: Some("slot-601".into()),
            observed_at_unix_ms: at - 60_000,
        }];
        let rendered = render_executor(&executor);
        for expected in [
            "- 288 × switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-…/…: newest 1h ago (slot-595)",
            "refs/heads/foreign",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?}:\n{rendered}"
            );
        }

        executor.health.removed_cairn_refs =
            vec![cairn_common::executor_protocol::RemovedCairnRefReport {
                repository: "/home/dev/.cairn-exec/managed-objects/e2e0/repository.git".into(),
                reference: "refs/cairn/rescued/slot-14/1795165158818".into(),
                defect: "holds no object id (an empty file)".into(),
                cell_id: Some("slot-168".into()),
                removed_at_unix_ms: at - 600_000,
            }];
        let rendered = render_executor(&executor);
        #[allow(clippy::single_element_loop)]
        for expected in [
            "- `refs/cairn/rescued/slot-14/1795165158818` in `/home/dev/.cairn-exec/managed-objects/e2e0/repository.git`: holds no object id (an empty file) (met by a claim on slot-168, 10m ago)",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?}:\n{rendered}"
            );
        }

        let mut report = serde_json::to_value(&executor.health).unwrap();
        let object = report.as_object_mut().unwrap();
        object.remove("quarantines");
        object.remove("repositoryFaults");
        let decoded: cairn_common::executor_protocol::ExecutorHealthSnapshot =
            serde_json::from_value(report).unwrap();
        assert!(decoded.quarantines.is_none() && decoded.repository_faults.is_empty());
    }

    #[test]
    fn a_slot_declined_at_claim_names_its_lock_and_stays_in_the_pool() {
        let mut executor = inspection("bglab-mac", false);
        executor.health.busy_declined_cells =
            vec![cairn_common::executor_protocol::BusyDeclinedCellReport {
                project_id: "cairn".into(),
                cell_id: "slot-42".into(),
                consecutive_declines: 5,
                first_declined_at_unix_ms: CAPTURED_AT - 240_000,
                last_declined_at_unix_ms: CAPTURED_AT - 10_000,
                lock_path: Some("/r/.git/worktrees/slot-42/index.lock".into()),
                lock_age_ms: Some(252_000),
                holder: Some("812 git".into()),
                diagnostic: "claim found live Git lock /r/.git/worktrees/slot-42/index.lock (held by 812 git)".into(),
            }];
        let rendered = render_executor(&executor);
        let line = rendered
            .lines()
            .find(|line| line.starts_with("- slot-42 (cairn)"))
            .unwrap_or_else(|| panic!("{rendered}"));
        assert!(
            line.contains("Git lock /r/.git/worktrees/slot-42/index.lock"),
            "{line}"
        );
        assert!(line.contains("held by 812 git"), "{line}");

        let declined = &mut executor.health.busy_declined_cells[0];
        declined.holder = None;

        let declined = &mut executor.health.busy_declined_cells[0];
        declined.lock_path = None;
        declined.lock_age_ms = None;
        declined.diagnostic =
            "switch idle pool slot: The lock for the packed-ref file could not be obtained".into();
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("the first 4m ago; switch idle pool slot: The lock for the packed-ref file could not be obtained."),
            "{rendered}"
        );
    }

    #[test]
    fn a_report_without_declined_slots_decodes_to_none() {
        let mut report = serde_json::to_value(
            cairn_common::executor_protocol::ExecutorSubstrateReport::default(),
        )
        .unwrap();
        assert!(
            report.get("busyDeclinedCells").is_none(),
            "an empty list is not sent"
        );
        report.as_object_mut().unwrap().remove("busyDeclinedCells");
        let decoded: cairn_common::executor_protocol::ExecutorSubstrateReport =
            serde_json::from_value(report).unwrap();
        assert!(decoded.busy_declined_cells.is_empty());
    }

    #[test]
    fn a_stopped_command_names_its_cause_and_its_survivors() {
        let mut executor = inspection("bglab-mac", false);
        executor.health.stopped_commands =
            vec![cairn_common::executor_protocol::StoppedCommandReport {
                request_id: "req-1".into(),
                header: "rust-tests".into(),
                cause: cairn_common::executor_protocol::CommandStop::Silent {
                    quiet_ms: 900_000,
                    last_output_unix_ms: None,
                    cpu_ms_in_window: Some(40),
                    storage_io_bytes_in_window: Some(3 << 20),
                    tree: vec![cairn_common::executor_protocol::StoppedProcess {
                        pid: 4133,
                        state: Some("D".into()),
                        wchan: Some("folio_wait_bit_common".into()),
                        cpu_ms: Some(2_100),
                        storage_io_bytes: Some(340 << 20),
                        command: Some("rust-lld -flavor gnu".into()),
                    }],
                },
                stopped_at_unix_ms: CAPTURED_AT - 120_000,
                signalled_groups: vec![4120, 4133],
                surviving_pids: vec![4133],
            }];
        let rendered = render_executor(&executor);
        assert!(
            rendered.contains("(1 waiting on storage): pid 4133 D in folio_wait_bit_common `rust-lld -flavor gnu` (2100ms CPU, 340 MiB storage I/O)"),
            "{rendered}"
        );
        assert!(rendered.contains("STILL RUNNING: pids 4133"), "{rendered}");
    }

    #[test]
    fn an_out_of_memory_kill_is_a_line_on_the_page() {
        use cairn_common::executor_protocol::{LiveUsageSubject, MemoryRecord, OomKillReport};
        let record = MemoryRecord {
            standing_bytes: Some(2_900_000_000),
            standing_window_ms: 3_600_000,
            oom_kills: vec![OomKillReport {
                victim_unidentified: false,
                killed_at_unix_ms: CAPTURED_AT - 120_000,
                pid: 2_597_426,
                process_name: Some("rustc".into()),
                footprint_bytes: Some(10_583_000_000),
                owner: Some(LiveUsageSubject::Resident {
                    cell_id: "slot-126".into(),
                    process_key: "diagnostic-tests".into(),
                    generation: 1,
                }),
                project_id: None,
                command_class: None,
            }],
            unattributed_kills: 2,
            cgroup_oom_kills: Some(3),
            machine_oom_kills: Some(46),
            attribution: Some("oom_score".into()),
        };
        let rendered = render_oom_kills(&record, CAPTURED_AT, &[], None);
        assert!(
            rendered.contains(
                "- 2m ago: rustc (pid 2597426) at 9.9 GiB, resident diagnostic-tests in slot-126"
            ),
            "{rendered}"
        );
        let old = MemoryRecord {
            oom_kills: vec![OomKillReport {
                killed_at_unix_ms: 0,
                ..record.oom_kills[0].clone()
            }],
            ..record
        };
        assert!(
            !render_oom_kills(&old, CAPTURED_AT + OOM_KILLS_SHOWN_MS, &[], None).contains("rustc"),
            "a kill older than a day is counted, not listed"
        );
    }

    #[tokio::test]
    async fn the_kill_section_tallies_seven_days_of_suite_kill_records_by_cause() {
        use cairn_common::executor_protocol::MemoryRecord;
        const HOUR: u64 = 60 * 60 * 1_000;
        const NOW: u64 = 30 * 24 * HOUR;
        let db = cairn_core_base::storage::migrated_test_db("executors_recorded_kills.db").await;
        let executor = inspection("bbs", false);
        let here = cairn_fleet::health_snapshot::evidence_context(&executor);
        let unit = r#"{"pid":7,"victimResidentBytes":17500000000,"killedAtUnixMs":1,"boundBytes":49660000000,"cause":"executorCgroup"}"#;
        let unknown = r#"{"pid":8,"victimResidentBytes":null,"killedAtUnixMs":2,"boundBytes":null,"cause":"unknown"}"#;
        let other_class = "other-device:other-executor".to_string();
        let rows: [(&str, &str, &String, &String, u64, &str); 8] = [
            ("suite", "rust-tests", &here[0], &here[3], NOW - HOUR, unit),
            (
                "suite",
                "rust-tests",
                &here[0],
                &here[3],
                NOW - 2 * HOUR,
                unknown,
            ),
            (
                "suite",
                "workspace-compile",
                &here[0],
                &here[3],
                NOW - 72 * HOUR,
                "not json",
            ),
            (
                "suite",
                "rust-tests",
                &here[0],
                &here[3],
                NOW - 8 * 24 * HOUR,
                unit,
            ),
            (
                "suite",
                "rust-tests",
                &other_class,
                &here[3],
                NOW - HOUR,
                unit,
            ),
            (
                "suite",
                "rust-tests",
                &here[0],
                &"rust".to_string(),
                NOW - HOUR,
                unit,
            ),
            (
                "command",
                "1:check:rust",
                &here[0],
                &here[3],
                NOW - HOUR,
                unit,
            ),
            ("suite", "rust-tests", &here[0], &here[3], NOW + 1, unit),
        ];
        for (scope_kind, scope_key, class, toolchains, at, json) in rows {
            db.execute(
                format!(
                    "INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json)
                     VALUES ('{scope_kind}', ?1, ?2, 'linux', 'x86_64', ?3, ?4, ?5)"
                ),
                (
                    scope_key.to_string(),
                    class.clone(),
                    toolchains.clone(),
                    at as i64,
                    json.to_string(),
                ),
            )
            .await
            .unwrap();
        }
        let recorded = recorded_suite_kills(&db, &executor, NOW).await;
        let tallies = recorded.as_ref().unwrap();
        assert_eq!(
            tallies
                .iter()
                .map(|tally| (tally.suite.as_str(), tally.records))
                .collect::<Vec<_>>(),
            [("rust-tests", 2), ("workspace-compile", 1)]
        );

        let failed = render_oom_kills(
            &MemoryRecord::default(),
            NOW,
            &[],
            Some(&Err("no such table".into())),
        );
        assert!(
            failed.contains("in the last 7 days: unreadable (no such table)\n"),
            "a failed read is a gap, never a zero: {failed}"
        );
    }

    #[test]
    fn orphan_census_names_unmeasured_empty_failed_and_unresolved_passes() {
        use cairn_common::executor_protocol::{CellOrphanCensusReport, CellOrphanProcess};
        let mut executor = inspection("local", true);
        executor.health.command_processes.resident_settlement =
            Some(cairn_common::executor_protocol::ResidentSettlementHealth {
                held_count: 3,
                settling_count: 1,
                settling: vec![cairn_common::executor_protocol::ResidentSettlementEntry {
                    pid: 77,
                    slot: "slot-4".into(),
                    process_key: "dev".into(),
                    age_ms: 12_000,
                    parked: true,
                    callback_blocked_ms: Some(11_000),
                    failure: None,
                }],
            });
        let settling = render_executor(&executor);
        #[allow(clippy::single_element_loop)]
        for detail in [
            "PID 77 `dev` in slot-4: parked (supervisor ended first); persistence callback blocked",
        ] {
            assert!(settling.contains(detail), "{detail}: {settling}");
        }
        executor.health.command_processes.decisions = Some(std::collections::BTreeMap::from([(
            cairn_common::executor_protocol::ProcessDecisionRule::TreeSurvivor,
            cairn_common::executor_protocol::ProcessDecisionCounts {
                certified: 2,
                unknown: 3,
                held: 4,
            },
        )]));
        let mut report = CellOrphanCensusReport::bounded(1234, 2, Vec::new());
        executor.health.command_processes.orphan_census = Some(report.clone());
        report.error = Some("enumeration denied".into());
        executor.health.command_processes.orphan_census = Some(report);
        assert!(render_executor(&executor).contains("incomplete/failed: enumeration denied"));
        let entry = CellOrphanProcess {
            pid: 42,
            start_token: "kernel-123".into(),
            command: "cairn-orch run".into(),
            executable: Some("/bin/cairn-orch".into()),
            slot: "slot-149".into(),
            path: "/cells/slot-149.discard".into(),
            age_ms: Some(9000),
            reason: "start identity unverifiable".into(),
        };
        let mut report = CellOrphanCensusReport::bounded(2345, 0, vec![entry.clone()]);
        report.unresolved_count = 40;
        executor.health.command_processes.orphan_census = Some(report);
        let unresolved = render_executor(&executor);
        for detail in [
            "PID 42: cairn-orch run",
            "executable /bin/cairn-orch",
            "slot slot-149 (/cells/slot-149.discard)",
            "start token kernel-123",
            "why: start identity unverifiable",
        ] {
            assert!(unresolved.contains(detail), "{detail}: {unresolved}");
        }
    }

    #[test]
    fn a_placement_record_names_the_machine_the_evidence_and_the_passed_over() {
        let mut executor = inspection("bglab-ub", false);
        executor.recent_placements = vec![sample_placement("check-cadence-7", "bglab-ub")];
        placement_record_assertions(executor);
    }

    fn owned_drain_view_fixture() -> cairn_common::executor_protocol::ExecutorDrainState {
        let attributed = |owner, reason: &str, generation| {
            serde_json::json!({
                "owner": owner, "reason": reason, "generation": generation,
                "provenance": {"kind":"attributed", "imposed_by":{"kind":"human","issuer":"local","subject":"operator","organization":null}, "imposed_at_unix_ms":1000}
            })
        };
        let records = vec![
            attributed(
                serde_json::json!({"kind":"operator"}),
                "no reason supplied",
                2,
            ),
            attributed(
                serde_json::json!({"kind":"thread","thread_id":"execution"}),
                "capacity investigation",
                3,
            ),
            attributed(
                serde_json::json!({"kind":"runtime","context":{"kind":"self_update","operationId":"op1","turnId":"turn1","runnerBootId":"boot1","admissionEffect":"refuse_new_environments"}}),
                "updating",
                4,
            ),
            serde_json::json!({"owner":{"kind":"legacy"},"reason":"imposed before ownership was recorded","generation":1,"provenance":{"kind":"legacy_unknown"}}),
        ];
        for record in &records {
            let config: cairn_config::drain::DrainRecord =
                serde_json::from_value(record.clone()).unwrap();
            let view: cairn_common::executor_protocol::ExecutorDrainRecord =
                serde_json::from_value(serde_json::to_value(config).unwrap()).unwrap();
            assert_eq!(serde_json::to_value(view).unwrap(), *record);
        }
        serde_json::from_value(serde_json::json!({
            "drainKey":"stable-executor","machineRevision":4,
            "records":records,"effectiveRefusal":true,
            "blockers":[{"owner":"runtime:self_update","reason":"updating","refs":["cairn://p/cairn/6226"],"generation":4,"incarnation":"boot1","estimate":"unknown"}],
            "removalFences":[{"owner":"removal","reason":"checking occupancy","generation":7,"incarnation":"fence1"}]
        })).unwrap()
    }

    #[test]
    fn owned_drains_render_attached_and_detached_without_invented_legacy_attribution() {
        let mut executor = inspection("renamed-attached", false);
        executor.drain_state = owned_drain_view_fixture();
        executor.health.identity.executor_id = "stable-executor".into();
        executor.health.drain_mode = false;
        let mut remote = enrolled(
            "renamed-detached",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        );
        remote.executor_id = "stable-executor".into();
        remote.drain_state = executor.drain_state.clone();
        let collection = render_executors(
            std::slice::from_ref(&executor),
            std::slice::from_ref(&remote),
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        );
        assert_eq!(collection.matches("reason: no reason supplied").count(), 2);
        for rendered in [
            render_executor(&executor),
            render_enrolled_remote(&remote, CAPTURED_AT, None),
        ] {
            let line = rendered
                .lines()
                .find(|line| line.starts_with("- Draining:"))
                .unwrap();
            assert!(
                line.contains("updating") && line.contains("cairn://p/cairn/6226"),
                "{line}"
            );
        }

        for rendered in [
            render_executor(&executor),
            render_enrolled_remote(&remote, CAPTURED_AT, None),
            collection,
        ] {
            assert!(!rendered.contains("stable-executor"), "{rendered}");
            assert!(
                rendered
                    .contains("Drain owner: operator; reason: no reason supplied; generation: 2"),
                "{rendered}"
            );
            assert!(
                rendered.contains("Drain owner: thread execution"),
                "{rendered}"
            );
            assert!(rendered.contains("boot1"), "{rendered}");
            assert!(rendered.contains("Removal fence: removal; reason: checking occupancy; generation: 7; incarnation: fence1"), "{rendered}");
            let legacy = rendered
                .lines()
                .find(|line| line.contains("Drain owner: legacy"))
                .unwrap();
            assert!(!legacy.contains("1000"), "{legacy}");
        }
    }

    #[test]
    fn owned_drain_initialization_failure_is_visible_even_with_an_empty_fleet() {
        let mut rendered =
            render_executors(&[], &[], &[], None, CAPTURED_AT, false, &Default::default());
        rendered.push_str(&render_drain_initialization(Some(
            "unsupported drain schema",
        )));
        assert!(rendered.contains("unsupported drain schema"));
    }

    #[test]
    fn owned_drain_blockers_survive_placement_diagnostic_rendering() {
        let mut decision = sample_placement("batch-owned-drain", "bglab-ub");
        decision.rejected[0].reason = PlacementRejectionReason::Drained;
        decision.rejected[0].drain_blockers = owned_drain_view_fixture().blockers;
        decision.rejected[0].unreadable_memory.push(
            cairn_common::executor_protocol::MemoryEvidenceFailure {
                query: "suite_evidence".into(),
                error_class: "schema".into(),
                error: "no such column: job_census_samples".into(),
            },
        );
        let mut out = String::new();
        render_placement_detail(&mut out, &decision, &[]);
        assert!(out.contains("runtime:self_update"), "{out}");
        assert!(
            out.contains("reason: updating (refs: cairn://p/cairn/6226); generation: 4; incarnation: boot1; estimate: unknown"),
            "{out}"
        );
        assert!(
            out.contains("memory evidence unreadable: suite_evidence (schema:"),
            "{out}"
        );
    }

    fn sample_placement(request_id: &str, executor_name: &str) -> PlacementDecision {
        use cairn_common::executor_protocol::{
            CpuPressure, MachineMeasurement, MachineMemory, MachineVolume, ObservationReuse,
            PlacementMobility, PlacementReadings, PlacementReason, PlacementRejection,
            PlacementRejectionReason, PlacementSelection, PlacementSyncCost, ReservationRationale,
            ResourceReservation, ResourceReservationSource,
        };
        PlacementDecision {
            request_id: request_id.into(),
            attempt_id: "a".into(),
            decided_at_unix_ms: CAPTURED_AT,
            mobility: PlacementMobility::SpillEligible,
            selector: None,
            pinned_executor_id: None,
            pin_warmth: false,
            unpinned_winner: None,
            binding: Vec::new(),
            binding_elided: 0,
            policy: None,
            outcome: PlacementOutcome::Selected(Box::new(PlacementSelection {
                cache_distance: None,
                prediction: None,
                memory_ceiling: None,
                process_fit_waived: None,
                nested_sandbox_waived: None,
                restart_exposure: None,
                process_demand: None,
                executor_name: executor_name.into(),
                executor_id: "executor-7b21ce".into(),
                colocated: false,
                reason: PlacementReason::PredictedEarliestVerdict,
                tie_break: None,
                readings: PlacementReadings {
                    cpu: Measurement::measured(
                        CAPTURED_AT - 2_000,
                        CpuPressure {
                            utilization: 0.03,
                            user: 0.02,
                            system: 0.01,
                            logical_cores: 16,
                            clusters: None,
                        },
                    ),
                    memory: Measurement::measured(
                        CAPTURED_AT - 2_000,
                        MachineMemory {
                            total_bytes: 64 * 1024 * 1024 * 1024,
                            available_bytes: 48 * 1024 * 1024 * 1024,
                        },
                    ),
                    volume: Measurement::measured(
                        CAPTURED_AT - 2_000,
                        MachineVolume {
                            total_inodes: None,
                            free_inodes: None,
                            total_bytes: 1024 * 1024 * 1024 * 1024,
                            free_bytes: 900 * 1024 * 1024 * 1024,
                        },
                    ),
                },
                reservation: ResourceReservation {
                    stated: None,
                    memory_bytes: 2 * 1024 * 1024 * 1024,
                    disk_growth_bytes: 4 * 1024 * 1024 * 1024,
                    concurrency_units: 1,
                    source: ResourceReservationSource::Learned,
                    measured_peak_bytes: None,
                    cargo_worker_demand_bytes: None,
                    test_phase: None,
                    admission: Default::default(),
                },
                reservation_rationale: ReservationRationale {
                    stated_admission: None,
                    declared_concurrency_units: Some(1),
                    profile_key: Some("check:rust".into()),
                    profile_context: "device:executor on linux/x86_64 with toolchains [rust]"
                        .into(),
                    sample_count: 7,
                    upper_peak_rss_bytes: Some(1_600),
                    upper_disk_growth_bytes: Some(3_200),
                    upper_duration_ms: Some(90_000),
                    prior: ResourceReservation::default(),
                    headroom_percent: 25,
                    fallback: None,
                    memory_kill: None,
                    slot_price: None,
                    class_prior: None,
                    unreadable_memory: Vec::new(),
                },
                sync_cost: PlacementSyncCost::Known { bytes: 12_345 },
                object_transfer: None,
                observation_reuse: ObservationReuse::UntrustedRemoteEnvironment,
            })),
            rejected: vec![PlacementRejection {
                unreadable_memory: Vec::new(),
                drain_blockers: Vec::new(),
                prediction: None,
                executor_name: "local".into(),
                executor_id: "colocated".into(),
                reason: PlacementRejectionReason::TelemetryGap {
                    measurement: MachineMeasurement::Volume,
                    gap: MeasurementGap::SamplingFailed,
                },
            }],
        }
    }

    fn placement_record_assertions(executor: ExecutorInspection) {
        let status = render_executor(&executor);
        assert!(!status.contains("check-cadence-7"), "{status}");

        let listed = render_placements(&executor);
        assert!(listed.contains("check-cadence-7"), "{listed}");

        let rendered = render_placement(&executor, "check-cadence-7", None);
        assert!(rendered.contains("check-cadence-7"), "{rendered}");
    }

    #[tokio::test]
    async fn a_placement_past_the_recent_window_is_read_from_the_journal() {
        let db =
            cairn_core_base::storage::migrated_test_db("executors_journaled_placement.db").await;
        let executor = inspection("bglab-ub", false);
        let mut ours = sample_placement("req-old", "bglab-ub");
        ours.attempt_id = "attempt-1".into();
        let mut elsewhere = sample_placement("req-old", "bglab-mac");
        elsewhere.attempt_id = "attempt-2".into();
        if let PlacementOutcome::Selected(selection) = &mut elsewhere.outcome {
            selection.executor_id = "executor-other".into();
        }
        let decision = |decision: &PlacementDecision| {
            serde_json::json!({ "placementDecision": decision }).to_string()
        };
        let mut historical = serde_json::json!({ "placementDecision": ours });
        historical["placementDecision"]["policy"] = serde_json::json!({
            "profileName": "default",
            "workClass": "mergeQueue",
            "stance": "any",
            "maxPreferenceDelaySeconds": 0,
            "changedEarliestWinner": false,
            "constrainedByMobility": false
        });
        historical["placementDecision"]["rejected"][0]["reason"] = serde_json::json!({"kind": "roleExcluded", "role": "publishOnly", "workClass": "mergeQueue"});
        let rows = [
            (
                "entry-1",
                3_i64,
                CAPTURED_AT - 600_000,
                historical.to_string(),
            ),
            ("entry-2", 4, CAPTURED_AT - 60_000, decision(&elsewhere)),
            (
                "entry-2",
                5,
                CAPTURED_AT - 30_000,
                "{\"affinityKey\":\"k\"}".to_string(),
            ),
            (
                "entry-2",
                6,
                CAPTURED_AT - 10_000,
                "{\"placementDecision\":{}}".to_string(),
            ),
        ];
        for (entry, sequence, created_at, scoring) in rows {
            db.execute(
                "INSERT INTO execution_queue(
                     event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id,
                     project_id, state, constraints_json, scoring_json, horizon_unix_ms, created_at)
                 VALUES (?1, ?2, ?3, 'runner', 'req-old', 'attempt', 'p', 'queued', '{}', ?4, 0, ?5)",
                (
                    format!("{entry}:{sequence}"),
                    entry,
                    sequence,
                    scoring,
                    created_at as i64,
                ),
            )
            .await
            .unwrap();
        }

        let rendered = read_placement(&db, &executor, "req-old", None).await;
        assert!(
            rendered.contains("read from entry `entry-1` sequence 3, recorded 10m ago"),
            "{rendered}"
        );
        assert!(
            rendered.contains("Attempt `attempt-1` of request `req-old`"),
            "the decision that named this machine, not the newer one: {rendered}"
        );
        assert!(
            rendered.contains("Passed over local: publishes only; this request is mergeQueue"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("this request is reviewChecks"),
            "{rendered}"
        );
    }

    #[test]
    fn an_unknown_name_is_refused_with_the_names_that_exist() {
        let executors = [inspection("bglab-ub", false), inspection("local", true)];
        let refusal = unknown_executor("bglab-win", &executors, &[]);
        assert!(refusal.contains("bglab-ub, local"), "{refusal}");
    }

    #[test]
    fn a_refusal_names_the_enrolled_machines_too() {
        let refusal = unknown_executor(
            "typo",
            &[inspection("local", true)],
            &[enrolled(
                "bglab-ub",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: None,
                    last_reason: String::new(),
                },
            )],
        );
        assert!(
            refusal.contains("Enrolled but not attached: bglab-ub"),
            "{refusal}"
        );
    }

    fn self_updating(
        phase: cairn_common::executor_protocol::SelfUpdatePhase,
    ) -> ExecutorInspection {
        let mut executor = inspection("bbs", false);
        executor.executor_build_id = Some("build-0759".into());
        executor.self_update = Some(cairn_common::executor_protocol::SelfUpdateStatus {
            target: "x86_64-unknown-linux-gnu".into(),
            runner_build_id: Some("build-1329".into()),
            phase,
        });
        executor
    }

    #[test]
    fn the_page_names_the_served_build_and_the_rollout_state() {
        use cairn_common::executor_protocol::SelfUpdatePhase;

        let pending = self_updating(SelfUpdatePhase::Draining {
            in_flight: 3,
            since_unix_ms: CAPTURED_AT - 90_000,
            holds: vec![cairn_common::executor_protocol::DrainHold {
                label: "`bun run test:rust:tiered` for cairn/5456".into(),
                expected_done_unix_ms: Some(CAPTURED_AT + 9 * 60_000),
                deadline_unix_ms: CAPTURED_AT + 19 * 60_000,
                progressing: None,
            }],
            cycles: vec!["service `iMessage channel`".into()],
            waits_for_turn: false,
            updating: None,
            residents: Vec::new(),
            restart_expected_unix_ms: None,
        });
        let rendered = render_executor(&pending);
        assert!(
            rendered.contains(
                "- Self-update: draining for update: 3 in flight, the longest `bun run test:rust:tiered` for cairn/5456, ~9.0m left; new work goes elsewhere (since 1m ago); the restart cycles service `iMessage channel`\n"
            ),
            "{rendered}"
        );

        let rendered = render_executor(&self_updating(SelfUpdatePhase::Halted {
            cause: "bgsrv-mac's update to build-1329 failed: rollback deadline".into(),
        }));
        assert!(
            rendered.contains("- Self-update: update halted for build-1329: bgsrv-mac's update"),
            "{rendered}"
        );
    }

    #[test]
    fn the_page_names_residents_their_bound_and_settlement_wait() {
        use cairn_common::executor_protocol::{
            describe_clock, ResidentHold, ResidentNotice, SelfUpdatePhase,
        };
        let ends = CAPTURED_AT + 5 * 60_000;
        let lab = |notice| ResidentHold {
            label: "terminal `lab` of cairn/6613".into(),
            ends_at_unix_ms: ends,
            notice,
        };
        let told = ResidentNotice::Told {
            at_unix_ms: CAPTURED_AT - 60_000,
        };

        let alone = render_executor(&self_updating(SelfUpdatePhase::Draining {
            in_flight: 0,
            since_unix_ms: CAPTURED_AT - 60_000,
            holds: Vec::new(),
            cycles: Vec::new(),
            waits_for_turn: true,
            updating: None,
            residents: vec![lab(told)],
            restart_expected_unix_ms: Some(ends),
        }));
        assert!(
            alone.contains(&format!(
                "- Self-update: draining for update: only residents remain (terminal `lab` of cairn/6613 ends with the restart, no earlier than {} (owner told at {})); restarts by {} (new work refused since 1m ago)\n",
                describe_clock(ends),
                describe_clock(CAPTURED_AT - 60_000),
                describe_clock(ends),
            )),
            "{alone}"
        );

        let since = CAPTURED_AT - 3 * 60_000;
        let blockers = vec![
            "request a/attempt-1".to_string(),
            "`cargo test` for cairn/6093".to_string(),
        ];
        let waiting = render_executor(&self_updating(SelfUpdatePhase::WaitingForSettlement {
            blockers: blockers.clone(),
            since_unix_ms: since,
            unsuccessful_drains: 2,
            refused_ms: 3_600_000,
        }));
        for label in blockers {
            assert!(waiting.contains(&label), "{waiting}");
        }
    }
}

#[cfg(test)]
mod supervision_tests {
    use super::*;
    use cairn_common::executor_protocol::RetirementPhase;

    const NOW: u64 = 1_800_000_000_000;

    fn held(reason: GenerationHoldReason) -> ColocatedSupervision {
        ColocatedSupervision {
            generation_hold: Some(ColocatedGenerationHold {
                holder_pid: Some(12184),
                holder_acquired_at_unix_ms: Some(NOW - 21_419_135),
                observed_since_unix_ms: NOW - 192_000,
                reason,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn a_kernel_wait_names_the_thread_and_where_it_waits() {
        use cairn_common::executor_protocol::{ColocatedKernelWait, KernelWaitStage};
        use cairn_common::process_identity::KernelThreadStates;
        let supervision = ColocatedSupervision {
            kernel_wait: Some(ColocatedKernelWait {
                pid: 4242,
                stage: KernelWaitStage::Starting,
                since_unix_ms: NOW - 14_000,
                kernel: KernelThreadStates {
                    leader: Some('S'),
                    threads: 7,
                    uninterruptible: vec![(4243, Some("ext4_sync_file".into()))],
                },
                last_read_unix_ms: NOW - 500,
            }),
            failing_since_unix_ms: Some(NOW - 600_000),
            failed_attempts: 2,
            last_cause: Some("an earlier failure".into()),
            ..held(GenerationHoldReason::Unidentified)
        };
        let rendered = render_colocated_supervision(None, &supervision, false, NOW);
        assert!(
            rendered.contains("waiting on the kernel: the starting local executor pid 4242 has 1 of 7 thread(s) in uninterruptible sleep, which no signal interrupts (4243 in ext4_sync_file) for 14s"),
            "{rendered}"
        );
    }

    #[test]
    fn a_failing_successor_reads_its_start_count_and_cause() {
        let supervision = ColocatedSupervision {
            failing_since_unix_ms: Some(NOW - 600_000),
            failed_attempts: 40,
            last_cause: Some("child exited status=1; bootstrap failed".into()),
            ..Default::default()
        };
        let rendered = render_colocated_supervision(None, &supervision, true, NOW);
        assert!(rendered.contains("bootstrap failed"), "{rendered}");
    }

    #[test]
    fn workload_survivors_are_named_with_their_cell_and_next_look() {
        let supervision = ColocatedSupervision {
            last_retirement: Some(ExecutorRetirementSummary {
                pid: 12184,
                origin: RetirementOrigin::OwnChild,
                escalated_to: Some(RetirementPhase::Force),
                graceful_ms: 7_000,
                force_ms: Some(3_000),
                total_ms: 10_000,
                outcome: RetirementOutcome::Stuck {
                    phase: RetirementPhase::Verify,
                },
                completed_at_unix_ms: NOW - 120_000,
                workload: cairn_common::executor_protocol::RetirementWorkload {
                    reaped: 2,
                    surviving_pids: vec![70565],
                    held_cell_locks: 1,
                    ..Default::default()
                },
            }),
            workload_survivors: vec![WorkloadSurvivor {
                pid: 70565,
                start_token: "1760400000:12".into(),
                leads_group: Some(70565),
                kind: cairn_common::executor_generation::WorkloadKind::Command,
                cell_authority: "/home/build-slots/cairn/.authority/slot-1310".into(),
                cell_epoch: 4,
                cell_lock_held: true,
                first_seen_unix_ms: NOW - 120_000,
                last_verified_unix_ms: NOW - 15_000,
                next_verification_unix_ms: NOW + 45_000,
                kill_attempts: 3,
                unsignalled_because: None,
                group_anchors: Vec::new(),
                retired_executor_pid: Some(12184),
                ownership_unconfirmed: None,
                successor_gated: true,
            }],
            ..Default::default()
        };
        let rendered = render_colocated_supervision(None, &supervision, true, NOW);
        assert!(
            rendered.contains("- Survivor: pid 70565 (command, start token `1760400000:12`) outlived its executor's retirement at verification; cell `/home/build-slots/cairn/.authority/slot-1310`, lock still held; first seen 2m ago; 3 verified SIGKILLs sent; next re-verification in 45.0s"),
            "{rendered}"
        );
    }

    #[test]
    fn unknown_workload_is_named_as_a_failure_with_each_unresolved_cell() {
        let supervision = ColocatedSupervision {
            last_retirement: Some(ExecutorRetirementSummary {
                pid: 12184,
                origin: RetirementOrigin::PriorRunner,
                escalated_to: None,
                graceful_ms: 0,
                force_ms: None,
                total_ms: 40,
                outcome: RetirementOutcome::Stuck {
                    phase: RetirementPhase::Verify,
                },
                completed_at_unix_ms: NOW - 60_000,
                workload: cairn_common::executor_protocol::RetirementWorkload {
                    unreadable_cells: 1,
                    ..Default::default()
                },
            }),
            unresolved_cells: vec![cairn_common::executor_protocol::UnresolvedCell {
                cell_authority: "/home/build-slots/cairn/.authority/slot-7".into(),
                reason: "its state still does not decode: unparseable persistent slot state".into(),
                retired_executor_pid: Some(12184),
                boot_id: Some("boot".into()),
                first_seen_unix_ms: NOW - 60_000,
                last_verified_unix_ms: NOW,
                next_verification_unix_ms: NOW + 60_000,
            }],
            ..Default::default()
        };
        let rendered = render_colocated_supervision(None, &supervision, true, NOW);
        assert!(
            rendered.contains("- Unresolved cell: `/home/build-slots/cairn/.authority/slot-7` (retired executor pid 12184): what ran there is unknown since 1m ago, because its state still does not decode: unparseable persistent slot state; it clears on its own at the next boot of this host; next re-verification in 60.0s"),
            "{rendered}"
        );
    }

    #[test]
    fn compile_cache_fitness_names_each_root_it_may_not_serve() {
        let rendered = super::render_compile_cache_fitness(&[
            "unfit for /Volumes/Builds/cairn-executor/build-slots (write refused); clients compile directly".into(),
        ]);
        assert_eq!(
            rendered,
            "\n## Compile cache\n\n- unfit for /Volumes/Builds/cairn-executor/build-slots (write refused); clients compile directly\n"
        );
    }
}

#[cfg(test)]
mod running_now_tests {
    use super::render_running_now;
    use cairn_common::executor_protocol::{
        BuildJobs, CellCommandClass, ExecutingCellRequest, FleetSnapshot,
    };

    #[test]
    fn same_suite_lanes_carry_their_own_runner_identities() {
        use super::attribution::{RunningAttribution, RunningAttributions};
        let mut snapshot = running(None);
        let mut other = snapshot.executing_requests[0].clone();
        other.cell_id = "slot-104".into();
        other.request_id = "other-request".into();
        other.attempt_id = "other-attempt".into();
        snapshot.executing_requests.push(other);
        let mut attributions = RunningAttributions::new();
        for (request, attempt, issue, commit, handle) in [
            ("request", "attempt", 6151, "aaaaaaaaaaaa1111", 11_u64),
            (
                "other-request",
                "other-attempt",
                6411,
                "bbbbbbbbbbbb2222",
                12,
            ),
        ] {
            attributions.insert(
                (request.into(), attempt.into()),
                RunningAttribution {
                    owner: Some(format!("cairn://p/cairn/{issue}/1/builder")),
                    project: Some("cairn".into()),
                    commit: Some(commit.into()),
                    suites: vec!["rust-tests".into()],
                    handles: vec![handle],
                },
            );
        }
        let mut executor = super::tests::inspection("fedora", false);
        executor.occupancy = snapshot.clone();
        let rendered = super::render_executor_with_kills(
            &executor,
            None,
            &cairn_fleet::Fleet::default(),
            &[],
            &attributions,
        );
        for (slot, issue, commit, short, handle, other_handle) in [
            ("slot-103", 6151, "aaaaaaaaaaaa1111", "aaaaaaaaaaaa", 11, 12),
            ("slot-104", 6411, "bbbbbbbbbbbb2222", "bbbbbbbbbbbb", 12, 11),
        ] {
            let row = rendered
                .lines()
                .find(|line| line.starts_with(&format!("- {slot}:")))
                .unwrap();
            assert!(row.contains(&format!("[rust-tests@{short}](cairn://p/cairn/check-results/{commit}?suite=rust-tests&environment=current)")), "{row}");
            let owner = format!("cairn://p/cairn/{issue}/1/builder");
            assert!(row.contains(&format!("[{owner}]({owner})")), "{row}");
            assert!(
                row.contains(&format!(
                    "[{handle}](cairn://p/cairn/check-requests/{handle})"
                )),
                "{row}"
            );
            assert!(
                !row.contains(&format!("check-requests/{other_handle}")),
                "{row}"
            );
        }
        snapshot.executing_requests[0].attempt_id = "new-attempt".into();
        let rendered = super::render_running_now_with_attribution(
            &snapshot,
            None,
            60_000,
            &cairn_fleet::Fleet::default(),
            &attributions,
        );
        assert!(!rendered
            .lines()
            .find(|line| line.starts_with("- slot-103:"))
            .unwrap()
            .contains("check-a"));
    }

    const GIB: u64 = 1 << 30;

    pub(super) fn running(build_jobs: Option<BuildJobs>) -> FleetSnapshot {
        FleetSnapshot {
            executing_requests: vec![ExecutingCellRequest {
                executor_id: String::new(),
                cell_id: "slot-103".into(),
                request_id: "request".into(),
                attempt_id: "attempt".into(),
                owner: None,
                command_class: CellCommandClass::CargoTest,
                command: "bun run test:rust:tiered".into(),
                started_at_unix_ms: 0,
                process_ids: vec![1],
                priority: None,
                subscriber_count: 1,
                resource_reservation: Default::default(),
                learned_estimate: None,
                command_resource_identity: None,
                live_usage: None,
                build_jobs,
                adopted: None,
                memory_phase: None,
                standalone: false,
            }],
            ..FleetSnapshot::default()
        }
    }

    #[test]
    fn a_request_finishing_after_its_commands_is_listed_with_its_phase() {
        use cairn_common::executor_protocol::{FinishingCellRequest, FinishingPhase};
        let snapshot = FleetSnapshot {
            finishing_requests: vec![FinishingCellRequest {
                cell_id: "slot-7".into(),
                request_id: "e891a0ee".into(),
                attempt_id: "53b6178b".into(),
                command: "bun run check:rust".into(),
                phase: FinishingPhase::ScratchWriteBack,
                commands_exited_at_unix_ms: 0,
                phase_since_unix_ms: 30_000,
            }],
            ..FleetSnapshot::default()
        };
        let rendered = render_running_now(&snapshot, None, 60_000, &cairn_fleet::Fleet::default());
        assert!(
            rendered.contains(
                "- slot-7: `bun run check:rust` (request e891a0ee): finishing: node scratch write-back for "
            ),
            "{rendered}"
        );
    }

    #[test]
    fn running_rows_carry_their_class_and_an_adopted_build_names_its_label() {
        use cairn_common::executor_protocol::{AdoptedTree, LiveUsageSample, MeasurementQuality};
        let mut snapshot = running(None);
        let build = &mut snapshot.executing_requests[0];
        build.cell_id = String::new();
        build.request_id = "rebuild:attempt-9:build".into();
        build.attempt_id = "attempt-9".into();
        build.command_class = CellCommandClass::ReleaseBuild;
        build.command = "rebuild build: bun run tauri build --bundles app".into();
        build.adopted = Some(AdoptedTree {
            label: "computer.cairn.rebuild".into(),
            leader_pid: 4242,
        });
        build.live_usage = Some(LiveUsageSample {
            window_cpu_ms: 49_000,
            window_ms: 5_000,
            resident_bytes: Some(14 * GIB),
            measured_at_unix_ms: 58_000,
            quality: MeasurementQuality::Sampled,
            quiet_window: None,
            windows_quiet_tree: None,
            scheduling: None,
        });
        let rendered = render_running_now(&snapshot, None, 60_000, &cairn_fleet::Fleet::default());
        assert!(
            rendered.contains(
                "- computer.cairn.rebuild, pid 4242 (adopted, not a cell): `rebuild build: bun run tauri build --bundles app` [releaseBuild] (attempt attempt-9, started"
            ),
            "{rendered}"
        );
    }
}

#[cfg(test)]
mod runner_scratch_tests {
    use std::collections::VecDeque;
    use std::path::PathBuf;

    use cairn_common::executor_protocol::StoragePressureBand;

    use super::render_runner_scratch;
    use cairn_core::scratch::residences::{
        Census, Entry, Footprint, Owner, PressurePass, Removal, Report, Tally,
    };

    const GIB: u64 = 1 << 30;
    const HOUR_MS: u64 = 60 * 60 * 1_000;
    const AT: u64 = 1_800_000_000_000;

    fn entry(name: &str, owner: Owner, logical: u64, exclusive: u64) -> Entry {
        Entry {
            name: name.into(),
            path: PathBuf::from(name),
            owner,
            footprint: Some(Footprint {
                logical_bytes: logical,
                exclusive_bytes: exclusive,
                newest_write_unix_ms: AT - 48 * HOUR_MS,
            }),
        }
    }

    #[test]
    fn the_runner_scratch_section_names_owners_removals_and_the_last_pass() {
        let report = Report {
            census: Some(Census {
                measured_at_unix_ms: AT - 60_000,
                entries: vec![
                    entry("triome-45-measure", Owner::Unowned, 146 * GIB, 12 * GIB),
                    entry("fishlab", Owner::Unowned, 85 * GIB, 85 * GIB),
                    entry(
                        "cairn.5727.1.builder",
                        Owner::Live {
                            jobs: vec!["j".into()],
                        },
                        GIB,
                        GIB,
                    ),
                ],
            }),
            removals: VecDeque::from([Removal {
                name: "cairn.4897.1.builder".into(),
                why: "its issue merged".into(),
                footprint: Footprint::default(),
                at_unix_ms: AT - 3 * HOUR_MS,
            }]),
            quiet_removals: VecDeque::from([Removal {
                name: "tm7-runs".into(),
                why: "unowned, seven days quiet".into(),
                footprint: Footprint {
                    logical_bytes: 3 * GIB,
                    exclusive_bytes: 2 * GIB,
                    newest_write_unix_ms: AT - 200 * HOUR_MS,
                },
                at_unix_ms: AT - HOUR_MS,
            }]),
            quiet_reclaimed: Tally {
                count: 4,
                logical_bytes: 9 * GIB,
                exclusive_bytes: 5 * GIB,
            },
            pressure: Some(PressurePass {
                at_unix_ms: AT - 120_000,
                band: StoragePressureBand::Pressure,
                free_bytes_before: 22 * GIB,
                free_bytes_after: 34 * GIB,
                asked_bytes: 42 * GIB,
                credited_bytes: 12 * GIB,
                removed: Vec::new(),
                kept_live: Tally::default(),
                kept_quiet: Tally::default(),
                kept_small: Tally {
                    count: 1,
                    logical_bytes: 99,
                    exclusive_bytes: 8192,
                },
            }),
        };

        let rendered = render_runner_scratch(&report, AT);
        #[allow(clippy::single_element_loop)]
        for expected in
            ["  - `cairn.4897.1.builder` 3h ago: 0 B, frees at least 0 B, its issue merged\n"]
        {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in\n{rendered}"
            );
        }
    }
}

pub(crate) fn render_memory_diagnostic(
    evidence: &cairn_common::executor_protocol::MemoryDiagnosticEvidence,
    runner: Option<&(
        cairn_common::process_identity::ProcessAnchor,
        Option<cairn_common::executor_protocol::MemoryDiagnosticReading>,
    )>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = format!(
        "\n## Development memory diagnostic (not accounting)\n\n- Runner run: {}\n- Captured leader: pid {} start {}\n- Expires in: {} ms\n\nThis watch grants no process ownership and contributes no OOM, reservation, live-accounting or stall evidence. Reads use caches only. Independently timed RSS readings need not be equal.\n",
        evidence.run_id,
        evidence.anchor.pid,
        evidence.anchor.start_token,
        evidence
            .expires_at_unix_ms
            .saturating_sub(captured_at_unix_ms),
    );
    diagnostic_reading(
        &mut out,
        "Executor cache",
        evidence.cached.as_ref(),
        captured_at_unix_ms,
    );
    match runner {
        Some((anchor, cached)) if anchor == &evidence.anchor => {
            diagnostic_reading(&mut out, "Runner cache", cached.as_ref(), captured_at_unix_ms);
        }
        Some(_) => out.push_str("\n### Runner cache\n\nRegistered anchor changed; not comparable to this diagnostic. Detach and select the current run again.\n"),
        None => out.push_str("\n### Runner cache\n\nRun is no longer registered with a captured leader.\n"),
    }
    out
}

fn diagnostic_reading(
    out: &mut String,
    label: &str,
    reading: Option<&cairn_common::executor_protocol::MemoryDiagnosticReading>,
    captured_at_unix_ms: u64,
) {
    out.push_str(&format!("\n### {label}\n\n"));
    let Some(reading) = reading else {
        out.push_str("No successful cached tick yet; this is not a measured zero.\n");
        return;
    };
    out.push_str(&format!(
        "- Tick: {} unix ms (age {} ms)\n- Resident bytes: {}{}\n- RSS members read/known: {}/{}\n- Complete: {}\n- Verified member identities:\n",
        reading.tick_unix_ms, captured_at_unix_ms.saturating_sub(reading.tick_unix_ms),
        if reading.incomplete { "at least " } else { "" }, reading.resident_bytes,
        reading.members_read, reading.members_total, !reading.incomplete,
    ));
    for member in &reading.members {
        out.push_str(&format!(
            "  - pid {} start {}\n",
            member.pid, member.start_token
        ));
    }
}
