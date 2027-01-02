use cairn_common::executor_protocol::{
    EnrolledRemote, GenerationEndMemory, MachineRole, RemoteArtifactFault, RemoteAttachAttempt,
    RemoteConnectionPhase, RemoteConnectionTransition, RemoteLinkState,
    MACHINE_READING_STALE_AFTER_MS,
};
use cairn_fleet::management::{EnrollmentCleanup, EnrollmentOperation};

use super::drain::owned_drain_lines;
use super::fleet::machine_role_line;
use super::memory::allocator_split;
use super::reach::render_reach;
use super::text::{age, bytes, held, one_line, plural};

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

pub(super) fn render_connection_timeline(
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

pub(super) fn enrolled_link_summary(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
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

pub(super) fn last_seen(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    match remote.last_seen_unix_ms {
        Some(seen) => age(captured_at_unix_ms.saturating_sub(seen)),
        None => "never attached since the runner started".to_string(),
    }
}

pub(super) fn last_attempt_age(remote: &EnrolledRemote, captured_at_unix_ms: u64) -> String {
    match &remote.last_attempt {
        Some(attempt) => age(captured_at_unix_ms.saturating_sub(attempt.attempted_at_unix_ms)),
        None => "none completed yet".to_string(),
    }
}
