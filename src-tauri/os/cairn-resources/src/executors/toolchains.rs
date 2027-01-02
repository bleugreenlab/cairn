use cairn_common::executor_protocol::{
    BuildPrerequisiteStatus, ExecutorCapabilities, ExecutorInspection, PlacementRejectionReason,
};

use super::text::{age, one_line};

pub(crate) struct ProjectRustPin {
    pub project_id: String,
    pub project_key: String,
    pub channel: String,
}

pub(super) fn toolchain_summary(capabilities: &ExecutorCapabilities) -> String {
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

pub(super) fn build_prerequisite_summary(capabilities: &ExecutorCapabilities) -> Option<String> {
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

pub(super) fn render_build_prerequisites(capabilities: &ExecutorCapabilities) -> String {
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

pub(super) fn render_project_eligibility(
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

pub(super) fn render_rust_default(
    executor: &ExecutorInspection,
    pins: &[ProjectRustPin],
) -> String {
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

pub(super) fn render_toolchain_probes(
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
