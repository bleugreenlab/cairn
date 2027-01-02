use cairn_common::executor_protocol::ExecutorCapabilities;

use super::text::{age, bytes, list_or, one_line};

pub(super) fn render_containment(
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

pub(super) fn render_node_profile(capabilities: &ExecutorCapabilities) -> String {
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

pub(super) fn withheld_login_line(capabilities: &ExecutorCapabilities) -> String {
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

pub(super) fn render_nested_sandbox(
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

pub(super) fn render_macos_fence(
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

pub(super) fn linux_fence_summary(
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
