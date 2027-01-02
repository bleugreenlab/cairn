use cairn_common::abnormal_exit::AbnormalExit;
use cairn_common::executor_protocol::{
    EnrolledRemote, ExecutorInspection, FleetPublisher, MachineRole, PlacementRejectionReason,
    ProjectCapability,
};
use cairn_fleet::management::EnrollmentOperation;

use super::access::{github_credential_summary, publish_isolation_summary, publishes_line};
use super::drain::owned_drain_lines;
use super::gpus::render_model_pools;
use super::reach::{reach_warning, render_reach};
use super::remote::{enrolled_link_summary, last_attempt_age, last_seen};
use super::runner::{executor_pipe_floor, pipe_floor_line};
use super::storage::volumes::write_saturation_recommendation;
use super::supervision::{link_summary, runner_restart_section};
use super::text::{age, plural};
use super::toolchains::{build_prerequisite_summary, toolchain_summary};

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

pub(super) fn model_residents_line(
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

pub(super) fn machine_role_line(role: MachineRole) -> String {
    format!("- Role: {} ({})\n", role.label(), role.describe_accepted())
}

pub(super) fn advertised_name_line(executor: &ExecutorInspection) -> String {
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
