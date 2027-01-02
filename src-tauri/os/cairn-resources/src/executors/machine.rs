use cairn_common::executor_protocol::{
    ExecutorInspection, MachineRole, StallBlindness, StallGauge, StallInstrument, UnadoptedStage,
};
use cairn_fleet::rollout_runtime::duration_ms;

use super::access::{
    github_access_summary, github_credential_summary, publish_isolation_summary, publishes_line,
    PUBLISH_CUSTODY_LINE,
};
use super::attribution::RunningAttributions;
use super::brakes::{
    cpu_brake_summary, disk_write_brake_summary, render_io_pressure, render_lowered_work,
    render_memory_pressure, render_outside_cpu, stall_brake_summary,
};
use super::cells::{
    render_fenced_per_call_cells, render_pool_slots, render_quarantine_census,
    render_removed_cairn_refs, render_repository_faults,
};
use super::drain::{drain_line, owned_drain_lines};
use super::fences::{
    render_containment, render_macos_fence, render_nested_sandbox, render_node_profile,
    withheld_login_line,
};
use super::fleet::{advertised_name_line, machine_role_line, model_residents_line};
use super::gpus::{render_gpus, render_interconnects};
use super::kills::{render_oom_kills, RecordedKills};
use super::memory::{
    render_executor_memory, render_planning_memory, render_room, render_standing_memory,
    render_weight_roots,
};
use super::reach::render_reach;
use super::remote::render_connection_timeline;
use super::runner::{executor_pipe_floor, pipe_floor_line};
use super::running::{
    render_orphan_census, render_resident_settlement, render_running_now_with_attribution,
    render_stopped_commands,
};
use super::storage::{render_object_mirror, render_storage_block};
use super::supervision::link_summary;
use super::text::{age, bytes, list_or, one_line, reading, refresh_duration};
use super::toolchains::{
    render_build_prerequisites, render_project_eligibility, render_rust_default,
    render_toolchain_probes, ProjectRustPin,
};
use super::updates::{render_build, render_cli_build, render_self_update, render_update_report};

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
