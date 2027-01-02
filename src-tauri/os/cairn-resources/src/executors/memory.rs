use cairn_common::executor_protocol::{AllocatorState, ExecutorInspection};

use super::text::{age, bytes, duration_words, reading};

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

pub(super) fn render_planning_memory(budget: Option<u64>) -> String {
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

pub(super) fn render_standing_memory(executor: &ExecutorInspection) -> String {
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

pub(super) fn render_executor_memory(executor: &ExecutorInspection) -> String {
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

pub(super) fn allocator_split(state: &AllocatorState) -> String {
    format!(
        "{} in use, {} free but retained (arena {}, mmapped {} across {} chunks)",
        bytes(state.in_use_bytes),
        bytes(state.free_retained_bytes),
        bytes(state.arena_bytes),
        bytes(state.mmapped_bytes),
        state.mmap_chunk_count,
    )
}

pub(super) fn render_weight_roots(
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
