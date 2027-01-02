use super::dispatch::room_refusal;
use super::facts::away_for_now;
use crate::connection::{candidate_rejection, executor_public_name, ExecutorConnectionState};
use crate::dispatcher::{Candidate, Dispatcher, Unpinned};
use crate::eligibility::PlacementScope;
use crate::placement_state::Pending;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    AnnouncedRoom, HostPressureCondition, Need, PlacementRejectionReason, RoomShort,
};
use std::collections::HashMap;

pub(super) fn home_shortfall(
    connections: &HashMap<String, ExecutorConnectionState>,
    core: &Dispatcher,
    pending: &Pending,
    home: &str,
    release: &Unpinned,
    now: u64,
) -> cairn_common::executor_protocol::HomeShortfall {
    use cairn_common::executor_protocol::HomeShortfall;
    if release.home_clamped {
        if let Some(ceiling) = pending
            .resolved
            .get(home)
            .and_then(|resolved| resolved.memory_fit.ceiling())
        {
            return HomeShortfall::Ceiling(ceiling);
        }
    }
    let Some(machine) = connections.get(home) else {
        return HomeShortfall::Unavailable(format!("{home} is not connected"));
    };
    let name = executor_public_name(machine);
    if let Some(excluded) = pending
        .excluded
        .iter()
        .find(|rejection| rejection.executor_id == home)
    {
        return HomeShortfall::Unavailable(format!("{name}: {}", excluded.reason.describe()));
    }
    match candidate_rejection(machine, PlacementScope::of(&pending.request), now) {
        Some(reason) if away_for_now(&reason) => {
            return HomeShortfall::Unavailable(drain_sentence(&name, &machine.drain_blockers));
        }
        Some(reason) => {
            return HomeShortfall::Unavailable(format!("{name}: {}", reason.describe()));
        }
        None => {}
    }
    if let Some(reason) = room_refusal(machine, pending, home, now) {
        return HomeShortfall::Unavailable(format!("{name}: {}", reason.describe()));
    }
    let deferred = pending
        .resolved
        .get(home)
        .filter(|_| release.home_deferred)
        .and_then(|resolved| {
            match crate::connection::process_fit(&resolved.process_evidence, machine)? {
                crate::placement_facts::ProcessFit::Deferred(misfit) => Some(misfit),
                _ => None,
            }
        });
    HomeShortfall::Unavailable(home_room_sentence(
        &name,
        release.home_need.as_ref(),
        deferred.as_ref(),
        core.room(home).map(|(_, _, left)| left),
    ))
}

pub(super) fn home_room_sentence(
    name: &str,
    need: Option<&Need>,
    deferred: Option<&cairn_common::executor_protocol::ProcessMisfit>,
    left: Option<&AnnouncedRoom>,
) -> String {
    match (left, need) {
        (None, _) => format!("{name} has announced no room since it attached"),
        (Some(left), Some(need)) => match cairn_common::executor_protocol::fits(left, need) {
            Err(short) => format!(
                "no room on {name} fits it: needs {}",
                describe_room_short(&short, need, left)
            ),
            Ok(()) => match deferred {
                Some(misfit) => format!(
                    "{name} is too small for this work's class prior, so it takes the work only when no larger machine can: the work {}",
                    misfit.describe()
                ),
                None => format!("{name} turned it away on this pass"),
            },
        },
        (Some(_), None) => format!("{name} cannot take it now"),
    }
}

fn condition_words(condition: &HostPressureCondition) -> String {
    match condition {
        HostPressureCondition::MemoryAvailable { .. } => "memory available".into(),
        HostPressureCondition::DiskFree { .. } => "disk free".into(),
        HostPressureCondition::ResidentOccupancy { process_count, .. } => {
            format!("{process_count} resident process(es)")
        }
        HostPressureCondition::CpuUtilization {
            utilization,
            attribution,
            ..
        } => {
            let mut text = format!("cpu at {:.0}%", utilization * 100.0);
            if let Some(detail) = attribution
                .as_ref()
                .and_then(|value| value.describe(unix_time_ms()))
            {
                text.push_str(&format!("; {detail}"));
            }
            text
        }
        HostPressureCondition::CpuLoweredWait { wait, .. } => wait.describe(),
        HostPressureCondition::MemoryStall { .. } => "memory stall".into(),
        HostPressureCondition::DiskWriteStall { device, .. } => {
            format!("write stall on {device}")
        }
        other => format!("{other:?}"),
    }
}

pub fn describe_room_short(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> String {
    use cairn_common::executor_protocol::describe_gib;
    match short {
        RoomShort::Capacity => {
            let short = room.capacity_short(need);
            let mut parts = Vec::new();
            if short.compile_slot {
                parts.push(format!(
                    "1 compile slot, {} of {} free",
                    room.free_slots(),
                    room.slots.slots
                ));
            }
            if short.cores {
                let cores = room.cores_for(need);
                parts.push(format!(
                    "{} unit(s), {} of {} free",
                    need.cores,
                    cores.free(),
                    cores.limit
                ));
            }
            if let Some(budget) = room.memory_budget.filter(|_| short.memory_budget) {
                parts.push(format!(
                    "{} of memory budget, {} free",
                    describe_gib(need.budget_memory_bytes),
                    describe_gib(budget.free())
                ));
            }
            if let Some(budget) = room.disk_budget.filter(|_| short.disk_budget) {
                parts.push(format!(
                    "{} of disk budget, {} free",
                    describe_gib(need.disk_bytes),
                    describe_gib(budget.free())
                ));
            }
            if parts.is_empty() {
                parts.push("capacity this room now has".into());
            }
            parts.join("; ")
        }
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(hold),
            ..
        }) => format!("its alone hold to clear ({})", hold.describe()),
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            ..
        }) => format!(
            "{} of memory, {} available less {} owed",
            describe_gib(*floor_bytes),
            describe_gib(*available_bytes),
            describe_gib(*owed_bytes)
        ),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            inodes: Some(inodes),
            ..
        }) => format!("free inodes: {}", inodes.describe()),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            ..
        }) => format!(
            "{} of build volume above its floor, {} free, floor {}",
            describe_gib(need.disk_bytes),
            describe_gib(*free_bytes),
            describe_gib(*floor_bytes)
        ),
        RoomShort::Memory(condition) | RoomShort::Disk(condition) => condition_words(condition),
        RoomShort::Pressure(conditions) => format!(
            "its host pressure to clear ({})",
            conditions
                .iter()
                .map(condition_words)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        RoomShort::Closed(closure) => format!(
            "it to reopen: {}",
            closure
                .detail
                .clone()
                .unwrap_or_else(|| format!("{:?}", closure.reason))
        ),
        RoomShort::Provisioning(hold) => format!(
            "its provisioning of {} (request {}) to end",
            hold.project_id, hold.request_id
        ),
    }
}

pub fn drain_sentence(
    name: &str,
    blockers: &[cairn_common::executor_protocol::DrainBlocker],
) -> String {
    if blockers.is_empty() {
        return format!("{name} drained, refusing new work");
    }
    let held: Vec<String> = blockers
        .iter()
        .map(|blocker| {
            format!(
                "{} generation {}: {}{}",
                blocker.owner,
                blocker.generation,
                blocker.reason,
                blocker
                    .estimate
                    .as_ref()
                    .map(|estimate| format!("; estimate {estimate}"))
                    .unwrap_or_default()
            )
        })
        .collect();
    format!("{name} held from new admission: {}", held.join(", "))
}

pub(super) fn short_of_memory(short: &RoomShort, need: &Need, room: &AnnouncedRoom) -> bool {
    match short {
        RoomShort::Capacity => room.capacity_short(need).memory_budget,
        RoomShort::Memory(_) => true,
        _ => false,
    }
}

pub fn standing_shortfall<'a>(
    candidate: &'a Candidate,
    capacity: &AnnouncedRoom,
) -> Option<(RoomShort, &'a Need)> {
    use cairn_common::executor_protocol::fits;
    candidate
        .hosted
        .as_ref()
        .and_then(|hosted| fits(capacity, hosted).err().map(|short| (short, hosted)))
        .or_else(|| {
            fits(capacity, &candidate.need)
                .err()
                .map(|short| (short, &candidate.need))
        })
}

pub fn standing_words(short: &RoomShort, need: &Need, capacity: &AnnouncedRoom) -> String {
    format!(
        "{}; this work can never fit here while standing residents remain",
        describe_room_short(short, need, capacity)
    )
}

pub fn room_short_reason(short: &RoomShort, need: &Need) -> Option<PlacementRejectionReason> {
    match short {
        RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            available_bytes,
            floor_bytes,
            owed_bytes,
            alone_beside: None,
            ..
        }) => Some(PlacementRejectionReason::InsufficientMemory {
            required_bytes: *floor_bytes,
            available_bytes: available_bytes.saturating_sub(*owed_bytes),
        }),
        RoomShort::Disk(HostPressureCondition::DiskFree {
            free_bytes,
            floor_bytes,
            inodes: None,
        }) => Some(PlacementRejectionReason::InsufficientVolume {
            required_bytes: need.disk_bytes.saturating_add(*floor_bytes),
            free_bytes: *free_bytes,
        }),
        _ => None,
    }
}

pub(super) fn describe_hold(hold: &cairn_common::executor_protocol::HeadroomRoomHold) -> String {
    use cairn_common::executor_protocol::describe_gib;
    format!(
        "{} unit(s), {} memory, {} disk{}",
        hold.cores,
        describe_gib(hold.memory_bytes),
        describe_gib(hold.disk_bytes),
        if hold.protected { ", protected" } else { "" }
    )
}

pub(super) fn describe_bound(ms: u64) -> String {
    if ms.is_multiple_of(1_000) {
        format!("{}s", ms / 1_000)
    } else {
        format!("{ms}ms")
    }
}
