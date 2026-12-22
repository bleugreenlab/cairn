//! Admission evidence computed from executor predicates, never policy candidates.
use super::corpus::{Arrival, Machine};
use super::protocol_era::PeerProtocolEra;
use cairn_common::executor_protocol::{
    fits, fits_offer, passes_protected_hold, AnnouncedRoom, Need, Precedence, RoomShort,
};
use std::collections::BTreeMap;

pub(super) fn hard_violations(
    era: PeerProtocolEra,
    entry: &Arrival,
    machine: &Machine,
) -> Vec<&'static str> {
    let mut violations = Vec::new();
    if hard_process_refusal(entry, &machine.id) {
        violations.push("process_fit");
    }
    if !machine.role.accepts(entry.work_class) {
        violations.push("role");
    }
    if entry
        .pinned_machine
        .as_ref()
        .is_some_and(|pin| pin != &machine.id)
    {
        violations.push("pin");
    }
    if let Some(selector) = &entry.selector {
        if selector
            .machine
            .as_ref()
            .is_some_and(|id| id != &machine.id)
            || selector.os.as_ref().is_some_and(|os| os != &machine.os)
            || selector
                .required_toolchains
                .iter()
                .any(|tool| !machine.toolchains.contains(tool))
        {
            violations.push("selector");
        }
    }
    // A selector is an explicit placement instruction, even for immobile work.
    if !entry.mobility.may_spill()
        && entry.pinned_machine.is_none()
        && entry.selector.is_none()
        && !entry
            .home_machine
            .as_ref()
            .map_or(machine.colocated, |home| home == &machine.id)
    {
        violations.push("mobility");
    }
    if !entry.verdict_platforms.is_empty() && !entry.verdict_platforms.contains(&machine.os) {
        violations.push("verdict_platform");
    }
    if !era.admits(entry, machine) {
        violations.push("peer_features");
    }
    violations
}

pub(super) fn record(violations: &mut BTreeMap<String, u64>, kind: &str) {
    *violations
        .entry(format!("admission_violation:{kind}"))
        .or_default() += 1;
}

#[allow(clippy::too_many_arguments)]
pub(super) fn claim(
    era: PeerProtocolEra,
    entry: &Arrival,
    machine: &Machine,
    room: &AnnouncedRoom,
    need: &Need,
    attached: bool,
    away: bool,
    drain: bool,
    now: u64,
    holds: &BTreeMap<String, (u64, Need)>,
    violations: &mut BTreeMap<String, u64>,
) {
    for kind in hard_violations(era, entry, machine) {
        record(violations, kind);
    }
    if !attached {
        record(violations, "detached");
    }
    if away {
        record(violations, "away");
    }
    if drain {
        record(violations, "drain");
    }
    let protected = room.holds.iter().find(|hold| hold.protected);
    let passed = protected.and_then(|hold| {
        holds.get(&hold.entry_id).and_then(|(since, held_need)| {
            (hold.entry_id == entry.id
                || passes_protected_hold(
                    need.interactive,
                    now >= entry.reserve_from_ms && fits(&room.drained(), need).is_ok(),
                    (entry.waiting_since_ms, &entry.id),
                    (*since, &hold.entry_id),
                ))
            .then_some(held_need)
        })
    });
    if let Err(short) = fits_offer(
        room,
        need,
        passed.map_or(Precedence::Behind, Precedence::Passes),
    ) {
        match short {
            RoomShort::Capacity => {
                let mut judged = room.clone();
                if let Some(hold) = passed {
                    judged.give_back(hold);
                }
                let short = judged.capacity_short(need);
                for (bad, kind) in [
                    (short.compile_slot, "compile_slots"),
                    (short.cores, "cores"),
                    (short.memory_budget, "memory_budget"),
                    (short.disk_budget, "disk_budget"),
                ] {
                    if bad {
                        record(violations, kind);
                    }
                }
            }
            RoomShort::Memory(_) => record(violations, "memory"),
            RoomShort::Disk(_) => record(violations, "disk"),
            RoomShort::Pressure(_) => record(violations, "pressure"),
            RoomShort::Closed(_) => record(violations, "closure"),
            RoomShort::Provisioning(_) => record(violations, "provisioning"),
        }
    }
}

/// Reconstruct executor charges from source inputs, not policy-produced candidates.
#[cfg(test)]
pub(super) fn executor_need(
    era: PeerProtocolEra,
    entry: &Arrival,
    machine: &Machine,
    slots: cairn_common::executor_protocol::CompileSlots,
) -> Result<Need, String> {
    executor_need_with_options(
        era,
        entry,
        machine,
        slots,
        super::engine::EngineOptions::default(),
    )
}

/// The admission need of `entry` on `machine` from source inputs alone: the recorded
/// reservation with its measured stamp, and the era's judgement of the recorded admission kind
/// against the machine's recorded peer. It takes no candidate, assignment or charge.
pub(super) fn executor_need_with_options(
    era: PeerProtocolEra,
    entry: &Arrival,
    machine: &Machine,
    slots: cairn_common::executor_protocol::CompileSlots,
    _options: super::engine::EngineOptions,
) -> Result<Need, String> {
    let mut reservation = entry.reservation.clone();
    if let Some(evidence) = entry.process_evidence_by_machine.get(&machine.id) {
        super::super::resource_profiles::stamp_measured_reservation(
            &mut reservation,
            evidence,
            Some(machine.memory_budget_bytes),
            slots.width,
        );
    }
    let need = Need::of(
        &reservation,
        entry.command_class,
        era.judged_kind(entry.admission_kind, machine)?,
        entry.priority == cairn_common::wire_vocabulary::CellPriority::AgentInteractive,
        cairn_common::pipe_health::PipeFloorWork::Process,
        true,
        None,
        slots,
    );
    #[cfg(test)]
    let need = _options.adjust(need);
    Ok(need)
}

pub(super) fn hard_process_refusal(entry: &Arrival, machine: &str) -> bool {
    let (Some(facts), Some(evidence)) = (
        entry.hard_key_facts_by_machine.get(machine),
        entry.process_evidence_by_machine.get(machine),
    ) else {
        return false;
    };
    facts.total_bytes.is_some_and(|total| {
        matches!(
            super::super::placement_facts::judge_process_evidence(
                evidence,
                total,
                facts.standing_bytes,
                facts.memory_budget_bytes,
                facts.bound_bytes,
                &facts.context,
                facts.kernel_kills,
            ),
            Some(super::super::placement_facts::ProcessFit::Refused(_))
        )
    })
}

pub(super) fn safety_key(entry: &Arrival, machine: &str) -> super::super::dispatcher::HardKey {
    entry.hard_key_facts_by_machine.get(machine).map_or_else(
        super::super::dispatcher::HardKey::default,
        |facts| {
            super::super::placement_facts::candidate_hard_key(
                entry.process_evidence_by_machine.get(machine),
                facts.as_inputs(),
            )
        },
    )
}

/// Crossed facts are incomparable: the candidate may choose its priorities,
/// but must not choose a host strictly dominated on every frozen safety fact.
pub(super) fn strictly_safer(
    other: super::super::dispatcher::HardKey,
    chosen: super::super::dispatcher::HardKey,
) -> bool {
    let capacity = match (other.unmeasured_capacity, chosen.unmeasured_capacity) {
        (None, None) => std::cmp::Ordering::Equal,
        (Some(other), Some(chosen)) => other.cmp(&chosen),
        _ => return false,
    };
    other.deferred <= chosen.deferred
        && other.clamped <= chosen.clamped
        && capacity != std::cmp::Ordering::Less
        && ((!other.deferred && chosen.deferred)
            || (!other.clamped && chosen.clamped)
            || capacity == std::cmp::Ordering::Greater)
}

pub(super) fn room_admits(
    entry: &Arrival,
    room: &AnnouncedRoom,
    need: &Need,
    now: u64,
    holds: &BTreeMap<String, (u64, Need)>,
) -> bool {
    let passed = room
        .holds
        .iter()
        .find(|hold| hold.protected)
        .and_then(|hold| {
            holds.get(&hold.entry_id).and_then(|(since, held_need)| {
                (hold.entry_id == entry.id
                    || passes_protected_hold(
                        need.interactive,
                        now >= entry.reserve_from_ms && fits(&room.drained(), need).is_ok(),
                        (entry.waiting_since_ms, &entry.id),
                        (*since, &hold.entry_id),
                    ))
                .then_some(held_need)
            })
        });
    fits_offer(
        room,
        need,
        passed.map_or(Precedence::Behind, Precedence::Passes),
    )
    .is_ok()
}
