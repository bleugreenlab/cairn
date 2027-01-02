use crate::connection::{entry_process_capacity, ExecutorConnectionState};
use crate::placement_facts::HardKeyFacts;
use crate::placement_state::release_form;
use crate::resource_profiles;
use cairn_common::executor_protocol::{
    CellRequest, CompileSlots, DrainBlocker, MachineModelResident, PlacementRejectionReason,
    RepositoryLocator,
};
use std::collections::HashMap;

pub fn away_for_now(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::Drained | PlacementRejectionReason::UpdatePending { .. }
    )
}

pub(super) fn pinned_interactive_compile(
    request: &CellRequest,
    ids_named: impl FnOnce(&str) -> Vec<String>,
) -> Option<String> {
    use cairn_common::wire_vocabulary::CellPriority;
    if request.priority != CellPriority::AgentInteractive
        || !request.command_class.is_compile_class()
        || release_form(request).is_some()
    {
        return None;
    }
    request.pinned_executor_id.clone().or_else(|| {
        let name = request.executor.as_ref()?.name.as_deref()?;
        let mut ids = ids_named(name);
        (ids.len() == 1).then(|| ids.remove(0))
    })
}

pub fn needs_nesting(request: &CellRequest) -> bool {
    request
        .executor
        .as_ref()
        .is_some_and(|selector| selector.requires_macos_nested_sandbox_write)
}

pub type Epoch = (u64, Option<u64>, Option<CompileSlots>, u64);

pub fn epoch(
    connections: &HashMap<String, ExecutorConnectionState>,
    facts: &HashMap<String, u64>,
    executor_id: &str,
) -> Option<Epoch> {
    connections.get(executor_id).map(|machine| {
        (
            machine.generation,
            facts.get(executor_id).copied(),
            machine.room.as_ref().map(|held| held.room.slots),
            placement_facts(machine),
        )
    })
}

pub fn clears_with_time(reason: &PlacementRejectionReason) -> bool {
    matches!(
        reason,
        PlacementRejectionReason::ConnectionStale { .. }
            | PlacementRejectionReason::OfferUnanswered { .. }
            | PlacementRejectionReason::RunnerNotListening { .. }
            | PlacementRejectionReason::PipeDegraded { .. }
    )
}

pub fn hard_key_facts(
    machine: &ExecutorConnectionState,
    resolved: &resource_profiles::ResolvedResourceProfile,
) -> HardKeyFacts {
    HardKeyFacts {
        total_bytes: machine
            .health
            .machine
            .memory
            .value()
            .map(|memory| memory.total_bytes),
        standing_bytes: crate::connection::effective_standing_bytes(
            machine,
            crate::host_memory::elapsed_ms(),
        ),
        memory_budget_bytes: machine.advertisement.capabilities.memory_budget_bytes,
        bound_bytes: crate::connection::executor_memory_bound(machine),
        context: format!(
            "{}:{}",
            machine.identity.device_id, machine.identity.executor_id
        ),
        kernel_kills: crate::connection::kernel_kills_for_memory(
            &machine.advertisement.capabilities.os,
        ),
        cargo_jobs: resolved.reservation.cargo_worker_demand_bytes.map(|_| {
            let caps = &machine.advertisement.capabilities;
            let slot = CompileSlots::net(
                crate::connection::effective_concurrency_budget(machine),
                machine
                    .room
                    .as_ref()
                    .map_or(0, |held| held.room.standing.cores),
            );
            resolved.reservation.cargo_jobs(
                slot.width,
                caps.memory_budget_bytes,
                crate::connection::executor_memory_bound(machine),
            )
        }),
        memory_brake: Some(crate::connection::memory_brake_exists(machine)),
        memory_fit_demand_bytes: resolved.memory_fit_demand_bytes,
        memory_fit_floor_bytes: resolved.memory_fit_floor_bytes,
    }
}

pub fn preferred_here(request: &CellRequest, machine: &ExecutorConnectionState) -> bool {
    let executor_id = machine.identity.executor_id.as_str();
    let affinity_ms = request.home_affinity.as_ref().map_or(0, |affinity| {
        affinity.price_ms(executor_id, &machine.advertisement.capabilities.os)
    });
    let scratch_ms = request
        .scratch_sync
        .as_ref()
        .map_or(0, |estimate| estimate.ms_for(executor_id));
    if request.home_affinity.is_some() || request.scratch_sync.is_some() {
        return affinity_ms.saturating_add(scratch_ms) == 0;
    }
    machine
        .warm_roots
        .holds(&request.repository.identity(), &request.base_commit)
}

pub fn offered_repository(request: &CellRequest, colocated: bool) -> RepositoryLocator {
    if colocated || matches!(request.repository, RepositoryLocator::ScratchOnly { .. }) {
        return request.repository.clone();
    }
    let identity = request.repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

pub fn placement_facts(entry: &ExecutorConnectionState) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    entry.capacity_revision.hash(&mut hasher);
    entry.work_policy_pending().hash(&mut hasher);
    entry
        .advertisement
        .capabilities_revision()
        .hash(&mut hasher);
    entry.machine_role.hash(&mut hasher);
    entry.drained.hash(&mut hasher);
    entry.drain_blockers.len().hash(&mut hasher);
    for blocker in &entry.drain_blockers {
        let DrainBlocker {
            refs,
            owner,
            reason,
            generation,
            incarnation,
            estimate,
            admission_effect,
        } = blocker;
        (refs, owner, reason, generation, incarnation, estimate).hash(&mut hasher);
        std::mem::discriminant(admission_effect).hash(&mut hasher);
    }
    entry.update_hold.hash(&mut hasher);
    entry.model_residents.len().hash(&mut hasher);
    for resident in &entry.model_residents {
        let MachineModelResident {
            model,
            deployment,
            phase,
            held_bytes,
            unified,
            pinned,
            leased,
            evictable_at_unix_ms,
            engine_names,
            live_usage,
        } = resident;
        (model, deployment, phase, held_bytes, unified).hash(&mut hasher);
        (
            pinned,
            leased,
            evictable_at_unix_ms,
            engine_names,
            live_usage,
        )
            .hash(&mut hasher);
    }
    let mut refused: Vec<&String> = entry.preparation_refusals.keys().collect();
    refused.sort();
    refused.hash(&mut hasher);
    entry.learned_repositories.hash(&mut hasher);
    entry
        .health
        .build_volume
        .as_ref()
        .map(|volume| volume.is_absent())
        .hash(&mut hasher);
    entry
        .health
        .machine
        .memory
        .value()
        .map(|memory| memory.total_bytes)
        .hash(&mut hasher);
    entry.health.memory_record.standing_bytes.hash(&mut hasher);
    entry.sender.is_closed().hash(&mut hasher);
    // WHY: Shared history can change fit while every raw posted fact stays equal.
    crate::connection::effective_standing_bytes(entry, crate::host_memory::elapsed_ms())
        .hash(&mut hasher);
    entry_process_capacity(entry).hash(&mut hasher);
    hasher.finish()
}
