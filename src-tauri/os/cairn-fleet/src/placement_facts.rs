use super::dispatcher::HardKey;
use crate::process_evidence;
use cairn_common::executor_protocol::PlacementRejectionReason;
use cairn_common::executor_protocol::{memory_reservation_cap, MemoryCeiling};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemoryFit {
    #[default]
    Unknown,
    Holds,
    Exceeds(MemoryCeiling),
}

pub fn memory_fit_clamped(demand: Option<u64>, floor: Option<u64>, budget: Option<u64>) -> bool {
    MemoryFit::of(demand.max(floor), budget).ceiling().is_some()
}

impl MemoryFit {
    pub fn of(demand_bytes: Option<u64>, memory_budget_bytes: Option<u64>) -> Self {
        let (Some(estimate_bytes), Some(budget)) = (demand_bytes, memory_budget_bytes) else {
            return Self::Unknown;
        };
        let ceiling_bytes = memory_reservation_cap(budget);
        match estimate_bytes > ceiling_bytes {
            true => Self::Exceeds(MemoryCeiling {
                estimate_bytes,
                ceiling_bytes,
                killed_here: None,
            }),
            false => Self::Holds,
        }
    }

    pub fn ceiling(self) -> Option<MemoryCeiling> {
        match self {
            Self::Exceeds(ceiling) => Some(ceiling),
            Self::Holds | Self::Unknown => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessFit {
    Refused(PlacementRejectionReason),
    Waived(cairn_common::executor_protocol::ProcessFitWaiver),
    Deferred(cairn_common::executor_protocol::ProcessMisfit),
}

pub fn judge_process_evidence(
    evidence: &process_evidence::ProcessEvidence,
    total_bytes: u64,
    standing_bytes: Option<u64>,
    memory_budget_bytes: Option<u64>,
    bound_bytes: Option<u64>,
    here: &str,
    kernel_kills: bool,
) -> Option<ProcessFit> {
    use cairn_common::executor_protocol::{ProcessFitWaiver, ProcessFitWaiverReason};
    let judge = |demand: &process_evidence::ProcessDemand| {
        judge_process_fit(
            demand,
            total_bytes,
            standing_bytes,
            memory_budget_bytes,
            bound_bytes,
            here,
        )
    };
    if let Some(misfit) = evidence.demand.as_ref().and_then(judge) {
        let unproved_prior =
            misfit.basis.is_class_prior() && misfit.basis.proved_compile().is_none();
        return Some(match (kernel_kills, unproved_prior) {
            (false, _) => ProcessFit::Waived(ProcessFitWaiver {
                misfit,
                reason: ProcessFitWaiverReason::NoMemoryKiller,
            }),
            (true, true) => ProcessFit::Deferred(misfit),
            (true, false) => ProcessFit::Refused(PlacementRejectionReason::ProcessTooLarge(misfit)),
        });
    }
    let misfit = evidence.unattributed.as_ref().and_then(judge)?;
    Some(ProcessFit::Waived(ProcessFitWaiver {
        misfit,
        reason: ProcessFitWaiverReason::UnattributedPeak,
    }))
}

pub fn judge_process_fit(
    demand: &process_evidence::ProcessDemand,
    total_bytes: u64,
    standing_bytes: Option<u64>,
    memory_budget_bytes: Option<u64>,
    bound_bytes: Option<u64>,
    here: &str,
) -> Option<cairn_common::executor_protocol::ProcessMisfit> {
    let unbounded = single_process_capacity(total_bytes, standing_bytes, memory_budget_bytes, None);
    let capacity_bytes = single_process_capacity(
        total_bytes,
        standing_bytes,
        memory_budget_bytes,
        bound_bytes,
    );
    let too_large = demand.peak_bytes > 0 && demand.demand_bytes() > capacity_bytes;
    if !too_large {
        return None;
    }
    Some(cairn_common::executor_protocol::ProcessMisfit {
        process_bytes: demand.demand_bytes(),
        measured_bytes: (demand.peak_bytes > 0).then_some(demand.peak_bytes),
        process_name: demand.name.clone(),
        suite: demand.suite.clone(),
        measured_on: demand.measured_on.as_deref().map(|context| {
            context
                .rsplit_once(':')
                .map_or(context, |(_, executor)| executor)
                .to_string()
        }),
        measured_here: demand.measured_on.as_deref() == Some(here),
        capacity_bytes,
        total_bytes,
        standing_bytes,
        bound_bytes: bound_bytes.filter(|bound| *bound < unbounded),
        crowded_kills: demand
            .kills_here
            .as_ref()
            .and_then(|kills| kills.crowded.clone()),
        basis: demand.basis.clone(),
    })
}

// WHY: capped at the executor service unit's memory bound, past which the
// kernel kills a cell's process whatever the machine has free.
pub fn single_process_capacity(
    total_bytes: u64,
    standing_bytes: Option<u64>,
    memory_budget_bytes: Option<u64>,
    bound_bytes: Option<u64>,
) -> u64 {
    let room = match (standing_bytes, memory_budget_bytes) {
        (Some(standing), _) => total_bytes.saturating_sub(standing),
        (None, Some(budget)) => memory_reservation_cap(budget),
        (None, None) => total_bytes,
    };
    bound_bytes.map_or(room, |bound| room.min(bound))
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HardKeyFacts {
    pub total_bytes: Option<u64>,
    pub standing_bytes: Option<u64>,
    pub memory_budget_bytes: Option<u64>,
    pub bound_bytes: Option<u64>,
    pub context: String,
    pub kernel_kills: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cargo_jobs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_brake: Option<bool>,
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
}

impl HardKeyFacts {
    pub fn repeat_solo_oom(
        &self,
        evidence: &process_evidence::ProcessEvidence,
    ) -> Option<PlacementRejectionReason> {
        if !self.kernel_kills {
            return None;
        }
        let kill = evidence.matching_solo_oom(
            self.cargo_jobs?,
            self.total_bytes,
            self.bound_bytes,
            self.memory_budget_bytes,
            self.memory_brake?,
        )?;
        Some(PlacementRejectionReason::RepeatSoloOom {
            count: kill.count,
            jobs: kill.jobs,
            capacity_bytes: kill.capacity_bytes,
            victim_bytes: kill.victim_bytes,
            tree_bytes: kill.tree_bytes,
        })
    }

    pub fn as_inputs(&self) -> HardKeyInputs<'_> {
        HardKeyInputs {
            total_bytes: self.total_bytes,
            standing_bytes: self.standing_bytes,
            memory_budget_bytes: self.memory_budget_bytes,
            bound_bytes: self.bound_bytes,
            context: &self.context,
            kernel_kills: self.kernel_kills,
            memory_fit_demand_bytes: self.memory_fit_demand_bytes,
            memory_fit_floor_bytes: self.memory_fit_floor_bytes,
        }
    }
}

pub struct HardKeyInputs<'a> {
    pub total_bytes: Option<u64>,
    pub standing_bytes: Option<u64>,
    pub memory_budget_bytes: Option<u64>,
    pub bound_bytes: Option<u64>,
    pub context: &'a str,
    pub kernel_kills: bool,
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
}

pub fn candidate_hard_key(
    evidence: Option<&process_evidence::ProcessEvidence>,
    input: HardKeyInputs<'_>,
) -> HardKey {
    let Some(evidence) = evidence else {
        return HardKey::default();
    };
    let fit = input.total_bytes.and_then(|total| {
        judge_process_evidence(
            evidence,
            total,
            input.standing_bytes,
            input.memory_budget_bytes,
            input.bound_bytes,
            input.context,
            input.kernel_kills,
        )
    });
    HardKey {
        deferred: matches!(fit, Some(ProcessFit::Deferred(_))),
        unmeasured_capacity: evidence.unmeasured_compile.then(|| {
            input.total_bytes.map(|total| {
                single_process_capacity(
                    total,
                    input.standing_bytes,
                    input.memory_budget_bytes,
                    input.bound_bytes,
                )
            })
        }),
        clamped: memory_fit_clamped(
            input.memory_fit_demand_bytes,
            input.memory_fit_floor_bytes,
            input.memory_budget_bytes,
        ),
    }
}

use cairn_common::executor_protocol::{
    ExecutorCapabilities, ReservationFallback, ReservationRationale, ResourceReservation,
};

pub fn unresolved_rationale(stated: &ResourceReservation) -> ReservationRationale {
    ReservationRationale {
        stated_admission: None,
        declared_concurrency_units: Some(stated.concurrency_units),
        profile_key: None,
        profile_context: String::new(),
        sample_count: 0,
        upper_peak_rss_bytes: None,
        upper_disk_growth_bytes: None,
        upper_duration_ms: None,
        prior: stated.clone(),
        headroom_percent: 0,
        fallback: Some(ReservationFallback::CallerDeclared),
        memory_kill: None,
        slot_price: None,
        class_prior: None,
        unreadable_memory: Vec::new(),
    }
}

pub fn cargo_slot_width(
    reservation: &mut ResourceReservation,
    evidence: &process_evidence::ProcessEvidence,
    cpu_width: u32,
    budget_bytes: Option<u64>,
    bound_bytes: Option<u64>,
) -> u32 {
    let demand = evidence
        .demand
        .as_ref()
        .filter(|demand| demand.peak_bytes > 0)
        .map(process_evidence::ProcessDemand::demand_bytes);
    if reservation.cargo_worker_demand_bytes.is_none() {
        reservation.cargo_worker_demand_bytes =
            Some(demand.unwrap_or_else(|| reservation.memory_charge_bytes()));
    }
    reservation.cargo_jobs(cpu_width, budget_bytes, bound_bytes)
}

pub fn prior_share_ceiling(capabilities: &ExecutorCapabilities) -> Option<u64> {
    let budget = capabilities.memory_budget_bytes.map(memory_reservation_cap);
    let bound = capabilities
        .service_bounds
        .and_then(|bounds| bounds.memory_max_bytes)
        .map(memory_reservation_cap);
    match (budget, bound) {
        (Some(budget), Some(bound)) => Some(budget.min(bound)),
        (budget, bound) => budget.or(bound),
    }
}
