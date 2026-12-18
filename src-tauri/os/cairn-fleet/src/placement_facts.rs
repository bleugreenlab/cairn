//! Frozen memory-safety facts over captured evidence and machine figures.
//! Live selection and deterministic replay share this classification; dispatcher
//! policy decides how to order candidates without changing the facts.
use super::dispatcher::HardKey;
use crate::process_evidence;
use cairn_common::executor_protocol::PlacementRejectionReason;
use cairn_common::executor_protocol::{memory_reservation_cap, MemoryCeiling};

/// Whether this machine can ever hold the work's measured memory demand.
///
/// Three answers, because two of them are evidence and one is not. A missing
/// measurement, or a machine that states no budget, is `Unknown`, and it is
/// never read as either of the others: treating an absent ceiling as proof a
/// machine can hold the work is how a smaller, colder machine would be named
/// the safe alternative to one measurably too small.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemoryFit {
    #[default]
    Unknown,
    /// A measured demand fits under this machine's reservation cap.
    Holds,
    /// A measured demand this machine's cap will never reach: the clamp as a
    /// fact.
    Exceeds(MemoryCeiling),
}

/// The planning clamp over raw measured demand and an independent kill floor.
/// A floor can establish a ceiling but never lowers a measured demand.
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

/// What the single-process fit concluded on one machine, when it concluded
/// anything but "fits".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessFit {
    /// Not offered the work: a filter, never a clamp.
    Refused(PlacementRejectionReason),
    /// The fit would have refused, but one of its premises does not hold
    /// here; offered at its reservation, with the refusal on the record.
    Waived(cairn_common::executor_protocol::ProcessFitWaiver),
    /// The demand is a class prior, not a measurement of the work, and this
    /// machine cannot give one process that much: offered only when no
    /// machine that can is selectable.
    Deferred(cairn_common::executor_protocol::ProcessMisfit),
}

/// Process fit over the machine's numbers: its total, its standing use,
/// its memory budget, its profile context (`device:executor`), and whether
/// its kernel kills for memory.
///
/// A named misfit refuses on a kernel that would kill it when measured
/// (here or elsewhere) or when a class prior is backed by a proved heavy
/// closure. The proof establishes that the work is heavy, not how heavy.
/// An unproved prior defers: the machine is offered the work last rather
/// than never. Without a memory killer or a named process, a misfit is
/// waived and kept for the record.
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

/// One measured demand against the machine's numbers, whatever the platform:
/// the misfit the fit would name, or `None` when the process fits.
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

/// What a machine can give one process: its total less its standing use,
/// or, from an executor that posts no standing use, its reservation cap; and
/// never more than the memory bound its executor's service unit enforces,
/// past which the kernel kills a cell's process whatever the machine has
/// free (cairn/6994). A 15.4 GiB machine whose executor is bound at 11.25 GiB
/// cannot finish a 21.6 GiB rustc, and saying 13 GiB would admit one that
/// cannot fit there and is killed.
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

/// Where `machine` stands on the dispatcher's memory-safety order for work
/// resolved there as `resolved`: deferred on a class prior it cannot give
/// one process, its single-process capacity for a Rust compile nothing has
/// measured, and clamped below a measured demand. Work resolved against no
/// profile is equal everywhere.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HardKeyFacts {
    pub total_bytes: Option<u64>,
    pub standing_bytes: Option<u64>,
    pub memory_budget_bytes: Option<u64>,
    pub bound_bytes: Option<u64>,
    pub context: String,
    pub kernel_kills: bool,
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
}

impl HardKeyFacts {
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

/// Memory-safety ordering over resolved evidence and captured machine facts.
/// Missing total memory leaves process fit and process capacity unknown, as in
/// live selection; an absent profile leaves every machine equal.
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

/// The rationale for a reservation placement did not resolve, because the caller
/// stated one and nothing overruled it.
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

/// The most a prior may charge on a machine with `capabilities`: the
/// single-request share of its memory budget, and of the bound its
/// executor's service unit enforces where it reports one, whichever is less.
/// A prior charged to the bound itself could never be admitted, since the
/// executor's own working set sits under the same bound.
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
