use super::identity::is_narrow_suite;
use super::process_demand::RUST_COMPILER_PROCESS;
use crate::placement_facts::MemoryFit;
use crate::process_evidence::{ProcessEvidence, SlotTree};
use cairn_common::executor_protocol::{
    DurationEstimate, MemoryKill, ProcessDemandBasis, ReservationFallback, ReservationRationale,
    ResourceReservation, ResourceReservationSource, SlotPrice,
};

impl MemoryFit {
    pub fn of_batch(items: impl IntoIterator<Item = Self>) -> Self {
        items
            .into_iter()
            .reduce(|left, right| match (left, right) {
                (Self::Exceeds(held), Self::Exceeds(next)) => {
                    Self::Exceeds(match next.estimate_bytes > held.estimate_bytes {
                        true => next,
                        false => held,
                    })
                }
                (Self::Exceeds(held), _) | (_, Self::Exceeds(held)) => Self::Exceeds(held),
                (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
                (Self::Holds, Self::Holds) => Self::Holds,
            })
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedResourceProfile {
    pub reservation: ResourceReservation,
    pub learned_estimate: Option<cairn_common::executor_protocol::LearnedResourceEstimate>,
    pub rationale: ReservationRationale,
    pub duration: DurationEstimate,
    pub memory_fit: MemoryFit,
    pub memory_fit_demand_bytes: Option<u64>,
    pub memory_fit_floor_bytes: Option<u64>,
    pub process_evidence: ProcessEvidence,
}

impl ResolvedResourceProfile {
    pub fn charge_measured_peak(&mut self, memory_budget_bytes: Option<u64>, slot_width: u32) {
        let (slot, measured) = self.measured_figure(memory_budget_bytes, slot_width);
        self.reservation.measured_peak_bytes = measured;
        self.reservation.test_phase = self.process_evidence.test_phase;
        let Some(tree) = slot else {
            return;
        };
        if self.reservation.source == ResourceReservationSource::Declared {
            return;
        }
        let measured = measured.unwrap_or(tree.tree_bytes);
        let floor = self.rationale.memory_kill.as_ref().map_or(0, kill_floor);
        self.reservation.memory_bytes = measured.max(floor);
        self.reservation.source = match floor > measured {
            true => ResourceReservationSource::Unmeasured,
            false => ResourceReservationSource::Learned,
        };
        self.rationale.slot_price = Some(SlotPrice {
            jobs: tree.jobs,
            tree_bytes: tree.tree_bytes,
        });
        self.memory_fit_demand_bytes = Some(measured);
        self.memory_fit_floor_bytes = self.rationale.memory_kill.as_ref().map(kill_floor);
        self.memory_fit = MemoryFit::of(Some(measured.max(floor)), memory_budget_bytes);
        if let MemoryFit::Exceeds(ceiling) = &mut self.memory_fit {
            ceiling.killed_here = self.rationale.memory_kill;
        }
    }

    pub fn charge_narrow_remeasurement(
        &mut self,
        effective_capacity_bytes: Option<u64>,
        cargo_width: u32,
        cpu_width: u32,
        caller_floor_bytes: u64,
    ) {
        if self.rationale.stated_admission.is_some() {
            return;
        }
        let floor = caller_floor_bytes
            .max(self.memory_fit_floor_bytes.unwrap_or(0))
            .max(self.rationale.memory_kill.as_ref().map_or(0, kill_floor));
        if let Some(charge) = narrow_remeasurement_charge(
            &self.reservation,
            &self.process_evidence,
            effective_capacity_bytes,
            cargo_width,
            cpu_width,
            floor,
        ) {
            self.reservation.memory_bytes = charge;
            self.reservation.measured_peak_bytes = None;
            self.reservation.source = ResourceReservationSource::Unmeasured;
            self.memory_fit_demand_bytes = None;
            self.memory_fit = MemoryFit::Unknown;
        }
    }

    pub fn stamp_measured_peak(&mut self, memory_budget_bytes: Option<u64>, slot_width: u32) {
        stamp_measured_reservation(
            &mut self.reservation,
            &self.process_evidence,
            memory_budget_bytes,
            slot_width,
        );
    }

    pub fn charge_class_prior(&mut self, share_ceiling_bytes: Option<u64>) {
        let Some(demand) = self
            .process_evidence
            .demand
            .as_ref()
            .filter(|demand| demand.basis.is_class_prior() && demand.peak_bytes > 0)
        else {
            return;
        };
        let own_evidence = self.reservation.source != ResourceReservationSource::Unmeasured
            || self.rationale.sample_count > 0
            || self.rationale.fallback == Some(ReservationFallback::FleetPrior);
        if own_evidence {
            return;
        }
        let process_bytes = demand.demand_bytes();
        let charged_bytes =
            share_ceiling_bytes.map_or(process_bytes, |share| process_bytes.min(share));
        if charged_bytes <= self.reservation.memory_charge_bytes() {
            return;
        }
        self.reservation.memory_bytes = charged_bytes;
        self.rationale.class_prior = Some(cairn_common::executor_protocol::ClassPriorCharge {
            process_bytes,
            charged_bytes,
            suite: demand.suite.clone(),
            measured_on: demand.measured_on.as_deref().map(|context| {
                context
                    .rsplit_once(':')
                    .map_or(context, |(_, executor)| executor)
                    .to_string()
            }),
        });
    }

    pub fn memory_basis(&self) -> String {
        let basis = self.resolved_memory_basis();
        let Some(stated) = &self.rationale.stated_admission else {
            return basis;
        };
        let resolved = if self.reservation.source == ResourceReservationSource::Learned
            || self.reservation.measured_peak_bytes.is_some()
        {
            "learned"
        } else {
            "resolved"
        };
        match stated.describe_memory(resolved) {
            Some(figure) => format!("priced on {figure}; {basis}"),
            None => basis,
        }
    }

    fn resolved_memory_basis(&self) -> String {
        if let Some(charge) = &self.rationale.class_prior {
            let suite = charge.suite.as_deref().unwrap_or("its class");
            let prior = if is_narrow_suite(suite) {
                "the narrow class prior"
            } else if self
                .process_evidence
                .demand
                .as_ref()
                .and_then(|demand| demand.name.as_deref())
                == Some(RUST_COMPILER_PROCESS)
            {
                "the heavy class prior"
            } else {
                "its class prior"
            };
            return format!(
                "priced on {prior} ({suite}'s peak); nothing of this command was measured"
            );
        }
        if self.reservation.source == ResourceReservationSource::Declared {
            "priced on the reservation its submitter stated".to_string()
        } else if self.reservation.source == ResourceReservationSource::Learned
            || self.reservation.measured_peak_bytes.is_some()
        {
            "priced on its own measurement".to_string()
        } else {
            "priced on the cold-start floor; nothing of this command was measured".to_string()
        }
    }

    fn measured_figure(
        &self,
        memory_budget_bytes: Option<u64>,
        slot_width: u32,
    ) -> (Option<SlotTree>, Option<u64>) {
        measured_figure(
            &self.reservation,
            &self.process_evidence,
            memory_budget_bytes,
            slot_width,
        )
    }
}

pub fn narrow_remeasurement_charge(
    reservation: &ResourceReservation,
    evidence: &ProcessEvidence,
    effective_capacity_bytes: Option<u64>,
    cargo_width: u32,
    cpu_width: u32,
    floor_bytes: u64,
) -> Option<u64> {
    let capacity = effective_capacity_bytes?;
    let process = evidence.representative_suite_process.as_ref()?;
    if cargo_width != 1
        || cpu_width <= 1
        || process.bytes == 0
        || process.name.is_empty()
        || reservation.source == ResourceReservationSource::Declared
        || !evidence.unreadable_memory.is_empty()
        || evidence.slot_tree_for(cargo_width).is_some()
        || !(evidence
            .slot_tree
            .is_some_and(|tree| tree.jobs > cargo_width)
            || evidence.slot_trees.keys().any(|&jobs| jobs > cargo_width))
        || reservation.memory_charge_bytes() <= capacity
    {
        return None;
    }
    let charge = with_headroom(process.bytes).max(floor_bytes);
    (charge <= capacity).then_some(charge)
}

pub fn stamp_measured_reservation(
    reservation: &mut ResourceReservation,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
    slot_width: u32,
) {
    let (_, measured) = measured_figure(reservation, evidence, memory_budget_bytes, slot_width);
    reservation.measured_peak_bytes = reservation.measured_peak_bytes.max(measured);
}

fn measured_figure(
    reservation: &ResourceReservation,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
    slot_width: u32,
) -> (Option<SlotTree>, Option<u64>) {
    let slot = evidence.slot_tree_for(slot_width);
    let own_tree_peak = match slot {
        Some(tree) => Some(tree.tree_bytes),
        None => reservation.measured_peak_bytes,
    };
    (
        slot,
        measured_peak_bytes(own_tree_peak, evidence, memory_budget_bytes),
    )
}

pub(super) fn charged_measurement(measured_bytes: u64, memory_budget_bytes: Option<u64>) -> u64 {
    let priced = with_headroom(measured_bytes);
    match memory_budget_bytes {
        Some(budget) if measured_bytes <= budget => priced.min(budget),
        _ => priced,
    }
}

pub(super) fn measured_peak_bytes(
    own_tree_peak: Option<u64>,
    evidence: &ProcessEvidence,
    memory_budget_bytes: Option<u64>,
) -> Option<u64> {
    let process = evidence
        .demand
        .as_ref()
        .filter(|demand| !matches!(demand.basis, ProcessDemandBasis::ClassPrior { .. }))
        .map(|demand| charged_measurement(demand.peak_bytes, memory_budget_bytes));
    match (own_tree_peak, process) {
        (Some(tree), Some(process)) => Some(tree.max(process)),
        (tree, process) => tree.or(process),
    }
}

pub(super) fn kill_floor(kill: &MemoryKill) -> u64 {
    kill.victim_resident_bytes.max(
        kill.event
            .and_then(|event| event.victim_resident_bytes)
            .unwrap_or(0),
    )
}

pub(super) fn with_headroom(value: u64) -> u64 {
    cairn_common::executor_protocol::with_measured_headroom(value)
}
