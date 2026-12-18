use crate::dispatcher::{Candidate, HardKey};
use cairn_common::executor_protocol::{
    CellCommandClass, CellRequest, CompileSlots, MachineRole, Need, PlacementMobility,
    PlacementWorkClass, ResourceReservation,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellAdmissionKind;

/// What a fresh home will run, priced only to choose its machine: a machine
/// whose capacity after its standing residents cannot fit this is never
/// chosen or held for the home, while the home's own reservation stays at no
/// unit so a resting cell is never charged one. Runner-side and never on the
/// wire.
///
/// Built from what is known before the home exists: a batch's command class
/// and its caller's stated admission. A learned per-machine estimate is not
/// used, because resolving one needs a placement plan the acquisition lacks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostedWork {
    pub reservation: cairn_common::executor_protocol::ResourceReservation,
    pub command_class: cairn_common::executor_protocol::CellCommandClass,
}

impl HostedWork {
    /// One unit of unclassified work: what any home hosts at the least.
    pub fn floor() -> Self {
        Self {
            reservation: cairn_common::executor_protocol::ResourceReservation {
                memory_bytes: 0,
                disk_growth_bytes: 0,
                concurrency_units: 1,
                ..Default::default()
            },
            command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        }
    }

    /// A batch's hosted work: its class (already raised by any stated
    /// class), and its caller's stated memory floor and exclusive hold.
    pub fn of_batch(
        command_class: cairn_common::executor_protocol::CellCommandClass,
        stated: Option<&cairn_common::executor_protocol::StatedAdmission>,
    ) -> Self {
        let mut hosted = Self {
            command_class,
            ..Self::floor()
        };
        if let Some(stated) = stated.filter(|stated| !stated.is_empty()) {
            hosted.reservation.memory_bytes = stated.memory_bytes.unwrap_or(0);
            hosted.reservation.stated = Some(cairn_common::executor_protocol::StatedReservation {
                floor_bytes: stated.memory_bytes,
                exclusive: stated.exclusive,
                companion_group: stated.companion_group,
            });
        }
        hosted
    }

    /// What a spill-eligible acquisition priced by `prices` hosts: at least
    /// one unit, whatever the caller said. `None` for an acquisition that is
    /// not spill-eligible, which goes where its pin or colocation says.
    pub fn of_acquisition(hosted_work: Option<&Self>, placement: &CellRequest) -> Option<Self> {
        if placement.placement_mobility != PlacementMobility::SpillEligible {
            return None;
        }
        let mut hosted = hosted_work.cloned().unwrap_or_else(Self::floor);
        hosted.reservation.concurrency_units = hosted.reservation.concurrency_units.max(1);
        Some(hosted)
    }
}

/// Resolved facts needed to assemble a candidate without I/O or a clock.
/// Eligibility and profile lookup precede this boundary; restart forecasting
/// may subsequently demote the assembled preference.
pub struct CandidateInputs<'a> {
    pub reservation: &'a ResourceReservation,
    pub command_class: CellCommandClass,
    /// The kind the machine will judge the offer as, already judged against its peer.
    pub admission_kind: CellAdmissionKind,
    pub interactive: bool,
    pub work: PipeFloorWork,
    pub needs_build_volume: bool,
    pub provisions: Option<&'a str>,
    pub slots: CompileSlots,
    pub warm: bool,
    pub key: HardKey,
    pub away: bool,
    pub idle_fallback: super::dispatcher::IdleFallback,
    pub executor_id: &'a str,
    pub scratch_holder_executor_id: Option<&'a str>,
    pub publication: bool,
    pub work_class: PlacementWorkClass,
    pub machine_role: MachineRole,
    /// What a fresh home acquired by the entry hosts ([`HostedWork`]).
    pub hosted: Option<&'a HostedWork>,
}

/// The common admission need and initial preference policy for a resolved
/// request-machine pair, shared by live placement and deterministic replay.
pub fn assemble_candidate(input: CandidateInputs<'_>) -> Candidate {
    Candidate {
        need: Need::of(
            input.reservation,
            input.command_class,
            input.admission_kind,
            input.interactive,
            input.work,
            input.needs_build_volume,
            input.provisions,
            input.slots,
        ),
        warm: input.warm,
        preference: super::dispatcher::Preference {
            restart_demoted: false,
            scratch_holder: input.scratch_holder_executor_id == Some(input.executor_id),
            role_affinity: role_affinity(input.publication, input.work_class, input.machine_role),
        },
        key: input.key,
        away: input.away,
        idle_fallback: input.idle_fallback,
        // Judged as the hosted work's own command, never as interactive: an
        // interactive need that compiles nothing fits before capacity is read.
        hosted: input.hosted.map(|hosted| {
            Need::of(
                &hosted.reservation,
                hosted.command_class,
                CellAdmissionKind::Command,
                false,
                input.work,
                input.needs_build_volume,
                input.provisions,
                input.slots,
            )
        }),
    }
}

pub fn role_affinity(publication: bool, class: PlacementWorkClass, role: MachineRole) -> bool {
    if publication {
        role == MachineRole::PublishOnly
    } else {
        class == PlacementWorkClass::Services && role == MachineRole::ServicesOnly
    }
}
