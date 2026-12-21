use crate::dispatcher::{Candidate, HardKey};
use cairn_common::executor_protocol::{
    CellCommandClass, CellRequest, CompileSlots, MachineRole, Need, PlacementMobility,
    PlacementWorkClass, ResourceReservation,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellAdmissionKind;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostedWork {
    pub reservation: cairn_common::executor_protocol::ResourceReservation,
    pub command_class: cairn_common::executor_protocol::CellCommandClass,
}

impl HostedWork {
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

    pub fn of_acquisition(hosted_work: Option<&Self>, placement: &CellRequest) -> Option<Self> {
        if placement.placement_mobility != PlacementMobility::SpillEligible {
            return None;
        }
        let mut hosted = hosted_work.cloned().unwrap_or_else(Self::floor);
        hosted.reservation.concurrency_units = hosted.reservation.concurrency_units.max(1);
        Some(hosted)
    }
}

pub struct CandidateInputs<'a> {
    pub reservation: &'a ResourceReservation,
    pub command_class: CellCommandClass,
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
    pub hosted: Option<&'a HostedWork>,
}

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
