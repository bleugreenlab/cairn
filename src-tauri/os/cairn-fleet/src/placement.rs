use cairn_common::executor_protocol::{
    AdmissionRejectionReason, CellOutcome, CellUnavailableReason, ExecutorSubstrateState,
    HostPressureCondition, HostPressureEvidence, ResidencyFailureKind,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlacementVerdict {
    Capacity,
    Structural,
}

impl PlacementVerdict {
    pub fn is_capacity(self) -> bool {
        matches!(self, Self::Capacity)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkRestoration {
    Restoring,
    NotRestoring,
}

#[derive(Debug, Clone)]
pub struct PlacementRefusal {
    pub verdict: PlacementVerdict,
    pub kind: Option<ResidencyFailureKind>,
    pub diagnostic: String,
}

impl std::fmt::Display for PlacementRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.diagnostic)
    }
}

impl PlacementRefusal {
    pub fn structural(diagnostic: impl Into<String>) -> Self {
        Self {
            verdict: PlacementVerdict::Structural,
            kind: None,
            diagnostic: diagnostic.into(),
        }
    }
}

// WHY: `ExecutionRunning` is deliberately absent: it is progress on an
// admitted request, which never reaches placement classification.
pub fn substrate_is_working(state: ExecutorSubstrateState) -> bool {
    match state {
        ExecutorSubstrateState::SupervisorSpawning
        | ExecutorSubstrateState::SupervisorRespawning
        | ExecutorSubstrateState::ProtocolAttaching
        | ExecutorSubstrateState::InitialStorageSweep
        | ExecutorSubstrateState::StorageAccounting
        | ExecutorSubstrateState::DispatchPreparing
        | ExecutorSubstrateState::SlotAdoption
        | ExecutorSubstrateState::CapacityBusy
        | ExecutorSubstrateState::KernelWait => true,
        ExecutorSubstrateState::ExecutionRunning
        | ExecutorSubstrateState::PermanentRefusal
        | ExecutorSubstrateState::ConnectedStalled
        | ExecutorSubstrateState::Draining
        | ExecutorSubstrateState::GenerationHeld => false,
    }
}

// WHY: must match the split the executor makes when a pressure hold pauses a
// queued request's deadline, and the engine check planner reads this too.
pub fn pressure_relieves_itself(evidence: &HostPressureEvidence) -> bool {
    !evidence.conditions.is_empty()
        && evidence.conditions.iter().all(|condition| match condition {
            HostPressureCondition::MemoryAvailable { .. }
            | HostPressureCondition::ResidentOccupancy { .. }
            | HostPressureCondition::CpuUtilization { .. }
            | HostPressureCondition::CpuLoweredWait { .. }
            | HostPressureCondition::MemoryStall { .. }
            | HostPressureCondition::DiskWriteStall { .. }
            | HostPressureCondition::TelemetryBlind { .. } => true,
            HostPressureCondition::DiskFree { .. } => false,
        })
}

pub fn classify_unavailable(
    reason: &CellUnavailableReason,
    link: LinkRestoration,
) -> PlacementVerdict {
    match reason {
        CellUnavailableReason::Deadline {
            host_pressure,
            substrate,
        } => {
            let busy = substrate
                .as_ref()
                .is_some_and(|evidence| substrate_is_working(evidence.state));
            let pressured = host_pressure.as_ref().is_some_and(pressure_relieves_itself);
            if busy || pressured {
                PlacementVerdict::Capacity
            } else {
                PlacementVerdict::Structural
            }
        }
        CellUnavailableReason::AdmissionRejected { reason } => match reason {
            AdmissionRejectionReason::QueueFull => PlacementVerdict::Capacity,
            AdmissionRejectionReason::RequestTooLarge => PlacementVerdict::Structural,
            AdmissionRejectionReason::StorageCleanupFailed => PlacementVerdict::Structural,
            AdmissionRejectionReason::Draining => PlacementVerdict::Structural,
        },
        CellUnavailableReason::SlotUnhealthy => PlacementVerdict::Capacity,
        CellUnavailableReason::Provisioning
        | CellUnavailableReason::Checkout
        | CellUnavailableReason::Spawn
        | CellUnavailableReason::RunnerContext
        | CellUnavailableReason::Preparation
        | CellUnavailableReason::HeldScratchInput { .. }
        | CellUnavailableReason::PreparationCommandNotFound { .. }
        | CellUnavailableReason::ObjectInfrastructure(_) => PlacementVerdict::Structural,
        CellUnavailableReason::ExecutorUnavailable => match link {
            LinkRestoration::Restoring => PlacementVerdict::Capacity,
            LinkRestoration::NotRestoring => PlacementVerdict::Structural,
        },
        CellUnavailableReason::NoMatchingExecutor { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::HomeCannotPlace { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::RunnerStopping { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::ClaimedAttemptSilent { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::BuildVolumeAbsent { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::BuildVolumeLost { .. } => PlacementVerdict::Structural,
        CellUnavailableReason::ResidencySuperseded => PlacementVerdict::Structural,
    }
}

pub fn classify_cell_outcome(outcome: &CellOutcome, link: LinkRestoration) -> PlacementVerdict {
    match outcome {
        CellOutcome::Unavailable { reason, .. } => classify_unavailable(reason, link),
        CellOutcome::Completed { .. }
        | CellOutcome::FailedAfterExecution { .. }
        | CellOutcome::StorageFailure { .. }
        | CellOutcome::Cancelled { .. } => PlacementVerdict::Structural,
    }
}

pub fn classify_residency_failure(
    kind: &ResidencyFailureKind,
    cell_outcome: Option<&CellOutcome>,
    link: LinkRestoration,
) -> PlacementVerdict {
    let admission = match kind {
        ResidencyFailureKind::Admission => true,
        ResidencyFailureKind::InvalidDeclaration
        | ResidencyFailureKind::DevHomeRefused
        | ResidencyFailureKind::DevSetupAdmissionRequired
        | ResidencyFailureKind::ConflictingDeclaration
        | ResidencyFailureKind::NotFound
        | ResidencyFailureKind::Unavailable
        | ResidencyFailureKind::StaleEpoch
        | ResidencyFailureKind::InvalidState
        | ResidencyFailureKind::Process
        | ResidencyFailureKind::Cleanup
        | ResidencyFailureKind::Persistence => false,
    };
    match (admission, cell_outcome) {
        (true, Some(outcome)) => classify_cell_outcome(outcome, link),
        _ => PlacementVerdict::Structural,
    }
}

pub fn residency_failure_withdraws_home(kind: &ResidencyFailureKind) -> bool {
    match kind {
        ResidencyFailureKind::Persistence | ResidencyFailureKind::Cleanup => true,
        ResidencyFailureKind::InvalidDeclaration
        | ResidencyFailureKind::DevHomeRefused
        | ResidencyFailureKind::DevSetupAdmissionRequired
        | ResidencyFailureKind::ConflictingDeclaration
        | ResidencyFailureKind::NotFound
        | ResidencyFailureKind::Unavailable
        | ResidencyFailureKind::StaleEpoch
        | ResidencyFailureKind::InvalidState
        | ResidencyFailureKind::Admission
        | ResidencyFailureKind::Process => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::ExecutorSubstrateEvidence;

    fn evidence(state: ExecutorSubstrateState) -> ExecutorSubstrateEvidence {
        ExecutorSubstrateEvidence::without_queue(state, 0, 0)
    }

    fn deadline(substrate: Option<ExecutorSubstrateState>) -> CellUnavailableReason {
        CellUnavailableReason::Deadline {
            host_pressure: None,
            substrate: substrate.map(evidence),
        }
    }

    fn settled(reason: &CellUnavailableReason) -> PlacementVerdict {
        classify_unavailable(reason, LinkRestoration::NotRestoring)
    }

    #[test]
    fn an_elapsed_deadline_is_a_wait_only_while_the_machine_is_working() {
        assert_eq!(
            settled(&deadline(Some(ExecutorSubstrateState::CapacityBusy))),
            PlacementVerdict::Capacity
        );
        assert_eq!(
            settled(&deadline(Some(ExecutorSubstrateState::ConnectedStalled))),
            PlacementVerdict::Structural
        );
        assert_eq!(settled(&deadline(None)), PlacementVerdict::Structural);
    }

    #[test]
    fn a_lost_link_is_a_wait_only_while_the_runner_is_restoring_it() {
        assert_eq!(
            classify_unavailable(
                &CellUnavailableReason::ExecutorUnavailable,
                LinkRestoration::Restoring
            ),
            PlacementVerdict::Capacity
        );
        assert_eq!(
            classify_unavailable(
                &CellUnavailableReason::ExecutorUnavailable,
                LinkRestoration::NotRestoring
            ),
            PlacementVerdict::Structural
        );
        assert_eq!(
            classify_unavailable(
                &CellUnavailableReason::NoMatchingExecutor {
                    rejected: Vec::new()
                },
                LinkRestoration::Restoring
            ),
            PlacementVerdict::Structural
        );
    }

    #[test]
    fn host_pressure_is_a_wait_only_when_it_ends_by_itself() {
        let held = |conditions| CellUnavailableReason::Deadline {
            host_pressure: Some(HostPressureEvidence { conditions }),
            substrate: None,
        };
        assert!(settled(&held(vec![HostPressureCondition::MemoryAvailable {
            available_bytes: 1,
            floor_bytes: 2,
            owed_bytes: 0,
            owing: Vec::new(),
            total_bytes: None,
            alone_beside: None,
        }]))
        .is_capacity());
        assert!(!settled(&held(vec![HostPressureCondition::DiskFree {
            inodes: None,
            free_bytes: 1,
            floor_bytes: 2
        }]))
        .is_capacity());
        assert!(!settled(&held(Vec::new())).is_capacity());
        assert!(!settled(&held(vec![
            HostPressureCondition::MemoryAvailable {
                available_bytes: 1,
                floor_bytes: 2,
                owed_bytes: 0,
                owing: Vec::new(),
                total_bytes: None,
                alone_beside: None,
            },
            HostPressureCondition::DiskFree {
                inodes: None,
                free_bytes: 1,
                floor_bytes: 2
            },
        ]))
        .is_capacity());
    }

    #[test]
    fn a_residency_failure_follows_the_placement_evidence_it_carries() {
        let busy = CellOutcome::Unavailable {
            reason: deadline(Some(ExecutorSubstrateState::CapacityBusy)),
            diagnostic: "residency acquisition deadline elapsed".into(),
        };
        assert!(classify_residency_failure(
            &ResidencyFailureKind::Admission,
            Some(&busy),
            LinkRestoration::NotRestoring,
        )
        .is_capacity());
        assert!(!classify_residency_failure(
            &ResidencyFailureKind::Admission,
            None,
            LinkRestoration::NotRestoring
        )
        .is_capacity());
        assert!(!classify_residency_failure(
            &ResidencyFailureKind::InvalidDeclaration,
            Some(&busy),
            LinkRestoration::NotRestoring,
        )
        .is_capacity());
    }
}
