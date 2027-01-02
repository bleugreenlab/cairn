#[test]
fn solo_oom_removes_the_only_candidate_until_cargo_width_changes() {
    use super::{figure_candidate, FigureCandidate, FiguredCandidate};
    use crate::placement_facts::HardKeyFacts;
    use crate::placement_record::PlacementReplayInputs;
    use crate::process_evidence::{ProcessEvidence, SoloOomEvidence};
    use crate::testing::{fleet_entry, targeted_request};
    use cairn_common::executor_protocol::PlacementRejectionReason;

    const GIB: u64 = 1 << 30;
    let (_, machine) = fleet_entry("small", "linux", 0, &[]);
    let request = targeted_request("linux");
    let capacity_bytes = 43 * GIB / 4;
    let bound = Some(capacity_bytes);
    let mut replay = PlacementReplayInputs {
        process_evidence: ProcessEvidence {
            solo_ooms: vec![SoloOomEvidence {
                count: 3,
                jobs: 8,
                capacity_bytes,
                memory_brake: true,
                machine_total_bytes: Some(16 * GIB),
                bound_bytes: bound,
                memory_budget_bytes: None,
                victim_bytes: Some(4 * GIB),
                tree_bytes: Some(12 * GIB),
                process: None,
                killed_at_unix_ms: 1,
            }],
            ..Default::default()
        },
        hard_key: HardKeyFacts {
            total_bytes: Some(16 * GIB),
            standing_bytes: None,
            memory_budget_bytes: None,
            bound_bytes: bound,
            context: "device:small".into(),
            kernel_kills: true,
            cargo_jobs: Some(8),
            memory_brake: Some(true),
            memory_fit_demand_bytes: None,
            memory_fit_floor_bytes: None,
        },
    };
    let candidate = |evidence: &PlacementReplayInputs| {
        figure_candidate(FigureCandidate {
            machine: &machine,
            request: &request,
            resolved: None,
            evidence: Some(evidence),
            interactive: false,
            execution_residency: None,
            hosted_work: None,
            away: false,
            returns: false,
        })
    };
    let FiguredCandidate::Excluded(rejection) = candidate(&replay) else {
        panic!("the same Cargo regime is excluded before ranking");
    };
    assert!(matches!(
        rejection.reason,
        PlacementRejectionReason::RepeatSoloOom {
            count: 3,
            jobs: 8,
            ..
        }
    ));
    replay.hard_key.cargo_jobs = Some(1);
    assert!(matches!(candidate(&replay), FiguredCandidate::Candidate(_)));
}

use crate::candidate::{assemble_candidate, CandidateInputs};
use crate::dispatcher::Preference;
use crate::dispatcher::{Candidate, HardKey};
use crate::placement_facts::{candidate_hard_key, HardKeyInputs, ProcessFit};
use crate::resource_profiles::{
    stamp_measured_reservation, ProcessDemand, ProcessEvidence, SlotTree,
};
use cairn_common::executor_protocol::ProcessDemandBasis;
use cairn_common::executor_protocol::{
    CellCommandClass, CompileSlots, MachineRole, Need, PlacementWorkClass, ResourceReservation,
    ResourceReservationSource,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellAdmissionKind;

#[test]
fn raw_memory_clamp_matches_previous_resolution_cases() {
    use crate::placement_facts::{memory_fit_clamped, MemoryFit};
    const GIB: u64 = 1 << 30;
    for budget in [None, Some(16 * GIB)] {
        for (demand, floor) in [
            (Some(4 * GIB), None),
            (Some(32 * GIB), None),
            (None, Some(4 * GIB)),
            (None, Some(32 * GIB)),
            (Some(4 * GIB), Some(32 * GIB)),
            (Some(32 * GIB), Some(4 * GIB)),
            (None, None),
        ] {
            let mut old = MemoryFit::of(demand, budget);
            if let Some(floor) = floor {
                if let MemoryFit::Exceeds(ceiling) = MemoryFit::of(Some(floor), budget) {
                    if !matches!(old, MemoryFit::Exceeds(held) if held.estimate_bytes > floor) {
                        old = MemoryFit::Exceeds(ceiling);
                    }
                }
            }
            assert_eq!(
                memory_fit_clamped(demand, floor, budget),
                old.ceiling().is_some(),
                "demand={demand:?}, floor={floor:?}, budget={budget:?}",
            );
        }
    }
}

#[test]
fn hard_ordering_uses_resolved_evidence_and_machine_capacity() {
    const GIB: u64 = 1 << 30;
    for total in [None, Some(8 * GIB), Some(64 * GIB)] {
        for standing in [None, Some(2 * GIB)] {
            for bound in [None, Some(4 * GIB)] {
                for kernel_kills in [false, true] {
                    for clamped in [false, true] {
                        let evidence = ProcessEvidence {
                            demand: Some(ProcessDemand {
                                peak_bytes: 12 * GIB,
                                name: Some("rustc".into()),
                                suite: None,
                                measured_on: None,
                                kills_here: None,
                                basis: ProcessDemandBasis::ClassPrior {
                                    platform: None,
                                    compiles: None,
                                },
                            }),
                            unmeasured_compile: true,
                            ..ProcessEvidence::default()
                        };
                        let inputs = || HardKeyInputs {
                            total_bytes: total,
                            standing_bytes: standing,
                            memory_budget_bytes: Some(16 * GIB),
                            bound_bytes: bound,
                            context: "device:executor",
                            kernel_kills,
                            memory_fit_demand_bytes: clamped.then_some(32 * GIB),
                            memory_fit_floor_bytes: None,
                        };
                        let key = candidate_hard_key(Some(&evidence), inputs());
                        let expected_fit = total.and_then(|total| {
                            crate::placement_facts::judge_process_evidence(
                                &evidence,
                                total,
                                standing,
                                Some(16 * GIB),
                                bound,
                                "device:executor",
                                kernel_kills,
                            )
                        });
                        assert_eq!(
                            key,
                            HardKey {
                                deferred: matches!(expected_fit, Some(ProcessFit::Deferred(_))),
                                unmeasured_capacity: Some(total.map(|total| {
                                    crate::placement_facts::single_process_capacity(
                                        total,
                                        standing,
                                        Some(16 * GIB),
                                        bound,
                                    )
                                })),
                                clamped,
                            }
                        );
                        assert_eq!(candidate_hard_key(None, inputs()), HardKey::default());
                    }
                }
            }
        }
    }
}

#[test]
fn shared_candidate_preserves_resolved_charge_and_unclassified_admission() {
    use cairn_common::executor_protocol::{
        fits, Allowance, AnnouncedRoom, MemoryRoom, RoomShort, StandingRoom,
    };

    const GIB: u64 = 1 << 30;
    let slots = CompileSlots { slots: 1, width: 8 };
    let mut room = AnnouncedRoom {
        standing: StandingRoom::default(),
        slots,
        compiling: 0,
        test_cores: 0,
        cores: Allowance {
            limit: 8,
            committed: 8,
        },
        memory: Some(MemoryRoom {
            available_bytes: GIB,
            owed_bytes: 0,
            total_bytes: 32 * GIB,
        }),
        memory_budget: None,
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: vec![],
        holds: vec![],
        closures: vec![],
        transient_work: None,
    };
    for (charge, kind) in [2 * GIB, 10 * GIB].into_iter().flat_map(|charge| {
        [CellAdmissionKind::Command, CellAdmissionKind::Residency].map(|kind| (charge, kind))
    }) {
        let reservation = ResourceReservation {
            memory_bytes: charge,
            concurrency_units: 2,
            source: ResourceReservationSource::Unmeasured,
            ..ResourceReservation::default()
        };
        for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
            let candidate = assemble_candidate(CandidateInputs {
                reservation: &reservation,
                command_class: class,
                admission_kind: kind,
                interactive: true,
                work: PipeFloorWork::Process,
                needs_build_volume: true,
                provisions: None,
                slots,
                warm: false,
                key: HardKey::default(),
                away: false,
                executor_id: "machine",
                os: "linux",
                scratch_holder_executor_id: None,
                publication: false,
                work_class: PlacementWorkClass::ReviewChecks,
                machine_role: MachineRole::General,
                idle_fallback: Default::default(),
                hosted: None,
            });
            let expected = Need::of(
                &reservation,
                class,
                kind,
                true,
                PipeFloorWork::Process,
                true,
                None,
                slots,
            );
            assert_eq!(candidate.need, expected);
            assert_eq!(candidate.need.budget_memory_bytes, charge);
            assert_eq!(
                candidate.need.unclassified,
                class == CellCommandClass::Other && kind == CellAdmissionKind::Command
            );
            if candidate.need.unclassified {
                room.compiling = 0;
                assert_eq!(fits(&room, &candidate.need), Ok(()));
                room.compiling = 1;
                assert!(matches!(
                    fits(&room, &candidate.need),
                    Err(RoomShort::Memory(_))
                ));
            }
        }
    }
}

#[test]
fn shared_candidate_matches_production_fields_after_measured_stamp() {
    const GIB: u64 = 1 << 30;
    for (budget, width, expected_peak) in [
        (Some(24 * GIB), 8, 24 * GIB),
        (Some(100 * GIB), 10, 30 * GIB),
    ] {
        let evidence = ProcessEvidence {
            demand: Some(ProcessDemand {
                peak_bytes: 23 * GIB,
                name: Some("rustc".into()),
                suite: None,
                measured_on: None,
                kills_here: None,
                basis: ProcessDemandBasis::ThisPlatform,
            }),
            slot_tree: Some(SlotTree {
                jobs: 10,
                tree_bytes: 30 * GIB,
            }),
            ..ProcessEvidence::default()
        };
        let encoded = serde_json::to_vec(&evidence).unwrap();
        let decoded: ProcessEvidence = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, evidence);
        let mut reservation = ResourceReservation {
            memory_bytes: 4 * GIB,
            disk_growth_bytes: GIB,
            concurrency_units: 2,
            source: ResourceReservationSource::Declared,
            ..ResourceReservation::default()
        };
        stamp_measured_reservation(&mut reservation, &decoded, budget, width);
        assert_eq!(reservation.measured_peak_bytes, Some(expected_peak));
        let slots = CompileSlots { slots: 1, width };
        for (publication, class, role, role_affinity) in [
            (
                true,
                PlacementWorkClass::Services,
                MachineRole::PublishOnly,
                true,
            ),
            (
                true,
                PlacementWorkClass::Services,
                MachineRole::ServicesOnly,
                false,
            ),
            (
                false,
                PlacementWorkClass::Services,
                MachineRole::ServicesOnly,
                true,
            ),
        ] {
            for (warm, away, holder) in [
                (false, false, None),
                (true, true, Some("machine")),
                (true, false, Some("other")),
            ] {
                let key = HardKey {
                    deferred: away,
                    unmeasured_capacity: Some(budget),
                    clamped: !warm,
                };
                let actual = assemble_candidate(CandidateInputs {
                    reservation: &reservation,
                    command_class: CellCommandClass::CargoTest,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: true,
                    work: PipeFloorWork::Process,
                    needs_build_volume: true,
                    provisions: Some("project"),
                    slots,
                    warm,
                    key,
                    away,
                    executor_id: "machine",
                    os: "linux",
                    scratch_holder_executor_id: holder,
                    publication,
                    work_class: class,
                    machine_role: role,
                    idle_fallback: Default::default(),
                    hosted: None,
                });
                let expected = Candidate {
                    need: Need::of(
                        &reservation,
                        CellCommandClass::CargoTest,
                        CellAdmissionKind::Command,
                        true,
                        PipeFloorWork::Process,
                        true,
                        Some("project"),
                        slots,
                    ),
                    os: "linux".to_string(),
                    warm,
                    preference: Preference {
                        restart_demoted: false,
                        role_affinity,
                        scratch_holder: holder == Some("machine"),
                    },
                    key,
                    away,
                    idle_fallback: Default::default(),
                    hosted: None,
                };
                let Candidate {
                    need,
                    os,
                    warm,
                    preference,
                    key,
                    away,
                    idle_fallback,
                    hosted,
                } = actual;
                assert_eq!(os, expected.os);
                assert_eq!(idle_fallback, expected.idle_fallback);
                assert_eq!(hosted, expected.hosted);
                assert_eq!(need, expected.need);
                assert_eq!(warm, expected.warm);
                assert_eq!(preference, expected.preference);
                assert_eq!(key, expected.key);
                assert_eq!(away, expected.away);
                assert_eq!(need.budget_memory_bytes, expected_peak);
            }
        }
    }
}
