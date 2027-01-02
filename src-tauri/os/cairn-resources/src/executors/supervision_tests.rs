use cairn_common::executor_protocol::{
    ColocatedGenerationHold, ColocatedSupervision, ExecutorRetirementSummary, GenerationHoldReason,
    RetirementOrigin, RetirementOutcome, WorkloadSurvivor,
};

use super::supervision::render_colocated_supervision;
use cairn_common::executor_protocol::RetirementPhase;

const NOW: u64 = 1_800_000_000_000;

fn held(reason: GenerationHoldReason) -> ColocatedSupervision {
    ColocatedSupervision {
        generation_hold: Some(ColocatedGenerationHold {
            holder_pid: Some(12184),
            holder_acquired_at_unix_ms: Some(NOW - 21_419_135),
            observed_since_unix_ms: NOW - 192_000,
            reason,
        }),
        ..Default::default()
    }
}

#[test]
fn a_kernel_wait_names_the_thread_and_where_it_waits() {
    use cairn_common::executor_protocol::{ColocatedKernelWait, KernelWaitStage};
    use cairn_common::process_identity::KernelThreadStates;
    let supervision = ColocatedSupervision {
        kernel_wait: Some(ColocatedKernelWait {
            pid: 4242,
            stage: KernelWaitStage::Starting,
            since_unix_ms: NOW - 14_000,
            kernel: KernelThreadStates {
                leader: Some('S'),
                threads: 7,
                uninterruptible: vec![(4243, Some("ext4_sync_file".into()))],
            },
            last_read_unix_ms: NOW - 500,
        }),
        failing_since_unix_ms: Some(NOW - 600_000),
        failed_attempts: 2,
        last_cause: Some("an earlier failure".into()),
        ..held(GenerationHoldReason::Unidentified)
    };
    let rendered = render_colocated_supervision(None, &supervision, false, NOW);
    assert!(
            rendered.contains("waiting on the kernel: the starting local executor pid 4242 has 1 of 7 thread(s) in uninterruptible sleep, which no signal interrupts (4243 in ext4_sync_file) for 14s"),
            "{rendered}"
        );
}

#[test]
fn a_failing_successor_reads_its_start_count_and_cause() {
    let supervision = ColocatedSupervision {
        failing_since_unix_ms: Some(NOW - 600_000),
        failed_attempts: 40,
        last_cause: Some("child exited status=1; bootstrap failed".into()),
        ..Default::default()
    };
    let rendered = render_colocated_supervision(None, &supervision, true, NOW);
    assert!(rendered.contains("bootstrap failed"), "{rendered}");
}

#[test]
fn workload_survivors_are_named_with_their_cell_and_next_look() {
    let supervision = ColocatedSupervision {
        last_retirement: Some(ExecutorRetirementSummary {
            pid: 12184,
            origin: RetirementOrigin::OwnChild,
            escalated_to: Some(RetirementPhase::Force),
            graceful_ms: 7_000,
            force_ms: Some(3_000),
            total_ms: 10_000,
            outcome: RetirementOutcome::Stuck {
                phase: RetirementPhase::Verify,
            },
            completed_at_unix_ms: NOW - 120_000,
            workload: cairn_common::executor_protocol::RetirementWorkload {
                reaped: 2,
                surviving_pids: vec![70565],
                held_cell_locks: 1,
                ..Default::default()
            },
        }),
        workload_survivors: vec![WorkloadSurvivor {
            pid: 70565,
            start_token: "1760400000:12".into(),
            leads_group: Some(70565),
            kind: cairn_common::executor_generation::WorkloadKind::Command,
            cell_authority: "/home/build-slots/cairn/.authority/slot-1310".into(),
            cell_epoch: 4,
            cell_lock_held: true,
            first_seen_unix_ms: NOW - 120_000,
            last_verified_unix_ms: NOW - 15_000,
            next_verification_unix_ms: NOW + 45_000,
            kill_attempts: 3,
            unsignalled_because: None,
            group_anchors: Vec::new(),
            retired_executor_pid: Some(12184),
            ownership_unconfirmed: None,
            successor_gated: true,
        }],
        ..Default::default()
    };
    let rendered = render_colocated_supervision(None, &supervision, true, NOW);
    assert!(
            rendered.contains("- Survivor: pid 70565 (command, start token `1760400000:12`) outlived its executor's retirement at verification; cell `/home/build-slots/cairn/.authority/slot-1310`, lock still held; first seen 2m ago; 3 verified SIGKILLs sent; next re-verification in 45.0s"),
            "{rendered}"
        );
}

#[test]
fn unknown_workload_is_named_as_a_failure_with_each_unresolved_cell() {
    let supervision = ColocatedSupervision {
        last_retirement: Some(ExecutorRetirementSummary {
            pid: 12184,
            origin: RetirementOrigin::PriorRunner,
            escalated_to: None,
            graceful_ms: 0,
            force_ms: None,
            total_ms: 40,
            outcome: RetirementOutcome::Stuck {
                phase: RetirementPhase::Verify,
            },
            completed_at_unix_ms: NOW - 60_000,
            workload: cairn_common::executor_protocol::RetirementWorkload {
                unreadable_cells: 1,
                ..Default::default()
            },
        }),
        unresolved_cells: vec![cairn_common::executor_protocol::UnresolvedCell {
            cell_authority: "/home/build-slots/cairn/.authority/slot-7".into(),
            reason: "its state still does not decode: unparseable persistent slot state".into(),
            retired_executor_pid: Some(12184),
            boot_id: Some("boot".into()),
            first_seen_unix_ms: NOW - 60_000,
            last_verified_unix_ms: NOW,
            next_verification_unix_ms: NOW + 60_000,
        }],
        ..Default::default()
    };
    let rendered = render_colocated_supervision(None, &supervision, true, NOW);
    assert!(
            rendered.contains("- Unresolved cell: `/home/build-slots/cairn/.authority/slot-7` (retired executor pid 12184): what ran there is unknown since 1m ago, because its state still does not decode: unparseable persistent slot state; it clears on its own at the next boot of this host; next re-verification in 60.0s"),
            "{rendered}"
        );
}

#[test]
fn compile_cache_fitness_names_each_root_it_may_not_serve() {
    let rendered = super::runner::render_compile_cache_fitness(&[
            "unfit for /Volumes/Builds/cairn-executor/build-slots (write refused); clients compile directly".into(),
        ]);
    assert_eq!(
            rendered,
            "\n## Compile cache\n\n- unfit for /Volumes/Builds/cairn-executor/build-slots (write refused); clients compile directly\n"
        );
}
