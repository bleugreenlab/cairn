use crate::terminal_host::{
    confirm_suspected_loss, judge_terminal_process, ProcessLoss, ProcessLossWatch,
    ResidentTerminalBinding, TerminalLiveness,
};
use cairn_common::executor_protocol::{
    ResidencyFailureKind, ResidencyFence, ResidencyResult, ResidentProcessStatus,
};
use cairn_fleet::drain_projection::SnapshotReceipt;

use super::fake_executor_tests::{cell_holding, running_status};
use super::fixtures_tests::test_terminal_target;
use super::recovery::RestartPolicy;

#[test]
fn a_restart_policy_is_auto_or_never_and_nothing_else() {
    RestartPolicy::parse("forever").unwrap_err();
}

fn binding(fence: &ResidencyFence) -> ResidentTerminalBinding {
    ResidentTerminalBinding {
        id: "t".into(),
        session_id: "sess".into(),
        holder: fence.holder.storage_key(),
        incarnation_id: fence.incarnation_id.clone(),
        cell_epoch: fence.cell_epoch,
        process_generation: 2,
    }
}

#[test]
fn liveness_is_judged_only_from_what_the_executor_states() {
    let (_, fence) = test_terminal_target("tests");
    let terminal = binding(&fence);
    let at =
        |epoch, generation, status| vec![cell_holding(&fence, "sess", epoch, generation, status)];
    let exited = |executor_lost| ResidentProcessStatus::Exited {
        exit_signal: None,
        finished_at_unix_ms: 1,
        exit_code: Some(101),
        restartable: true,
        executor_lost,
        evidence: None,
    };

    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 2, running_status()), true),
        TerminalLiveness::Alive
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 2, ResidentProcessStatus::Starting), true),
        TerminalLiveness::Alive
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 1, running_status()), true),
        TerminalLiveness::Unknown
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 3, running_status()), true),
        TerminalLiveness::Lost(ProcessLoss::GenerationSuperseded {
            executor: "bgsrv-ub".into(),
            from: 2,
            to: 3
        })
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 2, exited(false)), true),
        TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
            executor: "bgsrv-ub".into(),
            exit_code: Some(101)
        })
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(7, 2, exited(true)), true),
        TerminalLiveness::Unknown
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(8, 2, running_status()), true),
        TerminalLiveness::Lost(ProcessLoss::EpochAdvanced {
            executor: "bgsrv-ub".into(),
            from: 7,
            to: 8
        })
    );

    let mut absent = cell_holding(&fence, "other-terminal", 7, 2, running_status());
    assert_eq!(
        judge_terminal_process(&terminal, std::slice::from_ref(&absent), true),
        TerminalLiveness::Lost(ProcessLoss::ProcessAbsent {
            executor: "bgsrv-ub".into()
        })
    );
    absent.residency.as_mut().unwrap().incarnation_id = "replacement".into();
    assert_eq!(
        judge_terminal_process(&terminal, std::slice::from_ref(&absent), true),
        TerminalLiveness::Lost(ProcessLoss::EnvironmentReplaced {
            executor: "bgsrv-ub".into()
        })
    );

    assert_eq!(
        judge_terminal_process(&terminal, &[], true),
        TerminalLiveness::Unknown
    );
    assert_eq!(
        judge_terminal_process(&terminal, &[], false),
        TerminalLiveness::Lost(ProcessLoss::LeaseGone { executor: None })
    );
    assert_eq!(
        judge_terminal_process(&terminal, &at(6, 2, running_status()), true),
        TerminalLiveness::Unknown
    );

    let retired = |status| {
        let mut cell = cell_holding(&fence, "sess", 7, 2, status);
        cell.residency.as_mut().unwrap().retirement = Some("teardown unverified".into());
        vec![cell]
    };
    let retirement = TerminalLiveness::Lost(ProcessLoss::EnvironmentRetired {
        executor: "bgsrv-ub".into(),
        diagnostic: "teardown unverified".into(),
    });
    assert_eq!(
        judge_terminal_process(&terminal, &retired(running_status()), true),
        retirement
    );
    assert_eq!(
        judge_terminal_process(&terminal, &retired(exited(true)), true),
        retirement
    );
    assert_eq!(
        judge_terminal_process(&terminal, &retired(exited(false)), true),
        TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
            executor: "bgsrv-ub".into(),
            exit_code: Some(101)
        })
    );
    let TerminalLiveness::Lost(loss) = retirement else {
        unreachable!()
    };
    assert_eq!(
        loss.reason(),
        "process lost: executor bgsrv-ub retired this terminal's environment: \
         teardown unverified"
    );
}

#[test]
fn a_fresh_executor_answer_decides_a_suspicion() {
    let (_, fence) = test_terminal_target("tests");
    let terminal = binding(&fence);
    let suspected = ProcessLoss::ProcessAbsent {
        executor: "bgsrv-ub".into(),
    };
    let failed = |kind| ResidencyResult::Failed {
        kind,
        diagnostic: "x".into(),
        cell_outcome: None,
        contended: false,
    };

    let mut running = cell_holding(&fence, "sess", 7, 2, running_status());
    running.executor_id = String::new();
    running.executor_display_name = None;
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &suspected,
            &ResidencyResult::State {
                cell: running.clone()
            }
        ),
        None,
        "the executor still runs it"
    );
    running.occupancy.processes.clear();
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &suspected,
            &ResidencyResult::State { cell: running }
        ),
        Some(suspected.clone()),
        "a fresh cell without the process confirms it, named after the advertisement"
    );

    let advanced = ProcessLoss::EpochAdvanced {
        executor: "bgsrv-ub".into(),
        from: 7,
        to: 8,
    };
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &advanced,
            &failed(ResidencyFailureKind::StaleEpoch)
        ),
        Some(advanced.clone())
    );
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &suspected,
            &failed(ResidencyFailureKind::StaleEpoch)
        ),
        Some(ProcessLoss::EnvironmentReplaced {
            executor: "bgsrv-ub".into()
        })
    );
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &suspected,
            &failed(ResidencyFailureKind::NotFound)
        ),
        Some(ProcessLoss::LeaseGone {
            executor: Some("bgsrv-ub".into())
        })
    );
    for kind in [
        ResidencyFailureKind::Unavailable,
        ResidencyFailureKind::InvalidState,
        ResidencyFailureKind::Admission,
    ] {
        assert_eq!(
            confirm_suspected_loss(&terminal, &suspected, &failed(kind)),
            None
        );
    }

    let retired = ProcessLoss::EnvironmentRetired {
        executor: "bgsrv-ub".into(),
        diagnostic: "teardown unverified".into(),
    };
    for kind in [
        ResidencyFailureKind::InvalidState,
        ResidencyFailureKind::NotFound,
    ] {
        assert_eq!(
            confirm_suspected_loss(&terminal, &retired, &failed(kind)),
            Some(retired.clone())
        );
    }
    assert_eq!(
        confirm_suspected_loss(
            &terminal,
            &retired,
            &failed(ResidencyFailureKind::Unavailable)
        ),
        None
    );
}

#[test]
fn an_unroutable_loss_waits_for_two_fresh_snapshots_from_every_executor() {
    let receipts = |entries: &[(&str, u64, u64)]| {
        entries
            .iter()
            .map(|(executor, generation, received)| {
                (
                    executor.to_string(),
                    SnapshotReceipt {
                        generation: *generation,
                        received: *received,
                    },
                )
            })
            .collect::<std::collections::HashMap<_, _>>()
    };
    let mut watch = ProcessLossWatch::default();
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 10), ("b", 1, 4)])));
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 11), ("b", 1, 6)])));
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12), ("b", 2, 1)])));
    assert!(watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12), ("b", 2, 2)])));

    watch.clear("t");
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 12)])));
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[("a", 1, 13)])));
    assert!(!watch.unroutable_loss_confirmed("t", &receipts(&[])));
}
