use cairn_core::internal::orchestrator::pipe_floor::census::*;
use cairn_procmem::identity::StartKey;
use cairn_procmem::FdCensus;
use cairn_procmem::FdCensusRow;
use cairn_procmem::PipeEnd;
use cairn_procmem::ProcessIdentity;
use std::collections::HashSet;

fn row(pid: u32, parent: u32, name: &str, pipes: u32) -> FdCensusRow {
    FdCensusRow {
        pid,
        start: StartKey(pid as u64, 0),
        parent_pid: parent,
        comm: name.into(),
        path_basename: Some(name.into()),
        pipe_fds: pipes,
        total_fds: pipes + 3,
        pipes: Vec::new(),
    }
}

fn census(rows: Vec<FdCensusRow>) -> FdCensus {
    FdCensus {
        processes: rows,
        supported: true,
        ..FdCensus::default()
    }
}

#[test]
fn sessions_claim_their_trees_before_families_and_a_versioned_cli_is_found_by_its_leader() {
    let census = census(vec![
        row(1, 0, "launchd", 0),
        row(10, 1, "cairn-orch", 99),
        FdCensusRow {
            path_basename: None,
            ..row(20, 10, "2.1.3", 12)
        },
        row(21, 20, "node", 4),
        row(30, 10, "cairn-exec", 22),
        row(31, 30, "bash", 6),
        row(40, 1, "python3.12", 8),
    ]);
    let session = SessionProcess {
        run_id: "run".into(),
        job_id: Some("job".into()),
        session_id: Some("session".into()),
        family: backend_family(None),
        state: SessionState::Idle,
        leader: Some(ProcessIdentity {
            pid: 20,
            start_time: StartKey(20, 0),
        }),
    };
    let attribution = attribute(&census, &[session], 10);
    let family = |name: &str| {
        attribution
            .families
            .get(name)
            .map(|f| (f.processes, f.pipe_fds))
    };
    assert_eq!(family(RUNNER_FAMILY), Some((1, 99)));
    assert_eq!(family("claude-cli"), Some((2, 16)), "the CLI and its child");
    assert_eq!(family("node"), None, "the session's node child rolls up");
    assert_eq!(family("cairn-exec"), Some((1, 22)));
    assert_eq!(family("shell"), Some((1, 6)));
    assert_eq!(family("python"), Some((1, 8)));
    assert_eq!(attribution.sessions[0].pipe_fds, 16);
    assert_eq!(attribution.trees["run"].len(), 2);
    let summary = attribution.summary(AdmissionCounts::default());
    assert_eq!(summary.pipe_fds, 99 + 16 + 22 + 6 + 8);
    assert_eq!(summary.families[0].family, RUNNER_FAMILY);
}

#[test]
fn a_recycled_leader_pid_claims_nothing() {
    let census = census(vec![row(20, 1, "other", 5)]);
    let session = SessionProcess {
        run_id: "run".into(),
        job_id: None,
        session_id: None,
        family: "codex".into(),
        state: SessionState::Idle,
        leader: Some(ProcessIdentity {
            pid: 20,
            start_time: StartKey(1, 0),
        }),
    };
    let attribution = attribute(&census, &[session], 99);
    assert_eq!(attribution.sessions[0].processes, 0);
    assert_eq!(attribution.families["other"].pipe_fds, 5);
}

#[test]
fn the_delta_names_the_largest_moves_first() {
    let before = attribute(
        &census(vec![row(1, 0, "claude", 40), row(2, 0, "node", 10)]),
        &[],
        0,
    );
    let after = attribute(&census(vec![row(2, 0, "node", 12)]), &[], 0);
    let delta = family_delta(&before, &after);
    assert_eq!(
        delta,
        vec![
            FamilyDelta {
                family: "claude".into(),
                before: 40,
                after: 0,
                before_bytes: 0,
                after_bytes: 0,
            },
            FamilyDelta {
                family: "node".into(),
                before: 10,
                after: 12,
                before_bytes: 0,
                after_bytes: 0,
            },
        ]
    );
}

fn pipe(pair: u64, buffer_bytes: u32) -> PipeEnd {
    PipeEnd { pair, buffer_bytes }
}

#[test]
fn a_pipe_held_by_the_runner_and_a_session_counts_once_in_each() {
    let mut runner = row(10, 1, "cairn-orch", 2);
    runner.pipes = vec![pipe(7, 65_536), pipe(9, 16_384)];
    let mut cli = row(20, 10, "claude", 2);
    cli.pipes = vec![pipe(7, 65_536), pipe(8, 16_384)];
    let mut child = row(21, 20, "node", 1);
    child.pipes = vec![pipe(8, 16_384)];
    let mut other = row(40, 1, "clang", 1);
    other.pipes = vec![pipe(30, 65_536)];
    let census = FdCensus {
        pipe_buffers_measured: true,
        ..census(vec![runner, cli, child, other])
    };
    let session = SessionProcess {
        run_id: "run".into(),
        job_id: None,
        session_id: None,
        family: "claude-cli".into(),
        state: SessionState::Idle,
        leader: Some(ProcessIdentity {
            pid: 20,
            start_time: StartKey(20, 0),
        }),
    };
    let attribution = attribute(&census, &[session], 10);
    assert_eq!(attribution.sessions[0].pipe_buffer_bytes, 65_536 + 16_384);
    assert_eq!(attribution.session_pipe_weight("run"), 65_536 + 16_384);
    assert_eq!(
        attribution.cairn_pipe_weight(),
        65_536 + 16_384 + 16_384,
        "pairs 7, 8 and 9 once each; clang's is not Cairn's"
    );
    assert_eq!(
        attribution.families["claude-cli"].pipe_buffer_bytes,
        65_536 + 16_384
    );
    let summary = attribution.summary(AdmissionCounts::default());
    assert_eq!(summary.host_grown_pipes, 2, "pairs 7 and 30");
    assert_eq!(summary.pipe_buffer_bytes, 65_536 * 2 + 16_384 * 2);

    let unmeasured = FdCensus {
        pipe_buffers_measured: false,
        ..census.clone()
    };
    let session = SessionProcess {
        run_id: "run".into(),
        job_id: None,
        session_id: None,
        family: "claude-cli".into(),
        state: SessionState::Idle,
        leader: Some(ProcessIdentity {
            pid: 20,
            start_time: StartKey(20, 0),
        }),
    };
    let attribution = attribute(&unmeasured, &[session], 10);
    assert_eq!(attribution.cairn_pipe_weight(), 2 + 2 + 1);
    assert_eq!(attribution.session_pipe_weight("run"), 3);
}

#[test]
fn an_orphan_keeps_its_pipes_in_the_weight_as_a_survivor() {
    let mut runner = row(10, 1, "cairn-orch", 1);
    runner.pipes = vec![pipe(9, 16_384)];
    let mut orphan = row(21, 1, "node", 1);
    orphan.pipes = vec![pipe(8, 65_536)];
    let census = FdCensus {
        pipe_buffers_measured: true,
        ..census(vec![runner, orphan])
    };
    let attribution = attribute(&census, &[], 10);
    assert_eq!(attribution.cairn_pipe_weight(), 16_384);
    let survivors = HashSet::from([ProcessIdentity {
        pid: 21,
        start_time: StartKey(21, 0),
    }]);
    assert_eq!(attribution.weight_including(&survivors), 16_384 + 65_536);
    let gone = HashSet::from([ProcessIdentity {
        pid: 22,
        start_time: StartKey(22, 0),
    }]);
    assert_eq!(attribution.weight_including(&gone), 16_384);
    assert!(attribution.comparable());
    let partial = attribute(
        &FdCensus {
            partial: true,
            ..census
        },
        &[],
        10,
    );
    assert!(!partial.comparable());
}
