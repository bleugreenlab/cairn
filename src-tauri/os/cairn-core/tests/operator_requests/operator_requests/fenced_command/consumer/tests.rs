use async_trait::async_trait;
use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, CommandStop, CommandTeardown, ProcessSandboxMode,
    ProfileRefusal, SandboxDenialEvidence, ScratchSyncReport,
};
use cairn_common::requests::{ExecutorFloorWitness, FencedCommandAct};
use cairn_common::requests::{FencedCommandAcceptance, FencedCommandReport, RequestAttemptOutcome};
use cairn_core::internal::fleet::CoreFleetExt2 as _;
use cairn_core::internal::fleet::OperatorActFleetExt as _;
use cairn_core::operator_requests::fenced_command::consumer::*;
use cairn_core::operator_requests::fenced_command::OperatorAct;
use cairn_core::operator_requests::registry::ConsumerReport;
use serde_json::json;
use std::sync::Mutex;
use std::time::Duration;

fn accepted() -> FencedCommandAcceptance {
    FencedCommandAcceptance {
        act: FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "make install".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        },
        witness: ExecutorFloorWitness {
            connection_generation: 4,
            executor_build_id: "build-9".into(),
            boot_generation: "boot-1".into(),
            floor_fingerprint: "f".repeat(64),
            floor_measured_at_unix_ms: 1,
        },
        scratch_head: None,
    }
}

fn ran(exit_code: i32, device: &str, generation: u64) -> Observed {
    Observed::Ran {
        exit_code: Some(exit_code),
        timed_out: false,
        output: "done\n".into(),
        duration_ms: Some(1_200),
        device_id: device.into(),
        connection_generation: generation,
        environment: None,
        profile_refusal: None,
        sandbox_denials: Vec::new(),
        stopped: None,
        teardown: None,
        started_at_ms: Some(5_000),
        checkout: None,
    }
}

fn read(report: &ConsumerReport) -> FencedCommandReport {
    serde_json::from_value(report.document.clone()).unwrap()
}

const LOG_REFUSAL: &str = "log: Cannot run while sandboxed";

fn refused(exit_code: i32, timed_out: bool) -> Observed {
    Observed::Ran {
        exit_code: Some(exit_code),
        timed_out,
        output: format!("before\n{LOG_REFUSAL}\n"),
        duration_ms: Some(400),
        device_id: "device-1".into(),
        connection_generation: 4,
        environment: None,
        profile_refusal: Some(Box::new(ProfileRefusal {
            signature:
                cairn_common::executor_protocol::ProfileRefusalSignature::CannotRunWhileSandboxed,
            line: LOG_REFUSAL.into(),
            tool: None,
        })),
        sandbox_denials: Vec::new(),
        stopped: None,
        teardown: None,
        started_at_ms: Some(1_000),
        checkout: None,
    }
}

fn act_run(observed: Observed) -> ActRun {
    ActRun {
        observed,
        scratch_note: None,
        scratch_after: Ok(None),
    }
}

struct FakeRunner {
    runs: Mutex<std::collections::VecDeque<ActRun>>,
    recheck: Result<(), String>,
    events: Mutex<Vec<String>>,
    reports: Mutex<Vec<ConsumerReport>>,
}

#[async_trait]
impl ActRunner for FakeRunner {
    async fn run(&self, sandbox: ProcessSandboxMode, cell_attempt_id: &str) -> ActRun {
        self.events
            .lock()
            .unwrap()
            .push(format!("run {sandbox:?} {cell_attempt_id}"));
        self.runs
            .lock()
            .unwrap()
            .pop_front()
            .expect("no further run was expected")
    }

    async fn recheck_for_rerun(
        &self,
        scratch_after: Option<&ScratchAfterRun>,
    ) -> Result<(), String> {
        self.events.lock().unwrap().push(format!(
            "recheck {:?}",
            scratch_after.and_then(|head| head.identity.as_deref())
        ));
        self.recheck.clone()
    }

    async fn report(&self, report: ConsumerReport) {
        self.events.lock().unwrap().push("report".into());
        self.reports.lock().unwrap().push(report);
    }
}

async fn perform(
    accepted: &FencedCommandAcceptance,
    runs: Vec<ActRun>,
    recheck: Result<(), String>,
) -> (Vec<String>, ConsumerReport) {
    let runner = FakeRunner {
        runs: Mutex::new(runs.into()),
        recheck,
        events: Mutex::new(Vec::new()),
        reports: Mutex::new(Vec::new()),
    };
    perform_raw(accepted, "mac", "att", &runner).await;
    let events = runner.events.into_inner().unwrap();
    let mut reports = runner.reports.into_inner().unwrap();
    assert_eq!(reports.len(), 1, "{events:?}");
    assert_eq!(events.last().map(String::as_str), Some("report"));
    (events, reports.remove(0))
}

const FIRST: &str = "run CredentialFloor att";
const RERUN: &str = "run OperatorUnsandboxed att-unsandboxed";

#[tokio::test]
async fn a_refused_run_is_run_again_with_no_sandbox_and_reported_once_with_both() {
    let denial = SandboxDenialEvidence {
        denial: cairn_common::executor_protocol::SandboxDenial::Path(
            "/Users/op/.config/gh/hosts.yml".into(),
        ),
        operation: Some("file-read-data".into()),
        command: "log".into(),
        stream_id: "s:0".into(),
    };
    let mut first = refused(64, false);
    if let Observed::Ran {
        sandbox_denials, ..
    } = &mut first
    {
        sandbox_denials.push(denial.clone());
    }
    let (events, report) = perform(
        &accepted(),
        vec![act_run(first), act_run(ran(0, "device-1", 4))],
        Ok(()),
    )
    .await;
    assert_eq!(events, [FIRST, "recheck None", RERUN, "report"]);
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);
    let body = read(&report);
    assert_eq!(body.exit_code, Some(0));
    assert_eq!(body.sandbox, Some(ProcessSandboxMode::OperatorUnsandboxed));
    assert_eq!(body.cell_attempt_id, "att-unsandboxed");
    let first = body.sandbox_refusal.unwrap();
    assert_eq!(first.sandbox, ProcessSandboxMode::CredentialFloor);
    assert_eq!(first.exit_code, Some(64));
    assert_eq!(first.refusal.line, LOG_REFUSAL);
    assert_eq!(first.duration_ms, Some(400));
    assert!(first.output.contains(LOG_REFUSAL));
    assert_eq!(first.cell_attempt_id, "att");
    assert_eq!(first.sandbox_denials, [denial]);
    assert!(body.sandbox_denials.is_empty());
}

fn refused_with(line: &str, exit_code: i32) -> Observed {
    use cairn_common::executor_protocol::ProfileRefusalSignature as Signature;
    let mut observed = refused(exit_code, false);
    if let Observed::Ran {
        output,
        profile_refusal: Some(refusal),
        ..
    } = &mut observed
    {
        *output = format!("{line}\n");
        refusal.line = line.into();
        refusal.signature = if line.contains("/bin/ps") {
            Signature::SetuidExec
        } else if line.contains("sandbox_apply") {
            Signature::NestedSandboxApply
        } else {
            Signature::CannotRunWhileSandboxed
        };
    }
    observed
}

#[tokio::test]
async fn genuine_refusals_are_rerun_once_and_quoted_ones_never() {
    const APPLY: &str = "sandbox-exec: sandbox_apply: Operation not permitted";
    for (command, line, exit_code, reruns) in [
        ("log show --last 12h", LOG_REFUSAL, 64, true),
        (
            "make; ps -p \"$(cat pid)\" || st=1; exit $st",
            "/bin/bash: line 16: /bin/ps: Operation not permitted",
            1,
            true,
        ),
        (
            "/usr/bin/sandbox-exec -p '(version 1)(allow default)' /usr/bin/true && make",
            APPLY,
            71,
            true,
        ),
        (
            "/opt/homebrew/bin/brew install opencv pkgconf",
            APPLY,
            1,
            true,
        ),
        (
            "bun run test:rust",
            r#"uncaught Error: lost its exit status: {"text":"sandbox-exec: sandbox_apply: Operation not permitted"}"#,
            100,
            false,
        ),
        (
            "bun run test:rust",
            r#"wait.rs:1137: "line": "log: Cannot run while sandboxed"},"#,
            101,
            false,
        ),
        ("cat captured.log; exit 1", LOG_REFUSAL, 1, false),
    ] {
        let mut accepted = accepted();
        accepted.act.command = command.into();
        let mut runs = vec![act_run(refused_with(line, exit_code))];
        if reruns {
            runs.push(act_run(ran(0, "device-1", 4)));
        }
        let (events, report) = perform(&accepted, runs, Ok(())).await;
        let body = read(&report);
        if reruns {
            assert_eq!(
                events,
                [FIRST, "recheck None", RERUN, "report"],
                "{command}"
            );
            assert_eq!(body.sandbox_refusal.unwrap().refusal.line, line);
        } else {
            assert_eq!(events, [FIRST, "report"], "{command}");
            assert_eq!(body.exit_code, Some(exit_code));
            assert!(body.sandbox_refusal.is_none());
            assert!(!body.detail.unwrap_or_default().contains("rerun"));
        }
    }
}

#[tokio::test]
async fn a_rerun_that_is_refused_again_is_not_run_a_third_time() {
    let (events, report) = perform(
        &accepted(),
        vec![act_run(refused(64, false)), act_run(refused(64, false))],
        Ok(()),
    )
    .await;
    assert_eq!(events, [FIRST, "recheck None", RERUN, "report"]);
    let body = read(&report);
    assert_eq!(body.exit_code, Some(64));
    assert!(body.sandbox_refusal.is_some());
}

#[tokio::test]
async fn only_a_refused_nonzero_exit_is_run_again() {
    let mut no_exit_code = refused(64, false);
    if let Observed::Ran { exit_code, .. } = &mut no_exit_code {
        *exit_code = None;
    }
    for (observed, note) in [
        (ran(2, "device-1", 4), None),
        (refused(0, false), Some("exited 0, so it was not rerun")),
        (refused(124, true), Some("timed out, so it was not rerun")),
        (no_exit_code, None),
        (Observed::NotRun("no executor".into()), None),
        (Observed::Unknown("lost".into()), None),
    ] {
        let (events, report) = perform(&accepted(), vec![act_run(observed)], Ok(())).await;
        assert_eq!(events, [FIRST, "report"]);
        let body = read(&report);
        assert!(body.sandbox_refusal.is_none());
        match note {
            Some(note) => {
                let detail = body.detail.unwrap();
                assert!(detail.contains(note), "{detail}");
                assert!(detail.contains("sandbox:\"none\""), "{detail}");
            }
            None => assert!(!body.detail.unwrap_or_default().contains("rerun")),
        }
    }
}

#[tokio::test]
async fn an_act_its_executor_stopped_is_inconclusive_with_teardown_evidence() {
    use cairn_common::executor_protocol::TeardownSignal;
    let cause = CommandStop::ExecutorStopping {
        reason: "Cairn's runner is stopping or restarting".into(),
    };
    let teardown = CommandTeardown {
        at_unix_ms: 1_797_050_032_000,
        grace_ms: 2_000,
        signals: vec![TeardownSignal::Term, TeardownSignal::Kill],
        exited_within_grace: false,
        tree_confirmed_gone: true,
    };
    let item = json!([{
        "header": "fenced_command", "body": "flashing bench image\n", "succeeded": false,
        "suspended": false, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 98_000,
        "stop": {"cause": "executorStopping", "reason": "Cairn's runner is stopping or restarting"},
        "teardown": teardown,
    }]);
    let read_back = act_item(Some(1), false, &item.to_string());
    assert_eq!(read_back.stopped, Some(cause.clone()));
    assert_eq!(read_back.teardown, Some(teardown.clone()));

    let mut stopped = ran(143, "device-1", 4);
    if let Observed::Ran {
        stopped: s,
        teardown: t,
        output,
        duration_ms,
        exit_code,
        ..
    } = &mut stopped
    {
        *s = Some(Box::new(cause));
        *t = Some(Box::new(teardown));
        *output = "flashing bench image\n".into();
        *duration_ms = Some(98_000);
        *exit_code = None;
    }
    let (_, report) = perform(&accepted(), vec![act_run(stopped)], Ok(())).await;
    assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
    let body = read(&report);
    assert!(body.ran);
    assert!(body.stopped.is_some() && body.teardown.is_some());
    assert_eq!(body.output, "flashing bench image\n");
    let text = cairn_core::operator_requests::wait::render_fenced_command(
        "cairn://requests/229",
        &body,
        &report.outcome,
        cairn_core::operator_requests::wait::FencedCommandOutput::Window,
    );
    assert!(
            text.starts_with("Operator request cairn://requests/229: the act ran and Cairn stopped the command at 04:33:52Z after 98.0 s, because its executor was stopping (Cairn's runner is stopping or restarting)."),
            "{text}"
        );
    assert!(
            text.contains("Stopped with: SIGTERM, then SIGKILL after the 2 s grace, so the command's exit handlers may not have finished; process tree confirmed gone"),
            "{text}"
        );
    assert!(text.contains("flashing bench image"), "{text}");
    assert!(
        !text.contains("whether the command ran is unknown"),
        "{text}"
    );
    assert!(
        text.contains("Whether the command took effect is unknown"),
        "{text}"
    );
}

#[tokio::test]
async fn an_act_filed_with_no_sandbox_runs_once_with_none() {
    let mut unsandboxed = accepted();
    unsandboxed.act.sandbox = Some(cairn_common::requests::FencedCommandSandbox::Unsandboxed);
    let (events, report) = perform(&unsandboxed, vec![act_run(refused(64, false))], Ok(())).await;
    assert_eq!(events, ["run OperatorUnsandboxed att", "report"]);
    let body = read(&report);
    assert_eq!(body.sandbox, Some(ProcessSandboxMode::OperatorUnsandboxed));
    assert!(body.sandbox_refusal.is_none());
}

#[tokio::test]
async fn a_failed_recheck_or_a_moved_scratch_leaves_one_run_and_says_why() {
    let mut wrote = act_run(refused(64, false));
    wrote.scratch_after = Ok(Some(ScratchAfterRun {
        scratch_id: "scratch".into(),
        identity: Some("h2".into()),
        sequence: Some(2),
    }));
    let (events, report) = perform(
        &accepted(),
        vec![wrote],
        Err("the requesting node's $TMPDIR changed after the first run".into()),
    )
    .await;
    assert_eq!(events, [FIRST, "recheck Some(\"h2\")", "report"]);
    let detail = read(&report).detail.unwrap();
    assert!(
        detail.contains(
            "did not run it again with no sandbox: the requesting node's $TMPDIR changed"
        ),
        "{detail}"
    );
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);

    let mut unapplied = act_run(refused(64, false));
    unapplied.scratch_after = Err("the first run's $TMPDIR write-back did not apply".into());
    let (events, report) = perform(&accepted(), vec![unapplied], Ok(())).await;
    assert_eq!(events, [FIRST, "report"]);
    assert!(read(&report)
        .detail
        .unwrap()
        .contains("write-back did not apply"));
}

#[test]
fn a_pinned_run_allows_a_rerun_only_on_the_accepted_scratch_plus_its_own_changes() {
    use cairn_common::executor_protocol::{
        ScratchAcceptedSnapshotSelector, ScratchConflict, ScratchExecutionTree, ScratchPath,
        ScratchWriteBackOutcome, ScratchWriteBackReport,
    };
    use cairn_core::internal::node_scratch::owner::NodeScratch;

    let live = NodeScratch {
        id: "scratch".into(),
        project_id: "project".into(),
        owner_uri: "cairn://p/p/1/1/builder".into(),
        thread_id: None,
        issue_id: None,
        head_commit: None,
        manifest_digest: Some("moved".into()),
        head_bytes: 0,
        head_seq: 5,
        written_bytes: 0,
        head_executor_id: None,
        closed_at: None,
    };
    let mut pinned = live.grant(1);
    pinned.require_exact_head = true;
    pinned.manifest_digest = Some("accepted".into());
    pinned.head_seq = 4;
    pinned.accepted_snapshot = Some(ScratchAcceptedSnapshotSelector {
        attempt_id: "att".into(),
        claim_id: "claim".into(),
    });
    let report = |tree, applied: Option<u64>, conflicts: Vec<ScratchConflict>| ScratchSyncReport {
        execution_tree: tree,
        applied_head_seq: applied,
        write_back: applied.map(|_| ScratchWriteBackReport {
            bytes: 1,
            ms: 1,
            outcome: ScratchWriteBackOutcome::Applied {
                head: "written".into(),
                conflicts,
            },
        }),
        ..ScratchSyncReport::default()
    };
    let shared = Some(ScratchExecutionTree::Shared);
    let after = |identity: &str, sequence| {
        Ok(Some(ScratchAfterRun {
            scratch_id: "scratch".into(),
            identity: Some(identity.into()),
            sequence: Some(sequence),
        }))
    };
    let run = |report: &ScratchSyncReport| scratch_after_run(&live, &pinned, Some(report));
    assert_eq!(run(&report(shared, None, vec![])), after("accepted", 4));
    assert_eq!(run(&report(shared, Some(5), vec![])), after("written", 5));

    let conflict = ScratchConflict {
        path: ScratchPath(b"a".to_vec()),
        written_as: ScratchPath(b"a.conflict".to_vec()),
    };
    let private = Some(ScratchExecutionTree::Private);
    for (report, why) in [
        (report(private, None, vec![]), "private copy"),
        (report(private, Some(5), vec![]), "private copy"),
        (report(None, None, vec![]), "did not report which"),
        (report(shared, Some(6), vec![]), "another writer"),
        (report(shared, Some(5), vec![conflict]), "another writer"),
    ] {
        let refused = run(&report).unwrap_err();
        assert!(refused.contains(why), "{refused}");
    }
    assert!(scratch_after_run(&live, &pinned, None).is_err());

    let unpinned = live.grant(1);
    assert_eq!(scratch_after_run(&live, &unpinned, None), after("moved", 5));
    assert_eq!(
        scratch_after_run(&live, &unpinned, Some(&report(None, Some(7), vec![]))),
        after("written", 7)
    );
}

#[tokio::test]
async fn a_rerun_that_did_not_start_or_was_lost_reports_the_first_run() {
    let (_, report) = perform(
        &accepted(),
        vec![
            act_run(refused(64, false)),
            act_run(Observed::NotRun("executor offline".into())),
        ],
        Ok(()),
    )
    .await;
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);
    let body = read(&report);
    assert_eq!(body.exit_code, Some(64));
    assert_eq!(body.sandbox, Some(ProcessSandboxMode::CredentialFloor));
    assert!(body
        .detail
        .unwrap()
        .contains("did not start: executor offline"));

    let (_, report) = perform(
        &accepted(),
        vec![
            act_run(refused(64, false)),
            act_run(Observed::Unknown("the cell was cancelled".into())),
        ],
        Ok(()),
    )
    .await;
    assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
}

#[test]
fn a_command_that_ran_is_performed_whatever_it_exited() {
    for code in [0, 2] {
        let report = report_for(ran(code, "device-1", 4), &accepted(), "mac", "att", None);
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert!(report.settled);
        let body = read(&report);
        assert!(body.ran);
        assert_eq!(body.exit_code, Some(code));
        assert_eq!(body.cell_request_id, "fenced_command:att");
        assert_eq!(body.cell_attempt_id, "att");
        let executor = body.executor.unwrap();
        assert_eq!(executor.name, "mac");
        assert_eq!(executor.executor_build_id, "build-9");
        assert_eq!(executor.connection_generation, 4);
        assert_eq!(body.detail, None);
    }
}

#[test]
fn the_report_carries_the_sandbox_denials_the_item_recorded() {
    let output = json!([{
        "header": "fenced_command", "body": "cat: ~/.ssh/id_ed25519: Operation not permitted",
        "succeeded": false, "suspended": false, "exitCode": 1, "timedOut": false,
        "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
        "sandboxDenials": [{
            "denial": {"scope": "path", "path": "/Users/op/.ssh/id_ed25519"},
            "operation": "file-read-data", "command": "cat", "streamId": "s:0"
        }]
    }])
    .to_string();
    let mut metadata = cairn_core::internal::fleet::open_test_fleet().execution_meta_for_test();
    metadata.executor_device_id = "device-1".into();
    metadata.executor_connection_generation = 4;
    let outcome = CellOutcome::Completed {
        request_id: "fenced_command:att".into(),
        attempt_id: "att".into(),
        exit_code: Some(1),
        output,
        timed_out: false,
        metadata,
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    let report = report_for(observe(&outcome), &accepted(), "mac", "att", None);
    let denials = read(&report).sandbox_denials;
    assert_eq!(denials.len(), 1, "{:?}", report.document);
    assert_eq!(
        denials[0].describe(),
        "Sandbox denied: file-read-data on /Users/op/.ssh/id_ed25519"
    );

    let clean = report_for(ran(0, "device-1", 4), &accepted(), "mac", "att", None);
    assert!(
        clean.document.get("sandboxDenials").is_none(),
        "{}",
        clean.document
    );
}

fn unclean_checkout(mut observed: Observed, why: &str) -> Observed {
    if let Observed::Ran { checkout, .. } = &mut observed {
        *checkout = Some(Box::new(
            cairn_common::executor_protocol::CheckoutSettlement {
                cleanup_failure: Some(why.into()),
                ..Default::default()
            },
        ));
    }
    observed
}

#[test]
fn a_failed_checkout_cleanup_is_reported_without_failing_the_command() {
    let mut metadata = cairn_core::internal::fleet::open_test_fleet().execution_meta_for_test();
    metadata.executor_device_id = "device-1".into();
    metadata.executor_connection_generation = 4;
    metadata.checkout_settlement = Some(cairn_common::executor_protocol::CheckoutSettlement {
        cleanup_failure: Some("device busy".into()),
        ..Default::default()
    });
    let outcome = CellOutcome::Completed {
        request_id: "fenced_command:att".into(),
        attempt_id: "att".into(),
        exit_code: Some(0),
        output: "installed\n".into(),
        timed_out: false,
        metadata,
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    };
    let report = report_for(observe(&outcome), &accepted(), "mac", "att", None);
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);
    let body = read(&report);
    assert_eq!(body.exit_code, Some(0));
    assert_eq!(body.output, "installed\n");
    assert_eq!(body.detail, None);
    assert_eq!(body.checkout_notes.len(), 1);
    assert_eq!(
        body.checkout_notes[0].text,
        "Checkout cleanup failed: device busy"
    );

    let clean = report_for(ran(0, "device-1", 4), &accepted(), "mac", "att", None);
    assert!(clean.document.get("checkoutNotes").is_none());
}

#[tokio::test]
async fn a_rerun_keeps_the_first_runs_failed_cleanup() {
    let (events, report) = perform(
        &accepted(),
        vec![
            act_run(unclean_checkout(refused(64, false), "first busy")),
            act_run(unclean_checkout(ran(0, "device-1", 4), "second busy")),
        ],
        Ok(()),
    )
    .await;
    assert_eq!(events, [FIRST, "recheck None", RERUN, "report"]);
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);
    let texts: Vec<_> = read(&report)
        .checkout_notes
        .into_iter()
        .map(|note| (note.earlier_run, note.text))
        .collect();
    assert_eq!(
        texts,
        [
            (
                true,
                "First run: Checkout cleanup failed: first busy".to_string()
            ),
            (false, "Checkout cleanup failed: second busy".to_string())
        ]
    );
}

#[test]
fn a_reconnect_is_recorded_and_another_device_is_never_claimed_as_success() {
    let reconnected = report_for(ran(0, "device-1", 5), &accepted(), "mac", "att", None);
    assert_eq!(reconnected.outcome, RequestAttemptOutcome::Done);
    assert!(read(&reconnected)
        .detail
        .unwrap()
        .contains("generation 4 to 5"));

    let elsewhere = report_for(ran(0, "device-2", 4), &accepted(), "mac", "att", None);
    assert_eq!(elsewhere.outcome, RequestAttemptOutcome::Inconclusive);
    assert!(read(&elsewhere).detail.unwrap().contains("device-2"));
}

#[test]
fn no_process_is_a_pre_effect_failure_and_an_unknown_one_is_inconclusive() {
    let refused = report_for(
        Observed::NotRun("no executor".into()),
        &accepted(),
        "mac",
        "att",
        None,
    );
    assert_eq!(refused.outcome, RequestAttemptOutcome::Failed);
    assert!(!read(&refused).ran);

    let lost = lost_report(&accepted(), "att");
    assert_eq!(lost.outcome, RequestAttemptOutcome::Inconclusive);
    assert!(lost.settled);
    let partial = inconclusive_report(
        &accepted(),
        "mac",
        "att",
        "executor mac's ordered account omits the cell".into(),
        "iteration 4 finished\n".into(),
    );
    assert_eq!(partial.outcome, RequestAttemptOutcome::Inconclusive);
    assert_eq!(read(&partial).output, "iteration 4 finished\n");
    assert!(read(&partial).detail.unwrap().contains("ordered account"));
}

#[test]
fn fenced_storage_stop_explains_writes_but_leaves_command_effects_inconclusive() {
    use cairn_common::executor_protocol::{StorageFailureKind, StorageFailureStage};

    let evidence = serde_json::from_value(json!({
        "stage": "runtimeGuard",
        "kind": "runtimeFloor",
        "volumeId": "home-device",
        "sampledRoot": "/volume/sample",
        "freeBytes": 80,
        "thresholdBytes": 100,
        "attribution": "writeActivity",
        "writeWindow": {"bytes": 1000, "intervalMs": 5000},
        "survivors": [],
        "unobservableDescendants": true
    }))
    .unwrap();
    let outcome = CellOutcome::StorageFailure {
        request_id: "r".into(),
        attempt_id: "a".into(),
        stage: StorageFailureStage::RuntimeGuard,
        kind: StorageFailureKind::RuntimeFloor,
        diagnostic: "internal diagnostic".into(),
        slot_retired: true,
        evidence: Some(evidence),
    };
    let report = report_for(observe(&outcome), &accepted(), "mac", "att", None);
    assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
    let detail = read(&report).detail.unwrap();
    assert!(detail.contains("1000 bytes of writes by the workload over 5000 ms"));
    assert!(detail.contains("write destination is unknown"));
    assert!(detail.contains("Check for partial effects before retrying"));
    assert!(!detail.contains("internal diagnostic"));
}

#[test]
fn an_unavailable_cell_is_nothing_ran_only_when_its_reason_rules_out_a_start() {
    use cairn_common::executor_protocol::ClaimedAttemptAccount;
    let unavailable = |reason| CellOutcome::Unavailable {
        reason,
        diagnostic: "executor says".into(),
    };
    for (reason, says) in [
        (
            CellUnavailableReason::BuildVolumeLost {
                path: "/Volumes/Builds/cairn-executor".into(),
            },
            "the command started",
        ),
        (
            CellUnavailableReason::ClaimedAttemptSilent {
                executor_name: "mac".into(),
                quiet_ms: 600_000,
                last_progress: Some(ClaimedAttemptAccount::Executing),
                final_account: ClaimedAttemptAccount::LinkDown,
            },
            "whether it ran is unknown",
        ),
    ] {
        let observed = observe(&unavailable(reason));
        assert!(matches!(observed, Observed::Unknown(_)), "{observed:?}");
        let report = report_for(observed, &accepted(), "mac", "att", None);
        assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
        let detail = read(&report).detail.unwrap();
        assert!(detail.contains(says), "{detail}");
        assert!(!detail.contains("nothing ran"), "{detail}");
    }

    let absent = observe(&unavailable(CellUnavailableReason::BuildVolumeAbsent {
        path: "/Volumes/Builds/cairn-executor".into(),
    }));
    assert!(matches!(absent, Observed::NotRun(_)), "{absent:?}");
    let report = report_for(absent, &accepted(), "mac", "att", None);
    assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
    assert!(read(&report).detail.unwrap().starts_with("nothing ran: "));
}

#[test]
fn a_lands_run_seals_only_after_a_clean_exit_on_the_accepted_device() {
    assert_eq!(unclean(&ran(0, "device-1", 4), "device-1"), None);
    assert_eq!(unclean(&ran(0, "", 4), "device-1"), None);
    assert!(matches!(
        unclean(&ran(1, "device-1", 4), "device-1"),
        Some(LandsEnd::Failed(why)) if why.contains("exited 1")
    ));
    let mut timed_out = ran(0, "device-1", 4);
    if let Observed::Ran { timed_out, .. } = &mut timed_out {
        *timed_out = true;
    }
    assert!(matches!(
        unclean(&timed_out, "device-1"),
        Some(LandsEnd::Failed(why)) if why.contains("timed out")
    ));
    assert!(matches!(
        unclean(&ran(0, "device-2", 4), "device-1"),
        Some(LandsEnd::Inconclusive(_))
    ));
    assert!(matches!(
        unclean(&Observed::Unknown("lost".into()), "device-1"),
        Some(LandsEnd::Inconclusive(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn a_lands_run_whose_link_closes_after_its_grant_is_never_nothing_ran() {
    let mut accepted = accepted();
    accepted.act.declaration = Some(cairn_common::requests::DeclaredAct {
        name: "bump-lock".into(),
        label: "Bump the lockfile".into(),
        consequence: "commits Cargo.lock to main".into(),
        params: Vec::new(),
        defined_by_commit: "d".repeat(40),
        declaration_digest: "e".repeat(64),
        lands: Some(cairn_common::requests::DeclaredLands {
            paths: vec!["Cargo.lock".into()],
            message: "Bump Cargo.lock".into(),
        }),
        then: None,
        action: None,
    });
    assert!(lands(&accepted.act));
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    let cell = |attempt: &str, cell: &str| {
        let act = OperatorAct::for_test_cell(accepted.act.clone(), &receipt_id(attempt), cell);
        fleet.register_operator_act(
            act.cell_request_id(),
            act.cell_attempt_id(),
            &act.act().executor_id,
        );
        (receipt_id(attempt), cell.to_string())
    };
    let channel_closed = || CellOutcome::Unavailable {
        reason: CellUnavailableReason::ExecutorUnavailable,
        diagnostic: "executor exec-1 (generation 4): result channel closed".into(),
    };
    let settle = |outcome: &CellOutcome, attempt: &str| {
        let observed = observe(outcome);
        let end = unclean(&observed, &accepted.act.device_id).unwrap();
        let outcome = LandsOutcome {
            observed: Some(observed),
            runs: 1,
            end,
            notes: Vec::new(),
            earlier_checkout_notes: Vec::new(),
        };
        lands_report(&outcome, &accepted, "mac", attempt).unwrap()
    };

    let refused = cell("refused", "refused");
    let report = settle(
        &fleet
            .await_operator_act_cell(&refused, channel_closed())
            .await,
        "refused",
    );
    assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
    assert!(read(&report).detail.unwrap().contains("nothing ran: "));
    fleet.finish_operator_act("refused");

    let first = cell("att", "att");
    fleet.operator_act_granted(&first, 4);
    let second = cell("att", "att-run2");
    fleet.operator_act_granted(&second, 4);
    let adopted = fleet.await_operator_act_cell(&second, channel_closed());
    tokio::pin!(adopted);
    assert!(futures_util::poll!(adopted.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert!(futures_util::poll!(adopted.as_mut()).is_pending());
    fleet.operator_machine_lost("exec-1", "executor exec-1 was removed by the operator");
    let report = settle(&adopted.await, "att");
    assert_eq!(report.outcome, RequestAttemptOutcome::Inconclusive);
    let detail = read(&report).detail.unwrap();
    assert!(detail.contains("removed by the operator"), "{detail}");
    assert!(!detail.contains("nothing ran"), "{detail}");
    assert!(fleet.operator_act_state("att").is_some());
    fleet.finish_operator_act("att");
    assert!(fleet.operator_act_state("att").is_none());
}

#[test]
fn a_lands_report_carries_the_landed_commit_and_only_then() {
    let landed = LandsOutcome {
        observed: Some(ran(0, "device-1", 4)),
        runs: 2,
        end: LandsEnd::Landed {
            commit: "c".repeat(40),
            sealed: Some("c".repeat(40)),
            base: Some("b".repeat(40)),
        },
        notes: Vec::new(),
        earlier_checkout_notes: Vec::new(),
    };
    let report = lands_report(&landed, &accepted(), "mac", "att").unwrap();
    assert_eq!(report.outcome, RequestAttemptOutcome::Done);
    assert_eq!(report.built_commit, Some("c".repeat(40)));
    let body = read(&report);
    assert_eq!(body.landed_commit, Some("c".repeat(40)));
    assert_eq!(body.base, Some("b".repeat(40)));
    assert!(body.ran);
    assert!(body.detail.unwrap().contains("ran 2 times"));

    let failed = LandsOutcome {
        end: LandsEnd::Failed("the command exited 1; nothing lands".into()),
        runs: 1,
        ..landed.clone()
    };
    let report = lands_report(&failed, &accepted(), "mac", "att").unwrap();
    assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
    assert_eq!(report.built_commit, None);
    assert_eq!(read(&report).landed_commit, None);

    let kept = LandsOutcome {
        end: LandsEnd::LeftClaimed("unsettled".into()),
        ..landed
    };
    assert!(lands_report(&kept, &accepted(), "mac", "att").is_none());
}

#[test]
fn scratch_contention_stays_typed_in_raw_and_landing_reports() {
    use cairn_common::executor_protocol::{CellUnavailableReason, HeldScratchFailure};
    use cairn_common::requests::HeldRunInputFailure;

    let diagnostic = "stop or close terminal/REPL terminal/vectors";
    let observed = observe(&CellOutcome::Unavailable {
        reason: CellUnavailableReason::HeldScratchInput {
            failure: HeldScratchFailure::InUse,
            blockers: Vec::new(),
        },
        diagnostic: diagnostic.into(),
    });
    let accepted = accepted();
    let landing = LandsOutcome {
        end: unclean(&observed, &accepted.act.device_id).unwrap(),
        observed: Some(observed.clone()),
        runs: 1,
        notes: Vec::new(),
        earlier_checkout_notes: Vec::new(),
    };
    for report in [
        report_for(observed, &accepted, "studio", "att", None),
        lands_report(&landing, &accepted, "studio", "att").unwrap(),
    ] {
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert!(report.settled);
        assert!(report.built_commit.is_none());
        let body = read(&report);
        assert!(!body.ran);
        assert_eq!(body.not_run_reason, Some(HeldRunInputFailure::ScratchInUse));
        let detail = body.detail.unwrap();
        assert!(detail.contains("studio") && detail.contains(diagnostic));
    }
}

#[test]
fn only_a_scratch_refusal_with_blockers_waits_on_the_agent() {
    use cairn_common::executor_protocol::CellUnavailableReason;
    use cairn_common::requests::HeldRunInputFailure;

    let refused = |wire: serde_json::Value| {
        let reason: CellUnavailableReason = serde_json::from_value(wire).unwrap();
        let observed = observe(&CellOutcome::Unavailable {
            reason,
            diagnostic: "sync or undo the changes to `notes.md`".into(),
        });
        read(&report_for(observed, &accepted(), "studio", "att", None))
    };
    let blocked = refused(json!({"heldScratchInput": {
        "failure": "temporary", "blockers": ["sync or undo the changes to `notes.md`"]
    }}));
    assert_eq!(
        blocked.not_run_reason,
        Some(HeldRunInputFailure::ScratchBlocked)
    );
    let detail = blocked.detail.unwrap();
    assert!(detail.contains("studio") && detail.contains("`notes.md`"));
    let older = refused(json!({"heldScratchInput": {"failure": "temporary"}}));
    assert_eq!(
        older.not_run_reason,
        Some(HeldRunInputFailure::TemporarySyncFailure)
    );
}

#[test]
fn a_result_names_the_unsynced_entries_the_command_could_read() {
    let older: ScratchSyncReport = serde_json::from_value(json!({"bytes": 0})).unwrap();
    assert_eq!(unsynced_note(&older), None);
    let report = ScratchSyncReport {
        unsynced_at_start: (0..10).map(|index| format!("clone-{index}/")).collect(),
        ..ScratchSyncReport::default()
    };
    let note = unsynced_note(&report).unwrap();
    assert!(
        note.contains("`clone-0/`") && note.ends_with("`clone-7/` and 2 more"),
        "{note}"
    );
}

#[test]
fn only_pre_admission_disk_refusal_proves_the_command_did_not_run() {
    use cairn_common::executor_protocol::{StorageFailureKind, StorageFailureStage};
    let failure = |stage| CellOutcome::StorageFailure {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        stage,
        kind: StorageFailureKind::RuntimeFloor,
        diagnostic: "could not reserve disk for private accepted scratch".into(),
        slot_retired: false,
        evidence: None,
    };
    assert!(matches!(
        observe(&failure(StorageFailureStage::PreAdmissionPressure)),
        Observed::NotRun(detail) if detail.contains("reserve disk")
    ));
    assert!(matches!(
        observe(&failure(StorageFailureStage::RuntimeGuard)),
        Observed::Unknown(_)
    ));
}

#[test]
fn scratch_result_distinguishes_visible_and_omitted_local_entries() {
    use cairn_common::executor_protocol::ScratchExecutionTree;
    let mut report = ScratchSyncReport {
        execution_tree: Some(ScratchExecutionTree::Shared),
        unsynced_at_start: vec!["node_modules/".into()],
        ..ScratchSyncReport::default()
    };
    let shared = unsynced_note(&report).unwrap();
    assert!(shared.contains("shared scratch") && shared.contains("could read"));
    report.execution_tree = Some(ScratchExecutionTree::Private);
    let private = unsynced_note(&report).unwrap();
    assert!(private.contains("private scratch") && private.contains("did not see"));
    assert!(private.contains("`node_modules/`"));
    report.unsynced_at_start.clear();
    assert!(unsynced_note(&report).unwrap().contains("private scratch"));
}

#[test]
fn the_output_keeps_its_head_and_tail_within_the_stored_cap() {
    let line = format!("{}é\n", "x".repeat(99));
    let long = format!("FIRST\n{}END\n", line.repeat(4_000));
    let stored = stored_output(&long);
    assert!(stored.starts_with("FIRST\n"));
    assert!(stored.ends_with("END\n"));
    assert!(stored.len() <= STORED_OUTPUT_BYTES + 40, "{}", stored.len());
    assert!(stored.contains(" bytes omitted]\n"));
    assert!(stored
        .lines()
        .all(|line| !line.starts_with('x') || line.len() == 101));
    assert_eq!(stored_output("short"), "short");
}

#[test]
fn the_report_reads_the_act_item_not_the_batch_json() {
    let item = json!([{
        "header": "fenced_command", "body": "stdout line\n\nstderr:\nwarn\n\nExit code: 3",
        "succeeded": false, "suspended": false, "exitCode": 3, "timedOut": false,
        "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
        "operatorEnvironment": {"source": "login shell /bin/zsh", "names": ["PATH", "SHELL"]}
    }])
    .to_string();
    let read = act_item(Some(1), false, &item);
    assert_eq!(read.exit_code, Some(3));
    assert!(!read.timed_out);
    assert!(read.output.starts_with("stdout line"), "{}", read.output);
    assert_eq!(read.environment.unwrap().names, ["PATH", "SHELL"]);
    assert_eq!(read.profile_refusal, None);
    assert_eq!(
        act_item(Some(0), false, "plain"),
        ActItem {
            exit_code: Some(0),
            timed_out: false,
            output: "plain".into(),
            environment: None,
            profile_refusal: None,
            sandbox_denials: Vec::new(),
            stopped: None,
            teardown: None,
            started_at_ms: None,
        }
    );
    let refusing = json!([{
            "header": "fenced_command", "body": "log: Cannot run while sandboxed",
            "succeeded": false, "suspended": false, "exitCode": 64, "timedOut": false,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
            "profileRefusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"}
        }])
        .to_string();
    assert_eq!(
        act_item(Some(1), false, &refusing)
            .profile_refusal
            .unwrap()
            .signature,
        cairn_common::executor_protocol::ProfileRefusalSignature::CannotRunWhileSandboxed
    );
}
