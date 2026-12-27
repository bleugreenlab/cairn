use super::*;

#[test]
fn wait_for_round_trips_through_the_json_the_model_sends() {
    for wire in [
        serde_json::json!({"duration":"3m"}),
        serde_json::json!({"duration":25}),
        serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/tests","on":"exit"}),
        serde_json::json!({"kind":"terminal","ref":"cairn:~/terminal/dev","on":"output","phrase":"ready"}),
        serde_json::json!({"kind":"checks","ref":"cairn://p/cairn/3427/1/builder/checks","on":"settled"}),
        serde_json::json!({"kind":"checks","ref":"cairn:~/checks","on":"verdict","suite":"rust-tests"}),
        serde_json::json!({"kind":"batch","ref":"cairn:~/batches/3"}),
    ] {
        let parsed: WaitFor = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), wire);
    }
}

#[test]
fn cell_item_status_is_typed_from_the_wire() {
    use cairn_common::executor_protocol::{CommandStop, ProcessBatchItemOutcome};
    use cairn_common::read::RunItemEnd;
    let wire = |exit_code: Option<i32>, timed_out: bool| -> ProcessBatchItemOutcome {
        serde_json::from_value(serde_json::json!({
            "header": "cmd", "body": "", "succeeded": false, "suspended": false,
            "exitCode": exit_code, "timedOut": timed_out,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1,
        }))
        .unwrap()
    };

    let exited = ItemOutcome::from(wire(Some(1), false)).status();
    assert_eq!(exited.exit_code, Some(1));
    assert_eq!(exited.ended, RunItemEnd::Exited);
    assert!(!exited.succeeded);

    let timed_out = ItemOutcome::from(wire(None, true)).status();
    assert_eq!(timed_out.ended, RunItemEnd::TimedOut);

    let mut cancelled = wire(Some(143), false);
    cancelled.stop = Some(CommandStop::Cancelled);
    assert_eq!(
        ItemOutcome::from(cancelled).status().ended,
        RunItemEnd::Cancelled
    );
}

#[test]
fn cell_batch_outcome_conversion_preserves_tracked_modifications() {
    use cairn_common::executor_protocol::{ProcessBatchItemOutcome, TrackedModificationEvidence};

    let wire = ProcessBatchItemOutcome {
        teardown: None,
        header: "bun dev".into(),
        body: "listening".into(),
        succeeded: true,
        suspended: false,
        images: Vec::new(),
        exit_code: None,
        timed_out: true,
        started_at_unix_ms: 1,
        finished_at_unix_ms: 2,
        duration_ms: 1,
        peak_rss_bytes: None,
        cgroup_memory_peak_bytes: None,
        peak_process: None,
        cpu: None,
        granted_units: None,
        disk_delta_bytes: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: Some(TrackedModificationEvidence {
            paths: vec!["src/lib.rs".into()],
            files_changed: 1,
            lines_added: 2,
            lines_deleted: 1,
            index_restore_failure: None,
        }),
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        toolchain_fingerprint: None,
        stop: None,
        build_jobs: None,
        unrecorded_cache_checkpoint: None,
        profile_refusal: None,
        withheld_login_provider: None,
        build_job_processes: None,
        operator_environment: None,
    };

    let encoded = serde_json::to_string(&vec![wire]).unwrap();
    let decoded: Vec<ProcessBatchItemOutcome> = serde_json::from_str(&encoded).unwrap();
    let outcome = ItemOutcome::from(decoded.into_iter().next().unwrap());

    assert_eq!(outcome.header, "bun dev");
    assert!(outcome.succeeded);
    assert_eq!(
        outcome
            .tracked_modifications
            .expect("tracked modifications must survive the cell boundary")
            .paths,
        vec!["src/lib.rs".to_string()]
    );
}

#[test]
fn run_payload_deserializes_batch_shape() {
    let payload: RunPayload = serde_json::from_value(serde_json::json!({
        "commands": [
            { "command": "echo hi", "description": "greet" },
            { "target": "cairn://skills/ui/scripts/check.sh", "payload": { "args": ["--fast"] } }
        ],
        "sequential": true,
        "commit_msg": "done"
    }))
    .unwrap();
    assert_eq!(payload.commands.len(), 2);
    assert_eq!(payload.sequential, Some(true));
    assert_eq!(payload.commit_msg.as_deref(), Some("done"));
    assert_eq!(payload.commands[0].command.as_deref(), Some("echo hi"));
    assert_eq!(
        payload.commands[1].target.as_deref(),
        Some("cairn://skills/ui/scripts/check.sh")
    );
    assert_eq!(
        payload.commands[1].payload.as_ref().unwrap().args,
        vec!["--fast".to_string()]
    );
}
