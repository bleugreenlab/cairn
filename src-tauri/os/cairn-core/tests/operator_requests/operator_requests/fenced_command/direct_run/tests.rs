use cairn_core::operator_requests::fenced_command::direct_run::*;
use cairn_core::operator_requests::fenced_command::RunPosture;
use serde_json::json;

#[test]
fn a_cwd_becomes_the_run_commands_first_line() {
    assert_eq!(run_command("make", ""), "make");
    assert_eq!(run_command("make", "web"), "cd web || exit\nmake");
    assert_eq!(
        run_command("make", "my dir/x"),
        "cd 'my dir/x' || exit\nmake"
    );
}

#[test]
fn the_run_payload_carries_the_timeout_and_executor_and_no_commit() {
    assert_eq!(
        run_payload("echo hi".into(), Some(30_000), "studio"),
        json!({"commands":[{"command":"echo hi","timeout":30_000}],"executor":{"name":"studio"}})
    );
    assert_eq!(
        run_payload("echo hi".into(), None, "local"),
        json!({"commands":[{"command":"echo hi"}],"executor":{"name":"local"}})
    );
}

fn nested(text: &str, detached: Option<&str>) -> NestedRun {
    NestedRun {
        envelope: cairn_common::read::RunBatchEnvelope {
            text: text.into(),
            images: Vec::new(),
            invalid_input: false,
            data: None,
            over_ceiling: None,
            items: Vec::new(),
            batch: None,
            handle: None,
            timeout_summary: None,
        },
        detached: detached.map(str::to_string),
    }
}

#[test]
fn a_refused_batch_is_a_failure_and_a_detached_one_a_run() {
    let Err(refused) = conclude(
        RunPosture::FenceAllows,
        "local",
        Vec::new(),
        nested("This batch is already running", None),
    ) else {
        panic!("a batch that ran nothing is refused");
    };
    assert!(refused.starts_with("Nothing was filed"), "{refused}");
    assert!(
        refused.contains("This batch is already running"),
        "{refused}"
    );

    let mut invalid = nested("bad shape", Some("cairn:~/batches/1"));
    invalid.envelope.invalid_input = true;
    assert!(conclude(RunPosture::FenceAllows, "local", Vec::new(), invalid).is_err());

    let Ok(ran) = conclude(
        RunPosture::DeclaredCheck,
        "studio",
        Vec::new(),
        nested("still running", Some("cairn:~/batches/7")),
    ) else {
        panic!("a detached batch runs on");
    };
    assert_eq!(ran.batch.as_deref(), Some("cairn:~/batches/7"));
    assert_eq!(
        ran.data,
        json!({"ranBy":"run","executor":"studio","posture":"declared_check","batch":"cairn:~/batches/7"})
    );
    assert!(ran
        .summary
        .contains("`run` on studio (`executor:{name:\"studio\"}`)"));
}

#[test]
fn each_posture_names_its_reason() {
    assert!(reason(RunPosture::FenceAllows).contains("fence is `allow`"));
    assert!(reason(RunPosture::FenceAllows).contains("sandbox:\"none\""));
    assert!(reason(RunPosture::AcceptedDevCommand).contains("accepted this dev command"));
    assert!(reason(RunPosture::DeclaredCheck).contains("cairn:~/checks"));
    assert_eq!(RunPosture::Fenced.label(), None);
}
