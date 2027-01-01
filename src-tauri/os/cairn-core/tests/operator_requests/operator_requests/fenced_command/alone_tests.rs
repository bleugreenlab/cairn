use cairn_common::requests::{FencedCommandAct, FencedCommandAlone, FencedCommandAloneReason};
use cairn_core::operator_requests::fenced_command::alone;

fn act(command: &str) -> FencedCommandAct {
    FencedCommandAct {
        executor_id: "exec".into(),
        device_id: "device".into(),
        project_id: "project".into(),
        branch: "agent/x".into(),
        commit: "a".repeat(40),
        cwd: String::new(),
        command: command.into(),
        timeout_ms: 3 * 60 * 60 * 1000,
        node: "cairn://p/p/1/1/builder".into(),
        sandbox: None,
        declaration: None,
    }
}

#[test]
fn a_command_that_sets_cargos_jobs_is_named_as_running_alone() {
    let alone = alone(
        &act("CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release"),
        "local",
        None,
    )
    .unwrap();
    assert_eq!(alone.reason, FencedCommandAloneReason::CommandSetsJobs);
    assert_eq!(
        alone.sentence,
        "Runs alone on local: it sets cargo's build jobs itself, so outside compiles, exclusive work, and background unclassified work wait; interactive non-compile work can run when memory fits."
    );
    assert_eq!(alone_for("cargo build --release"), None);
    assert_eq!(alone_for("date; ls; tail -n 20 log"), None);
}

fn alone_for(command: &str) -> Option<FencedCommandAlone> {
    alone(&act(command), "local", None)
}

#[test]
fn a_literal_count_is_named_alone_only_where_it_outgrows_the_machines_slot() {
    let specimen = act("CARGO_BUILD_JOBS=6 nice -n 10 cargo build --release");
    assert_eq!(alone(&specimen, "local", Some(14)), None);
    assert_eq!(alone(&specimen, "local", Some(6)), None);
    assert_eq!(
        alone(&specimen, "small", Some(4)).unwrap().sentence,
        "Runs alone on small: it sets cargo's build jobs to 6, more than its 4-job compile slot, so outside compiles, exclusive work, and background unclassified work wait; interactive non-compile work can run when memory fits."
    );
    assert!(alone(&specimen, "local", None).is_some());
    assert_eq!(
        alone(&act("cargo build -j $N"), "local", Some(64))
            .unwrap()
            .sentence,
        "Runs alone on local: it sets cargo's build jobs itself, so outside compiles, exclusive work, and background unclassified work wait; interactive non-compile work can run when memory fits."
    );
}
