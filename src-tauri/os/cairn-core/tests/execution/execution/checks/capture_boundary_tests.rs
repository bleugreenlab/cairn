#[test]
fn no_stage_after_the_capture_resolves_a_name_again() {
    let source = concat!(
        include_str!("../../../../src/execution/checks/manual.rs"),
        include_str!("../../../../../cairn-checks/src/run/execute.rs"),
    );
    // WHY: Anchor at line start so this source scan cannot match its own quoted markers.
    let body = |start: &str| {
        source
            .split_once(&format!("\n{start}"))
            .unwrap_or_else(|| panic!("{start} is gone"))
            .1
            .split_once("\n}\n")
            .unwrap()
            .0
            .to_string()
    };
    let snapshot = body("pub async fn resolve_manual_check_contract_snapshot(");
    assert_eq!(
        snapshot.matches("capture_manual_check_coordinate(").count(),
        1,
        "exactly one capture per manual check"
    );
    for start in [
        "pub async fn resolve_check_contract_at_commit(",
        "pub async fn execute_check_contract(",
        "pub async fn resolve_base_relative_change(",
    ] {
        let stage = body(start);
        for forbidden in [
            "resolve_coordinate(",
            "resolve_job_logical_head(",
            "capture_revision(",
            "prepare_branch(",
            "resolve_typed_revision(",
        ] {
            assert!(!stage.contains(forbidden), "{start} calls {forbidden}");
        }
    }
}
