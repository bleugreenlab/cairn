use cairn_core::internal::agent_process::toolkits::{
    report_declared_surface, TOOL_SURFACE_LOG_TARGET,
};

#[test]
fn a_declared_built_in_trips_the_tool_surface_log_every_time() {
    cairn_core::log_capture::capture_log(TOOL_SURFACE_LOG_TARGET);
    let mut declared = cairn_models::wire::claude_stream::Init::from_data(
        &serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../cairn-models/tests/fixtures/claude_init_tools_none-2.1.311.json"
        )))
        .unwrap(),
    );
    declared.tools.push("Monitor".to_string());

    let run = "run-tool-surface-tripwire";
    let logged = || {
        cairn_core::log_capture::captured_log(TOOL_SURFACE_LOG_TARGET)
            .into_iter()
            .filter(|line| line.contains(run))
            .collect::<Vec<_>>()
    };

    assert_eq!(report_declared_surface(run, &declared), vec!["Monitor"]);
    let first = logged();
    assert_eq!(first.len(), 1, "{first:?}");

    assert_eq!(report_declared_surface(run, &declared), vec!["Monitor"]);
    assert_eq!(logged().len(), 2);
}
