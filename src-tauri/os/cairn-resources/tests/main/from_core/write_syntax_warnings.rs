use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::runs::publication::testing::{
    orchestrator, seed_publisher_agent, straddle,
};
use serde_json::{json, Value};

fn summaries(report: &Value) -> Vec<&str> {
    report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["summary"].as_str().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_write_lands_and_names_only_the_syntax_errors_it_leaves() {
    let Some(fx) = straddle(None, &[("mine.rs", "fn batch() {}\n")]).await else {
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_publisher_agent(&orch).await;
    let write = |id: &'static str, atomic: bool, changes: Value| {
        let request = McpCallbackRequest {
            cwd: fx.home().to_string_lossy().into_owned(),
            run_id: Some("run-feature".into()),
            tool: "write".into(),
            tool_use_id: Some(id.into()),
            payload: json!({"commit_msg": id, "atomic": atomic, "changes": changes}),
            ..Default::default()
        };
        let orch = &orch;
        async move {
            let text = cairn_mcp::handlers::write::handle_write(orch, &request).await;
            let report: Value = serde_json::from_str(&text).expect(&text);
            assert_eq!(report["commit"]["status"], "committed", "{text}");
            report
        }
    };
    let create = |path: &str, content: &str| json!({"target": path, "mode": "create", "payload": {"content": content}});
    let patch = |path: &str, old: &str, new: &str| json!({"target": path, "mode": "patch", "payload": {"old_string": old, "new_string": new}});

    let report = write(
        "create",
        false,
        json!([
            create("file:good.rs", "fn good() {}\n"),
            create("file:bad.rs", "fn bad() {\n    let x = (1;\n}\n"),
            create("file:notes.md", "fn bad() {\n"),
        ]),
    )
    .await;
    assert_eq!(
        summaries(&report),
        [
            "+file:good.rs",
            "+file:bad.rs\nSyntax warning (2:15): missing `)`",
            "+file:notes.md"
        ]
    );
    assert!(fx.blob(&fx.bookmark(), "bad.rs").contains("(1;"));

    let report = write(
        "unrelated",
        false,
        json!([patch("file:bad.rs", "fn bad", "// moved\nfn bad")]),
    )
    .await;
    assert_eq!(summaries(&report), ["~file:bad.rs"]);

    for (id, atomic) in [("stepwise", false), ("atomic", true)] {
        let path = format!("file:{id}.rs");
        let report = write(
            id,
            atomic,
            json!([
                create(&path, "fn a() {\n"),
                {"target": path, "mode": "append", "payload": {"content": "}\n"}}
            ]),
        )
        .await;
        assert_eq!(summaries(&report), [format!("+{path}"), format!("~{path}")]);
    }

    let report = write(
        "envelope",
        false,
        json!([{"target": "file:", "mode": "unified_patch", "payload": {
            "patch": "*** Begin Patch\n*** Update File: good.rs\n@@\n-fn good() {}\n+fn good() {\n*** Add File: also.rs\n+fn also() {}\n*** End Patch\n"
        }}]),
    )
    .await;
    assert_eq!(
        summaries(&report),
        [
            "~file:good.rs\nSyntax warning (1:11): unclosed `{`",
            "+file:also.rs"
        ]
    );
}
