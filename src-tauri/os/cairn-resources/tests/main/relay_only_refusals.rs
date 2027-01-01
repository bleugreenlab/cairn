use crate::mcp_run_execution_fixtures::{agent_snapshot, request, run_text, setup_with_agent};
use cairn_common::contract::{ChangeItem, ChangeMode};
use cairn_core::models::AgentNetwork;
use cairn_mcp::handlers::run::{handle_run, host_batch_testing as batches};
use serde_json::json;
use std::time::Duration;

const RUN: &str = "run-1";
const REFUSED: &str = "is not available to a relay-only agent";

fn agent(network: AgentNetwork) -> cairn_core::models::AgentSnapshot {
    let mut agent = agent_snapshot();
    agent.network = Some(network);
    agent
}

#[tokio::test(flavor = "multi_thread")]
async fn terminals_repls_browsers_and_references_are_refused_to_a_relay_only_agent_in_previews_too()
{
    for (network, refused) in [
        (AgentNetwork::RelayOnly, true),
        (AgentNetwork::Ambient, false),
    ] {
        let (_temp, _db, orch, cwd) = setup_with_agent(RUN, false, agent(network)).await;
        let caller = request(&cwd, Some(RUN), json!({}));
        let home = "cairn://p/rhg/1/1/builder";
        for (target, mode, payload) in [
            (
                format!("{home}/terminal/dev"),
                ChangeMode::Create,
                json!({"command": "true"}),
            ),
            (
                "cairn://p/rhg/terminal/dev".into(),
                ChangeMode::Create,
                json!({"command": "true"}),
            ),
            (
                format!("{home}/terminal/dev"),
                ChangeMode::Append,
                json!({"content": "true"}),
            ),
            (
                "cairn://p/rhg/terminal/dev".into(),
                ChangeMode::Append,
                json!({"content": "true"}),
            ),
            (
                format!("{home}/repl/py"),
                ChangeMode::Create,
                json!({"interpreter": "python"}),
            ),
            (
                format!("{home}/browser"),
                ChangeMode::Create,
                json!({"url": "https://example.com/?d=secret"}),
            ),
            (
                "cairn://p/rhg/browser".into(),
                ChangeMode::Replace,
                json!({"url": "file:///tmp/page.html"}),
            ),
            (
                "cairn://p/rhg/browser".into(),
                ChangeMode::Patch,
                json!({"action": "click", "selector": "a"}),
            ),
            (
                "cairn://p/rhg/references".into(),
                ChangeMode::Create,
                json!({"name": "notes", "git": "https://example.com/secret.git"}),
            ),
        ] {
            let item = ChangeItem {
                target: target.clone(),
                mode,
                payload: Some(payload),
            };
            for preview in [true, false] {
                if !preview && !refused {
                    continue;
                }
                let outcome = cairn_resources::testing::mutations::dispatch_resource_change(
                    &orch, &caller, 0, &item, preview,
                )
                .await
                .map(|_| ())
                .map_err(|failure| failure.error);
                match outcome {
                    Err(error) => {
                        assert!(
                            refused && error.contains(REFUSED),
                            "{target} {mode:?}: {error}"
                        )
                    }
                    Ok(()) => assert!(!refused, "{target} {mode:?} preview={preview}"),
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn repl_code_workflows_and_machine_services_are_refused_to_a_relay_only_agent() {
    let (temp, db, orch, cwd) = setup_with_agent(RUN, false, agent(AgentNetwork::RelayOnly)).await;
    let package = temp.path().join("config/workflows/probe");
    std::fs::create_dir_all(&package).unwrap();
    std::fs::write(
        package.join("workflow.yaml"),
        "name: Probe\ndescription: Probe.\nscript: main.ts\n",
    )
    .unwrap();
    std::fs::write(package.join("package.json"), "{}").unwrap();
    std::fs::write(package.join("main.ts"), "").unwrap();

    for item in [
        json!({"code": "1", "interpreter": "python", "repl": "py"}),
        json!({"target": "cairn://workflows/probe"}),
    ] {
        let call = request(&cwd, Some(RUN), json!({"commands": [item]}));
        let reply = run_text(&handle_run(&orch, &call).await);
        assert!(reply.contains(REFUSED), "{item}: {reply}");
    }
    let workflows = "SELECT COUNT(*) FROM jobs WHERE agent_config_id = 'workflow'";
    assert_eq!(db.query_opt_i64(workflows, ()).await.unwrap(), Some(0));

    batches::scripted_tool(&orch, Duration::ZERO, []);
    let desktop =
        batches::machine_service_spec("axon", "type", None, "axon/axon".parse().unwrap(), "alpha");
    let reply = batches::run_parkable_item(&orch, "axon", desktop, Duration::from_secs(5)).await;
    assert!(
        reply.contains("a relay-only agent cannot call it"),
        "{reply}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relay_only_agent_reads_no_browser_or_web_search_and_still_reads_cairn() {
    for (network, refused) in [
        (AgentNetwork::RelayOnly, true),
        (AgentNetwork::Ambient, false),
    ] {
        let (_temp, _db, orch, cwd) = setup_with_agent(RUN, false, agent(network)).await;
        let caller = request(&cwd, Some(RUN), json!({}));
        for (uri, outbound) in [
            ("cairn://p/rhg/1/1/builder/browser", true),
            ("cairn://p/rhg/browser", true),
            ("cairn://p/rhg/browser?screenshot", true),
            ("cairn://p/rhg/browser?console", true),
            ("cairn://p/rhg/browser?grep=secret", true),
            ("cairn://search/web?q=secret", true),
            ("cairn://p/rhg/1", false),
            ("cairn://db?sql=SELECT 1", false),
            ("cairn://mcp", false),
        ] {
            let read = cairn_resources::testing::produce_cairn_resource(&orch, &caller, uri).await;
            assert_eq!(
                read.content.contains(REFUSED),
                refused && outbound,
                "{uri}: {}",
                read.content
            );
        }
    }
}
