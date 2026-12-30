use cairn_core::execution::gates::sweep::testing::{env, resolve_issue};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::resource_notices::*;
use serde_json::json;

#[test]
fn pattern_is_only_one_projects_node_rebases() {
    let pattern = pattern("prj");
    assert!(matches(&pattern, "cairn://p/prj/2/1/builder/rebase"));
    for other in [
        "cairn://p/other/2/1/builder/rebase",
        "cairn://p/prj/2/1/builder/tasks",
        "cairn://p/prj/2/1/builder/task/child/rebase",
        "cairn://p/prj/2/1/builder/rebase?limit=3",
    ] {
        assert!(!matches(&pattern, other), "{other}");
    }
    assert!(validate_resource_for_test("prj", "cairn://p/prj/*/*/*/rebase").is_ok());
    assert!(validate_resource_for_test("prj", "cairn://p/prj/*").is_err());
    assert!(validate_resource_for_test("prj", "cairn://p/other/2").is_err());
}

#[tokio::test]
async fn authors_replace_clear_preview_and_live_expiry_counts() {
    let env = env("resource-notices.db").await;
    let orch = &env.orch;
    crate::common::unit_test_defaults(orch);
    let target = "cairn://p/prj/2/1/builder/rebase";
    let pattern = pattern("prj");
    let value = json!({
        "text":"Wait for the fix",
        "refs":["cairn://p/prj/1"],
        "until":[{"fact":"issue_resolution","issue":"cairn://p/prj/1","resolution":"merged"}]
    });
    set(orch, "prj", &pattern, "alice", &value, true)
        .await
        .unwrap();
    assert!(render_project(orch, "prj").await.unwrap().is_empty());
    set(orch, "prj", &pattern, "alice", &value, false)
        .await
        .unwrap();
    set(
        orch,
        "prj",
        &pattern,
        "bob",
        &json!({"text":"Another author"}),
        false,
    )
    .await
    .unwrap();
    set(
        orch,
        "prj",
        &pattern,
        "bob",
        &json!({"text":"Updated author"}),
        false,
    )
    .await
    .unwrap();
    assert_eq!(load(&orch.db.local, None).await.unwrap().len(), 2);
    let listing = render_project(orch, "prj").await.unwrap();
    assert!(listing.contains("Wait for the fix"));
    let rendered = render_for(orch, target).await;
    assert!(rendered.contains("Wait for the fix"));
    assert!(rendered.contains("Updated author"));
    resolve_issue(&env, 1, "merged").await;
    let listing = render_project(orch, "prj").await.unwrap();
    assert!(!listing.contains("Wait for the fix"));
    assert!(listing.contains("Updated author"));
    set(orch, "prj", &pattern, "bob", &json!({"text":null}), false)
        .await
        .unwrap();
    assert!(render_project(orch, "prj").await.unwrap().is_empty());
    assert!(set(
        orch,
        "prj",
        target,
        "bob",
        &json!({"text":"bad", "refs":["cairn:~/plan"]}),
        false
    )
    .await
    .is_err());
    assert!(set(
        orch,
        "prj",
        target,
        "bob",
        &json!({"text":"bad", "until":[{"fact":"invented"}]}),
        false
    )
    .await
    .is_err());
}

#[tokio::test]
async fn both_spellings_of_a_thread_address_name_one_notice() {
    let env = env("resource-notices-thread.db").await;
    let orch = &env.orch;
    crate::common::unit_test_defaults(orch);
    let marked = "cairn://p/prj/t/devops/latency";
    let flat = "cairn://p/prj/devops/latency";
    for (resource, text) in [(marked, "First"), (flat, "Second")] {
        set(
            orch,
            "prj",
            resource,
            "bob",
            &json!({ "text": text }),
            false,
        )
        .await
        .unwrap();
        let rows = load(&orch.db.local, None).await.unwrap();
        assert_eq!(rows.len(), 1, "{resource}");
        assert_eq!(rows[0].resource, marked);
        assert!(render_for(orch, marked).await.contains(text));
    }
    set(orch, "prj", flat, "bob", &json!({"text":null}), false)
        .await
        .unwrap();
    assert!(load(&orch.db.local, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn global_notices_and_evaluation_errors_are_visible() {
    let env = env("resource-notices-global.db").await;
    let target = "cairn://executors";
    set(
        &env.orch,
        "",
        target,
        "operator",
        &json!({"text":"Fleet maintenance"}),
        false,
    )
    .await
    .unwrap();
    assert!(render_for(&env.orch, target)
        .await
        .contains("Fleet maintenance"));
    assert!(render_project(&env.orch, "prj")
        .await
        .unwrap()
        .contains("Fleet maintenance"));
}

fn refusal(
    rejected: Vec<(
        &str,
        cairn_common::executor_protocol::PlacementRejectionReason,
        bool,
    )>,
) -> cairn_common::executor_protocol::CellOutcome {
    use cairn_common::executor_protocol::{CellOutcome, CellUnavailableReason, PlacementRefusal};
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::NoMatchingExecutor {
            rejected: rejected
                .into_iter()
                .map(|(name, reason, outside_target)| PlacementRefusal {
                    drain_blockers: Vec::new(),
                    executor_name: name.into(),
                    executor_id: format!("{name}-id"),
                    reason,
                    outside_target,
                })
                .collect(),
        },
        diagnostic: "executor local is held by a run-alone batch".into(),
    }
}

fn diagnostic(outcome: &cairn_common::executor_protocol::CellOutcome) -> &str {
    match outcome {
        cairn_common::executor_protocol::CellOutcome::Unavailable { diagnostic, .. } => diagnostic,
        other => panic!("not a refusal: {other:?}"),
    }
}

async fn shown(orch: &Orchestrator, resource: &str) -> i64 {
    load(&orch.db.local, None)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.resource == resource)
        .map(|row| row.count)
        .unwrap()
}

#[tokio::test]
async fn a_refusal_carries_only_eligible_machines_notices_marked_as_context() {
    use cairn_common::executor_protocol::PlacementRejectionReason;
    let env = env("resource-notices-refusal.db").await;
    let orch = &env.orch;
    crate::common::unit_test_defaults(orch);
    for (machine, text) in [
        ("local", "local is reserved for the release build"),
        ("bgcar", "bgcar is being reimaged"),
        ("pinned", "pinned is read-only today"),
    ] {
        set(
            orch,
            "",
            &format!("cairn://executors/{machine}"),
            "operator",
            &json!({ "text": text }),
            false,
        )
        .await
        .unwrap();
    }
    let mut outcome = refusal(vec![
        (
            "bgcar",
            PlacementRejectionReason::SelectorMismatch {
                requested: "executor local".into(),
            },
            true,
        ),
        ("pinned", PlacementRejectionReason::Drained, true),
        ("local", PlacementRejectionReason::Drained, false),
    ]);
    annotate_refusal(orch, &mut outcome).await;
    let text = diagnostic(&outcome);
    let (reason, notices) = text
        .split_once(REFUSAL_NOTICES_PREAMBLE)
        .expect("the selected machine's notice is introduced as context");
    assert_eq!(reason, "executor local is held by a run-alone batch");
    assert!(
        notices.contains("local is reserved for the release build"),
        "{text}"
    );
    assert!(!text.contains("bgcar is being reimaged"), "{text}");
    assert!(!text.contains("pinned is read-only today"), "{text}");
    assert_eq!(shown(orch, "cairn://executors/local").await, 1);
    assert_eq!(shown(orch, "cairn://executors/bgcar").await, 0);
    assert_eq!(shown(orch, "cairn://executors/pinned").await, 0);

    let mut outcome = refusal(vec![
        (
            "bgcar",
            PlacementRejectionReason::SelectorMismatch {
                requested: "executor quiet".into(),
            },
            true,
        ),
        ("quiet", PlacementRejectionReason::Drained, false),
    ]);
    annotate_refusal(orch, &mut outcome).await;
    assert_eq!(
        diagnostic(&outcome),
        "executor local is held by a run-alone batch"
    );
    assert_eq!(shown(orch, "cairn://executors/bgcar").await, 0);
}
