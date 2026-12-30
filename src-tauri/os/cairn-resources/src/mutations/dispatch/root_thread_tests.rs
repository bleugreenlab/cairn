use super::child_thread_reporting_tests::{int, tree, CHILD, PARENT};
use super::issue_mutation_tests::{apply_as_run, change_item};
use super::*;
use serde_json::json;

const ROOT: &str = "cairn://p/cairn/t/root";
const THREADS: &str = "cairn://p/cairn/threads";

#[cfg(test)]
async fn as_operator(
    orch: &Orchestrator,
    item: &ChangeItem,
    dry_run: bool,
) -> ResourceMutationResult<String> {
    let request = McpCallbackRequest {
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        tool: "change".to_string(),
        cwd: "/tmp".to_string(),
        ..Default::default()
    };
    dispatch_resource_change(orch, &request, 0, item, dry_run)
        .await
        .map(|change| change.summary)
}

#[tokio::test]
async fn nobody_renames_moves_closes_deletes_or_duplicates_the_root_thread() {
    let tree = tree().await;
    let orch = &tree.orch;
    cairn_core::threads::root::initialize(
        &orch.db.local,
        &tree.project_id,
        cairn_core::threads::root::RootSource::Fresh {
            declined: Vec::new(),
        },
    )
    .await
    .unwrap();
    let requests = int(orch, "SELECT count(*) FROM requests".into()).await;
    let patch = |target: &str, payload| change_item(target, ChangeMode::Patch, Some(payload));
    for (item, expected) in [
        (
            patch(ROOT, json!({"name": "home-chat"})),
            "cannot be renamed",
        ),
        (patch(ROOT, json!({"status": "closed"})), "cannot be closed"),
        (patch(ROOT, json!({"parent": PARENT})), "cannot be moved"),
        (
            change_item(ROOT, ChangeMode::Delete, None),
            "cannot be deleted",
        ),
        (patch(PARENT, json!({"name": "root"})), "reserved"),
        (
            patch(CHILD, json!({"parent": null, "name": "root"})),
            "reserved",
        ),
        (
            patch(CHILD, json!({"parent": ROOT})),
            "takes no child threads",
        ),
        (
            change_item(
                THREADS,
                ChangeMode::Append,
                Some(json!({"name": "root", "jurisdiction": "Another home"})),
            ),
            "reserved",
        ),
    ] {
        for dry_run in [true, false] {
            let refused = as_operator(orch, &item, dry_run).await.unwrap_err().error;
            assert!(refused.contains(expected), "{item:?}: {refused}");
        }
        let refused = apply_as_run(orch, &item, &tree.parent_run)
            .await
            .unwrap_err()
            .error;
        assert!(!refused.is_empty());
    }
    let child = change_item(
        &format!("{PARENT}/threads"),
        ChangeMode::Append,
        Some(json!({"name": "root", "jurisdiction": "A child named root"})),
    );
    let refused = apply_as_run(orch, &child, &tree.parent_run)
        .await
        .unwrap_err()
        .error;
    assert!(refused.contains("reserved"), "{refused}");

    assert_eq!(
        int(orch, "SELECT count(*) FROM requests".into()).await,
        requests,
        "no refused act reaches the operator as a card"
    );
    assert_eq!(
        int(
            orch,
            "SELECT count(*) FROM threads WHERE name = 'root' AND status = 'active' AND parent_thread_id IS NULL"
                .into()
        )
        .await,
        Some(1)
    );
    as_operator(orch, &patch(ROOT, json!({"jurisdiction": "Home"})), false)
        .await
        .unwrap();
}
