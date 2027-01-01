use crate::mcp_run_execution_fixtures::request;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use serde_json::{json, Value};

pub(crate) async fn change(
    orch: &Orchestrator,
    caller: &McpCallbackRequest,
    target: &str,
    mode: ChangeMode,
    payload: Value,
) -> Result<(), String> {
    let item = ChangeItem {
        target: target.into(),
        mode,
        payload: Some(payload),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(orch, caller, 0, &item, false)
        .await
        .map(|_| ())
        .map_err(|failure| failure.error)
}

#[tokio::test]
async fn scoped_tool_resource_crud_requires_the_exact_owner() {
    let (orch, _) =
        cairn_pages::testing::seeded_with(cairn_core::surface_testing::surface_ports()).await;
    for (home, owner) in [
        ("cairn://p/prj/t/roadmap", "roadmap-run"),
        ("cairn://p/prj/7/1/builder", "node-run"),
    ] {
        let catalog = format!("{home}/tools");
        let target = format!("{catalog}/fixture");
        let owner = request("/tmp", Some(owner), json!({}));
        let original = json!({"command": "true", "description": "original fixture definition"});
        let patch = json!({"description": "updated fixture definition"});
        for denied in [Some("devops-run"), None] {
            let caller = request("/tmp", denied, json!({}));
            assert!(change(
                &orch,
                &caller,
                &target,
                ChangeMode::Create,
                original.clone()
            )
            .await
            .is_err());
        }
        change(&orch, &owner, &target, ChangeMode::Create, original.clone())
            .await
            .unwrap();
        assert!(
            change(&orch, &owner, &target, ChangeMode::Create, original.clone())
                .await
                .is_err()
        );
        for uri in [&catalog, &target] {
            let contents = cairn_resources::testing::read_cairn_resource(&orch, &owner, uri).await;
            assert!(
                contents.contains("original fixture definition"),
                "{contents}"
            );
        }
        for denied in [Some("devops-run"), None] {
            let caller = request("/tmp", denied, json!({}));
            for uri in [&catalog, &target] {
                let contents =
                    cairn_resources::testing::read_cairn_resource(&orch, &caller, uri).await;
                assert!(
                    !contents.contains("original fixture definition"),
                    "{contents}"
                );
            }
            assert!(
                change(&orch, &caller, &target, ChangeMode::Patch, patch.clone())
                    .await
                    .is_err()
            );
            assert!(
                change(&orch, &caller, &target, ChangeMode::Delete, json!({}))
                    .await
                    .is_err()
            );
        }
        assert!(change(
            &orch,
            &owner,
            &target,
            ChangeMode::Patch,
            json!({"description": "invalid replacement", "code": "1", "interpreter": "javascript"}),
        )
        .await
        .is_err());
        let after_invalid =
            cairn_resources::testing::read_cairn_resource(&orch, &owner, &target).await;
        assert!(
            after_invalid.contains("original fixture definition"),
            "{after_invalid}"
        );
        assert!(
            !after_invalid.contains("invalid replacement"),
            "{after_invalid}"
        );
        change(&orch, &owner, &target, ChangeMode::Patch, patch.clone())
            .await
            .unwrap();
        let updated = cairn_resources::testing::read_cairn_resource(&orch, &owner, &target).await;
        assert!(updated.contains("updated fixture definition"), "{updated}");
        change(&orch, &owner, &target, ChangeMode::Delete, json!({}))
            .await
            .unwrap();
        let list = cairn_resources::testing::read_cairn_resource(&orch, &owner, &catalog).await;
        assert!(!list.contains("updated fixture definition"), "{list}");
        assert!(change(&orch, &owner, &target, ChangeMode::Patch, patch)
            .await
            .is_err());
    }
}

#[tokio::test]
async fn scoped_tool_child_tasks_can_read_only_canonical_parent_thread_tools() {
    use cairn_pages::testing::{seed_run, seeded_with};
    let (orch, _) = seeded_with(cairn_core::surface_testing::surface_ports()).await;
    orch.db.local.execute_script(
        "UPDATE issues SET parent_thread_id = (
            SELECT j.thread_id FROM runs r JOIN jobs j ON j.id = r.job_id
            WHERE r.id = 'roadmap-run'
         ) WHERE id = 'i';
         INSERT INTO jobs (id, project_id, issue_id, execution_id, parent_job_id, node_name,
                           uri_segment, agent_config_id, status, created_at, updated_at)
         VALUES ('node-task', 'p', 'i', 'e', 'node-job', 'Task', 'task', 'explore', 'running', 1, 1);",
    )
    .await
    .unwrap();
    seed_run(&orch, "node-task-run", "node-task").await;
    let parent = request("/tmp", Some("roadmap-run"), json!({}));
    let task = request("/tmp", Some("node-task-run"), json!({}));
    let thread_tool = "cairn://p/prj/t/roadmap/tools/fixture";
    let node_tool = "cairn://p/prj/7/1/builder/tools/fixture";
    change(
        &orch,
        &parent,
        thread_tool,
        ChangeMode::Create,
        json!({"command": "true", "description": "thread-only marker"}),
    )
    .await
    .unwrap();
    let inherited = cairn_resources::testing::read_cairn_resource(&orch, &task, thread_tool).await;
    assert!(inherited.contains("thread-only marker"), "{inherited}");
    assert!(
        change(&orch, &task, thread_tool, ChangeMode::Delete, json!({}))
            .await
            .is_err()
    );
    let relative =
        cairn_resources::testing::read_cairn_resource(&orch, &task, "cairn:~/tools/fixture").await;
    assert!(!relative.contains("thread-only marker"), "{relative}");
    change(
        &orch,
        &task,
        node_tool,
        ChangeMode::Create,
        json!({"command": "true", "description": "node-only marker"}),
    )
    .await
    .unwrap();
    let denied = cairn_resources::testing::read_cairn_resource(&orch, &parent, node_tool).await;
    assert!(!denied.contains("node-only marker"), "{denied}");
    change(&orch, &task, node_tool, ChangeMode::Delete, json!({}))
        .await
        .unwrap();
}
