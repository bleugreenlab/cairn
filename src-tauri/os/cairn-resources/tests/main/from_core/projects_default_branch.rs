use cairn_common::contract::ChangeItem;
use cairn_core::config::project_source::live_config_path;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::StoreLockClass;
use cairn_core::projects::default_branch::testing::*;
use cairn_core_base::storage::RowExt;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn settings_patch_runs_under_the_write_batch_guard() {
    let fixture = Arc::new(unversioned_fixture().await);
    let task = {
        let fixture = fixture.clone();
        cairn_common::task::spawn(async move {
            let guard = fixture
                .orch
                .acquire_jj_store_lock(
                    &fixture.store(),
                    StoreLockClass::Foreground,
                    "test logical write transaction",
                )
                .await;
            let item = ChangeItem {
                target: "cairn://p/demo/settings".to_string(),
                mode: ChangeMode::Patch,
                payload: Some(serde_json::json!({"defaultBranch": "develop"})),
            };
            let request = McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: "/tmp".to_string(),
                run_id: None,
                tool: "change".to_string(),
                payload: serde_json::json!({}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            };
            cairn_resources::testing::mutations::dispatch_resource_change_under_store(
                &fixture.orch,
                &request,
                0,
                &item,
                false,
                Some(&guard),
            )
            .await
            .map(|change| change.summary)
            .map_err(|failure| failure.error)
        })
    };
    tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .expect("the batch's own guard must not deadlock the settings item")
        .unwrap()
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
    assert_eq!(fixture.declared_default().as_deref(), Some("develop"));
}

#[tokio::test]
async fn project_create_refuses_a_default_contradicting_the_declared_one() {
    let fixture = fixture().await;
    let other = fixture.repo.parent().unwrap().join("other");
    std::fs::create_dir_all(other.join(".cairn")).unwrap();
    git(&["init", "-q", "-b", "main"], &other);
    let config = live_config_path(&other);
    std::fs::write(&config, "defaultBranch: develop\n").unwrap();
    let item = ChangeItem {
        target: "cairn://projects".to_string(),
        mode: ChangeMode::Create,
        payload: Some(serde_json::json!({
            "key": "other",
            "name": "Other",
            "repoPath": other.to_string_lossy(),
            "defaultBranch": "release",
            "configSource": "in_tree",
        })),
    };
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: None,
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        callback_id: None,
    };

    let error = cairn_resources::testing::mutations::dispatch_resource_change_under_store(
        &fixture.orch,
        &request,
        0,
        &item,
        false,
        None,
    )
    .await
    .map(|change| change.summary)
    .unwrap_err()
    .error;

    assert!(error.contains(&config.display().to_string()), "{error}");
    assert!(
        error.contains("`develop`") && error.contains("`release`"),
        "{error}"
    );
    let rows = fixture
        .orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM projects WHERE key = 'other'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(rows, Some(0));
    assert_eq!(
        std::fs::read_to_string(&config).unwrap(),
        "defaultBranch: develop\n"
    );
}

#[tokio::test]
async fn a_guarded_base_is_moved_and_unguarded_only_by_the_operator() {
    use cairn_common::protocol::DispatchOrigin;
    let fixture = unversioned_fixture().await;
    let patch = |payload: serde_json::Value, run: Option<&str>, origin: Option<DispatchOrigin>| {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: run.map(str::to_string),
            tool: "change".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin,
            callback_id: None,
        };
        let item = ChangeItem {
            target: "cairn://p/demo/settings".to_string(),
            mode: ChangeMode::Patch,
            payload: Some(payload),
        };
        let orch = &fixture.orch;
        async move {
            cairn_resources::testing::mutations::dispatch_resource_change_under_store(
                orch, &request, 0, &item, false, None,
            )
            .await
            .map(|change| change.summary)
            .map_err(|failure| failure.error)
        }
    };
    let develop = || serde_json::json!({"defaultBranch": "develop"});
    let before = fixture.stored_default().await;
    let set = |column: &'static str, value: &'static str| {
        let db = fixture.orch.db.local.clone();
        async move {
            db.execute(
                format!("UPDATE projects SET {column} = ?1 WHERE key = 'demo'"),
                (value,),
            )
            .await
            .unwrap();
        }
    };
    let phone = r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_1"}"#;
    for (column, guarded, open) in [
        ("base_merge_authority", "operator", "agents"),
        (
            "human_base_merge_policy",
            phone,
            r#"{"version":1,"state":"disabled"}"#,
        ),
    ] {
        set(column, guarded).await;
        for payload in [
            develop(),
            serde_json::json!({"default_branch": "develop"}),
            serde_json::json!({"defaultBranch": null}),
        ] {
            let refused = patch(payload, None, None).await.unwrap_err();
            assert!(refused.contains("only the operator"), "{column}: {refused}");
        }
        assert_eq!(fixture.stored_default().await, before);
        set(column, open).await;
    }

    let refused = patch(
        serde_json::json!({"baseMergeAuthority": "agents"}),
        Some("run"),
        None,
    )
    .await
    .unwrap_err();
    assert!(refused.contains("Project Settings"), "{refused}");

    set("base_merge_authority", "operator").await;
    patch(develop(), None, Some(DispatchOrigin::DesktopOperator))
        .await
        .unwrap();
    assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
}
