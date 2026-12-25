use cairn_common::identity::PrincipalRef;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::models::SaveWorkflowConfig;
use cairn_core_base::db::DbState;
use cairn_core_base::project_config_store::ProjectConfigStore;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

fn write_workflow(dir: &Path, manifest: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("workflow.yaml"), manifest).unwrap();
    std::fs::write(dir.join("main.ts"), "// script\n").unwrap();
}

async fn orch_with_project(config_dir: &Path, project_dir: &Path) -> Orchestrator {
    orch_with_project_source(config_dir, project_dir, "in_tree").await
}

async fn orch_with_project_source(
    config_dir: &Path,
    project_dir: &Path,
    config_source: &str,
) -> Orchestrator {
    let local = Arc::new(cairn_core_base::storage::migrated_test_db("wf-cfg-local.db").await);
    let repo = project_dir.to_string_lossy().to_string();
    local
            .execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace, config_source)
                 VALUES ('proj1', 'default', 'Proj One', 'proj', ?1, 1, 1, 0, ?2)",
                (repo, config_source.to_string()),
            )
            .await
            .unwrap();
    let index = Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let dbs = Arc::new(DbState::new(local, index));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        dbs,
        services,
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test(flavor = "current_thread")]
async fn lists_both_scopes_and_reads_detail() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project_dir = temp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();

    write_workflow(
        &config_dir.join("workflows").join("ws-flow"),
        "name: WS Flow\ndescription: workspace\n",
    );
    write_workflow(
        &project_dir
            .join(".cairn")
            .join("workflows")
            .join("proj-flow"),
        "name: Proj Flow\ndescription: project\nbranch: inherit\n",
    );

    let orch = orch_with_project(&config_dir, &project_dir).await;
    cairn_core::config::trust_for_test(&project_dir, "PROJ");

    let all = orch.list_workflow_configs(None, None).unwrap();
    assert_eq!(all.len(), 2);
    let ws = all.iter().find(|w| w.id == "ws-flow").unwrap();
    assert_eq!(ws.workspace_id.as_deref(), Some("default"));
    assert!(ws.project_id.is_none());
    let proj = all.iter().find(|w| w.id == "proj-flow").unwrap();
    assert_eq!(proj.project_id.as_deref(), Some("proj1"));
    assert_eq!(proj.branch, "inherit");

    let ws_only = orch.list_workflow_configs(Some("default"), None).unwrap();
    assert_eq!(ws_only.len(), 1);
    assert_eq!(ws_only[0].id, "ws-flow");

    let proj_only = orch.list_workflow_configs(None, Some("proj1")).unwrap();
    assert_eq!(proj_only.len(), 1);
    assert_eq!(proj_only[0].id, "proj-flow");

    let detail = orch
        .get_workflow_config_detail("ws-flow", None)
        .unwrap()
        .unwrap();
    assert_eq!(detail.config.name, "WS Flow");
    assert_eq!(detail.script_content, "// script\n");
}

#[tokio::test(flavor = "current_thread")]
async fn save_create_update_and_delete_roundtrip() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project_dir = temp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    let orch = orch_with_project(&config_dir, &project_dir).await;

    let created = orch
        .save_workflow_config(
            SaveWorkflowConfig {
                id: None,
                name: "My Flow".to_string(),
                description: "desc".to_string(),
                script: None,
                branch: Some("inherit".to_string()),
                args_schema: Some(serde_json::json!({
                    "type": "object",
                    "properties": { "topic": { "type": "string" } },
                    "required": ["topic"],
                })),
                output: None,
                script_content: "export {};\n".to_string(),
                workspace_id: Some("default".to_string()),
                project_id: None,
            },
            None,
        )
        .unwrap();
    assert_eq!(created.id, "my-flow");
    assert_eq!(created.branch, "inherit");

    let detail = orch
        .get_workflow_config_detail("my-flow", None)
        .unwrap()
        .unwrap();
    assert_eq!(detail.config.description, "desc");
    assert_eq!(
        detail.config.args_schema.as_ref().unwrap()["required"][0],
        "topic"
    );
    assert_eq!(detail.script_content, "export {};\n");

    orch.save_workflow_config(
        SaveWorkflowConfig {
            id: Some("my-flow".to_string()),
            name: "My Flow".to_string(),
            description: "updated".to_string(),
            script: None,
            branch: Some("none".to_string()),
            args_schema: None,
            output: None,
            script_content: "export {};\n// v2\n".to_string(),
            workspace_id: Some("default".to_string()),
            project_id: None,
        },
        None,
    )
    .unwrap();
    let after = orch
        .get_workflow_config_detail("my-flow", None)
        .unwrap()
        .unwrap();
    assert_eq!(after.config.description, "updated");
    assert_eq!(after.config.branch, "none");
    assert!(after.config.args_schema.is_none());
    assert_eq!(after.script_content, "export {};\n// v2\n");

    let err = orch.save_workflow_config(
        SaveWorkflowConfig {
            id: Some("my-flow".to_string()),
            name: "My Flow".to_string(),
            description: "x".to_string(),
            script: None,
            branch: None,
            args_schema: Some(serde_json::json!({ "type": "string", "pattern": "(" })),
            output: None,
            script_content: "x".to_string(),
            workspace_id: Some("default".to_string()),
            project_id: None,
        },
        None,
    );
    assert!(err.is_err());

    let refused = orch
        .save_workflow_config(
            SaveWorkflowConfig {
                id: None,
                name: "Mý Flow".to_string(),
                description: "other".to_string(),
                script: None,
                branch: None,
                args_schema: None,
                output: None,
                script_content: "// other\n".to_string(),
                workspace_id: Some("default".to_string()),
                project_id: None,
            },
            None,
        )
        .unwrap_err();
    assert!(
        refused.contains("`my-flow` already exists in the workspace"),
        "{refused}"
    );
    let kept = orch
        .get_workflow_config_detail("my-flow", None)
        .unwrap()
        .unwrap();
    assert_eq!(kept.config.description, "updated");
    assert_eq!(kept.script_content, "export {};\n// v2\n");

    orch.delete_workflow_config("my-flow", None, Some("default"), None)
        .unwrap();
    assert!(orch
        .get_workflow_config_detail("my-flow", None)
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn copy_workspace_into_project_shadows_by_id() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project_dir = temp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    write_workflow(
        &config_dir.join("workflows").join("shared"),
        "name: Shared\ndescription: ws\n",
    );
    let orch = orch_with_project(&config_dir, &project_dir).await;

    let copied = orch
        .copy_workflow_config("shared", None, "shared", Some("proj1"), None, None)
        .unwrap();
    assert_eq!(copied.project_id.as_deref(), Some("proj1"));
    assert!(project_dir
        .join(".cairn")
        .join("workflows")
        .join("shared")
        .join("main.ts")
        .exists());

    assert!(orch
        .copy_workflow_config("shared", None, "shared", Some("proj1"), None, None)
        .is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn copy_preserves_exact_source_id() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project_dir = temp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    write_workflow(
        &config_dir.join("workflows").join("RepoAudit"),
        "name: Repo Audit\ndescription: ws\n",
    );
    let orch = orch_with_project(&config_dir, &project_dir).await;

    let copied = orch
        .copy_workflow_config("RepoAudit", None, "RepoAudit", Some("proj1"), None, None)
        .unwrap();
    assert_eq!(copied.id, "RepoAudit");
    assert_eq!(copied.project_id.as_deref(), Some("proj1"));
    // WHY: checked by directory entry name because a case-insensitive filesystem
    // would resolve a `repoaudit` path to the same directory.
    let entries: Vec<String> = std::fs::read_dir(project_dir.join(".cairn").join("workflows"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["RepoAudit".to_string()]);
    assert!(project_dir
        .join(".cairn")
        .join("workflows")
        .join("RepoAudit")
        .join("main.ts")
        .exists());
}

fn store_author() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "test-device".into(),
    }
}

fn project_save(id: &str, script_content: &str) -> SaveWorkflowConfig {
    SaveWorkflowConfig {
        id: Some(id.to_string()),
        name: id.to_string(),
        description: "store".to_string(),
        script: None,
        branch: None,
        args_schema: None,
        output: None,
        script_content: script_content.to_string(),
        workspace_id: None,
        project_id: Some("proj1".to_string()),
    }
}

fn store_head(config_dir: &Path) -> cairn_core_base::project_config_store::WorkspaceSnapshot {
    ProjectConfigStore::open(config_dir, "proj1")
        .unwrap()
        .snapshot()
        .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn workspace_project_reads_and_writes_only_its_config_store() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project_dir = temp.path().join("proj");
    let tree_workflows = project_dir.join(".cairn").join("workflows");
    write_workflow(
        &tree_workflows.join("tree-flow"),
        "name: Tree Flow\ndescription: planted\n",
    );
    cairn_core::config::trust_for_test(&project_dir, "PROJ");
    ProjectConfigStore::initialize(&config_dir, "proj1", &store_author()).unwrap();
    let orch = orch_with_project_source(&config_dir, &project_dir, "workspace").await;

    assert!(orch
        .list_workflow_configs(None, Some("proj1"))
        .unwrap()
        .is_empty());
    assert!(orch
        .get_workflow_config_detail("tree-flow", Some("proj1"))
        .unwrap()
        .is_none());

    let initial = store_head(&config_dir);
    assert!(orch
        .save_workflow_config(project_save("store-flow", "// v1\n"), None)
        .is_err());
    assert_eq!(store_head(&config_dir).sha(), initial.sha());

    let author = store_author();
    orch.save_workflow_config(project_save("store-flow", "// v1\n"), Some(&author))
        .unwrap();
    let saved = store_head(&config_dir);
    assert_ne!(saved.sha(), initial.sha());
    assert_eq!(
        saved
            .file("workflows/store-flow/main.ts")
            .unwrap()
            .as_deref(),
        Some(b"// v1\n".as_slice())
    );
    let log = std::process::Command::new("git")
        .arg("-C")
        .arg(saved.repo_path())
        .args(["log", "-1", "--format=%an%n%B", saved.sha()])
        .output()
        .unwrap();
    let log = String::from_utf8(log.stdout).unwrap();
    assert!(log.starts_with("Cairn machine"), "{log}");
    assert!(log.contains("cairn: save workflow store-flow"), "{log}");

    let listed = orch.list_workflow_configs(None, Some("proj1")).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, "store-flow");
    assert_eq!(listed[0].project_id.as_deref(), Some("proj1"));
    let all = orch.list_workflow_configs(None, None).unwrap();
    assert!(all.iter().any(|w| w.id == "store-flow"));
    assert!(all.iter().all(|w| w.id != "tree-flow"));
    let detail = orch
        .get_workflow_config_detail("store-flow", Some("proj1"))
        .unwrap()
        .unwrap();
    assert_eq!(detail.script_content, "// v1\n");

    write_workflow(
        &config_dir.join("workflows").join("shared"),
        "name: Shared\ndescription: ws\n",
    );
    let copied = orch
        .copy_workflow_config("shared", None, "shared", Some("proj1"), None, Some(&author))
        .unwrap();
    assert_eq!(copied.project_id.as_deref(), Some("proj1"));
    assert!(store_head(&config_dir)
        .file("workflows/shared/main.ts")
        .unwrap()
        .is_some());
    assert!(orch
        .copy_workflow_config("shared", None, "shared", Some("proj1"), None, Some(&author))
        .is_err());

    orch.delete_workflow_config("store-flow", Some("proj1"), None, Some(&author))
        .unwrap();
    let after = store_head(&config_dir);
    assert!(after
        .files()
        .keys()
        .all(|path| !path.starts_with("workflows/store-flow/")));
    assert!(ProjectConfigStore::open(&config_dir, "proj1")
        .unwrap()
        .snapshot_at(saved.sha())
        .unwrap()
        .file("workflows/store-flow/workflow.yaml")
        .unwrap()
        .is_some());

    let tree_entries: Vec<String> = std::fs::read_dir(&tree_workflows)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(tree_entries, vec!["tree-flow".to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_package_surfaces_in_invalid_list() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("cairn-home");
    let dir = config_dir.join("workflows").join("broken");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("workflow.yaml"), "name: Broken\n").unwrap();
    let project_dir = temp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    let orch = orch_with_project(&config_dir, &project_dir).await;

    assert!(orch.list_workflow_configs(None, None).unwrap().is_empty());
    let invalid = orch.list_invalid_workflow_configs(None, None).unwrap();
    assert_eq!(invalid.len(), 1);
    assert_eq!(invalid[0].id, "broken");
    assert_eq!(invalid[0].entity_type, "workflow");
}
