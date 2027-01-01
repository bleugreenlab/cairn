use cairn_core::action_configs::queries::*;
use cairn_core::models::CreateActionConfig;
use cairn_core_base::storage::LocalDb;

async fn db() -> LocalDb {
    let db =
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("actions.db"))
            .await
            .unwrap();
    db
}

async fn seed_project(db: &LocalDb, id: &str) {
    let id = id.to_string();
    db.write(|conn| {
            let id = id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES (?1, 'default', ?1, ?1, '/tmp/proj', 1, 1, 0)",
                    (id.as_str(),),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

fn input(name: &str, template: &str, project_id: Option<&str>) -> CreateActionConfig {
    CreateActionConfig {
        name: name.to_string(),
        description: Some(format!("desc:{name}:{}", project_id.unwrap_or("ws"))),
        command_template: template.to_string(),
        input_schema: None,
        output_schema: None,
        workspace_id: project_id.is_none().then(|| "default".to_string()),
        project_id: project_id.map(str::to_string),
    }
}

#[tokio::test]
async fn disable_hides_workspace_action_for_one_project_only() {
    let db = db().await;
    create_action_config(&db, input("deploy", "echo ws", None))
        .await
        .unwrap();
    cairn_core_base::config_disables::disable_config(&db, "p1", "action", "deploy")
        .await
        .unwrap();

    let p1 = list_action_configs_for_context(&db, &db, "p1", false)
        .await
        .unwrap();
    assert!(!p1.iter().any(|a| a.name == "deploy"));

    let p2 = list_action_configs_for_context(&db, &db, "p2", false)
        .await
        .unwrap();
    assert!(p2.iter().any(|a| a.name == "deploy"));
}

#[tokio::test]
async fn copy_action_new_name_is_additive_same_name_into_project_shadows() {
    let db = db().await;
    seed_project(&db, "p1").await;
    let ws = create_action_config(&db, input("deploy", "echo ws", None))
        .await
        .unwrap();

    let additive = copy_action_config(&db, &db, &ws.id, "deploy-staging", None)
        .await
        .unwrap();
    assert_eq!(additive.name, "deploy-staging");
    assert_ne!(additive.id, ws.id);
    assert_eq!(additive.command_template.as_deref(), Some("echo ws"));
    assert!(!additive.is_builtin);

    let shadow = copy_action_config(&db, &db, &ws.id, "deploy", Some("p1"))
        .await
        .unwrap();
    assert_eq!(shadow.project_id.as_deref(), Some("p1"));
    let ctx = list_action_configs_for_context(&db, &db, "p1", false)
        .await
        .unwrap();
    assert_eq!(ctx.iter().filter(|a| a.name == "deploy").count(), 1);
}

#[tokio::test]
async fn context_composes_across_workspace_and_project_dbs() {
    let workspace_db = db().await;
    let project_db = db().await;
    seed_project(&project_db, "p1").await;

    create_action_config(&workspace_db, input("deploy", "echo ws", None))
        .await
        .unwrap();
    create_action_config(&workspace_db, input("build", "echo build", None))
        .await
        .unwrap();
    create_action_config(&project_db, input("deploy", "echo proj", Some("p1")))
        .await
        .unwrap();
    cairn_core_base::config_disables::disable_config(&workspace_db, "p1", "action", "build")
        .await
        .unwrap();

    let ctx = list_action_configs_for_context(&workspace_db, &project_db, "p1", false)
        .await
        .unwrap();
    assert_eq!(ctx.len(), 1);
    assert_eq!(ctx[0].name, "deploy");
    assert_eq!(ctx[0].command_template.as_deref(), Some("echo proj"));
}

#[tokio::test]
async fn copy_reads_source_db_writes_target_db() {
    let source_db = db().await;
    let target_db = db().await;
    seed_project(&target_db, "p1").await;
    let source = create_action_config(&source_db, input("deploy", "echo ws", None))
        .await
        .unwrap();

    let copied = copy_action_config(&source_db, &target_db, &source.id, "deploy", Some("p1"))
        .await
        .unwrap();
    assert_eq!(copied.project_id.as_deref(), Some("p1"));
    assert_ne!(copied.id, source.id);

    assert!(get_action_config(&target_db, &copied.id)
        .await
        .unwrap()
        .is_some());
    assert!(get_action_config(&source_db, &copied.id)
        .await
        .unwrap()
        .is_none());
}
