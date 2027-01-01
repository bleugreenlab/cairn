use std::fs;
use std::time::Duration;

use cairn_core_base::library_roots::sweep_with_age;
use cairn_core_base::storage::LocalDb;

use cairn_core::execution::jobs::workflow::{
    delete_workflow_run_row, persist_workflow_run_row, redispatch_package, WorkflowRunRow,
};

#[tokio::test]
async fn durable_restart_record_pins_the_original_recorded_package() {
    let home = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(home.path().join("workflow.db"))
        .await
        .unwrap();
    let root = home.path().join("project-library-views");
    let old = root.join(format!("overlay-{}", "f".repeat(64)));
    let package = old.join("workflows").join("publish");
    let script = package.join("main.ts");
    let unrelated = root.join("tree-empty");
    fs::create_dir_all(&package).unwrap();
    fs::write(&script, "export {};").unwrap();
    fs::create_dir_all(&unrelated).unwrap();
    let row = WorkflowRunRow {
        run_id: "workflow-run".into(),
        job_id: "workflow-job".into(),
        session_id: None,
        workflow_id: "publish".into(),
        project_id: "project".into(),
        execution_id: None,
        anchor_branch: None,
        branch_mode: "none".into(),
        package_path: package.to_str().unwrap().into(),
        script_path: script.to_str().unwrap().into(),
        args_json: "{}".into(),
        output_name: "return".into(),
        node_path: None,
    };
    persist_workflow_run_row(&db, &row).await.unwrap();

    let home_alias = home.path().join("alias");
    fs::create_dir(&home_alias).unwrap();
    let home_alias = home_alias.join("..");
    assert_eq!(sweep_with_age(&home_alias, &db, Duration::ZERO).unwrap(), 1);
    assert!(!unrelated.exists());
    let (view, retained_package, retained_script) =
        redispatch_package(home.path(), &package, &script).unwrap();
    assert_eq!(retained_package, package);
    assert_eq!(fs::read_to_string(retained_script).unwrap(), "export {};");

    delete_workflow_run_row(&db, &row.run_id).await.unwrap();
    assert_eq!(sweep_with_age(home.path(), &db, Duration::ZERO).unwrap(), 0);
    assert!(old.exists());
    drop(view);
    assert_eq!(sweep_with_age(home.path(), &db, Duration::ZERO).unwrap(), 1);
    assert!(!old.exists());
}
