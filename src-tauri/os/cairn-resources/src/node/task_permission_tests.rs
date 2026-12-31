use super::{read_question, read_questions, read_task_permission, read_task_permissions};
use cairn_core_base::storage::LocalDb;

async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("task-perm.db");
    std::mem::forget(temp);
    let db = LocalDb::open_migrated_for_test(path).await.unwrap();
    db
}

async fn seed(db: &LocalDb) {
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',2,'T','active',1,1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-parent','e','i','p','running','builder','Builder',1,1)",
        "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-task','e','j-parent','i','p','running','review','Review',1,1)",
        "INSERT INTO runs (id, job_id, issue_id, created_at, updated_at) VALUES ('run-task','j-task','i',1,1)",
        "INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name, tool_input, status, uri_segment, created_at) VALUES ('pr1','run-task','j-task','tu1','bash','{\"summary\":\"cross the fence\"}','pending','perm-1',1)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
}

#[tokio::test]
async fn task_permission_resolves_under_parent_while_flat_node_does_not() {
    let db = test_db().await;
    seed(&db).await;

    let resolved = read_task_permission(&db, &[], "prj", 2, 1, "builder", "review", "perm-1")
        .await
        .unwrap();
    assert!(
        resolved.body.contains("Permission perm-1") && resolved.body.contains("cross the fence"),
        "task permission should resolve: {}",
        resolved.body
    );
    let list = read_task_permissions(&db, &[], "prj", 2, 1, "builder", "review")
        .await
        .unwrap();
    for card in [&resolved.body, &list] {
        assert!(
            card.contains("Only the operator can allow this request."),
            "{card}"
        );
        assert!(
            card.contains("deny it and include a reason or workaround"),
            "{card}"
        );
    }
}

#[tokio::test]
async fn task_question_resolves_under_parent_and_names_its_nested_uri() {
    let db = test_db().await;
    seed(&db).await;
    db.execute(
        "INSERT INTO prompts (id, run_id, job_id, questions, created_at, uri_segment) VALUES ('p1','run-task','j-task','[{\"question\":\"Which?\",\"options\":[]}]',1,'q-1')",
        (),
    )
    .await
    .unwrap();
    let nested = "cairn://p/prj/2/1/builder/task/review/questions/q-1";

    let single = read_question(&db, "prj", 2, 1, "builder", Some("review"), "q-1")
        .await
        .unwrap();
    assert!(single.contains(&format!("URI: {nested}")), "{single}");
    let list = read_questions(&db, "prj", 2, 1, "builder", Some("review"), &[])
        .await
        .unwrap();
    assert!(list.contains(&format!("[q-1]({nested})")), "{list}");
}

#[tokio::test]
async fn a_refused_resume_is_rendered_on_the_permission() {
    let db = test_db().await;
    seed(&db).await;
    db.execute(
        "UPDATE permission_requests SET status = 'denied', resume_error = 'session closed' WHERE id = 'pr1'",
        (),
    )
    .await
    .unwrap();

    let list = read_task_permissions(&db, &[], "prj", 2, 1, "builder", "review")
        .await
        .unwrap();
    assert!(
        list.contains("answered, but the resume was refused: session closed"),
        "{list}"
    );
    let single = read_task_permission(&db, &[], "prj", 2, 1, "builder", "review", "perm-1")
        .await
        .unwrap();
    assert!(
        single.body.contains("## Resume") && single.body.contains("session closed"),
        "{}",
        single.body
    );
}

#[tokio::test]
async fn a_refused_resume_is_rendered_on_the_question() {
    let db = test_db().await;
    seed(&db).await;
    for sql in [
        "INSERT INTO runs (id, job_id, issue_id, created_at, updated_at) VALUES ('run-parent','j-parent','i',1,1)",
        "INSERT INTO prompts (id, run_id, job_id, questions, response, created_at, answered_at, uri_segment, resume_error) VALUES ('p1','run-parent','j-parent','[{\"question\":\"Which?\",\"options\":[]}]','the first',1,2,'q-1','session closed')",
    ] {
        db.execute(sql, ()).await.unwrap();
    }

    let list = read_questions(&db, "prj", 2, 1, "builder", None, &[])
        .await
        .unwrap();
    assert!(
        list.contains("answered, but the resume was refused: session closed"),
        "{list}"
    );
    let single = read_question(&db, "prj", 2, 1, "builder", None, "q-1")
        .await
        .unwrap();
    assert!(
        single.contains("Status: answered")
            && single.contains("## Resume")
            && single.contains("session closed"),
        "{single}"
    );
}
