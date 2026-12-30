use super::*;

async fn coordinate_db() -> Arc<LocalDb> {
    let db = cairn_core_base::storage::migrated_test_db("job-branch-coordinate-test.db").await;
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('project-a', 'default', 'Project A', 'PA', '/tmp/project-a', 1, 1);
            INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('t-thread', 'project-a', 'topic', 'active', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, branch, status, uri_segment, node_name,
                             created_at, updated_at)
             VALUES ('job-issue', 'project-a', 'cairn/1-builder', 'running', 'builder',
                     'builder', 1, 1);
            INSERT INTO jobs(id, project_id, thread_id, status, uri_segment, node_name,
                             created_at, updated_at)
             VALUES ('job-thread', 'project-a', 't-thread', 'running', 'thread',
                     'thread', 1, 1);
            ",
    )
    .await
    .unwrap();
    Arc::new(db)
}
#[tokio::test]
async fn a_branch_owning_job_yields_its_coordinate() {
    let db = coordinate_db().await;

    let coordinate = job_branch_coordinate(&db, "job-issue")
        .await
        .expect("a job that owns a branch has a coordinate");
    assert_eq!(coordinate.branch, "cairn/1-builder");
    assert_eq!(coordinate.repository, "/tmp/project-a");
}
#[tokio::test]
async fn a_thread_session_is_branchless_rather_than_missing() {
    let db = coordinate_db().await;

    let error = job_branch_coordinate(&db, "job-thread")
        .await
        .expect_err("a thread session owns no branch");
    assert_eq!(
        error,
        JobLogicalHeadError::Branchless {
            job_id: "job-thread".to_string(),
            thread_owned: true,
        }
    );
}
#[tokio::test]
async fn a_branchless_job_without_an_owner_is_not_called_a_thread() {
    let db = coordinate_db().await;
    db.execute_script(
        "INSERT INTO jobs(id, project_id, status, uri_segment, node_name,
                              created_at, updated_at)
              VALUES ('job-orphan', 'project-a', 'running', 'node', 'node', 1, 1);",
    )
    .await
    .unwrap();

    let error = job_branch_coordinate(&db, "job-orphan")
        .await
        .expect_err("a job with no branch has no coordinate");
    assert_eq!(
        error,
        JobLogicalHeadError::Branchless {
            job_id: "job-orphan".to_string(),
            thread_owned: false,
        }
    );
}
#[tokio::test]
async fn an_absent_job_is_named_as_missing() {
    let db = coordinate_db().await;

    let error = job_branch_coordinate(&db, "job-nowhere")
        .await
        .expect_err("no job carries this id");
    assert_eq!(
        error,
        JobLogicalHeadError::MissingJob {
            job_id: "job-nowhere".to_string(),
        }
    );
}

async fn insert_job_row(
    db: &LocalDb,
    tree_hash: &str,
    check_name: &str,
    job_id: &str,
    passed: bool,
    ran_at: i64,
) {
    db.execute_script(format!(
        "INSERT INTO check_result_cache
               (project_id, tree_hash, input_hash, check_name, exit_code, passed,
                output_tail, duration_ms, ran_at, job_id)
             VALUES ('project-a', '{tree_hash}', '{tree_hash}', '{check_name}', {exit}, {passed},
                'out', 10, {ran_at}, '{job_id}');",
        exit = if passed { 0 } else { 1 },
        passed = if passed { 1 } else { 0 },
    ))
    .await
    .unwrap();
}
#[tokio::test]
async fn latest_passing_for_job_ignores_a_newer_sibling_branch() {
    let db = cache_db().await;
    insert_job_row(&db, "tree-mine", "frontend", "job-mine", true, 100).await;
    insert_job_row(&db, "tree-sibling", "frontend", "job-sibling", true, 200).await;

    let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].tree_hash, "tree-mine",
        "a sibling job's newer tree must not become this job's baseline"
    );
}
#[tokio::test]
async fn latest_passing_for_job_survives_a_newer_failure() {
    let db = cache_db().await;
    insert_job_row(&db, "tree-green", "frontend", "job-mine", true, 100).await;
    insert_job_row(&db, "tree-red", "frontend", "job-mine", false, 200).await;

    let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tree_hash, "tree-green");
    assert!(rows[0].passed);
}
#[tokio::test]
async fn latest_passing_for_job_picks_newest_green_per_check() {
    let db = cache_db().await;
    insert_job_row(&db, "tree-1", "frontend", "job-mine", true, 100).await;
    insert_job_row(&db, "tree-2", "frontend", "job-mine", true, 300).await;
    insert_job_row(&db, "tree-3", "rust", "job-mine", true, 200).await;

    let rows = list_latest_passing_check_results_for_job(db, "job-mine").unwrap();
    let observed: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r.check_name.as_str(), r.tree_hash.as_str()))
        .collect();
    assert_eq!(observed, vec![("frontend", "tree-2"), ("rust", "tree-3")]);
}
