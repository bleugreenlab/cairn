use cairn_core::runs::batches::held::testing::*;
use cairn_core::runs::batches::held::*;
use cairn_core_base::storage::RowExt;

#[tokio::test]
async fn an_unattributed_held_delta_stays_refused_across_resolution_and_reopen() {
    for (attempt, held_at) in [("attempt-before", 100), ("attempt-after", 300)] {
        unattributed_held_delta_is_stranded(attempt, held_at).await;
    }
}

async fn unattributed_held_delta_is_stranded(attempt: &str, held_at: i64) {
    let db = cairn_core_base::storage::migrated_test_db("held-unattributed.db").await;
    db.execute_script(format!(
        "
        INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
        INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('project', 'w', 'Proj', 'proj', '/nonexistent/proj', 1, 1);
        INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
         VALUES('issue-1', 'project', 3, 'Issue', 'active', 'idle', 'none', 1, 1);
        INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, current_session_id, created_at, updated_at)
         VALUES('job', 'project', 'issue-1', 'builder', 'running', 'feature', 's-new', 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, terminal_reason, created_at, closed_at, updated_at)
         VALUES('s-old', 'job', 'claude', 'closed', 'issue_merged', 1, 200, 200);
        INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
         VALUES('s-new', 'job', 'claude', 'open', 400, 400);
        INSERT INTO held_publications(attempt_id, project_id, store_path, repository_path, branch,
            job_id, base_commit, delta_commit, commit_message, reference, status, last_error,
            created_at, updated_at)
         VALUES('{attempt}', 'project', '/nonexistent/store', '/nonexistent/repo', 'feature',
            'job', 'base', 'delta', 'old work', 'refs/cairn/stranded/job/{attempt}', 'held',
            'contention', {held_at}, {held_at});
        ",
    ))
    .await
    .unwrap();
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
            .unwrap(),
    );
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(db),
            search,
        )),
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);

    let rows = held_rows(&orch.db.local, "project", "feature")
        .await
        .unwrap();
    let [row] = rows.as_slice() else {
        panic!("{attempt}: expected the one held row");
    };
    let retired = match unattributed_row_authority(&orch, row).await {
        Err(RowRefusal::Retired(retired)) => retired,
        Err(RowRefusal::Failed(error)) => panic!("{attempt}: not retired: {error}"),
        Err(RowRefusal::Conflicted { .. }) => panic!("{attempt}: not retired: conflicted"),
        Ok(()) => panic!("{attempt}: an unattributed row was authorized"),
    };
    let Drained::Note(_) = strand_retired(&orch.db.local, row, &retired).await else {
        panic!("{attempt}: expected a refusal note");
    };
    let (status, reference) = orch
        .db
        .local
        .query_opt(
            "SELECT status, reference FROM held_publications WHERE attempt_id = ?1",
            (attempt.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, "stranded", "{attempt}: the row stops waiting");
    assert_eq!(
        reference,
        Some(format!("refs/cairn/stranded/job/{attempt}")),
        "{attempt}: the recovery ref is kept"
    );
    assert!(held_rows(&orch.db.local, "project", "feature")
        .await
        .unwrap()
        .is_empty());
}
