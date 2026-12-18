pub use cairn_db::relations::*;

pub fn cites(text: &str, project: &str, number: i64) -> bool {
    [
        format!("{project}/{number}"),
        format!("cairn://p/{project}/{number}"),
    ]
    .iter()
    .any(|reference| {
        text.match_indices(reference).any(|(start, matched)| {
            let before = text[..start].chars().next_back();
            let after = text[start + matched.len()..].chars().next();
            !before.is_some_and(|c| c.is_alphanumeric() || "_-/:.".contains(c))
                && !after.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '-')
        })
    })
}

#[cfg(test)]
mod parent_tests {
    use cairn_db::turso::params;

    use super::*;
    use crate::issues::crud;
    use cairn_core_base::storage::LocalDb;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("parent-issue-relations.db").await
    }

    async fn seed_parent_child(db: &LocalDb) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent', 'p', 1, 'Parent', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at, parent_issue_id)
            VALUES('child', 'p', 2, 'Child', 'backlog', 'backlog', 'none', 2, 2, 'parent');
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('orphan', 'p', 3, 'Orphan', 'backlog', 'backlog', 'none', 3, 3);
            ",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn resolve_parent_branch_uses_live_parent_job_branch() {
        let db = migrated_db().await;
        seed_parent_child(&db).await;

        assert!(db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
            .await
            .unwrap()
            .is_none());
        assert!(db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "orphan").await }))
            .await
            .unwrap()
            .is_none());

        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO jobs(id, project_id, issue_id, status, branch, created_at, updated_at)
                     VALUES(?1, 'p', 'parent', 'blocked', 'agent/parent', 10, 10)",
                    params!["parent-job"],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let branch = db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
            .await
            .unwrap();
        assert_eq!(branch.as_deref(), Some("agent/parent"));
    }

    #[tokio::test]
    async fn resolve_parent_branch_ignores_terminal_parent_jobs() {
        let db = migrated_db().await;
        seed_parent_child(&db).await;

        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO jobs(id, project_id, issue_id, status, branch, created_at, updated_at)
                     VALUES(?1, 'p', 'parent', 'complete', 'agent/stale', 10, 10)",
                    params!["terminal-parent-job"],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let branch = db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
            .await
            .unwrap();
        assert!(branch.is_none());
    }

    #[tokio::test]
    async fn resolve_parent_branch_ignores_parent_job_on_a_different_issue() {
        let db = migrated_db().await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent-a', 'p', 1, 'Parent A', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent-b', 'p', 2, 'Parent B', 'backlog', 'backlog', 'none', 2, 2);
            INSERT INTO jobs(id, project_id, issue_id, status, branch, created_at, updated_at)
            VALUES('job-a', 'p', 'parent-a', 'blocked', 'agent/parent-a', 10, 10);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at, parent_issue_id, parent_job_id)
            VALUES('child', 'p', 3, 'Child', 'backlog', 'backlog', 'none', 3, 3, 'parent-b', 'job-a');
            ",
        )
        .await
        .unwrap();

        let branch = db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
            .await
            .unwrap();
        assert!(
            branch.is_none(),
            "a child under parent-b must not inherit the caller job's branch on parent-a: {branch:?}"
        );
    }

    #[tokio::test]
    async fn resolve_parent_branch_uses_matching_parent_job_even_when_terminal() {
        let db = migrated_db().await;
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
            VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
            VALUES('parent', 'p', 1, 'Parent', 'backlog', 'backlog', 'none', 1, 1);
            INSERT INTO jobs(id, project_id, issue_id, status, branch, created_at, updated_at)
            VALUES('coord-job', 'p', 'parent', 'complete', 'agent/coord', 10, 10);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at, parent_issue_id, parent_job_id)
            VALUES('child', 'p', 2, 'Child', 'backlog', 'backlog', 'none', 2, 2, 'parent', 'coord-job');
            ",
        )
        .await
        .unwrap();

        let branch = db
            .read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
            .await
            .unwrap();
        assert_eq!(branch.as_deref(), Some("agent/coord"));
    }

    #[tokio::test]
    async fn resolve_parent_branch_ignores_a_thread_childs_recorded_filer() {
        let db = migrated_db().await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','proj','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('thread','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,branch,created_at,updated_at) VALUES('session','thread','p','running','thread','agent/thread',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at) VALUES('parent','p',1,'Parent','backlog','backlog','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,branch,created_at,updated_at) VALUES('parent-job','p','parent','blocked','agent/parent',2,2);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,parent_thread_id,parent_job_id,created_at,updated_at) VALUES('child','p',2,'Child','backlog','backlog','none','thread','session',3,3);"
        ).await.unwrap();
        let resolve = || async {
            db.read(|conn| Box::pin(async move { resolve_parent_branch(conn, "child").await }))
                .await
                .unwrap()
        };
        assert_eq!(resolve().await, None, "a thread child inherits no branch");

        db.execute(
            "UPDATE issues SET parent_issue_id = 'parent', parent_thread_id = NULL WHERE id = 'child'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            resolve().await.as_deref(),
            Some("agent/parent"),
            "after re-parenting, the issue's own job wins over the thread filer"
        );
    }

    #[tokio::test]
    async fn list_children_returns_children_for_parent() {
        let db = migrated_db().await;
        seed_parent_child(&db).await;

        let children = crud::list_children(&db, "parent").await.unwrap();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].id, "child");
        assert_eq!(children[0].parent_issue_id.as_deref(), Some("parent"));
    }
}
