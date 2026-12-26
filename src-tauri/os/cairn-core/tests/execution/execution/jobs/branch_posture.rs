use cairn_core::execution::jobs::branch_posture::*;
use cairn_core_base::storage::LocalDb;

mod tests {
    use super::*;

    async fn seed(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p','main',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i','p',1,'Issue','active','none',1,1),
                      ('i-base','p',2,'Mission','active','none',1,1),
                      ('i-legacy','p',3,'Older','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t','p','topic','active','none',1,1);
             INSERT INTO executions(id, issue_id, project_id, recipe_id, status, started_at, seq, snapshot)
               VALUES ('e-new','i','p','build','running',1,1,'{\"branchTarget\":\"new\"}'),
                      ('e-base','i-base','p','coordinator','running',1,1,'{\"branchTarget\":\"base\"}'),
                      ('e-legacy','i-legacy','p','build','running',1,1,'{}');
             INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, node_name, created_at, updated_at)
               VALUES ('held','e-new','builder','i','p','pending',NULL,'main','builder','Builder',1,1),
                      ('legacy-held','e-legacy','builder','i-legacy','p','pending',NULL,'main','builder','Builder',1,1),
                      ('started','e-new','builder','i','p','running','agent/prj-1-builder-0','main','started','Builder',1,1),
                      ('on-default','e-new','builder','i','p','running','main','main','on-default','Builder',1,1),
                      ('base','e-base','coordinator','i-base','p','running',NULL,'main','coordinator','Coordinator',1,1),
                      ('call','e-new',NULL,'i','p','running',NULL,NULL,'call','call',1,1),
                      ('ran-branchless','e-new','builder','i','p','running',NULL,'main','ran','Builder',1,1);
             INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
               VALUES ('r-ran','p','ran-branchless','live',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('thread','t','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
        db
    }

    async fn posture(db: &LocalDb, job: &str) -> BranchPosture {
        branch_posture(db, job).await.unwrap().expect("seeded job")
    }

    #[tokio::test]
    async fn a_missing_branch_is_unminted_unless_the_execution_declared_base() {
        let db = seed("branch-posture-kinds.db").await;
        let unminted_node = BranchPosture::Unminted {
            base_branch: "main".into(),
            recipe_node: true,
            has_run: false,
        };
        assert_eq!(posture(&db, "held").await, unminted_node);
        assert_eq!(
            posture(&db, "legacy-held").await,
            unminted_node,
            "a snapshot written before branch targets existed ran under `new`"
        );
        assert_eq!(posture(&db, "base").await, BranchPosture::DeclaredBase);
        assert_eq!(posture(&db, "thread").await, BranchPosture::Thread);
        assert_eq!(
            posture(&db, "call").await,
            BranchPosture::Unminted {
                base_branch: "main".into(),
                recipe_node: false,
                has_run: false,
            },
            "a branchless call falls through to the project default"
        );
        assert_eq!(
            posture(&db, "started").await,
            BranchPosture::Own {
                branch: "agent/prj-1-builder-0".into(),
                is_default: false
            }
        );
        assert!(branch_posture(&db, "ghost").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn only_a_job_on_its_own_branch_or_a_declared_base_may_commit() {
        let db = seed("branch-posture-commit.db").await;
        let node = "cairn://p/prj/1/1/builder";

        posture(&db, "held")
            .await
            .commit_refusal(node)
            .expect("an unstarted node may not commit");
        posture(&db, "on-default")
            .await
            .commit_refusal(node)
            .expect("a job whose branch is the default may not commit");
        assert!(posture(&db, "call")
            .await
            .commit_refusal(node)
            .is_some_and(|refusal| refusal.contains("may read but not commit")));

        assert!(
            posture(&db, "ran-branchless")
                .await
                .commit_refusal(node)
                .is_some(),
            "a node that ran without its branch still may not commit"
        );
        assert_eq!(posture(&db, "base").await.commit_refusal(node), None);
        assert_eq!(posture(&db, "started").await.commit_refusal(node), None);
    }

    #[tokio::test]
    async fn only_an_unstarted_recipe_node_is_refused_a_turn() {
        let db = seed("branch-posture-turn.db").await;
        unstarted_node_refusal(&db, "held")
            .await
            .unwrap()
            .expect("a node that never started takes no turn");
        for job in [
            "started",
            "ran-branchless",
            "base",
            "call",
            "thread",
            "ghost",
        ] {
            assert_eq!(
                unstarted_node_refusal(&db, job).await.unwrap(),
                None,
                "{job} may take a turn"
            );
        }
    }
}
