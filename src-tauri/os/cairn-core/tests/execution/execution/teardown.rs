use cairn_core::execution::teardown::retire_branch_for_test as retire_branch;
use cairn_core::execution::teardown::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

mod tests {
    use super::*;

    #[tokio::test]
    async fn retry_finds_resolved_source_of_branch_dependent_descendants() {
        let db = cairn_core_base::storage::migrated_test_db("dependent-resource-retry.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1),('other','w','O','other','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('source','p',1,'S','merged',1,1),('dependent','p',2,'D','active',1,1),
                     ('unrelated','other',1,'O','closed',1,1);
             INSERT INTO jobs(id,project_id,issue_id,parent_job_id,branch,base_branch,status,created_at,updated_at)
               VALUES('producer','p','source',NULL,'agent/source','main','complete',1,1),
                     ('reviewer','p','dependent',NULL,'agent/reviewer','agent/source','cancelled',1,1),
                     ('child','p',NULL,'reviewer',NULL,NULL,'cancelled',1,1),
                     ('foreign','other','unrelated',NULL,'agent/source','main','complete',1,1);"
        ).await.unwrap();
        assert_eq!(
            resolved_resource_issues(&db, "child").await.unwrap(),
            vec![("source".into(), "merged".into())]
        );
        assert!(issue_resource_jobs(&db, "source")
            .await
            .unwrap()
            .contains(&"child".into()));
        assert_eq!(
            issue_output_jobs(&db, "source").await.unwrap(),
            vec!["producer".to_string()],
            "dependent issue output must not expire before its own issue resolves"
        );
    }

    #[tokio::test]
    async fn project_process_ids_include_thread_and_project_runs() {
        let db = cairn_core_base::storage::migrated_test_db("project-process-ids.db").await;
        db.execute_batch(
            r#"
            INSERT INTO workspaces(id, name, created_at, updated_at)
              VALUES ('ws-process', 'Process', 1, 1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES ('project-process', 'ws-process', 'Process', 'PROCESS', '', 1, 1);
            INSERT INTO threads(id, project_id, name, created_at, updated_at)
              VALUES ('thread-process', 'project-process', 'thread', 1, 1);
            INSERT INTO jobs(id, project_id, thread_id, status, created_at, updated_at)
              VALUES ('thread-job', 'project-process', 'thread-process', 'running', 1, 1);
            INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
              VALUES ('thread-run', 'project-process', 'thread-job', 'running', 1, 1);
            INSERT INTO runs(id, project_id, status, created_at, updated_at)
              VALUES ('project-run', 'project-process', 'running', 1, 1);
            "#,
        )
        .await
        .unwrap();

        let (mut job_ids, mut run_ids) = project_process_ids(&db, "project-process").await.unwrap();
        job_ids.sort();
        run_ids.sort();
        assert_eq!(job_ids, ["thread-job"]);
        assert_eq!(run_ids, ["project-run", "thread-run"]);
    }

    async fn insert_event(db: &LocalDb, id: &str, seq: i64, event_type: &str, data: &str) {
        db.execute(
            "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES (?1, 'run', ?2, ?2, ?3, ?4, ?2)",
            params![id, seq, event_type, data],
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(jj)]
    async fn a_resolved_branch_is_retired_only_as_its_landing_recorded_it() {
        let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
            eprintln!("skipping: jj not resolvable");
            return;
        };
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let workspaces = tempfile::tempdir().unwrap();
        cairn_core_base::jj::tests::init_project(project.path());
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = cairn_core_base::jj::project_store_dir(home.path(), project.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, project.path()).unwrap();
        let sealed = |branch: &str, file: &str| {
            let node = workspaces.path().join(branch.replace('/', "-"));
            if !node.exists() {
                cairn_core_base::jj::add_workspace(&jj, &store, &node, branch, "main", None)
                    .unwrap();
            }
            std::fs::write(node.join(file), format!("{file}\n")).unwrap();
            cairn_core_base::jj::seal(&jj, &node, file, None).unwrap();
            cairn_core_base::jj::head_commit(&jj, &node).unwrap()
        };
        let (landed, moved, unrecorded) = ("agent/landed", "agent/moved", "agent/unrecorded");
        let landed_at = sealed(landed, "landed.rs");
        let moved_at = sealed(moved, "moved.rs");
        sealed(moved, "after-the-landing.rs");
        sealed(unrecorded, "unrecorded.rs");
        jj.run(&store, &["git", "export"], "export the fixture")
            .unwrap();
        let git_dir = cairn_core_base::jj::store_git_dir(&store).unwrap();
        let update_ref = |branch: &str, to: &str| {
            let status = std::process::Command::new("git")
                .arg(format!("--git-dir={}", git_dir.display()))
                .args(["update-ref", &format!("refs/heads/{branch}"), to])
                .status()
                .unwrap();
            assert!(status.success());
        };

        let db = cairn_core_base::storage::migrated_test_db("teardown-retire.db").await;
        db.execute_script(format!(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj','ws','P','p','{repo}','main',1,1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue','proj',1,'T','merged',1,1), ('other','proj',2,'O','active',1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('exec','r','running',1);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch,
                                        status, opened_at, updated_at, merged_at, merged_commit, merged_source_commit)
               VALUES ('mr-l','job-l','proj','issue','PR','{landed}','main','merged',1,1,2,'x','{landed_at}'),
                      ('mr-m','job-m','proj','issue','PR','{moved}','main','merged',1,1,2,'x','{moved_at}'),
                      ('mr-u','job-u','proj','issue','PR','{unrecorded}','main','merged',1,1,2,'x',NULL);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, branch, base_branch, status, created_at, updated_at)
               VALUES ('cut','exec','proj','other','agent/cut','{unrecorded}','running',1,1);",
            repo = project.path().display(),
        ))
        .await
        .unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let db_state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(db),
            search,
        ));
        let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
            db_state,
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            home.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.clone())
        .build();
        crate::execution::arm(&orch);
        let repo = project.path().to_str().unwrap().to_string();
        let retire = |branch: &str, reason: TeardownReason| {
            let target = BranchTarget {
                project_id: "proj".into(),
                branch: branch.into(),
                repo_path: repo.clone(),
                job_ids: Vec::new(),
            };
            let orch = &orch;
            async move { retire_branch(orch, &orch.db.local, "issue", &target, reason).await }
        };
        let state =
            |branch: &str| cairn_core_base::jj::read_local_branch_state(&store, branch).unwrap();

        let main = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
        update_ref(landed, &main);
        retire(landed, TeardownReason::Merged).await;
        assert!(
            state(landed).bookmark.is_some(),
            "a git ref its bookmark does not account for keeps it"
        );
        update_ref(landed, &landed_at);

        retire(landed, TeardownReason::Merged).await;
        let gone = state(landed);
        assert_eq!(
            (gone.bookmark, gone.git_ref),
            (None, None),
            "retired as its landing recorded it"
        );

        retire(moved, TeardownReason::Merged).await;
        assert!(
            state(moved).bookmark.is_some(),
            "an owner commit after the landing keeps it"
        );

        retire(unrecorded, TeardownReason::Discarded).await;
        assert!(
            state(unrecorded).bookmark.is_some(),
            "live work cut from it keeps it, even discarded"
        );
        orch.db
            .local
            .execute("UPDATE jobs SET status = 'complete' WHERE id = 'cut'", ())
            .await
            .unwrap();
        retire(unrecorded, TeardownReason::Merged).await;
        assert!(
            state(unrecorded).bookmark.is_some(),
            "no recorded commit, and ancestry says it has not landed"
        );
        retire(unrecorded, TeardownReason::Discarded).await;
        assert!(
            state(unrecorded).bookmark.is_none(),
            "discarded work needs no landing proof"
        );

        retire("main", TeardownReason::Discarded).await;
        assert!(
            state("main").bookmark.is_some(),
            "the project default is never retired"
        );

        let owed = sealed("agent/owed", "owed.rs");
        jj.run(&store, &["git", "export"], "export the owed branch")
            .unwrap();
        let key = cairn_core::internal::orchestrator::base_advance::preparation::journal_store_key(
            &store,
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO branch_advance_acceptances
                   (id, project_id, store_path, branch, head_before, head_after, base_branch,
                    base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                    status, created_at)
                 VALUES ('owed', 'proj', ?1, 'agent/owed', 'b', 'a', 'main', 'm', 'op', '[]', '[]',
                         'unknown', 1)",
                params![key],
            )
            .await
            .unwrap();
        retire("agent/owed", TeardownReason::Discarded).await;
        assert_eq!(
            state("agent/owed").bookmark.as_deref(),
            Some(owed.as_str()),
            "an unsettled write keeps the branch, even discarded"
        );

        let fenced = sealed("agent/fenced", "fenced.rs");
        jj.run(&store, &["git", "export"], "export the fenced branch")
            .unwrap();
        let fenced_state = cairn_vcs::BookmarkState::normal(&fenced);
        cairn_core::internal::orchestrator::branch_recovery::record_recoveries(
            &orch.db.local,
            "proj",
            &store,
            Some("agent/fenced"),
            cairn_core::internal::orchestrator::branch_recovery::BUDGET_AUTOMATIC,
            "fixture",
            vec![cairn_core_base::jj::RecoveryCoordinates {
                scope: cairn_core_base::jj::RecoveryScope::Branch,
                phase: cairn_core_base::jj::RollbackFailurePhase::ExportUnverified,
                pre_op: None,
                pre_view: None,
                pre_git: None,
                failed_view: None,
                bookmarks: vec![cairn_core_base::jj::BookmarkRecovery {
                    bookmark: "agent/fenced".into(),
                    pre: fenced_state.clone(),
                    pre_git: Some(fenced.clone()),
                    failed: fenced_state,
                }],
                survivors: vec![],
                evidence: vec!["fixture".into()],
            }],
        )
        .await
        .unwrap();
        retire("agent/fenced", TeardownReason::Discarded).await;
        assert_eq!(
            state("agent/fenced").bookmark.as_deref(),
            Some(fenced.as_str()),
            "a head a recovery fence holds is kept, even discarded"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn teardown_preserves_a_head_held_by_a_recovery_fence() {
        use cairn_core::internal::orchestrator::branch_recovery;
        let home = tempfile::tempdir().unwrap();
        let db = cairn_core_base::storage::migrated_test_db("teardown-recovery-fence.db").await;
        let repo = home.path().join("repo");
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('proj', 'default', 'P', 'p', '{}', 'main', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue', 'proj', 1, 'T', 'merged', 1, 1);
             INSERT INTO jobs(id, project_id, issue_id, branch, status, created_at, updated_at)
             VALUES ('job', 'proj', 'issue', 'agent/fenced', 'complete', 1, 1);",
            repo.to_string_lossy().replace('\'', "''"),
        )).await.unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let mut git = cairn_core_base::services::testing::MockGitClient::new();
        git.expect_branch_exists().times(0);
        let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new()
                    .with_git(git)
                    .build(),
            ),
            home.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);
        let store = cairn_core_base::jj::project_store_dir(home.path(), &repo);
        let state = cairn_vcs::BookmarkState::normal(&"a".repeat(40));
        let coordinates = cairn_core_base::jj::RecoveryCoordinates {
            scope: cairn_core_base::jj::RecoveryScope::Branch,
            phase: cairn_core_base::jj::RollbackFailurePhase::ExportUnverified,
            pre_op: None,
            pre_view: None,
            pre_git: None,
            failed_view: None,
            bookmarks: vec![cairn_core_base::jj::BookmarkRecovery {
                bookmark: "agent/fenced".into(),
                pre: state.clone(),
                pre_git: Some("a".repeat(40)),
                failed: state,
            }],
            survivors: vec![],
            evidence: vec!["fixture".into()],
        };
        branch_recovery::record_recoveries(
            &orch.db.local,
            "proj",
            &store,
            Some("agent/fenced"),
            branch_recovery::BUDGET_AUTOMATIC,
            "fixture",
            vec![coordinates],
        )
        .await
        .unwrap();
        cleanup_issue_jobs(
            &orch,
            TeardownScope::DeletedIssue("issue".into()),
            TeardownReason::Discarded,
        )
        .await
        .unwrap();
        assert_eq!(
            branch_recovery::fences(&orch.db.local, &store)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn protection_seeks_jobs_on_project_and_branch() {
        let db = cairn_core_base::storage::migrated_test_db("teardown-protection-plan.db").await;
        let plan = cairn_core_base::storage::query_plan(
            &db,
            PROTECTION_SQL,
            vec!["p".into(), "agent/x".into()],
        )
        .await;
        assert!(
            plan.lines().any(|step| step
                == "SEARCH j USING INDEX idx_jobs_project_branch (project_id=? AND branch=?)"),
            "the owner lookup must seek jobs on project and branch, got\n{plan}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleted_issue_teardown_does_not_archive() {
        let home = tempfile::tempdir().unwrap();
        let db = cairn_core_base::storage::migrated_test_db("teardown-delete-no-archival.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj','ws','P','p','/nonexistent','main',1,1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue','proj',1,'T','active',1,1);
             INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('exec','r','complete',1);
             INSERT INTO jobs(id, execution_id, project_id, issue_id, status, created_at, updated_at)
               VALUES ('job','exec','proj','issue','complete',1,1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES ('run','job','proj','exited',1,1);",
        )
        .await
        .unwrap();
        insert_event(
            &db,
            "u1",
            1,
            "user",
            &cairn_core_base::storage::event_fixture::user_text("hi"),
        )
        .await;
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let db_state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(db),
            search,
        ));
        let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
            db_state,
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            home.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        crate::execution::arm(&orch);

        cleanup_issue_jobs(
            &orch,
            TeardownScope::DeletedIssue("issue".to_string()),
            TeardownReason::Discarded,
        )
        .await
        .unwrap();
        assert_eq!(
            cairn_core_base::archival::testing::event_columns(&orch.db.local, "u1")
                .await
                .0
                .as_deref(),
            Some("full")
        );
    }
}
