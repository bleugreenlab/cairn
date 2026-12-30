use cairn_common::executor_protocol::{
    CellOwnerRef, RepositoryLocator, ResidencyFence, ResidencyHolder,
};
use cairn_uri::CairnResource;
use tempfile::tempdir;

use super::create::ensure_terminal_slug_available;
use super::fixtures_tests::{block_on, init_git_checkout, seed, test_orchestrator};
use super::recovery::{terminal_slugs_for_lease, RestartPolicy};
use super::target::{
    resolve_terminal_resource_target, terminal_residency_acquisition, terminal_resource_for_job,
    TerminalResourceTarget,
};

fn lease_target(
    repo_path: &std::path::Path,
    branch: Option<String>,
    owner_ref: CellOwnerRef,
) -> TerminalResourceTarget {
    TerminalResourceTarget {
        slug: "direct".into(),
        job_id: Some("job-7".into()),
        project_id: "p".into(),
        run_id: Some("run-7".into()),
        cwd: repo_path.to_string_lossy().into_owned(),
        branch,
        repo_path: repo_path.to_string_lossy().into_owned(),
        owner_ref: Some(owner_ref),
        lease: None,
        selector: None,
        created_by_run_id: None,
        replaces: None,
        restart_policy: RestartPolicy::Auto,
    }
}

#[tokio::test]
async fn a_thread_session_resolves_its_own_terminal_target() {
    let db = cairn_core_base::storage::migrated_test_db("term_thread_target.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);",
    )
    .await
    .unwrap();
    let job_id = cairn_core::threads::ensure_thread_session(&db, "t-ux")
        .await
        .unwrap();

    let resource = cairn_uri::parse_uri("cairn://p/thr/t/thread-ux/terminal/smoke")
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .expect("a thread terminal path normalizes");
    assert!(matches!(resource, CairnResource::NodeTerminal { .. }));

    let target = resolve_terminal_resource_target(&db, &resource)
        .await
        .expect("a thread session's terminal target resolves");

    assert_eq!(target.slug, "smoke");
    assert_eq!(target.job_id.as_deref(), Some(job_id.as_str()));
    // WHY: `materialize_terminal_lease` overwrites this pre-lease cwd, so the
    // test asserts only that resolution produced a target.
    assert!(target.branch.is_none(), "a thread session owns no branch");
    let owner = target.owner_ref.expect("a thread terminal has an owner");
    assert_eq!(owner.job_id.as_deref(), Some(job_id.as_str()));
    assert_eq!(owner.node_kind.as_deref(), Some("thread-ux"));
    assert_eq!(
        (owner.issue_number, owner.execution_seq),
        (None, None),
        "a thread has no issue and no execution; the owner ref must say so \
         rather than report zero"
    );
}

#[tokio::test]
async fn a_dormant_threads_terminal_target_names_the_thread() {
    let db = cairn_core_base::storage::migrated_test_db("term_thread_dormant.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);",
    )
    .await
    .unwrap();
    let resource = cairn_uri::parse_uri("cairn://p/thr/t/thread-ux/terminal/smoke")
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .unwrap();
    resolve_terminal_resource_target(&db, &resource)
        .await
        .err()
        .expect("a thread with no session has no terminal target");
}

#[tokio::test]
async fn every_owner_of_a_pane_resolves_its_terminal_resource() {
    let db = cairn_core_base::storage::migrated_test_db("term_resource_for_job.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-thr', 'default', 'Threads', 'thr', '/tmp/thr', 1, 1);
             INSERT INTO threads (id, project_id, name, created_at, updated_at)
             VALUES ('t-ux', 'p-thr', 'thread-ux', 2, 2);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('i-9', 'p-thr', 9, 'Node work', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('e-9', 'build', 'i-9', 'p-thr', 'running', 1, 2);
             INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-node', 'e-9', 'i-9', 'p-thr', 'running', 'builder', 'Builder', 1, 1);
             INSERT INTO jobs (id, parent_job_id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-task', 'j-node', 'e-9', 'i-9', 'p-thr', 'running', 'probe', 'Explore', 2, 2);
             INSERT INTO jobs (id, parent_job_id, execution_id, issue_id, project_id, agent_config_id, status, uri_segment, node_name, created_at, updated_at)
             VALUES ('j-flow', 'j-node', 'e-9', 'i-9', 'p-thr', 'workflow', 'running', 'ship', 'Workflow', 3, 3);",
    )
    .await
    .unwrap();
    let session_job = cairn_core::threads::ensure_thread_session(&db, "t-ux")
        .await
        .unwrap();

    let node = terminal_resource_for_job(&db, "j-node", "smoke".to_string())
        .await
        .expect("an issue node resolves its terminal");
    assert!(
        matches!(
            &node,
            CairnResource::NodeTerminal { project, number: 9, exec_seq: 2, node_id, slug }
                if project == "thr" && node_id == "builder" && slug == "smoke"
        ),
        "{node:?}"
    );

    let task = terminal_resource_for_job(&db, "j-task", "smoke".to_string())
        .await
        .expect("a sub-agent task resolves its terminal");
    assert!(
        matches!(
            &task,
            CairnResource::TaskTerminal { project, number: 9, exec_seq: 2, node_id, task_name, slug }
                if project == "thr" && node_id == "builder" && task_name == "probe" && slug == "smoke"
        ),
        "{task:?}"
    );

    let workflow = terminal_resource_for_job(&db, "j-flow", "smoke".to_string())
        .await
        .expect("a workflow resolves its terminal");
    assert!(
        matches!(
            &workflow,
            CairnResource::NodeTerminal { project, number: 9, exec_seq: 2, node_id, slug }
                if project == "thr" && node_id == "ship" && slug == "smoke"
        ),
        "a workflow is a node by its own segment, not a task under its parent: {workflow:?}"
    );

    let thread = terminal_resource_for_job(&db, &session_job, "smoke".to_string())
        .await
        .expect("a thread session resolves its terminal instead of 'Job not found'");
    assert!(
        matches!(
            &thread,
            CairnResource::NodeTerminal { project, number: 0, exec_seq: 0, node_id, slug }
                if project == "thr" && node_id == "thread-ux" && slug == "smoke"
        ),
        "{thread:?}"
    );
    assert_eq!(
        thread.to_uri(),
        "cairn://p/thr/t/thread-ux/terminal/smoke",
        "the UI path lands on the address the agent writes"
    );
    let target = resolve_terminal_resource_target(&db, &thread)
        .await
        .expect("the resolved resource round-trips to its owning job");
    assert_eq!(target.job_id.as_deref(), Some(session_job.as_str()));

    terminal_resource_for_job(&db, "nope", "smoke".to_string())
        .await
        .expect_err("an unknown job is still an error");
}

#[tokio::test]
async fn ambient_job_terminal_acquisition_preserves_owner_and_uses_live_checkout_head() {
    let db = cairn_core_base::storage::migrated_test_db("term_ambient_acquire.db").await;
    let orch = test_orchestrator(db);
    let checkout = tempdir().unwrap();
    let head = init_git_checkout(checkout.path());
    let owner_ref = CellOwnerRef {
        project_id: "p".into(),
        project_key: Some("p".into()),
        issue_number: Some(7),
        job_id: Some("job-7".into()),
        execution_seq: Some(2),
        node_kind: Some("builder".into()),
    };
    let target = lease_target(checkout.path(), None, owner_ref.clone());

    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();

    assert_eq!(
        request.holder,
        ResidencyHolder::ProjectTerminals {
            project_id: "job-7".into()
        },
        "a terminal with no managed branch holds a residency over the live checkout"
    );
    assert_eq!(request.owner_ref, Some(owner_ref));
    assert_eq!(request.initial_base_commit, head);
    assert_eq!(
        request.repository,
        RepositoryLocator::ExistingCheckout {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: checkout.path().to_string_lossy().into_owned(),
        }
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn managed_job_terminal_acquisition_declares_the_job_execution_home() {
    let db = cairn_core_base::storage::migrated_test_db("term_managed_acquire.db").await;
    let checkout = tempdir().unwrap();
    init_git_checkout(checkout.path());
    db.execute_script(format!(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','{}',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, node_name, status, created_at, updated_at) VALUES('job-7','p','i','e','builder','builder','running',1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-7','p','i','job-7','live',1,1);
            ",
        checkout.path().to_string_lossy()
    ))
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
    let expected = cairn_core_base::jj::bookmark_commit(&jj, &store, "main").unwrap();
    let target = lease_target(
        checkout.path(),
        Some("main".into()),
        CellOwnerRef::default(),
    );

    let request = terminal_residency_acquisition(&orch, &target)
        .await
        .unwrap();

    assert_eq!(
        request.holder,
        ResidencyHolder::Job {
            job_id: "job-7".into()
        },
        "a terminal on a job's managed branch joins that job's environment"
    );
    assert_eq!(request.initial_base_commit, expected);
    assert_eq!(
        request.owner_ref,
        Some(CellOwnerRef {
            project_id: "p".into(),
            project_key: Some("p".into()),
            issue_number: Some(7),
            job_id: Some("job-7".into()),
            execution_seq: Some(2),
            node_kind: Some("builder".into()),
        })
    );
    assert_eq!(
        request.repository,
        RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: checkout.path().to_string_lossy().into_owned(),
        }
    );
}

#[tokio::test]
async fn every_surface_of_a_job_declares_the_same_execution_home() {
    let db = cairn_core_base::storage::migrated_test_db("term_home_convergence.db").await;
    db.execute_script(
        "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',7,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','rec','i','p','running',1,2);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, node_name, status, created_at, updated_at) VALUES('job-7','p','i','e','builder','builder','running',1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, status, created_at, updated_at) VALUES('run-7','p','i','job-7','live',1,1);
            ",
    )
    .await
    .unwrap();

    let from_run = cairn_core::internal::fleet::residency::job_residency_request(
        &db, "job-7", "commit-a", 9_000, 1_000,
    )
    .await
    .unwrap();
    let from_terminal = cairn_core::internal::fleet::residency::job_residency_request(
        &db, "job-7", "commit-b", 5_000, 2_000,
    )
    .await
    .unwrap();

    assert_eq!(
        from_run.holder, from_terminal.holder,
        "a moving coordinate must not read as a second environment"
    );
    assert_eq!(
        from_run.repository.identity(),
        from_terminal.repository.identity()
    );
    assert_eq!(from_run.owner_ref, from_terminal.owner_ref);
    assert_eq!(from_run.footprint, from_terminal.footprint);
    assert_eq!(from_run.death_policy, from_terminal.death_policy);
}

#[tokio::test]
async fn shared_lease_restart_excludes_completed_one_shots() {
    let db = cairn_core_base::storage::migrated_test_db("term_shared_restart_set.db").await;
    seed(&db).await;
    db.execute_script(
        "UPDATE job_terminals SET status = 'exited', residency_holder = 'job:j', residency_incarnation_id = 'inc', cell_epoch = 7 WHERE id = 't';
             INSERT INTO job_terminals(id, job_id, session_id, command, title, status, created_at, slug, residency_holder)
             VALUES('interactive','j','s2','','Shell','running',2,'shell','job:j');
             INSERT INTO job_terminals(id, job_id, session_id, command, title, status, created_at, slug, residency_holder)
             VALUES('watch','j','s3','bun test --watch','Watch','running',3,'watch','job:j');",
    )
    .await
    .unwrap();

    db.execute_script("UPDATE job_terminals SET residency_incarnation_id = 'inc', cell_epoch = 7 WHERE residency_holder = 'job:j';").await.unwrap();
    let fence = ResidencyFence {
        holder: ResidencyHolder::Job { job_id: "j".into() },
        incarnation_id: "inc".into(),
        cell_epoch: 7,
    };
    let slugs = terminal_slugs_for_lease(&db, &fence, &std::collections::HashSet::new())
        .await
        .unwrap();

    assert_eq!(slugs, vec!["shell", "watch"]);
}

#[test]
fn resolve_task_terminal_targets_child_job_and_scopes_slug_collisions() {
    let db = block_on(cairn_core_base::storage::migrated_test_db(
        "term_resolve_task.db",
    ));
    let orch = test_orchestrator(db);
    block_on(seed(&orch.db.local));
    let resource = CairnResource::TaskTerminal {
        project: "p".to_string(),
        number: 7,
        exec_seq: 2,
        node_id: "builder".to_string(),
        task_name: "Explore".to_string(),
        slug: "run-1".to_string(),
    };

    let target = block_on(resolve_terminal_resource_target(&orch.db.local, &resource)).unwrap();
    assert_eq!(target.job_id.as_deref(), Some("task-j"));
    assert_eq!(target.slug, "run-1");
    assert!(block_on(ensure_terminal_slug_available(&orch.db.local, &target)).is_err());

    let parent_resource = CairnResource::NodeTerminal {
        project: "p".to_string(),
        number: 7,
        exec_seq: 2,
        node_id: "builder".to_string(),
        slug: "task-only".to_string(),
    };
    let parent_target = block_on(resolve_terminal_resource_target(
        &orch.db.local,
        &parent_resource,
    ))
    .unwrap();
    assert!(block_on(ensure_terminal_slug_available(
        &orch.db.local,
        &parent_target
    ))
    .is_ok());
}
