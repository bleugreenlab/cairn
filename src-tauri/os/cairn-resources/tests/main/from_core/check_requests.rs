//! Moved from cairn-core `execution/checks/requests_tests.rs`.

use cairn_core::internal::execution::checks::requests::testing::*;
use cairn_core::internal::execution::checks::requests::*;
use cairn_core::internal::orchestrator::Orchestrator;

/// A request counts on its requester whatever the requester's status, from
/// the accept that files it to the settle that ends it, each refreshing the
/// requester in its own transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accept_and_settle_store_the_requesters_queue_activity() {
    use cairn_core::internal::execution::queue::testing::{
        assert_activity, seed_execution, seed_job, seed_project,
    };
    let db = cairn_core::internal::storage::migrated_test_db("check-request-activity.db").await;
    seed_project(&db).await;
    let orch = cairn_resources::testing::test_orchestrator(db);
    let db = orch.db.local.clone();
    for (n, status) in [(1, "complete"), (2, "pending")] {
        let (execution, job) = (format!("e{n}"), format!("j{n}"));
        seed_execution(&db, n, &execution).await;
        seed_job(&db, &execution, &job, status).await;
        cairn_core::internal::execution::queue::testing::seed_stored_status(&db).await;
        assert_activity(&db, &execution, "dormant", "seeding").await;

        let mut filed = spec("rust-tests", None);
        filed.subject_job_id = job.clone();
        filed.requester_job_id = Some(job.clone());
        let accepted = accept(
            &db,
            &filed,
            "rust-tests",
            &Coordinate::Commit(format!("c{n}")),
        )
        .await
        .unwrap();
        assert_activity(
            &db,
            &execution,
            "active",
            &format!("accept on a {status} job"),
        )
        .await;

        let open = load_request(&db, "p", &accepted.id).await.unwrap().unwrap();
        // A second settle of the same open row (a late answer, a racing
        // cancel) finds it settled and moves nothing; the count's CHECK would
        // refuse a decrement below zero.
        for _ in 0..2 {
            settle(
                &orch,
                &db,
                &open,
                CheckRequestAnswer::Failed {
                    error: "done".into(),
                },
            )
            .await;
        }
        assert_activity(
            &db,
            &execution,
            "dormant",
            &format!("settle on a {status} job"),
        )
        .await;
    }
}

/// Write `files` into `repo` and commit them; the new head.
fn commit(repo: &std::path::Path, files: &[(&str, &str)], message: &str) -> String {
    use cairn_vcs::jj::testing::{git, git_stdout};
    for (path, content) in files {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git_stdout(repo, &["rev-parse", "HEAD"])
}

const THREAD: &str = "design-review";
const THREAD_RUN: &str = "run-thread";
const THREAD_HOME: &str = "cairn://p/proj/design-review";

/// A thread with a live session run, the writer every `cairn:~/` write from
/// that session (and `cairn check run` in its batches) is attributed to.
fn thread_rows_sql() -> String {
    format!(
        "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
           VALUES('th','p','{THREAD}','active','none',1,1);
         INSERT INTO jobs(id,project_id,thread_id,node_name,status,uri_segment,created_at,updated_at)
           VALUES('job-thread','p','th','Thread','running','thread',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('{THREAD_RUN}','p','job-thread','live',1,1);"
    )
}

/// A write as the thread's session run, through the write handler: the path
/// an agent's `write` and the CLI's filing both take.
async fn write_as_thread(orch: &Orchestrator, payload: serde_json::Value) -> String {
    thread_write(orch, payload, false).await
}

async fn thread_write(orch: &Orchestrator, payload: serde_json::Value, preview: bool) -> String {
    checks_write(orch, THREAD_RUN, payload, preview).await
}

async fn checks_write(
    orch: &Orchestrator,
    run_id: &str,
    payload: serde_json::Value,
    preview: bool,
) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.into()),
        tool: "write".into(),
        payload: serde_json::json!({ "changes": [{
            "target": "cairn:~/checks", "mode": "append", "payload": payload
        }], "preview": preview }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_mcp::handlers::write::handle_write(orch, &request).await
}

async fn read_uri(orch: &Orchestrator, uri: &str) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "read_issue_resource".into(),
        payload: serde_json::json!({ "uri": uri }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_mcp::handlers::issue_resources::handle_read_issue_resource(orch, &request).await
}

/// A thread files a check request through its own `cairn:~/checks` exactly as
/// a node does: the row names the thread's home as its requester and the
/// revision it was given, the lane runs to a verdict, and the verdict is in
/// the project ledger for that revision, where anyone can cite it. The
/// thread's checks read shows the request and offers the revision as
/// required.
#[test]
#[serial_test::serial(jj)]
fn a_threads_request_records_a_verdict_in_the_ledger() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_vcs::jj::testing::{init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let os = std::env::consts::OS;
    let other = if os == "linux" { "macos" } else { "linux" };
    let config = format!(
        "checks:\n  unit:\n    command: echo ok\n    when: review\n  incompatible:\n    command: echo other\n    verdictPlatforms: [{other}]\n"
    );
    commit(&repo, &[(".cairn/config.yaml", &config)], "declare unit");
    cairn_core::internal::stack_headroom::within_budget(
        "thread check request",
        move || async move {
            let config_dir = home.path().to_path_buf();
            let local = std::sync::Arc::new(
                cairn_core::internal::storage::LocalDb::open_migrated_for_test(
                    config_dir.join("checks.db"),
                )
                .await
                .unwrap(),
            );
            local
            .execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
                   VALUES('p','ws','P','proj','{}','main',1,1);
                 {}",
                repo.to_string_lossy(),
                thread_rows_sql()
            ))
            .await
            .unwrap();
            cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
            let search = std::sync::Arc::new(
                cairn_core::internal::storage::SearchIndex::open_or_create(
                    config_dir.join("search"),
                )
                .unwrap(),
            );
            let orch = Orchestrator::builder(
                std::sync::Arc::new(cairn_core::internal::db::DbState::new(
                    local.clone(),
                    search,
                )),
                std::sync::Arc::new(
                    cairn_core::internal::services::testing::TestServicesBuilder::new().build(),
                ),
                config_dir.clone(),
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin.clone())
            .build();
            // Outside core's own unit tests the fleet starts closed until its
            // settings are published, as a booting server publishes them.
            orch.fleet
                .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let fleet = orch.fleet.clone();
            let executor = cairn_common::task::spawn(async move {
                let entry_id = loop {
                    match machine.recv().await {
                        Some(ExecutorMessage::Offer { entry_id, .. }) => break entry_id,
                        Some(_) => continue,
                        None => panic!("the thread's request is offered to a machine"),
                    }
                };
                fleet.handle_executor_message(
                    cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Claim { entry_id },
                );
                let (request, batch) = loop {
                    match machine.recv().await {
                        Some(ExecutorMessage::Granted {
                            request,
                            batch: Some(batch),
                            ..
                        }) => break (request, batch),
                        Some(_) => continue,
                        None => panic!("the claimed request is granted"),
                    }
                };
                let outcome = passed_batch(&request, &batch.items[0].header, generation);
                fleet.handle_executor_message(
                    cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::Result {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                        outcome,
                    },
                );
            });

            let reply = write_as_thread(
                &orch,
                serde_json::json!({
                    "suites": ["incompatible", "unit"],
                    "revision": "main",
                    // The string an agent writes means the platform object,
                    // and the reply says so.
                    "executor": os.to_uppercase()
                }),
            )
            .await;
            // The reply is the write's JSON, so the line's quotes are escaped.
            assert!(
                reply.contains(&format!(
                    r#"Adjusted: `payload.executor` \"{}\" → {{\"os\":\"{os}\"}}"#,
                    os.to_uppercase()
                )),
                "{reply}"
            );
            assert!(reply.contains("Refused: incompatible"), "{reply}");
            assert!(
                reply.contains(&format!("verdictPlatforms [{other}]")),
                "{reply}"
            );
            let ids = local
                .query_all("SELECT id FROM check_requests", (), |row| {
                    cairn_core::internal::storage::RowExt::text(row, 0)
                })
                .await
                .unwrap();
            assert_eq!(ids.len(), 1, "one suite, one request: {reply}");
            let filed = &load_request(&local, "p", &ids[0]).await.unwrap().unwrap();
            assert_eq!(filed.requester_ref, THREAD_HOME, "{reply}");
            assert_eq!(filed.requester_job_id.as_deref(), Some("job-thread"));
            assert_eq!(filed.revision_spec.as_deref(), Some("main"));

            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                loop {
                    let mut settled = subscribe_settlements();
                    let row = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
                    if !row.is_open() {
                        return;
                    }
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(500),
                        settled.changed(),
                    )
                    .await;
                }
            })
            .await
            .expect("the thread's request settles");
            executor.await.unwrap();
            let recorded = load_request(&local, "p", &filed.id).await.unwrap().unwrap();
            assert_eq!(recorded.state, "recorded", "{:?}", recorded.evidence);
            assert!(recorded.observation_id.is_some(), "its ledger observation");

            // A string that names nothing refuses its own item, where an
            // invalid selector object would: an atomic batch skips the sibling
            // after it, and a non-atomic one still applies that sibling.
            for atomic in [true, false] {
                let reply = changes_write(
                    &orch,
                    THREAD_RUN,
                    serde_json::json!([
                        {"target": "cairn:~", "mode": "patch", "payload": {"executor": "nowhere"}},
                        {"target": "cairn:~", "mode": "patch", "payload": {"executor": "local"}}
                    ]),
                    atomic,
                )
                .await;
                assert!(
                    reply.contains(r#"`payload.executor` \"nowhere\""#),
                    "{reply}"
                );
                assert_eq!(
                    reply.contains(r#"→ {\"name\":\"local\"}"#),
                    !atomic,
                    "atomic {atomic}: {reply}"
                );
            }
        },
    );
}

/// A whole `write` batch as `run_id`, through the write handler.
async fn changes_write(
    orch: &Orchestrator,
    run_id: &str,
    changes: serde_json::Value,
    atomic: bool,
) -> String {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.into()),
        tool: "write".into(),
        payload: serde_json::json!({ "changes": changes, "atomic": atomic }),
        tool_use_id: None,
        origin: None,
        callback_id: None,
    };
    cairn_mcp::handlers::write::handle_write(orch, &request).await
}

/// `<node>/checks/requests` reads and waits on one set: the read lists every
/// request the node has open, with its link, and a settled wait at that
/// address arms on exactly those ids, before and after one of them settles.
/// Another job's open request is in neither.
#[tokio::test]
async fn the_open_requests_read_and_the_settled_wait_agree() {
    use cairn_core::internal::runs::durable_suspend::Condition;
    let (_root, orch) = row_fixture().await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             UPDATE jobs SET issue_id='i',execution_id='e',node_name='builder',uri_segment='builder' WHERE id='j';",
        )
        .await
        .unwrap();
    let refusal = "Placement refused\n  Waiting behind another command";
    let queued = insert_request(
        &orch,
        "queued",
        &format!("held_by='{refusal}',held_count=3,held_at_ms=1000"),
    )
    .await;
    let detail = read_uri(&orch, &row(&orch, &queued).await.uri("proj")).await;
    assert!(detail.contains("- State: queued since "), "{detail}");
    assert_eq!(detail.matches(refusal).count(), 1, "{detail}");
    assert!(
        detail.contains(&format!(
            "- Latest refusal (3 seen, at 1970-01-01 00:00:01Z): {refusal}"
        )),
        "{detail}"
    );
    let running = insert_request(&orch, "running", "suite='unit'").await;
    let foreign = insert_request(&orch, "queued", "requester_job_id='x'").await;
    let uri = format!("{NODE_URI}/checks/requests");

    async fn waited(orch: &Orchestrator, uri: &str) -> Vec<String> {
        match cairn_core::runs::owned_wait::check_requests_condition(orch, uri, None, None).await {
            Ok(Some(Condition::CheckRequests {
                mut ids,
                uri: armed,
                ..
            })) => {
                assert_eq!(armed, uri);
                ids.sort();
                ids
            }
            Ok(_) => panic!("{uri} did not arm a requests wait"),
            Err(error) => panic!("{uri} refused: {error}"),
        }
    }
    let mut numbered = Vec::new();
    for id in [&queued, &running, &foreign] {
        numbered.push((id.clone(), row(&orch, id).await.number));
    }
    let listed = |body: &str| {
        let mut ids: Vec<String> = numbered
            .iter()
            .filter(|(_, number)| {
                body.contains(&format!("(cairn://p/proj/check-requests/{number})"))
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    };

    let mut both = vec![queued.clone(), running.clone()];
    both.sort();
    let body = read_uri(&orch, &uri).await;
    assert_eq!(listed(&body), both, "{body}");
    assert!(body.contains("| unit |"), "{body}");
    assert!(body.contains(refusal), "{body}");
    assert_eq!(waited(&orch, &uri).await, both);

    settle(
        &orch,
        &orch.db.local,
        &row(&orch, &queued).await,
        CheckRequestAnswer::Failed {
            error: "done".into(),
        },
    )
    .await;
    let body = read_uri(&orch, &uri).await;
    assert_eq!(listed(&body), vec![running.clone()], "{body}");
    assert_eq!(waited(&orch, &uri).await, vec![running]);
}

#[test]
#[serial_test::serial(jj)]
fn an_own_head_filing_reply_names_the_queued_request_it_replaces() {
    use cairn_vcs::jj::testing::{git, init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("project");
    std::fs::create_dir(&repo).unwrap();
    init_project(&repo);
    const BRANCH: &str = "agent/proj-7-builder-0";
    const RUN: &str = "run-builder";
    git(&repo, &["checkout", "-qb", BRANCH]);
    let original_head = commit(&repo, &[("agent.txt", "agent work\n")], "agent");
    git(&repo, &["checkout", "-q", "main"]);
    commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            "checks:\n  unit:\n    command: echo ok\n    when: review\n  repair:\n    command: echo repair\n    when: review\n",
        )],
        "declare suites on the new base",
    );

    cairn_core::internal::stack_headroom::within_budget(
        "check replacement reply",
        move || async move {
            use cairn_core::internal::storage::{LocalDb, RowExt, SearchIndex};
            let config = root.path().join("runner");
            std::fs::create_dir(&config).unwrap();
            let db = std::sync::Arc::new(
                LocalDb::open_migrated_for_test(config.join("checks.db"))
                    .await
                    .unwrap(),
            );
            db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','P','proj','{}','main',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{BRANCH}','main',1,1);
             INSERT INTO runs(id,issue_id,project_id,job_id,status,created_at,updated_at)
               VALUES('{RUN}','i','p','j','live',1,1);",
            repo.to_string_lossy()
        )).await.unwrap();
            cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
            let orch = Orchestrator::builder(
                std::sync::Arc::new(cairn_core::internal::db::DbState::new(
                    db.clone(),
                    std::sync::Arc::new(
                        SearchIndex::open_or_create(config.join("search")).unwrap(),
                    ),
                )),
                std::sync::Arc::new(
                    cairn_core::internal::services::testing::TestServicesBuilder::new().build(),
                ),
                config,
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin)
            .build();
            orch.fleet
                .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = orch.fleet.attach_announced_executor(sender);
            let payload = serde_json::json!({"suite": "unit", "retry": true});
            let first = checks_write(&orch, RUN, payload.clone(), false).await;
            let first: serde_json::Value = serde_json::from_str(&first).unwrap();
            let first = &first["applied"][0]["data"]["requests"][0];
            let old_id = first["id"].as_str().unwrap();
            let old_uri = first["uri"].as_str().unwrap();
            let old = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                loop {
                    if let cairn_common::executor_protocol::ExecutorMessage::Offer { .. } =
                        machine.recv().await.unwrap()
                    {
                        break;
                    }
                }
                loop {
                    let current = row(&orch, old_id).await;
                    assert!(current.is_open(), "{current:?}");
                    if current.state == "queued" && current.request_id.is_some() {
                        break current;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("first check is queued and offered but not claimed");
            assert_eq!(old.filing_sha.as_deref(), Some(original_head.as_str()));
            assert_ne!(old.commit_sha.as_deref(), Some(original_head.as_str()));
            assert_eq!(old.seat.as_deref(), Some("deferred"));
            assert_eq!(old.seat_reason.as_deref(), Some("node-not-handed-off"));

            let _ = checks_write(&orch, RUN, payload.clone(), true).await;
            let count = db
                .query_opt("SELECT COUNT(*) FROM check_requests", (), |row| row.i64(0))
                .await
                .unwrap();
            assert_eq!(count, Some(1), "preview files nothing");
            assert_eq!(
                row(&orch, old_id).await.state,
                "queued",
                "preview withdraws nothing"
            );

            // A pre-upgrade row has the immutable coordinate in its open key.
            db.execute(
                "UPDATE check_requests SET filing_sha=NULL WHERE id=?1",
                (old_id,),
            )
            .await
            .unwrap();
            let second = checks_write(&orch, RUN, payload, false).await;
            let second: serde_json::Value = serde_json::from_str(&second).unwrap();
            let applied = &second["applied"][0];
            let next = &applied["data"]["requests"][0];
            assert_eq!(
                next["replacements"],
                serde_json::json!([{
                    "number": old.number, "uri": old_uri, "filingSha": original_head
                }]),
                "{second}"
            );
            assert!(
                applied["summary"].as_str().unwrap().contains(&format!(
                    "replaces your queued request {} on `{}`",
                    old.number,
                    &original_head[..8]
                )),
                "{second}"
            );
            let next_uri = next["uri"].as_str().unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let mut settlements = subscribe_settlements();
                while row(&orch, old_id).await.is_open() {
                    settlements.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            let settled = row(&orch, old_id).await;
            assert_eq!(settled.filing_sha.as_deref(), Some(original_head.as_str()));
            let detail = read_uri(&orch, old_uri).await;
            assert!(
                detail.contains(&format!("superseded by {next_uri}")),
                "{detail}"
            );
            assert!(detail.contains("no verdict"), "{detail}");

            // Finish the replacement to establish a real verdict at the head.
            let fleet = orch.fleet.clone();
            let (placed_tx, mut placed) = tokio::sync::mpsc::unbounded_channel();
            let executor = cairn_common::task::spawn(async move {
                use cairn_common::executor_protocol::ExecutorMessage;
                use cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
                let mut deferred = std::collections::HashMap::new();
                while let Some(message) = machine.recv().await {
                    match message {
                        ExecutorMessage::Offer { entry_id, .. } => {
                            if let Some(seat) = fleet.waiting_entry_is_deferred_for_test(&entry_id)
                            {
                                deferred.insert(entry_id.clone(), seat);
                            }
                            fleet.handle_executor_message(
                                COLOCATED_EXECUTOR_ID,
                                generation,
                                ExecutorMessage::Claim { entry_id },
                            );
                        }
                        ExecutorMessage::Granted {
                            entry_id,
                            request,
                            batch: Some(batch),
                            ..
                        } => {
                            placed_tx.send(deferred.remove(&entry_id)).unwrap();
                            let outcome =
                                passed_batch(&request, &batch.items[0].header, generation);
                            fleet.handle_executor_message(
                                COLOCATED_EXECUTOR_ID,
                                generation,
                                ExecutorMessage::Result {
                                    request_id: request.request_id.clone(),
                                    attempt_id: request.attempt_id.clone(),
                                    outcome,
                                },
                            );
                        }
                        _ => {}
                    }
                }
            });
            let answered = await_recorded_request(&orch, next["id"].as_str().unwrap()).await;
            assert_eq!(placed.try_recv().unwrap(), Some(true));
            db.execute_script(
                "INSERT INTO artifacts (id,job_id,artifact_type,schema_version,data,version,
                                         output_name,confirmed,created_at,updated_at)
                 VALUES ('pr','j','create-pr',1,'{}',1,'create-pr',1,1,1);",
            )
            .await
            .unwrap();

            for (suite, revision, seat, reason, clause) in [
                (
                    "repair",
                    None,
                    "ordinary",
                    "missing-verdict-on-handed-off-head",
                    "waits with branch review: fills a missing repair verdict",
                ),
                (
                    "repair",
                    Some("main"),
                    "deferred",
                    "not-a-node-head",
                    "deferred: the revision does not name a node's head",
                ),
                (
                    "unit",
                    None,
                    "deferred",
                    "verdict-on-head",
                    "deferred: the head already has a verdict",
                ),
            ] {
                let mut payload = serde_json::json!({"suite": suite, "retry": true});
                if let Some(revision) = revision {
                    payload["revision"] = serde_json::json!(revision);
                }
                let reply = checks_write(&orch, RUN, payload, false).await;
                let filed: serde_json::Value = serde_json::from_str(&reply).unwrap();
                let filed = &filed["applied"][0]["data"]["requests"][0];
                let id = filed["id"].as_str().unwrap_or_else(|| panic!("{reply}"));
                let record = await_recorded_request(&orch, id).await;
                assert_eq!(record.seat.as_deref(), Some(seat));
                assert_eq!(placed.try_recv().unwrap(), Some(seat == "deferred"));
                assert_eq!(record.seat_reason.as_deref(), Some(reason), "{record:?}");
                let page = read_uri(&orch, &record.uri("proj")).await;
                assert!(
                    page.contains(&format!("Placement seat: {clause}")),
                    "{page}"
                );
            }

            let mut handoff = spec("unit", answered.commit_sha.as_deref());
            handoff.cadence = Some("handoff");
            handoff.retry = true;
            let handoff = file_check_request(&orch, handoff).await.unwrap();
            let handoff = await_recorded_request(&orch, &handoff.id).await;
            assert_eq!(placed.try_recv().unwrap(), Some(false));
            assert_eq!((handoff.seat, handoff.seat_reason), (None, None));
            executor.abort();
        },
    );
}

async fn await_recorded_request(orch: &Orchestrator, id: &str) -> CheckRequestRow {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        let mut settlements = subscribe_settlements();
        loop {
            let current = row(orch, id).await;
            if !current.is_open() {
                assert_eq!(current.state, "recorded", "{current:?}");
                return current;
            }
            settlements.changed().await.unwrap();
        }
    })
    .await
    .expect("the fake executor records a verdict")
}
