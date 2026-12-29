use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use serde_json::json;
use std::sync::Arc;

async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
    let local = Arc::new(
        LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("capture.db"))
            .await
            .unwrap(),
    );
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(local.clone(), search));
    let orch = OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    (orch, local)
}

fn score_contract() -> String {
    serde_json::to_string(&cairn_core::models::DelegatedOutputContract {
        schema_type: cairn_core::models::OutputSchema::Custom(json!({
            "type": "object",
            "properties": {"score": {"type": "number"}},
            "required": ["score"],
            "additionalProperties": false
        })),
        tool_name: None,
        description: None,
    })
    .unwrap()
}

async fn seed_call(db: &LocalDb, job_id: &str, run_id: &str, contract: Option<String>) {
    let job_id = job_id.to_string();
    let run_id = run_id.to_string();
    db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            let contract = contract.clone();
            Box::pin(async move {
                conn.execute("INSERT OR IGNORE INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)", ()).await?;
                conn.execute("INSERT OR IGNORE INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)", ()).await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, agent_config_id, output_contract, created_at, updated_at) VALUES (?1,'e','i','p','running','web-researcher',?2,1,1)",
                    params![job_id.as_str(), contract.as_deref()],
                ).await?;
                conn.execute(
                    "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES (?1,?2,'i','live',1,1)",
                    params![run_id.as_str(), job_id.as_str()],
                ).await?;
                Ok(())
            })
        }).await.unwrap();
}

async fn artifact_count(db: &LocalDb, job_id: &str) -> i64 {
    let job_id = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM artifacts WHERE job_id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.unwrap();
            row.i64(0)
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn artifact_versions_keep_the_producing_bookmark_not_checkout_head() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "j-call", "r-call", Some(score_contract())).await;
    let checkout = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(checkout.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "test@cairn.local"]);
    git(&["config", "user.name", "Cairn Test"]);
    git(&["commit", "--allow-empty", "-q", "-m", "plan baseline"]);
    let baseline = git(&["rev-parse", "HEAD"]);
    git(&["commit", "--allow-empty", "-q", "-m", "checkout ahead"]);
    let checkout_head = git(&["rev-parse", "HEAD"]);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
    cairn_core_base::jj::create_bookmark_at(&jj, &store, "producer", &baseline).unwrap();
    db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
        params![checkout.path().to_str().unwrap()],
    )
    .await
    .unwrap();

    let branchless = cairn_core::artifacts::writes::store_artifact(
        &orch,
        "j-call",
        "notes",
        "notes",
        "{}".into(),
        true,
        false,
        None,
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET branch = 'producer' WHERE id = 'j-call'",
        (),
    )
    .await
    .unwrap();
    let v1 = cairn_core::artifacts::writes::store_artifact(
        &orch,
        "j-call",
        "plan",
        "plan",
        "{}".into(),
        false,
        false,
        None,
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET uri_segment = 'builder', node_name = 'builder' WHERE id = 'j-call'",
        (),
    )
    .await
    .unwrap();
    cairn_core::pages::write_page(
            &orch,
            &cairn_core::pages::PageAddress::parse("cairn://p/prj/7/1/builder/pages/sketch").unwrap(),
            &cairn_core::pages::PageWriter { job_id: "j-call".into() },
            &json!({"title": "Sketch", "files": {"index.js": "export default function Page() { return null; }"}}),
            false,
            false,
        ).await.unwrap();
    cairn_core_base::jj::set_bookmark_at(&jj, &store, "producer", &checkout_head).unwrap();
    let v2 = cairn_core::artifacts::writes::store_artifact(
        &orch,
        "j-call",
        "plan",
        "plan",
        "{}".into(),
        false,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        v2.parent_version_id.as_deref(),
        Some(v1.artifact_id.as_str())
    );
    cairn_core::artifacts::writes::append_restored_artifact_versions(
        &orch,
        "j-call",
        vec![("plan".into(), json!({}), true)],
    )
    .await
    .unwrap();

    assert!(
        cairn_core::artifacts::writes::testing::capture_call_structured_output(
            &orch,
            "r-call",
            json!({"score": 7}),
        )
        .await
        .unwrap()
    );

    let provenance = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT output_name, version, written_at_commit FROM artifacts \
                     WHERE job_id = 'j-call' ORDER BY output_name, version",
                        (),
                    )
                    .await?;
                let mut values = Vec::new();
                while let Some(row) = rows.next().await? {
                    values.push((row.text(0)?, row.i64(1)?, row.opt_text(2)?));
                }
                Ok(values)
            })
        })
        .await
        .unwrap();
    assert_eq!(branchless.version, 1);
    assert_eq!(
        provenance,
        vec![
            ("notes".into(), 1, None),
            ("pages/sketch".into(), 1, Some(baseline.clone())),
            ("plan".into(), 1, Some(baseline)),
            ("plan".into(), 2, Some(checkout_head.clone())),
            ("plan".into(), 3, Some(checkout_head.clone())),
            ("return".into(), 1, Some(checkout_head)),
        ]
    );
    db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'j-call'", ())
        .await
        .unwrap();
    let unknown = cairn_core::artifacts::writes::store_artifact(
        &orch,
        "j-call",
        "plan",
        "plan",
        "{}".into(),
        false,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(unknown.version, 4);
    let commit = db
            .query_opt_text(
                "SELECT written_at_commit FROM artifacts WHERE job_id = ?1 AND output_name = ?2 AND version = ?3",
                params!["j-call", "plan", 4],
            )
            .await
            .unwrap();
    assert_eq!(commit, None);
    assert_eq!(artifact_count(&db, "j-call").await, 7);
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn verdict_keeps_its_round_anchor_across_turns_and_requires_a_committed_head() {
    use cairn_core::execution::review_rounds::{settle_conn_for_test, Rounds};
    use cairn_core::internal::orchestrator::attention_push::Wake;

    let (orch, db) = orch_with_db().await;
    seed_call(&db, "review", "review-run", None).await;
    let checkout = tempfile::tempdir().unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .current_dir(checkout.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.email", "test@cairn.local"]);
    git(&["config", "user.name", "Cairn Test"]);
    let commit = |subject: &str| {
        git(&["commit", "--allow-empty", "-q", "-m", subject]);
        git(&["rev-parse", "HEAD"])
    };
    let a = commit("round-one");
    let b = commit("builder changed after task wait");
    let c = commit("builder changed after verdict");
    let d = commit("proven replay");
    let e = commit("unreadable replay");
    let f = commit("moved during a verdict write");
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, checkout.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, checkout.path()).unwrap();
    cairn_core_base::jj::create_bookmark_at(&jj, &store, "builder-branch", &a).unwrap();
    db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = 'p'",
        params![checkout.path().to_str().unwrap()],
    )
    .await
    .unwrap();

    let mut recipe = cairn_core::models::RecipeFile::from_yaml(include_str!(
        "../../../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ))
    .unwrap()
    .into_recipe(Some("default".into()), None);
    let reviewer = recipe
        .nodes
        .iter_mut()
        .find(|node| node.name == "Review")
        .unwrap();
    reviewer.agent_config.as_mut().unwrap().rounds = None;
    let reviewer_id = reviewer.id.clone();
    let mut snapshot = cairn_core::models::ExecutionSnapshot::new(
        cairn_core::models::RecipeSnapshot {
            id: recipe.id,
            name: recipe.name,
            description: recipe.description,
            trigger: recipe.trigger,
            nodes: recipe.nodes,
            edges: recipe.edges,
        },
        Default::default(),
        Default::default(),
        cairn_core::models::TriggerContext {
            issue_id: Some("i".into()),
            project_id: "p".into(),
            trigger_type: cairn_core::models::TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    cairn_core::execution::branch_target::prune_for_contribution(&mut snapshot).unwrap();
    let snapshot = snapshot.to_json().unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
        params![snapshot],
    )
    .await
    .unwrap();
    db.execute_script(format!(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('builder','e','i','p','builder-branch','idle','builder',1,1);
             UPDATE jobs SET recipe_node_id = '{reviewer_id}', parent_job_id = 'builder',
                branch = 'builder-branch', uri_segment = 'review' WHERE id = 'review';"
        )).await.unwrap();

    let start = |sequence: i64, reason: &'static str| {
        let db = db.clone();
        let orch = &orch;
        async move {
            let turn = format!("turn-{sequence}");
            db.execute(
                    "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES(?1,'session','review',?2,'pending',?3,1,1)",
                    params![turn.as_str(), sequence, reason],
                ).await.unwrap();
            cairn_core::execution::jobs::start_turn(orch, &turn, "review-run").unwrap();
        }
    };
    let anchor = || {
        db.query_one(
            "SELECT review_anchor_round, review_anchor_head FROM jobs WHERE id = 'review'",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?)),
        )
    };
    let store_verdict = |payload: serde_json::Value| {
        cairn_core::artifacts::writes::store_artifact(
            &orch,
            "review",
            cairn_core::artifacts::writes::REVIEW_VERDICT_TYPE,
            "verdict",
            payload.to_string(),
            true,
            false,
            Some("review"),
        )
    };
    let approval = json!({"verdict":"approved","notes":format!("Earlier SHA: {a}")});

    start(1, "initial").await;
    assert_eq!(anchor().await.unwrap(), (1, a.clone()));
    for bad in [
        json!({"verdict":"approved","commit":a}),
        json!({"verdict":"approved","head":a}),
        json!({"verdict":"changes_requested"}),
        json!({"verdict":"changes_requested","findings":[]}),
    ] {
        assert!(store_verdict(bad)
            .await
            .err()
            .unwrap()
            .contains("does not match its schema"));
    }
    db.execute(
        "UPDATE turns SET state = 'completed' WHERE id = 'turn-1'",
        (),
    )
    .await
    .unwrap();
    cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &b).unwrap();
    start(2, "follow_up").await;
    assert_eq!(anchor().await.unwrap(), (1, a.clone()));
    let refusal = store_verdict(approval.clone())
        .await
        .err()
        .expect("moved head must be refused");
    for evidence in [a.as_str(), b.as_str(), "builder changed after task wait"] {
        assert!(refusal.contains(evidence), "{refusal}");
    }
    assert_eq!(artifact_count(&db, "review").await, 0);
    assert_eq!(anchor().await.unwrap(), (1, b.clone()));
    let stored = store_verdict(approval.clone()).await.unwrap();
    let stamp = db
        .query_one(
            "SELECT written_at_commit, written_by_job_id FROM artifacts WHERE id = ?1",
            params![stored.artifact_id],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(stamp, (b.clone(), "review".to_string()));
    db.execute(
        "UPDATE turns SET state = 'completed' WHERE id = 'turn-2'",
        (),
    )
    .await
    .unwrap();

    cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &c).unwrap();
    start(3, "follow_up").await;
    assert_eq!(anchor().await.unwrap(), (1, b));
    db.execute(
        "UPDATE turns SET state = 'completed' WHERE id = 'turn-3'",
        (),
    )
    .await
    .unwrap();
    let outcome = db
        .write(|conn| {
            Box::pin(async move {
                settle_conn_for_test(conn, Some("builder"), "review", Wake::Wake).await
            })
        })
        .await
        .unwrap();
    assert_eq!(outcome, Rounds::UnboundedStarted { round: 2 });
    start(4, "follow_up").await;
    assert_eq!(anchor().await.unwrap(), (2, c.clone()));

    db.execute_script(format!(
            "INSERT INTO branch_advance_acceptances
                (id, project_id, store_path, branch, head_before, head_after, base_branch,
                 base_commit, captured_operation, dropped_commits_json, inherited_drops_json, status, created_at)
             VALUES('r1','p','/store','builder-branch','{c}','{d}','main','base','op','[]','[]','accepted',3),
                   ('r2','p','/store','builder-branch','{d}','{e}','main','base','op','[]','[]','accepted',4);
             INSERT INTO replay_comparisons
                (project_id, store_path, bookmark, before_commit, after_commit, outcome, reason, observed_ms, regenerable_only)
             VALUES('p','/store','builder-branch','{c}','{d}','changed',NULL,3,1),
                   ('p','/store','builder-branch','{d}','{e}','unreadable','unavailable',4,0);"
        )).await.unwrap();
    cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &d).unwrap();
    let replayed = store_verdict(approval.clone()).await.unwrap();
    assert_eq!(replayed.version, 2);
    assert_eq!(anchor().await.unwrap(), (2, d));
    cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &e).unwrap();
    let unreadable = store_verdict(approval.clone()).await.err().unwrap();
    assert!(unreadable.contains("unreadable replay"), "{unreadable}");

    db.execute("UPDATE jobs SET branch = 'missing' WHERE id = 'review'", ())
        .await
        .unwrap();
    let refusal = store_verdict(approval.clone()).await.err().unwrap();
    assert!(
        refusal.contains("could not resolve the head of `missing`"),
        "{refusal}"
    );
    assert_eq!(artifact_count(&db, "review").await, 2);

    db.execute("UPDATE jobs SET rounds_run = 3 WHERE id = 'review'", ())
        .await
        .unwrap();
    start(5, "follow_up").await;
    db.execute(
        "UPDATE jobs SET branch = 'builder-branch' WHERE id = 'review'",
        (),
    )
    .await
    .unwrap();
    let refusal = store_verdict(approval.clone()).await.err().unwrap();
    assert!(refusal.contains(&format!("Review `{e}`")), "{refusal}");
    assert_eq!(artifact_count(&db, "review").await, 2);
    assert_eq!(anchor().await.unwrap(), (3, e.clone()));
    let stored = store_verdict(approval.clone()).await.unwrap();
    let stamp = db
        .query_opt_text(
            "SELECT written_at_commit FROM artifacts WHERE id = ?1",
            params![stored.artifact_id],
        )
        .await
        .unwrap();
    assert_eq!(stamp.as_deref(), Some(e.as_str()));

    db.execute_script(
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, branch, status, uri_segment, created_at, updated_at)
                VALUES('sub','e','i','p','review','builder-branch','running','sub',1,1),
                      ('adhoc','e','i','p','builder','builder-branch','running','adhoc',1,1);",
        )
        .await
        .unwrap();
    let write_as = |job: &'static str, writer: &'static str| {
        cairn_core::artifacts::writes::store_artifact(
            &orch,
            job,
            cairn_core::artifacts::writes::REVIEW_VERDICT_TYPE,
            "verdict",
            approval.to_string(),
            true,
            false,
            Some(writer),
        )
    };
    for (job, writer) in [("review", "builder"), ("review", "sub"), ("adhoc", "adhoc")] {
        let refused = write_as(job, writer).await.err().unwrap();
        assert!(
            refused.contains("Only the reviewer producing the declared verdict"),
            "{job} by {writer}: {refused}"
        );
    }
    assert_eq!(artifact_count(&db, "review").await, 3);
    assert_eq!(artifact_count(&db, "adhoc").await, 0);

    let (reached, resume) = cairn_core::artifacts::writes::verdict_pause::after_head("review");
    let mover = cairn_common::task::spawn({
        let (orch, store, jj, f) = (orch.clone(), store.clone(), jj.clone(), f.clone());
        async move {
            reached.notified().await;
            let blocked = orch
                .acquire_jj_store_lock_with_timeout(
                    &store,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    "test bookmark move",
                    Some(std::time::Duration::from_millis(300)),
                )
                .await;
            assert!(blocked.is_err(), "the verdict write holds the store lock");
            resume.notify_one();
            let _guard = orch
                .acquire_jj_store_lock(
                    &store,
                    cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                    "test bookmark move",
                )
                .await;
            cairn_core_base::jj::set_bookmark_at(&jj, &store, "builder-branch", &f).unwrap();
        }
    });
    let written = store_verdict(approval).await.unwrap();
    mover.await.unwrap();
    let stamp = db
        .query_opt_text(
            "SELECT written_at_commit FROM artifacts WHERE id = ?1",
            params![written.artifact_id],
        )
        .await
        .unwrap();
    assert_eq!(stamp.as_deref(), Some(e.as_str()));
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&jj, &store, "builder-branch").as_deref(),
        Some(f.as_str())
    );
    let gate = |head: String| {
        let (db, store) = (db.clone(), store.clone());
        async move {
            cairn_core::execution::review_verdicts::require_approval(
                &db,
                &store,
                "e",
                "p",
                "builder-branch",
                &head,
            )
            .await
        }
    };
    assert_eq!(gate(e.clone()).await.unwrap().commit, e);
    let refused = gate(f.clone()).await.unwrap_err();
    assert!(
        refused.contains(&format!("approved `{e}`, not head `{f}`")),
        "{refused}"
    );
}

#[tokio::test]
async fn captures_conforming_output_as_return_artifact() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "j-call", "r-call", Some(score_contract())).await;

    assert!(
        cairn_core::artifacts::writes::testing::capture_call_structured_output(
            &orch,
            "r-call",
            json!({"score": 7})
        )
        .await
        .unwrap(),
        "a fresh conforming result is captured"
    );
    assert_eq!(artifact_count(&db, "j-call").await, 1);

    assert!(
        !cairn_core::artifacts::writes::testing::capture_call_structured_output(
            &orch,
            "r-call",
            json!({"score": 9})
        )
        .await
        .unwrap(),
        "capture is a no-op once the artifact exists"
    );
    assert_eq!(artifact_count(&db, "j-call").await, 1);
}

#[tokio::test]
async fn rejects_non_conforming_output_without_storing() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "j-bad", "r-bad", Some(score_contract())).await;

    assert!(
        cairn_core::artifacts::writes::testing::capture_call_structured_output(
            &orch,
            "r-bad",
            json!({"nope": true})
        )
        .await
        .is_err()
    );
    assert_eq!(artifact_count(&db, "j-bad").await, 0);
}

#[tokio::test]
async fn no_op_when_run_carries_no_output_contract() {
    let (orch, db) = orch_with_db().await;
    seed_call(&db, "j-node", "r-node", None).await;

    assert!(
        !cairn_core::artifacts::writes::testing::capture_call_structured_output(
            &orch,
            "r-node",
            json!({"score": 7})
        )
        .await
        .unwrap()
    );
    assert_eq!(artifact_count(&db, "j-node").await, 0);
}
