use cairn_checks::failure::{compile_failure, CompileFingerprint, CompileTargets};
use cairn_core::execution::checks_base_compile::evaluator::{
    evaluate, normalize_source_path, CompileMatch, Evaluation, LaneProof,
};
use cairn_core::execution::inputs::{ResolvedInputs, RustCompileProof, TreeBlobs, TreeSnapshot};
use cairn_core_base::jj;
use cairn_core_base::storage::LocalDb;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;

mod tests {
    use super::*;

    const SOURCE_ERROR: &str = "\
error[E0308]: mismatched types
   --> os/cairn-core/src/pages/read.rs:284:83
    |
    = note: expected reference
note: function defined here
   --> os/cairn-core/src/mcp/api_client.rs:228:8
    |
";

    const MAIN_COMPILE_COMMAND: &str =
        "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core";

    fn evidence_lanes(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    fn commit_broken_main(repo: &Path) -> String {
        cairn_core_base::jj::tests::init_project(repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        for (file, content) in [
            (
                ".cairn/config.yaml",
                "checks:\n  macos-compile:\n    command: cargo check\n  external-host:\n    command: cargo test\n",
            ),
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'",
            ),
            ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
            (
                "src-tauri/os/cairn-core/src/pages/read.rs",
                "// broken source",
            ),
            (
                "src-tauri/os/cairn-core/src/mcp/api_client.rs",
                "// call target",
            ),
            ("src-tauri/Cargo.lock", "// original lock"),
        ] {
            let file = repo.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }
        git(&["add", "-A"]);
        git(&["commit", "-m", "broken main"]);
        git(&["rev-parse", "HEAD"]).trim().to_string()
    }

    fn main_compile_witness() -> String {
        let output = format!(
            "{SOURCE_ERROR}error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error"
        );
        let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
        serde_json::to_string(&cairn_checks::failure::StoredCompileEvidence::Failed {
            fingerprint: Some(failure.fingerprint),
            command: MAIN_COMPILE_COMMAND.into(),
            cargo_packages: BTreeSet::new(),
            targets: failure.targets,
            diagnostics: Vec::new(),
            diagnostics_omitted: 0,
        })
        .unwrap()
    }

    fn library_proof(platforms: &[&str], crates: &[&str]) -> LaneProof {
        LaneProof {
            platforms: platforms.iter().map(|p| p.to_string()).collect(),
            compile: RustCompileProof {
                crates: crates.iter().map(|c| c.to_string()).collect(),
                ..Default::default()
            },
        }
    }

    #[tokio::test]
    async fn the_sealed_review_tree_is_held_only_for_unmodified_main_compile_evidence() {
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        let path = |rel: &str| repo.join(rel);
        let note = "src-tauri/os/cairn-core/src/mcp/api_client.rs";
        let base = commit_broken_main(repo);
        let head_with = |branch: &str, file: &str| {
            git(&["checkout", "-b", branch, &base]);
            std::fs::write(path(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", branch]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let untouched = head_with("untouched", "unrelated.txt");
        let repaired = head_with("diagnostic-fix", note);
        let locked = head_with("lockfile-fix", "src-tauri/Cargo.lock");
        let crate_edit = head_with("other-crate-edit", "src-tauri/os/cairn-core/src/lib.rs");
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repo = cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
        let db = LocalDb::open_migrated_for_test(home.path().join("compile-evaluation.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let command = MAIN_COMPILE_COMMAND;
        let witness = main_compile_witness();
        let lane = |platforms: &[&str]| {
            HashMap::from([(
                "rust-tests".to_string(),
                library_proof(platforms, &["cairn-core"]),
            )])
        };
        let place = |head: &str, lanes: HashMap<String, LaneProof>| {
            let head = head.to_string();
            let (db, jj, repo, base) = (&db, &jj, &repo, base.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        evidence_lanes: &evidence_lanes(&[
                            "workspace-build",
                            "secondary-build",
                            "rust-lint",
                            "rust-tests",
                        ]),
                        jj,
                        repository: repo,
                        head: &head,
                        default_tip: base,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        let insert = |id: &'static str, name: &'static str, platform: &'static str| {
            let (db, base, witness) = (&db, base.as_str(), witness.as_str());
            async move {
                db.execute(
                    "INSERT INTO check_result_observations
                 (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                  environment_fingerprint, exit_code, verdict, complete, reusable,
                  parser_version, result_schema_version, ran_at, duration_ms, cadence,
                  output_tail, verdict_platform, compile_diagnostic_json)
                 VALUES(?1,'p',?2,'tree',?3,'input','env',101,'failed',1,1,1,1,1000,5,
                  'main','',?4,?5)",
                    cairn_db::turso::params![id, base, name, platform, witness],
                )
                .await
                .unwrap();
            }
        };
        insert("mac-fixture", "workspace-build", "macos").await;
        let with_no_incident = &place(&untouched, lane(&["macos"])).await["rust-tests"];
        assert_eq!(with_no_incident.observed_commit, base);
        assert!(with_no_incident.repair.is_none());
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('repair','p',19,'Repair main','active','active','none',1,1);
             INSERT INTO main_incident_evidence(
                 project_id,fingerprint,event_key,draft_json,body,observation_id,
                 author_principal_json,appearance_snapshot_json,created_at,issue_id,
                 issue_uri,generation,comment_id,filed_at)
             VALUES('p','e0308','observation:mac-fixture','{}','compile break','mac-fixture',
                 '{}','{}',1,'repair','cairn://p/cairn/19',1,'comment',1);",
        ).await.unwrap();
        let cited = &place(&untouched, lane(&["macos"])).await["rust-tests"];
        assert!(cited.line().contains(&cited.observation));
        assert!(cited.line().contains("cairn://p/cairn/19"));
        db.execute(
            "UPDATE issues SET status='closed',closed_at=2 WHERE id='repair'",
            (),
        )
        .await
        .unwrap();
        assert!(place(&untouched, lane(&["macos"])).await["rust-tests"]
            .repair
            .is_none());
        assert!(place(&untouched, lane(&["macos", "linux"]))
            .await
            .is_empty());
        insert("linux-fixture", "workspace-build", "linux").await;
        assert!(place(&untouched, lane(&["macos", "linux"]))
            .await
            .contains_key("rust-tests"));
        assert!(place(&repaired, lane(&["macos", "linux"])).await.is_empty());
        assert!(place(&locked, lane(&["macos", "linux"])).await.is_empty());

        assert!(place(&crate_edit, lane(&["linux"])).await.is_empty());
        let admitted = &place(&untouched, lane(&["linux"])).await["rust-tests"];
        let attribute = |fingerprint: CompileFingerprint| {
            let (db, jj, repo, head, base) = (&db, &jj, &repo, &crate_edit, &base);
            let lanes = lane(&["linux"]);
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        evidence_lanes: &evidence_lanes(&[
                            "workspace-build",
                            "secondary-build",
                            "rust-lint",
                            "rust-tests",
                        ]),
                        jj,
                        repository: repo,
                        head,
                        default_tip: base,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::ObservedResult(&fingerprint),
                )
                .await
                .unwrap()
            }
        };
        let matching = attribute(admitted.fingerprint.clone()).await;
        assert_eq!(matching["rust-tests"].line(), admitted.line());
        let mut different = admitted.fingerprint.clone();
        let mut diagnostic = different.diagnostics.pop_first().unwrap();
        diagnostic.code = "E0277".into();
        different.diagnostics.insert(diagnostic);
        assert!(attribute(different).await.is_empty());

        let after_repair = evaluate(
            Evaluation {
                db: &db,
                project: "p",
                project_key: "cairn",
                evidence_lanes: &evidence_lanes(&[
                    "workspace-build",
                    "secondary-build",
                    "rust-lint",
                    "rust-tests",
                ]),
                jj: &jj,
                repository: &repo,
                head: &repaired,
                default_tip: &repaired,
                now_ms: 2_000,
            },
            &lane(&["macos", "linux"]),
            CompileMatch::Admission(None),
        )
        .await
        .unwrap();
        assert!(after_repair.is_empty());

        let evaluate_advanced = |platforms: &[&str]| {
            let lanes = lane(platforms);
            let (db, jj, repo, tip) = (&db, &jj, &repo, untouched.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        evidence_lanes: &evidence_lanes(&[
                            "workspace-build",
                            "secondary-build",
                            "rust-lint",
                            "rust-tests",
                        ]),
                        jj,
                        repository: repo,
                        head: tip,
                        default_tip: tip,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        let insert_pass =
            |id: &'static str, check: &'static str, command: &str, crates: BTreeSet<String>| {
                let (db, commit) = (&db, untouched.as_str());
                let evidence =
                    serde_json::to_string(&cairn_checks::failure::StoredCompileEvidence::Passed {
                        command: command.into(),
                        compiled_crates: crates,
                    })
                    .unwrap();
                async move {
                    db.execute(
                        "INSERT INTO check_result_observations
                     (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                      environment_fingerprint, exit_code, verdict, complete, reusable,
                      parser_version, result_schema_version, ran_at, duration_ms, cadence,
                      output_tail, verdict_platform, compile_diagnostic_json)
                     VALUES(?1,'p',?2,'new-tree',?3,?1,'env',0,
                            'passed',1,1,1,1,1500,5,'main','','windows',?4)",
                        cairn_db::turso::params![id, commit, check, evidence],
                    )
                    .await
                    .unwrap();
                }
            };
        insert_pass(
            "unrelated-pass",
            "workspace-build",
            "cargo check -p unrelated",
            BTreeSet::from(["cairn-core".into()]),
        )
        .await;
        assert!(evaluate_advanced(&["macos", "windows"])
            .await
            .contains_key("rust-tests"));
        insert_pass(
            "same-command-other-lane",
            "secondary-build",
            command,
            BTreeSet::from(["cairn-core".into()]),
        )
        .await;
        assert!(evaluate_advanced(&["macos", "windows"])
            .await
            .contains_key("rust-tests"));
        insert_pass(
            "covering-pass",
            "workspace-build",
            command,
            BTreeSet::from(["cairn-core".into()]),
        )
        .await;
        assert!(evaluate_advanced(&["macos", "windows"]).await.is_empty());
        assert!(evaluate_advanced(&["macos", "linux"])
            .await
            .contains_key("rust-tests"));
    }

    #[tokio::test]
    async fn main_compile_evidence_withdraws_unstarted_review_lanes_and_rearms_them_after_repair() {
        use cairn_checks::board::CheckStatusBoard;
        use cairn_checks::cadence_rows::CadenceLane;
        use cairn_checks::failure::CheckExecutionFailure;
        use cairn_checks::main_cadence::{try_report_lane, Attempted};
        use cairn_checks::main_report::{CadenceRow, CadenceVerdict, LaneVerdict};
        use cairn_config::project_source::ConfigRevision;
        use cairn_core::config::project_settings::CheckResourceClass;
        use cairn_core::execution::cache::{InfraScopes, SealedCheckCoordinate};
        use cairn_core::execution::checks::planning::head_infra_scopes;
        use cairn_core::execution::checks::planning::run_planned_checks_with_board;
        use cairn_core::execution::checks::planning::submit_turn_end_check_with_compile_gate;
        use cairn_core::execution::checks::planning::{
            submit_planned_check, CheckRunCommit, SUBMISSION_GATES,
        };
        use cairn_core::execution::checks::{
            CheckAdoptionRecordingPlan, CheckConsumer, CheckExecMode, CheckFailureKind,
            CheckGroupCompletion, CheckProducer, PlannedCheckBatchItem, PlannedCheckRequest,
        };
        use cairn_core::execution::selection::{CheckPlan, CheckScope};
        use cairn_core::internal::fleet::{CoreFleetExt, DispatchFleetExt, TestingFleetExt};
        use cairn_core_base::storage::RowExt;
        use std::sync::{Arc, Mutex};

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        git(&["checkout", "-b", "review", &base]);
        std::fs::write(project.path().join("unrelated.txt"), "// edit").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "review"]);
        let head = git(&["rev-parse", "HEAD"]).trim().to_string();
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();

        let host = std::env::consts::OS;
        let elsewhere = if host == "windows" {
            "linux"
        } else {
            "windows"
        };
        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("held-lane.db"))
                .await
                .unwrap(),
        );
        let seed = format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{head}',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1),('a2','j','running',1,1),('a3','j','running',1,1),
                     ('parked','j','submitted',1,1),('late','j','submitted',1,1),
                     ('joined','j','submitted',1,1);",
            repo = project.path().to_string_lossy(),
        );
        db.execute_script(&seed).await.unwrap();
        cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
        cairn_core::internal::orchestrator::lifecycle::review_push_testing::attach_build_topology(
            &db,
            "j",
            cairn_core::internal::orchestrator::lifecycle::review_push_testing::NodeRole::Builder,
        )
        .await;
        db.execute_script(
            "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
               VALUES('testing','p','testing','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
               VALUES('thread-job','testing','p','thread','thread','idle',1,1);",
        )
        .await
        .unwrap();
        let insert_break = || {
            db.execute(
                "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
                cairn_db::turso::params![
                    base.as_str(),
                    chrono::Utc::now().timestamp_millis(),
                    host,
                    main_compile_witness()
                ],
            )
        };
        let observations = |check: &'static str| {
            let (db, head) = (&db, head.as_str());
            async move {
                db.query_one(
                    "SELECT COUNT(*) FROM check_result_observations
                     WHERE check_name=?1 AND commit_sha=?2",
                    cairn_db::turso::params![check, head],
                    |row| row.i64(0),
                )
                .await
                .unwrap()
            }
        };

        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let start_runner = || {
            crate::execution::armed(
                cairn_core::internal::orchestrator::Orchestrator::builder(
                    Arc::new(cairn_core_base::db::DbState::new(
                        db.clone(),
                        search.clone(),
                    )),
                    Arc::new(
                        cairn_core_base::services::testing::TestServicesBuilder::new().build(),
                    ),
                    home.path().to_path_buf(),
                    cairn_core::surface_testing::surface_ports(),
                )
                .jj_binary_path(bin.clone())
                .build(),
            )
        };
        let orch = start_runner();
        let proof = |krate: &str| library_proof(&[host], &[krate]);
        let gate = cairn_core::execution::checks_base_compile::review::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            evidence_lanes: evidence_lanes(&[
                "macos-compile",
                "external-host",
                "rust-lint",
                "rust-tests",
            ]),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([
                ("rust-tests".to_string(), proof("cairn-core")),
                ("rust-api".to_string(), proof("cairn-api")),
            ]),
        };
        assert!(gate.refresh().await.is_empty());

        let revision = ConfigRevision::InTreeCommit(head.clone());
        let plan = |name: &str, platform: &str| CheckPlan {
            workspace_inputs_reusable: true,
            compile_evidence: true,
            name: name.into(),
            applies: true,
            command: format!("run {name}"),
            scope: CheckScope::Full,
            resource_class: CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            verdict_platforms: vec![platform.into()],
            reuse_refusal: None,
            verdict_runtime: Vec::new(),
            verdict_executor_ids: None,
            config_error: None,
            memory_class: Default::default(),
            fixes: false,
        };
        let request_for = |name: &str, platform: &str, attempt: &str| {
            let consumer = if attempt == "manual" {
                CheckConsumer::Requested
            } else {
                CheckConsumer::TurnEnd
            };
            let producer = CheckProducer::new(consumer, attempt);
            let plan = plan(name, platform);
            let input_hash = if matches!(attempt, "manual" | "joined") {
                format!("shared-input-{name}")
            } else {
                format!("input-{name}")
            };
            let coordinate =
                SealedCheckCoordinate::new(&head, revision.clone(), "tree", &input_hash);
            PlannedCheckRequest {
                producer: producer.clone(),
                project_id: "p".into(),
                repository: project.path().to_string_lossy().into_owned(),
                store_dir: home.path().join("store"),
                sealed_commit: head.clone(),
                requesting_job_id: "j".into(),
                owner: cairn_common::executor_protocol::CellOwnerRef {
                    project_id: "p".into(),
                    project_key: Some("cairn".into()),
                    issue_number: None,
                    job_id: Some("j".into()),
                    execution_seq: None,
                    node_kind: None,
                },
                priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
                env: Vec::new(),
                item: PlannedCheckBatchItem {
                    explicit_executor_name: None,
                    recording_plan: Some(CheckAdoptionRecordingPlan::new(
                        &plan,
                        &coordinate,
                        "j",
                        "turn-checks:j",
                        &[],
                        &producer,
                    )),
                    sealed_workspace_check: None,
                    index: 0,
                    name: plan.name.clone(),
                    input_hash,
                    resource_identity:
                        cairn_core::execution::wire::CheckResourceIdentityInput::Checkpoint {
                            name: plan.name.clone(),
                            command: plan.command.clone(),
                        },
                    command: plan.command.clone(),
                    stream_id: format!("stream-{name}"),
                    env: Vec::new(),
                    transport: Default::default(),
                    verdict_environment_names: Vec::new(),
                    timeout_ms: 0,
                    executor: None,
                    verdict_platforms: plan.verdict_platforms.clone(),
                    resource_class: plan.resource_class,
                    infra_scopes: InfraScopes::head_only("j", &head),
                    avoid_executor_ids: Vec::new(),
                },
                run_context: None,
                status_board: None,
                on_complete: None,
                seat: cairn_fleet::seat::CheckSeat::Ordinary,
                publication: None,
            }
        };
        let bounded = std::time::Duration::from_secs(30);
        let spawn = |name: &str, attempt: &str| {
            let mut request = request_for(name, host, attempt);
            let board = CheckStatusBoard::new([name.to_string()], Arc::new(|_, _| {}));
            let seen = Arc::new(Mutex::new(Vec::new()));
            let completions = seen.clone();
            let complete: CheckGroupCompletion = Arc::new(move |results| {
                completions
                    .lock()
                    .unwrap()
                    .extend(results.values().map(|result| {
                        matches!(result, Err(CheckExecutionFailure::BaseCompileHeld(_)))
                    }));
                Box::pin(async { Default::default() })
            });
            request.status_board = Some(board.clone());
            request.on_complete = Some(complete);
            let (orch, gate) = (orch.clone(), gate.clone());
            let worker = cairn_common::task::spawn(async move {
                if request.producer.consumer == CheckConsumer::Requested {
                    return submit_planned_check(&orch, request).await.map(|_| None);
                }
                submit_turn_end_check_with_compile_gate(&orch, request, &gate, None).await
            });
            (worker, board, seen)
        };
        let mut machine = orch
            .fleet
            .attach_reported_remote_for_test("review-host", "p");
        orch.fleet.set_update_hold_for_test("review-host", true);
        let (journal_tx, mut journal) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.queue.attach_journal(journal_tx);
        let (parked, parked_board, parked_seen) = spawn("rust-tests", "parked");
        let (sibling, sibling_board, sibling_seen) = spawn("frontend-tests", "parked");
        let (manual, manual_board, manual_seen) = spawn("rust-tests", "manual");
        let queued = |board: &CheckStatusBoard| {
            let id = board.request.lock().unwrap().clone()?;
            orch.fleet.queue.attempt_identity_of(&id).map(|_| id)
        };
        let (parked_id, sibling_id, manual_id) = tokio::time::timeout(bounded, async {
            loop {
                if let (Some(parked_id), Some(sibling_id), Some(manual_id)) = (
                    queued(&parked_board),
                    queued(&sibling_board),
                    queued(&manual_board),
                ) {
                    break (parked_id, sibling_id, manual_id);
                }
                assert!(!parked.is_finished() && !sibling.is_finished() && !manual.is_finished());
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both suites park before main publishes evidence");

        let pause = Arc::new(tokio::sync::Semaphore::new(0));
        SUBMISSION_GATES
            .lock()
            .unwrap()
            .insert(orch.config_dir.clone(), pause.clone());
        let before_fleet = |board: CheckStatusBoard| {
            tokio::time::timeout(bounded, async move {
                loop {
                    if let Some(id) = board.request.lock().unwrap().clone() {
                        break id;
                    }
                    tokio::task::yield_now().await;
                }
            })
        };
        let manual_identity = orch.fleet.queue.attempt_identity_of(&manual_id).unwrap();
        let (joined, joined_board, joined_seen) = spawn("rust-tests", "joined");
        let joined_id = before_fleet(joined_board).await.unwrap();
        let (late, late_board, late_seen) = spawn("rust-tests", "late");
        let late_id = before_fleet(late_board).await.unwrap();
        assert!(!orch.fleet.is_request_in_flight(&joined_id));
        assert!(!orch.fleet.is_request_in_flight(&late_id));

        insert_break().await.unwrap();
        let lane = CadenceLane {
            counts: Vec::new(),
            check: "macos-compile".into(),
            compile_evidence: true,
            platform: host.into(),
            notify: "testing".into(),
            verdict: LaneVerdict::Exit,
        };
        let row = CadenceRow {
            id: "main-break".into(),
            reference: "check:main-break".into(),
            commit: base.clone(),
            governing_revision: None,
            input_hash: "input".into(),
            cadence: "main".into(),
            platform: host.into(),
            executor_id: None,
            executor: None,
            ran_at_ms: chrono::Utc::now().timestamp_millis(),
            verdict_passed: false,
            exit_code: 101,
            complete: true,
            selection: None,
            tests: Default::default(),
            output_tail: SOURCE_ERROR.into(),
            failure_kind: None,
            lane_started_at_ms: None,
            plan_audit: None,
        };
        try_report_lane(
            &orch.checks_host(),
            &db,
            "p",
            "cairn",
            None,
            &lane,
            Some(&base),
            CadenceVerdict::Complete(row),
            &Attempted::default(),
        )
        .await
        .unwrap();

        assert!(tokio::time::timeout(bounded, parked)
            .await
            .expect("main sweep settles the parked lane without machine capacity")
            .unwrap()
            .unwrap()
            .is_none());
        assert_eq!(*parked_seen.lock().unwrap(), [true]);
        assert!(orch.fleet.queue.attempt_identity_of(&parked_id).is_none());
        assert_eq!(queued(&sibling_board), Some(sibling_id.clone()));
        assert!(sibling_seen.lock().unwrap().is_empty());
        assert!(!late.is_finished());

        pause.add_permits(1);
        assert!(tokio::time::timeout(bounded, joined)
            .await
            .expect("the coalesced review waiter settles without the manual leader")
            .unwrap()
            .unwrap()
            .is_none());
        assert_eq!(*joined_seen.lock().unwrap(), [true]);
        assert_eq!(
            orch.fleet.queue.attempt_identity_of(&manual_id),
            Some(manual_identity),
        );
        assert!(orch.fleet.queue.attempt_identity_of(&joined_id).is_none());
        let journal_rows = std::iter::from_fn(|| journal.try_recv().ok())
            .flatten()
            .collect::<Vec<_>>();
        assert!(journal_rows.iter().any(|row| row.request_id == manual_id));
        assert!(
            journal_rows.iter().all(|row| row.request_id != joined_id),
            "the review waiter joined the manual placement rather than enqueueing its own",
        );
        assert!(!manual.is_finished());
        assert!(manual_seen.lock().unwrap().is_empty());
        orch.fleet.cancel_request(&manual_id);
        tokio::time::timeout(bounded, manual)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(*manual_seen.lock().unwrap(), [false]);

        orch.fleet.cancel_request(&sibling_id);
        tokio::time::timeout(bounded, sibling)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(*sibling_seen.lock().unwrap(), [false]);
        orch.fleet.set_update_hold_for_test("review-host", false);

        SUBMISSION_GATES.lock().unwrap().remove(&orch.config_dir);
        pause.add_permits(1);
        assert!(tokio::time::timeout(bounded, late)
            .await
            .expect("registration sees the evidence missed at admission")
            .unwrap()
            .unwrap()
            .is_none());
        assert_eq!(*late_seen.lock().unwrap(), [true]);
        assert!(orch.fleet.queue.attempt_identity_of(&late_id).is_none());
        assert_eq!(observations("rust-tests").await, 0);
        let holds =
            cairn_core::execution::checks_base_compile::store::held_for_head(&db, "j", &head)
                .await
                .unwrap();
        assert_eq!(
            holds
                .iter()
                .map(|hold| (
                    hold.key.attempt_id.as_str(),
                    hold.key.check_name.as_str(),
                    hold.evidence.observation_id.as_str(),
                ))
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([
                ("parked", "rust-tests", "main-break"),
                ("late", "rust-tests", "main-break"),
                ("joined", "rust-tests", "main-break"),
            ]),
        );
        while let Ok(frame) = machine.try_recv() {
            assert!(!matches!(
                frame,
                cairn_common::executor_protocol::ExecutorMessage::Offer { .. }
                    | cairn_common::executor_protocol::ExecutorMessage::Granted { .. },
            ));
        }

        let request = |name: &str, platform: &str| request_for(name, platform, "a1");
        let held = tokio::time::timeout(
            bounded,
            submit_turn_end_check_with_compile_gate(
                &orch,
                request("rust-tests", host),
                &gate,
                None,
            ),
        )
        .await
        .expect("a held lane returns without waiting on the fleet")
        .unwrap()
        .expect("main's compile break holds the Rust lane");
        assert_eq!(held.failure_kind, Some(CheckFailureKind::BaseCompileHeld));
        assert!(!held.cached && !held.passed);
        assert!(held.output_tail.contains("Held: main does not compile"));
        let holds =
            cairn_core::execution::checks_base_compile::store::held_for_head(&db, "j", &head)
                .await
                .unwrap();
        assert_eq!(holds.len(), 4);
        let record = holds
            .iter()
            .find(|hold| hold.key.attempt_id == "a1")
            .unwrap();
        assert_eq!(
            (
                record.key.attempt_id.as_str(),
                record.key.check_name.as_str()
            ),
            ("a1", "rust-tests")
        );
        assert_eq!(
            record.evidence.origin,
            cairn_core::execution::checks_base_compile::store::HoldOrigin::Admission
        );
        assert_eq!(record.evidence.observation_id, "main-break");
        assert_eq!(record.evidence.merge_base, base);
        assert_eq!(
            cairn_core::execution::checks_base_compile::review::hold_line(record).as_deref(),
            Some(held.output_tail.as_str())
        );
        assert_eq!(observations("rust-tests").await, 0);

        let sibling = tokio::time::timeout(
            bounded,
            submit_turn_end_check_with_compile_gate(
                &orch,
                request("frontend-tests", elsewhere),
                &gate,
                None,
            ),
        )
        .await
        .expect("an unplaceable sibling is refused, not queued")
        .unwrap();
        assert!(sibling.is_none(), "the sibling was submitted, not held");
        assert_eq!(
            cairn_core::execution::checks_base_compile::store::held_for_head(&db, "j", &head)
                .await
                .unwrap()
                .len(),
            4
        );

        let plans = vec![
            (plan("rust-tests", host), "input-rust-tests".to_string()),
            (
                plan("frontend-tests", host),
                "input-frontend-tests".to_string(),
            ),
        ];
        let run = |consumer: CheckConsumer, commit: String, attempt: &'static str| {
            let executed = Arc::new(Mutex::new(Vec::<String>::new()));
            let (db, plans) = (&db, &plans);
            async move {
                let revision = ConfigRevision::InTreeCommit(commit.clone());
                let coordinates = plans
                    .iter()
                    .map(|(_, input)| {
                        SealedCheckCoordinate::new(&commit, revision.clone(), "tree", input)
                    })
                    .collect::<Vec<_>>();
                let record = executed.clone();
                let outcomes = run_planned_checks_with_board(
                    db.clone(),
                    "p",
                    CheckRunCommit {
                        evaluated: &commit,
                        governing_revision: &revision,
                    },
                    "tree",
                    "j",
                    plans,
                    &coordinates,
                    &head_infra_scopes(plans.len(), "j", &commit),
                    "turn-checks:j",
                    &CheckProducer::new(consumer, attempt),
                    CheckExecMode::Isolated,
                    None,
                    None,
                    &[],
                    consumer != CheckConsumer::TurnEnd,
                    move |index, _command, _stream| {
                        record.lock().unwrap().push(plans[index].0.name.clone());
                        async {
                            Ok::<_, String>(cairn_core::runs::batches::checks::CheckExecResult {
                                exit_code: Some(0),
                                output: "ok".into(),
                                timed_out: false,
                                duration_ms: Some(1),
                                provenance: None,
                                publication: None,
                                unapplied_changes: Vec::new(),
                            })
                        }
                    },
                    |_| {},
                )
                .await;
                let executed = executed.lock().unwrap().clone();
                (outcomes, executed)
            }
        };
        let (outcomes, executed) = run(CheckConsumer::TurnEnd, head.clone(), "a1").await;
        assert_eq!(executed, ["frontend-tests"]);
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld)
        );
        assert_eq!(outcomes[0].output_tail, held.output_tail);
        assert!(!outcomes[0].cached);
        assert!(outcomes[1].passed);
        assert_eq!(observations("rust-tests").await, 0);
        assert_eq!(observations("frontend-tests").await, 1);

        let recovery_rows = || {
            db.query_all(
                "SELECT attempt_id,state,successor_attempt_id FROM check_compile_holds
                 WHERE attempt_id IN ('parked','late') ORDER BY attempt_id",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
        };
        assert_eq!(
            recovery_rows().await.unwrap(),
            [
                ("late".to_string(), "held".to_string(), None),
                ("parked".to_string(), "held".to_string(), None),
            ],
        );
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('intent-issue','p',2,'Interrupted intent','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               SELECT 'intent-execution',recipe_id,'intent-issue',project_id,status,1,1,snapshot
               FROM executions WHERE id='e';
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,recipe_node_id,created_at,updated_at)
               SELECT 'intent-job',project_id,'intent-issue','intent-execution',status,node_name,'intent-job',branch,recipe_node_id,1,1
               FROM jobs WHERE id='j';
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('pre-confirm','intent-session','intent-job',1,'complete','initial',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,sealed_commit,created_at,updated_at)
               SELECT 'pre-confirm','intent-job','submitted',sealed_commit,1,1
               FROM check_compile_holds WHERE attempt_id='parked';
             INSERT INTO check_compile_holds
                (job_id,sealed_commit,attempt_id,check_name,project_id,input_hash,origin,merge_base,
                 observed_commit,fingerprint_json,observation_id,observation_uri,state,created_at_ms,updated_at_ms)
               SELECT 'intent-job',sealed_commit,'pre-confirm',check_name,project_id,input_hash,origin,merge_base,
                      observed_commit,fingerprint_json,observation_id,observation_uri,'intent',created_at_ms,updated_at_ms
               FROM check_compile_holds WHERE attempt_id='parked';
             UPDATE jobs SET current_turn_id='pre-confirm',turn_end_check_attempt_id='pre-confirm'
               WHERE id='intent-job';
             UPDATE jobs SET turn_end_check_attempt_id='parked' WHERE id='j';",
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE turn_end_check_attempts SET sealed_commit=?1 WHERE id IN ('parked','late','joined')",
            (head.as_str(),),
        )
        .await
        .unwrap();
        drop(orch);

        let restarted = start_runner();
        restarted
            .reconcile_turn_end_check_attempts_on_startup()
            .await;
        for attempt in ["parked", "pre-confirm"] {
            let row = db
                .query_one(
                    "SELECT state,reason FROM turn_end_check_attempts WHERE id=?1",
                    (attempt,),
                    |row| Ok((row.text(0)?, row.text(1)?)),
                )
                .await
                .unwrap();
            assert!(
                cairn_core::execution::checks_turn_end::attempt_interrupted_by_restart(
                    &row.0,
                    Some(&row.1),
                )
            );
        }
        let startup = cairn_core::internal::orchestrator::lifecycle::rearm_review_checks_on_startup;
        let attempts = |job: &'static str| {
            db.query_all(
                "SELECT id FROM turn_end_check_attempts WHERE job_id=?1 ORDER BY id",
                (job,),
                |row| row.text(0),
            )
        };
        let review_before = attempts("j").await.unwrap();
        startup(&restarted).await;
        assert_eq!(
            recovery_rows().await.unwrap(),
            [
                ("late".to_string(), "held".to_string(), None),
                ("parked".to_string(), "held".to_string(), None),
            ],
            "an interrupted callback does not undo a confirmed hold",
        );
        assert_eq!(attempts("j").await.unwrap(), review_before);
        let intent_recovery = attempts("intent-job").await.unwrap();
        assert_eq!(
            intent_recovery.len(),
            2,
            "intent does not block ordinary restart recovery"
        );
        assert!(
            cairn_core::execution::checks_base_compile::store::held_for_head(
                &db,
                "intent-job",
                &head
            )
            .await
            .unwrap()
            .is_empty(),
            "the unconfirmed intent is not presented as a hold",
        );
        startup(&restarted).await;
        assert_eq!(attempts("intent-job").await.unwrap(), intent_recovery);
        drop(restarted);

        git(&["checkout", "-b", "repair", &base]);
        std::fs::write(
            project
                .path()
                .join("src-tauri/os/cairn-core/src/pages/read.rs"),
            "// repaired source",
        )
        .unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "repair main"]);
        let repair = git(&["rev-parse", "HEAD"]).trim().to_string();
        jj::ensure_project_store(&gate.jj, &gate.repository, project.path()).unwrap();
        assert_eq!(
            cairn_vcs::resolve_coordinate(&gate.repository, &repair)
                .await
                .unwrap(),
            repair,
        );
        db.execute(
            "UPDATE projects SET default_branch=?1 WHERE id='p'",
            (repair.as_str(),),
        )
        .await
        .unwrap();
        let restarted = start_runner();
        startup(&restarted).await;
        startup(&restarted).await;
        assert_eq!(attempts("intent-job").await.unwrap(), intent_recovery);

        let recovered = recovery_rows().await.unwrap();
        let [(_, late_state, Some(late_successor)), (_, parked_state, Some(parked_successor))] =
            recovered.as_slice()
        else {
            panic!("both withdrawn lanes owe recovery: {recovered:?}");
        };
        assert_eq!(
            (late_state.as_str(), parked_state.as_str()),
            ("rearmed", "rearmed")
        );
        assert_eq!(parked_successor, late_successor);
        assert_eq!(
            db.query_all(
                "SELECT id FROM turn_end_check_attempts
                 WHERE job_id='j' AND id NOT IN ('a1','a2','a3','parked','late','joined')",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            std::slice::from_ref(parked_successor),
        );
        assert_eq!(
            cairn_core::execution::cache::resolve_job_logical_head(&restarted, "j")
                .await
                .unwrap(),
            head,
            "the repair re-arms the unmoved review branch",
        );
    }

    #[tokio::test]
    async fn a_coalesced_explicit_request_gets_the_red_while_review_keeps_the_hold() {
        use cairn_config::project_source::ConfigRevision;
        use cairn_core::config::project_settings::CheckResourceClass;
        use cairn_core::execution::cache::SealedCheckCoordinate;
        use cairn_core::execution::checks::planning::head_infra_scopes;
        use cairn_core::execution::checks::planning::run_planned_checks_with_board;
        use cairn_core::execution::checks::planning::CheckRunCommit;
        use cairn_core::execution::checks::{
            CheckConsumer, CheckExecMode, CheckFailureKind, CheckProducer,
        };
        use cairn_core::execution::selection::{CheckPlan, CheckScope};
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        git(&["checkout", "-b", "review", &base]);
        std::fs::write(project.path().join("unrelated.txt"), "// edit").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "review"]);
        let head = git(&["rev-parse", "HEAD"]).trim().to_string();
        let host = std::env::consts::OS;

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("shared-run.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','review',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                host,
                main_compile_witness()
            ],
        )
        .await
        .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                home.path().to_path_buf(),
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin)
            .build(),
        );

        let plans = vec![(
            CheckPlan {
                workspace_inputs_reusable: true,
                compile_evidence: true,
                name: "rust-tests".into(),
                applies: true,
                command: "run rust-tests".into(),
                scope: CheckScope::Full,
                resource_class: CheckResourceClass::Shared,
                verdict_environment_names: Vec::new(),
                verdict_platforms: vec![host.into()],
                reuse_refusal: None,
                verdict_runtime: Vec::new(),
                verdict_executor_ids: None,
                config_error: None,
                memory_class: Default::default(),
                fixes: false,
            },
            "input-rust-tests".to_string(),
        )];
        let revision = ConfigRevision::InTreeCommit(head.clone());
        let coordinates = [SealedCheckCoordinate::new(
            &head,
            revision.clone(),
            "tree",
            "input-rust-tests",
        )];
        let scopes = head_infra_scopes(1, "j", &head);
        let shared = cairn_core::internal::fleet::PublicationCoordination::for_request((
            "shared-request".into(),
            "shared-attempt".into(),
        ));
        let output = format!(
            "{SOURCE_ERROR}error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error"
        );
        let subscribe = |consumer: CheckConsumer| {
            let (db, orch, plans, shared, output) = (&db, &orch, &plans, &shared, &output);
            let (revision, coordinates, scopes, head) = (&revision, &coordinates, &scopes, &head);
            async move {
                run_planned_checks_with_board(
                    db.clone(),
                    "p",
                    CheckRunCommit {
                        evaluated: head,
                        governing_revision: revision,
                    },
                    "tree",
                    "j",
                    plans,
                    coordinates,
                    scopes,
                    "turn-checks:j",
                    &CheckProducer::new(consumer, "a1"),
                    CheckExecMode::Shared,
                    Some(orch),
                    None,
                    &[],
                    consumer != CheckConsumer::TurnEnd,
                    move |_, _, _| async move {
                        Ok::<_, String>(cairn_core::runs::batches::checks::CheckExecResult {
                            exit_code: Some(101),
                            output: output.clone(),
                            timed_out: false,
                            duration_ms: Some(1),
                            provenance: Some(cairn_common::executor_protocol::CellExecutionMeta {
                                executor_protocol_version: None,
                                commands_exited_at_unix_ms: None,
                                warmth: None,
                                load_context: None,
                                executor_id: "local".into(),
                                executor_device_id: "device".into(),
                                executor_connection_generation: 1,
                                cell_id: "slot-1".into(),
                                cell_epoch: 1,
                                started_at_unix_ms: 1,
                                finished_at_unix_ms: 2,
                                duration_ms: Some(1),
                                peak_rss_bytes: None,
                                cgroup_memory_peak_bytes: None,
                                peak_physical_footprint_bytes: None,
                                peak_process: None,
                                cpu: None,
                                allocation: None,
                                disk_delta_bytes: None,
                                measurement_quality: None,
                                environment_fingerprint: "env".into(),
                                verdict_platform: Some(host.into()),
                                verdict_arch: Some(std::env::consts::ARCH.into()),
                                verdict_environment_hash: None,
                                sandbox: None,
                                toolchain_fingerprint: None,
                                containment: None,
                                stop: None,
                                cell_origin: None,
                                checkout_commit: None,
                                test_phase: None,
                                build_job_processes: None,
                                checkout_settlement: None,
                            }),
                            publication: Some(shared.clone()),
                            unapplied_changes: Vec::new(),
                        })
                    },
                    |_| {},
                )
                .await
                .remove(0)
            }
        };

        let review = subscribe(CheckConsumer::TurnEnd).await;
        assert_eq!(review.failure_kind, Some(CheckFailureKind::BaseCompileHeld));
        assert!(
            review.output_tail.contains("cairn-core"),
            "{}",
            review.output_tail
        );
        assert!(review.recorded.is_none(), "a hold writes no observation");

        let requested = subscribe(CheckConsumer::Requested).await;
        assert!(!requested.passed);
        assert_eq!(requested.exit_code, Some(101));
        assert_eq!(
            requested.failure_kind, None,
            "the requester gets the red itself, never a base hold"
        );
        let recorded = requested
            .recorded
            .as_ref()
            .expect("the requester's red is recorded");
        let (verdict, publication) = db
            .query_one(
                "SELECT verdict, publication_id FROM check_result_observations WHERE id=?1",
                cairn_db::turso::params![recorded.id.as_str()],
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(verdict, "failed");
        assert_eq!(publication.as_deref(), Some(shared.id()));

        let holds =
            cairn_core::execution::checks_base_compile::store::held_for_head(&db, "j", &head)
                .await
                .unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the review keeps its held attribution: {holds:?}");
        };
        assert_eq!(hold.key.check_name, "rust-tests");
        assert_eq!(
            hold.evidence.origin,
            cairn_core::execution::checks_base_compile::store::HoldOrigin::Result {
                publication: Some(shared.id().to_string())
            }
        );
        assert_eq!(hold.evidence.observation_id, "main-break");
    }

    #[tokio::test]
    async fn a_repair_on_main_rearms_a_held_branch_that_did_not_move() {
        use cairn_core::execution::checks_base_compile::store;
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        let commit_on_base = |branch: &str, file: &str| {
            git(&["checkout", "-b", branch, &base]);
            std::fs::write(project.path().join(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", branch]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let head = commit_on_base("review", "unrelated.txt");
        let repair = commit_on_base("repair", "src-tauri/os/cairn-core/src/pages/read.rs");
        let host = std::env::consts::OS;

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("idle-rearm.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{head}',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                host,
                main_compile_witness()
            ],
        )
        .await
        .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
        {
            use cairn_core::internal::orchestrator::lifecycle::review_push_testing::{
                attach_build_topology, NodeRole,
            };
            attach_build_topology(&db, "j", NodeRole::Builder).await;
        }
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                home.path().to_path_buf(),
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin.clone())
            .build(),
        );

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let gate = cairn_core::execution::checks_base_compile::review::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            evidence_lanes: evidence_lanes(&[
                "macos-compile",
                "external-host",
                "rust-lint",
                "rust-tests",
            ]),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([(
                "rust-tests".to_string(),
                library_proof(&[host], &["cairn-core"]),
            )]),
        };
        let reason = gate
            .for_lane("rust-tests")
            .await
            .expect("main's break holds the lane");
        assert_eq!(reason.merge_base, base);
        assert!(gate
            .settle(
                "j",
                "a1",
                "rust-tests",
                "input-rust-tests",
                reason,
                store::HoldOrigin::Admission,
            )
            .await
            .unwrap());
        let holds = store::held_for_head(&db, "j", &head).await.unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the admission hold is recorded: {holds:?}");
        };
        let slot = orch.try_begin_turn_end_checks("j", "a1").ok().unwrap();

        let _ = cairn_core::execution::checks_base_compile::review::recheck_compile_holds(
            &orch,
            Some("p"),
            None,
        )
        .await;
        assert!(store::pending_rearms(&db, Some("p"))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            store::held_for_head(&db, "j", &head).await.unwrap().len(),
            1,
            "main still at the break keeps the hold"
        );

        db.execute(
            "UPDATE projects SET default_branch=?1 WHERE id='p'",
            (repair.as_str(),),
        )
        .await
        .unwrap();
        let _ = cairn_core::execution::checks_base_compile::review::recheck_compile_holds(
            &orch,
            Some("p"),
            None,
        )
        .await;
        let demands = store::pending_rearms(&db, Some("p")).await.unwrap();
        let [demand] = demands.as_slice() else {
            panic!("one successor is owed: {demands:?}");
        };
        assert_eq!(demand.job_id, "j");
        assert_eq!(
            (
                demand.successor.commit.as_str(),
                demand.successor.merge_base.as_str()
            ),
            (head.as_str(), base.as_str()),
            "the successor carries the unmoved branch and gates its own tree"
        );
        assert_eq!(demand.lanes, std::slice::from_ref(&hold.key));
        assert!(store::held_for_head(&db, "j", &head)
            .await
            .unwrap()
            .is_empty());
        assert!(orch.turn_end_checks_in_flight("j"));
        assert!(db
            .query_opt_text(
                "SELECT state FROM turn_end_check_attempts WHERE id=?1",
                (demand.successor.attempt_id.clone(),),
            )
            .await
            .unwrap()
            .is_none());

        let _ = cairn_core::execution::checks_base_compile::review::recheck_compile_holds(
            &orch,
            Some("p"),
            None,
        )
        .await;
        assert_eq!(
            store::pending_rearms(&db, Some("p")).await.unwrap(),
            demands
        );

        db.execute(
            "UPDATE turn_end_check_attempts SET sealed_commit=?1 WHERE id='a1'",
            (head.as_str(),),
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET turn_end_check_attempt_id='a1' WHERE id='j'",
            (),
        )
        .await
        .unwrap();
        slot.finish("completed", "check wave completed").await;

        assert!(store::pending_rearms(&db, Some("p"))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            db.query_all(
                "SELECT state,successor_attempt_id FROM check_compile_holds",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap(),
            [("rearmed".to_string(), demand.successor.attempt_id.clone())],
            "the released wave's slot goes to the reserved successor"
        );
        assert_eq!(
            db.query_all(
                "SELECT id FROM turn_end_check_attempts WHERE id<>'a1'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap(),
            std::slice::from_ref(&demand.successor.attempt_id),
            "exactly one successor wave is launched"
        );
    }

    const RUST_LINT_380168: &str = "\
Built page render bundle (eadc1baeeac2) → /home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/runtime/page-render
rebuild actor is current

❌ clippy: the compile failed; showing compiler diagnostics (1 reported).
error[E0425]: cannot find function `read_issue` in module `cairn_core::execution::checks_base_compile::issue`
    --> os/cairn-resources/src/node.rs:6269:34
     |
6269 |             cairn_core::execution::checks_base_compile::issue::read_issue(
     |                                  ^^^^^^^^^^ not found in `cairn_core::execution::checks_base_compile::issue`


stderr:
    Checking cairn-core v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/os/cairn-core)
    Checking cairn-resources v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/os/cairn-resources)
error: could not compile `cairn-resources` (lib test) due to 1 previous error
warning: build failed, waiting for other jobs to finish...
error: script \"check:rust\" exited with code 1
";

    const RUST_LINT_380168_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[{"name":"src-tauri/os/cairn-resources/src/node.rs:6269 E0425","message":"cannot find function `read_issue` in module `cairn_core::execution::checks_base_compile::issue`"}],"compileDiagnostics":[{"code":"E0425","message":"cannot find function `read_issue` in module `cairn_core::execution::checks_base_compile::issue`","package":"cairn-resources","primary":{"file":"src-tauri/os/cairn-resources/src/node.rs","line":6269,"label":"not found in `cairn_core::execution::checks_base_compile::issue`"},"secondary":[]}]}"#;

    const RUST_TESTS_380956_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":false,"selection":"full","tests":[],"undeclaredSkips":0,"report":"nextest enumeration: 0 passed, 0 failed, 0 skipped, 0 deferred; 0 filtered skips\nnextest Summary unavailable","accounting":{"version":1,"inventory":{"state":"unavailable","reason":"nextest enumerates its test binaries when it runs; the runner takes no list before the run"},"passes":[{"pass":"full","processes":1,"started":0,"enumerated":{"passed":0,"failed":0,"skipped":0,"deferred":0},"unresolved":0,"unresolvedIds":[],"runner":null,"runnerReconciled":null,"filteredSkips":0,"skipWitnesses":0,"terminalWithoutStart":0,"retried":0,"collectionFailures":0,"stderrOnlyFailures":0}],"transfers":{"selfSkips":0,"ledgerOnlySkips":0,"tierOverlap":0,"rerunSuperseded":0,"rerunDeclined":0},"final":{"passed":0,"failed":0,"skipped":0,"deferred":0,"rows":0,"duplicateIds":0},"blockedBy":"compile"},"compileDiagnostics":[{"code":"E0061","message":"this function takes 4 arguments but 3 arguments were supplied","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":638,"label":null},"secondary":[{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":642,"label":"argument #4 of type `BodyFormat` is missing"},{"file":"src-tauri/os/cairn-common/src/read.rs","line":617,"label":"associated function defined here"}]}]}"#;

    const RUST_LINT_CASCADE: &str = "\
❌ clippy: the compile failed; showing compiler diagnostics (12 reported).
error[E0061]: this function takes 4 arguments but 3 arguments were supplied
   --> os/cairn-core/src/search/web.rs:638:31
… 11 more compiler diagnostic(s) not shown

stderr:
error: could not compile `cairn-core` (lib test) due to 12 previous errors
error: script \"check:rust\" exited with code 1
";
    const RUST_LINT_CASCADE_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[{"name":"src-tauri/os/cairn-core/src/search/web.rs:638 E0061","message":"this function takes 4 arguments but 3 arguments were supplied"}],"compileDiagnostics":[{"code":"E0061","message":"this function takes 4 arguments but 3 arguments were supplied","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":638,"label":null},"secondary":[{"file":"src-tauri/os/cairn-common/src/read.rs","line":617,"label":"associated function defined here"}]}]}"#;

    const RUST_TESTS_380956: &str = "\
ℹ️  preparing the app crate's prerequisites: the run selects the whole workspace.
Built page render bundle (190e894552ec) → /home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/runtime/page-render
rebuild actor is current
ℹ️  plan audit: not evaluated (no test ran).


stderr:
   Compiling cairn-common v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/os/cairn-common)
   Compiling cairn-core v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/os/cairn-core)
error[E0061]: this function takes 4 arguments but 3 arguments were supplied
   --> os/cairn-core/src/search/web.rs:638:31
    |
638 |                           meta: SegmentMeta::new(
    |  _______________________________^^^^^^^^^^^^^^^^-
639 | |                             \"https://example.test/5\",
640 | |                             SegmentKind::Resource,
641 | |                             NaturalUnit::Line,
642 | |                         ),
    | |_________________________- argument #4 of type `BodyFormat` is missing
    |
note: associated function defined here
   --> os/cairn-common/src/read.rs:617:12
    |
617 |     pub fn new(
    |            ^^^
help: provide the argument
    |
638 |                         meta: SegmentMeta::new(
...
641 |                             NaturalUnit::Line,
642 ~                             /* BodyFormat */,
643 ~                         ),
    |

For more information about this error, try `rustc --explain E0061`.
error: could not compile `cairn-core` (lib test) due to 1 previous error
warning: build failed, waiting for other jobs to finish...
error: command `/home/dev/.rustup/toolchains/1.99.1-x86_64-unknown-linux-gnu/bin/cargo test --no-run --message-format json-render-diagnostics --workspace --features test-utils` exited with code 101
error: script \"test:rust:full\" exited with code 101
";

    #[test]
    fn the_12_13_main_breaks_parse_as_library_test_failures() {
        use cairn_checks::failure::CompileTarget;
        for (output, krate, code) in [
            (RUST_LINT_380168, "cairn-resources", "E0425"),
            (RUST_TESTS_380956, "cairn-core", "E0061"),
        ] {
            let failure = compile_failure(output, |path| Some(path.into()))
                .unwrap_or_else(|| panic!("{krate} parses"));
            assert_eq!(
                failure.targets,
                CompileTargets::from([(krate.into(), [CompileTarget::LibTest].into())])
            );
            let codes = failure
                .fingerprint
                .diagnostics
                .iter()
                .map(|d| d.code.as_str())
                .collect::<Vec<_>>();
            assert_eq!(codes, [code]);
        }
    }

    fn provenance(platform: &str) -> cairn_common::executor_protocol::CellExecutionMeta {
        cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "fleet".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "slot-1".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(1),
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: "env".into(),
            verdict_platform: Some(platform.into()),
            verdict_arch: Some("x86_64".into()),
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        }
    }

    fn lane_plan(
        name: &str,
        command: &str,
        platform: &str,
    ) -> cairn_core::execution::selection::CheckPlan {
        cairn_core::execution::selection::CheckPlan {
            workspace_inputs_reusable: true,
            compile_evidence: true,
            name: name.into(),
            applies: true,
            command: command.into(),
            scope: cairn_core::execution::selection::CheckScope::Full,
            resource_class: cairn_core::config::project_settings::CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            verdict_platforms: vec![platform.into()],
            verdict_runtime: Vec::new(),
            reuse_refusal: None,
            verdict_executor_ids: None,
            config_error: None,
            memory_class: Default::default(),
            fixes: false,
        }
    }

    struct FakeLane {
        plan: cairn_core::execution::selection::CheckPlan,
        input: String,
        exit: i32,
        output: String,
    }

    async fn run_lanes(
        db: &std::sync::Arc<LocalDb>,
        orch: Option<&cairn_core::internal::orchestrator::Orchestrator>,
        consumer: cairn_core::execution::checks::CheckConsumer,
        commit: &str,
        attempt: &str,
        lanes: &[FakeLane],
        platform: &str,
    ) -> (
        Vec<cairn_core::execution::checks::CheckOutcome>,
        Vec<String>,
    ) {
        use cairn_config::project_source::ConfigRevision;
        use cairn_core::execution::cache::SealedCheckCoordinate;
        use cairn_core::execution::checks::planning::head_infra_scopes;
        use cairn_core::execution::checks::planning::run_planned_checks_with_board;
        use cairn_core::execution::checks::planning::CheckRunCommit;
        use cairn_core::execution::checks::{CheckConsumer, CheckExecMode, CheckProducer};
        use std::sync::{Arc, Mutex};

        let revision = ConfigRevision::InTreeCommit(commit.to_string());
        let plans = lanes
            .iter()
            .map(|lane| (lane.plan.clone(), lane.input.clone()))
            .collect::<Vec<_>>();
        let coordinates = plans
            .iter()
            .map(|(_, input)| SealedCheckCoordinate::new(commit, revision.clone(), "tree", input))
            .collect::<Vec<_>>();
        let results = lanes
            .iter()
            .map(|lane| (lane.plan.name.clone(), lane.exit, lane.output.clone()))
            .collect::<Vec<_>>();
        let executed = Arc::new(Mutex::new(Vec::<String>::new()));
        let record = executed.clone();
        let platform = platform.to_string();
        let outcomes = run_planned_checks_with_board(
            db.clone(),
            "p",
            CheckRunCommit {
                evaluated: commit,
                governing_revision: &revision,
            },
            "tree",
            "j",
            &plans,
            &coordinates,
            &head_infra_scopes(plans.len(), "j", commit),
            "turn-checks:j",
            &CheckProducer::new(consumer, attempt),
            CheckExecMode::Isolated,
            orch,
            None,
            &[],
            consumer != CheckConsumer::TurnEnd,
            move |index, _command, _stream| {
                let (name, exit, output) = results[index].clone();
                record.lock().unwrap().push(name);
                let provenance = provenance(&platform);
                async move {
                    Ok::<_, String>(cairn_core::runs::batches::checks::CheckExecResult {
                        exit_code: Some(exit),
                        output,
                        timed_out: false,
                        duration_ms: Some(1),
                        provenance: Some(provenance),
                        publication: None,
                        unapplied_changes: Vec::new(),
                    })
                }
            },
            |_| {},
        )
        .await;
        let executed = executed.lock().unwrap().clone();
        (outcomes, executed)
    }

    #[tokio::test]
    async fn main_lib_test_breaks_hold_review_rust_lint_and_attribute_rust_tests() {
        use cairn_checks::failure::CompileTarget;
        use cairn_checks::failure::StoredCompileEvidence;
        use cairn_core::execution::checks::{CheckConsumer, CheckFailureKind};
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        cairn_core_base::jj::tests::init_project(repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        let write = |file: &str, content: &str| {
            let file = repo.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        };
        let commit = |message: &str| {
            git(&["add", "-A"]);
            git(&["commit", "-m", message]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let common = "src-tauri/os/cairn-common/src/read.rs";
        let web = "src-tauri/os/cairn-core/src/search/web.rs";
        let node = "src-tauri/os/cairn-resources/src/node.rs";
        for (file, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-common','os/cairn-core','os/cairn-resources']",
            ),
            (
                "src-tauri/os/cairn-common/Cargo.toml",
                "[package]\nname='cairn-common'\nversion='0.1.0'",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'\n\
                 [dependencies]\ncairn-common={path='../cairn-common'}",
            ),
            (
                "src-tauri/os/cairn-resources/Cargo.toml",
                "[package]\nname='cairn-resources'\nversion='0.1.0'\n\
                 [dependencies]\ncairn-core={path='../cairn-core'}",
            ),
            ("src-tauri/os/cairn-common/src/lib.rs", "// crate"),
            ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
            ("src-tauri/os/cairn-resources/src/lib.rs", "// crate"),
            (common, "// callee"),
            (web, "// caller with three arguments"),
            (node, "// calls issue::read_issue"),
            ("src-tauri/Cargo.lock", "// lock"),
            (
                "scripts/check-rust.ts",
                "// clippy --workspace --all-targets",
            ),
        ] {
            write(file, content);
        }
        write(
            ".cairn/config.yaml",
            "checks:\n  rust-tests:\n    command: cargo test\n  rust-lint:\n    command: bun run check:rust\n",
        );
        let c1 = commit("main breaks cairn-core's lib test");
        write(web, "// caller with four arguments");
        write(node, "// calls a removed issue::read_issue");
        let c2 = commit("main repairs cairn-core and breaks cairn-resources' lib test");
        write("advance.txt", "main moves on");
        let c3 = commit("main advances");
        let branch = |name: &str, from: &str, file: &str| {
            git(&["checkout", "-b", name, from]);
            write(file, "// branch edit");
            commit(name)
        };
        let core_untouched = branch("core-untouched", &c1, "unrelated.txt");
        let core_repair = branch("core-repair", &c1, common);
        let core_crate = branch("core-crate", &c1, "src-tauri/os/cairn-core/src/lib.rs");
        let lint_untouched = branch("lint-untouched", &c2, "unrelated.txt");
        let lint_file = branch("lint-file", &c2, node);
        let lint_crate = branch("lint-crate", &c2, "src-tauri/os/cairn-resources/src/lib.rs");
        let lint_lock = branch("lint-lock", &c2, "src-tauri/Cargo.lock");
        let lint_dependency = branch(
            "lint-dependency",
            &c2,
            "src-tauri/os/cairn-core/src/issue.rs",
        );
        let lint_transitive = branch(
            "lint-transitive",
            &c2,
            "src-tauri/os/cairn-common/src/lib.rs",
        );

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("lib-test-breaks.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{c3}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','review',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1),('a2','j','running',1,1);",
            repo = repo.to_string_lossy(),
        ))
        .await
        .unwrap();
        cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                home.path().to_path_buf(),
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin.clone())
            .build(),
        );
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();

        let checks = HashMap::from([(
            "rust-lint".to_string(),
            serde_json::from_value::<cairn_core::config::project_settings::CheckCommand>(
                serde_json::json!({
                    "command": "bun run check:rust",
                    "when": "review",
                    "verdictPlatforms": ["linux"],
                }),
            )
            .unwrap(),
        )]);
        let gate_at = |head: &str, changed: &str| {
            let entries = jj::tree_entries(&jj, &repository, head).unwrap();
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            let tree = TreeSnapshot::new(Some(&entries), &blobs);
            let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &tree);
            let changed = [cairn_core_base::jj::GraphFileChange {
                path: changed.into(),
                previous_path: None,
                status: "modified".into(),
                additions: 1,
                deletions: 0,
            }];
            let plans =
                cairn_core::execution::selection::plan_checks(&checks, &inputs, &changed, "");
            let proofs = cairn_core::execution::checks_base_compile::review::review_compile_proofs(
                &plans, &checks, &inputs, &changed, &tree,
            );
            cairn_core::execution::checks_base_compile::review::ReviewCompileGate {
                db: db.clone(),
                project: "p".into(),
                project_key: "cairn".into(),
                evidence_lanes: evidence_lanes(&[
                    "macos-compile",
                    "external-host",
                    "rust-lint",
                    "rust-tests",
                ]),
                jj: jj.clone(),
                repository: repository.clone(),
                head: head.into(),
                proofs,
            }
        };
        let held_lanes = |head: String, changed: &'static str| {
            let gate = gate_at(&head, changed);
            async move { gate.refresh().await }
        };
        let stored = |check: &'static str, at: String| {
            let db = db.clone();
            async move {
                let (json, complete) = db
                    .query_one(
                        "SELECT compile_diagnostic_json, complete FROM check_result_observations
                         WHERE check_name=?1 AND commit_sha=?2 AND cadence='main'",
                        cairn_db::turso::params![check, at.as_str()],
                        |row| Ok((row.opt_text(0)?, row.i64(1)?)),
                    )
                    .await
                    .unwrap();
                let evidence: StoredCompileEvidence =
                    serde_json::from_str(&json.expect("main recorded the compile diagnostic"))
                        .unwrap();
                (evidence.failure().expect("a failed compile"), complete)
            }
        };
        let observations = |check: &'static str, at: String| {
            let db = db.clone();
            async move {
                db.query_one(
                    "SELECT COUNT(*) FROM check_result_observations
                     WHERE check_name=?1 AND commit_sha=?2",
                    cairn_db::turso::params![check, at.as_str()],
                    |row| row.i64(0),
                )
                .await
                .unwrap()
            }
        };

        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-tests", "bun run test:rust:full", "linux"),
                input: "main-rust-tests".into(),
                exit: 101,
                output: format!("{RUST_TESTS_380956}{RUST_TESTS_380956_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let (core_break, complete) = stored("rust-tests", c1.clone()).await;
        assert_eq!(complete, 0, "a compile-blocked test run is incomplete");
        let recorded: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-tests' AND commit_sha=?1",
                (c1.clone(),),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            &recorded,
            StoredCompileEvidence::Failed { fingerprint: Some(_), diagnostics, .. }
                if diagnostics[0].secondary[1].file == "src-tauri/os/cairn-common/src/read.rs"
        ));
        assert_eq!(
            core_break.targets,
            CompileTargets::from([("cairn-core".into(), [CompileTarget::LibTest].into())])
        );
        let diagnostic = core_break.fingerprint.diagnostics.first().unwrap();
        assert_eq!(diagnostic.code, "E0061");
        assert!(
            diagnostic
                .sites
                .iter()
                .any(|(path, _, _)| path == "os/cairn-common/src/read.rs"),
            "the note's site in the callee's crate is kept: {:?}",
            diagnostic.sites
        );

        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint-c1-cascade".into(),
                exit: 1,
                output: format!("{RUST_LINT_CASCADE}{RUST_LINT_CASCADE_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let cascade: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-lint' AND commit_sha=?1",
                (c1.clone(),),
            )
            .await
            .unwrap()
            .expect("the structured list is recorded where the text proved nothing"),
        )
        .unwrap();
        assert!(!cascade.has_signature());
        assert!(matches!(
            &cascade,
            StoredCompileEvidence::Failed { diagnostics, .. }
                if diagnostics[0].secondary[0].file == "src-tauri/os/cairn-common/src/read.rs"
        ));

        assert!(held_lanes(core_untouched.clone(), "unrelated.txt")
            .await
            .is_empty());
        let e0061 = &RUST_TESTS_380956[RUST_TESTS_380956.find("error[E0061]").unwrap()
            ..RUST_TESTS_380956.find("error: could not compile").unwrap()];
        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint-c1".into(),
                exit: 1,
                output: format!(
                    "{e0061}error: could not compile `cairn-core` (lib test) due to 1 previous error\n\
                     error: script \"check:rust\" exited with code 1\n"
                ),
            }],
            "linux",
        )
        .await;
        assert_eq!(
            held_lanes(core_untouched.clone(), "unrelated.txt")
                .await
                .into_keys()
                .collect::<Vec<_>>(),
            ["rust-lint"]
        );
        assert!(held_lanes(core_repair.clone(), common).await.is_empty());
        assert!(
            held_lanes(core_crate.clone(), "src-tauri/os/cairn-core/src/lib.rs")
                .await
                .is_empty()
        );

        let review_rust_tests = |input: &str, output: String| FakeLane {
            plan: lane_plan("rust-tests", "bun run test:rust", "linux"),
            input: input.into(),
            exit: 101,
            output,
        };
        let (outcomes, _) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &core_untouched,
            "a1",
            &[review_rust_tests(
                "review-rust-tests-other",
                RUST_TESTS_380956.replace("E0061", "E0060"),
            )],
            "linux",
        )
        .await;
        assert_eq!(
            outcomes[0].failure_kind, None,
            "{}",
            outcomes[0].output_tail
        );
        assert!(!outcomes[0].passed);
        let (outcomes, _) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &core_untouched,
            "a1",
            &[review_rust_tests(
                "review-rust-tests",
                RUST_TESTS_380956.into(),
            )],
            "linux",
        )
        .await;
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld),
            "{}",
            outcomes[0].output_tail
        );
        assert!(outcomes[0].output_tail.contains("E0061"));
        let holds = cairn_core::execution::checks_base_compile::store::held_for_head(
            &db,
            "j",
            &core_untouched,
        )
        .await
        .unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the attributed rust-tests lane is held: {holds:?}");
        };
        assert_eq!(hold.key.check_name, "rust-tests");
        assert!(matches!(
            hold.evidence.origin,
            cairn_core::execution::checks_base_compile::store::HoldOrigin::Result { .. }
        ));

        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c2,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint".into(),
                exit: 1,
                output: format!("{RUST_LINT_380168}{RUST_LINT_380168_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let (resources_break, _) = stored("rust-lint", c2.clone()).await;
        let recorded: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-lint' AND commit_sha=?1",
                (c2.clone(),),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            &recorded,
            StoredCompileEvidence::Failed { fingerprint: Some(_), diagnostics, .. }
                if diagnostics.len() == 1 && diagnostics[0].package.as_deref() == Some("cairn-resources")
        ));
        assert_eq!(
            resources_break.targets,
            CompileTargets::from([("cairn-resources".into(), [CompileTarget::LibTest].into())])
        );
        assert_eq!(
            resources_break
                .fingerprint
                .diagnostics
                .first()
                .unwrap()
                .code,
            "E0425"
        );

        let gate = gate_at(&lint_untouched, "unrelated.txt");
        let held = gate.refresh().await;
        assert_eq!(held.keys().collect::<Vec<_>>(), ["rust-lint"]);
        assert_eq!(
            held["rust-lint"]
                .fingerprint
                .diagnostics
                .first()
                .unwrap()
                .code,
            "E0425"
        );
        for (head, changed) in [
            (&lint_file, node),
            (&lint_crate, "src-tauri/os/cairn-resources/src/lib.rs"),
            (&lint_lock, "src-tauri/Cargo.lock"),
            (&lint_dependency, "src-tauri/os/cairn-core/src/issue.rs"),
            (&lint_transitive, "src-tauri/os/cairn-common/src/lib.rs"),
        ] {
            assert!(
                held_lanes(head.clone(), changed).await.is_empty(),
                "{changed}"
            );
        }

        let reason = gate
            .for_lane("rust-lint")
            .await
            .expect("main's rust-lint break holds the review rust-lint lane");
        assert!(reason.line().contains("Held: main does not compile"));
        assert!(gate
            .settle(
                "j",
                "a1",
                "rust-lint",
                "review-lint",
                reason,
                cairn_core::execution::checks_base_compile::store::HoldOrigin::Admission,
            )
            .await
            .unwrap());
        let lint = lane_plan("rust-lint", "bun run check:rust", "linux");

        let review_lanes = [
            FakeLane {
                plan: lint.clone(),
                input: "review-lint".into(),
                exit: 0,
                output: "ok".into(),
            },
            FakeLane {
                plan: lane_plan("frontend-tests", "run frontend-tests", "linux"),
                input: "review-frontend".into(),
                exit: 0,
                output: "ok".into(),
            },
        ];
        let (outcomes, executed) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &lint_untouched,
            "a1",
            &review_lanes,
            "linux",
        )
        .await;
        assert_eq!(executed, ["frontend-tests"]);
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld)
        );
        assert_eq!(observations("rust-lint", lint_untouched.clone()).await, 0);
        for consumer in [CheckConsumer::Requested, CheckConsumer::MainCadence] {
            let (_, executed) = run_lanes(
                &db,
                None,
                consumer,
                &lint_untouched,
                "a1",
                &review_lanes[..1],
                "linux",
            )
            .await;
            assert_eq!(executed, ["rust-lint"], "{consumer:?}");
        }

        let at_tip = |proofs: HashMap<String, LaneProof>| {
            let (db, jj, repository, tip) = (&db, &jj, &repository, c3.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        evidence_lanes: &evidence_lanes(&[
                            "workspace-build",
                            "secondary-build",
                            "rust-lint",
                            "rust-tests",
                        ]),
                        jj,
                        repository,
                        head: tip,
                        default_tip: tip,
                        now_ms: chrono::Utc::now().timestamp_millis(),
                    },
                    &proofs,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        assert!(at_tip(gate.proofs.clone()).await.contains_key("rust-lint"));
        for (platform, input) in [("macos", "main-lint-mac"), ("linux", "main-lint-linux")] {
            run_lanes(
                &db,
                None,
                CheckConsumer::MainCadence,
                &c3,
                "a2",
                &[FakeLane {
                    plan: lane_plan("rust-lint", "bun run check:rust", platform),
                    input: input.into(),
                    exit: 0,
                    output: "ok".into(),
                }],
                platform,
            )
            .await;
            let platforms = db
                .query_all(
                    "SELECT verdict_platform FROM check_result_observations
                     WHERE check_name='rust-lint' AND commit_sha=?1 AND verdict='passed'",
                    cairn_db::turso::params![c3.as_str()],
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert!(platforms.iter().any(|p| p == platform), "{platforms:?}");
            let still_held = at_tip(gate.proofs.clone()).await.contains_key("rust-lint");
            assert_eq!(still_held, platform == "macos", "after the {platform} pass");
        }
    }

    #[tokio::test]
    async fn a_recheck_judges_a_hold_by_the_proof_that_admitted_it() {
        use cairn_core::execution::checks_base_compile::store;
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        const TEST_COMMAND: &str = "cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core";
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let broken = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        let commit_file = |file: &str| {
            std::fs::write(project.path().join(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", file]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let tip = commit_file("advance.txt");
        git(&["checkout", "-b", "review", &tip]);
        let head = commit_file("unrelated.txt");

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("recheck-proof.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{tip}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{head}',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let record =
            |id: &'static str, check: &'static str, at: &str, exit: i64, evidence: String| {
                let (db, at) = (db.clone(), at.to_string());
                async move {
                    db.execute(
                        "INSERT INTO check_result_observations
                     (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                      environment_fingerprint, exit_code, verdict, complete, reusable,
                      parser_version, result_schema_version, ran_at, duration_ms, cadence,
                      output_tail, verdict_platform, compile_diagnostic_json)
                     VALUES(?1,'p',?2,'tree',?3,?1,'env',?4,?5,1,1,1,1,?6,5,'main','','linux',?7)",
                        cairn_db::turso::params![
                            id,
                            at.as_str(),
                            check,
                            exit,
                            if exit == 0 { "passed" } else { "failed" },
                            now,
                            evidence
                        ],
                    )
                    .await
                    .unwrap();
                }
            };
        let failed = |command: &str, kind: &str| {
            let output = format!(
                "{SOURCE_ERROR}error: could not compile `cairn-core` ({kind}) due to 1 previous error"
            );
            let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
            serde_json::to_string(&cairn_checks::failure::StoredCompileEvidence::Failed {
                fingerprint: Some(failure.fingerprint),
                command: command.into(),
                cargo_packages: BTreeSet::new(),
                targets: failure.targets,
                diagnostics: Vec::new(),
                diagnostics_omitted: 0,
            })
            .unwrap()
        };
        record(
            "library-break",
            "macos-compile",
            &broken,
            101,
            failed(MAIN_COMPILE_COMMAND, "lib"),
        )
        .await;
        record(
            "test-break",
            "external-host",
            &broken,
            101,
            failed(TEST_COMMAND, "lib test"),
        )
        .await;

        cairn_core::projects::library_trust::trust_for_test(&db, "p").await;
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::execution::armed(
            cairn_core::internal::orchestrator::Orchestrator::builder(
                Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
                Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
                home.path().to_path_buf(),
                cairn_core::surface_testing::surface_ports(),
            )
            .jj_binary_path(bin.clone())
            .build(),
        );
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let tests_proof = LaneProof {
            platforms: BTreeSet::from(["linux".to_string()]),
            compile: RustCompileProof {
                crates: BTreeSet::from(["cairn-core".to_string()]),
                lib_tests: BTreeSet::from(["cairn-core".to_string()]),
                ..Default::default()
            },
        };
        let gate = cairn_core::execution::checks_base_compile::review::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            evidence_lanes: evidence_lanes(&[
                "macos-compile",
                "external-host",
                "rust-lint",
                "rust-tests",
            ]),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([
                (
                    "library-lane".to_string(),
                    library_proof(&["linux"], &["cairn-core"]),
                ),
                ("tests-lane".to_string(), tests_proof.clone()),
                ("legacy-lane".to_string(), tests_proof),
            ]),
        };
        let proofless = cairn_core::execution::checks_base_compile::review::ReviewCompileGate {
            proofs: HashMap::new(),
            ..gate.clone()
        };
        for lane in ["library-lane", "tests-lane", "legacy-lane"] {
            let reason = gate
                .for_lane(lane)
                .await
                .unwrap_or_else(|| panic!("{lane} is held"));
            let settling = if lane == "legacy-lane" {
                &proofless
            } else {
                &gate
            };
            assert!(settling
                .settle(
                    "j",
                    "a1",
                    lane,
                    "input",
                    reason,
                    store::HoldOrigin::Admission
                )
                .await
                .unwrap());
        }
        let legacy: String = db
            .query_one(
                "SELECT fingerprint_json FROM check_compile_holds WHERE check_name='legacy-lane'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(!legacy.contains("\"proof\""), "{legacy}");

        let passed = serde_json::to_string(&cairn_checks::failure::StoredCompileEvidence::Passed {
            command: MAIN_COMPILE_COMMAND.into(),
            compiled_crates: BTreeSet::from(["cairn-core".into()]),
        })
        .unwrap();
        record("library-pass", "macos-compile", &tip, 0, passed).await;
        assert!(
            gate.for_lane("library-lane").await.is_none(),
            "a fresh admission places"
        );
        assert!(gate.for_lane("tests-lane").await.is_some());

        let slot = orch.try_begin_turn_end_checks("j", "a1").ok().unwrap();
        let _ = cairn_core::execution::checks_base_compile::review::recheck_compile_holds(
            &orch,
            Some("p"),
            None,
        )
        .await;
        let held = store::held_for_head(&db, "j", &head).await.unwrap();
        assert_eq!(
            held.iter()
                .map(|hold| hold.key.check_name.as_str())
                .collect::<Vec<_>>(),
            ["tests-lane"]
        );
        let demands = store::pending_rearms(&db, Some("p")).await.unwrap();
        let mut released = demands
            .iter()
            .flat_map(|demand| demand.lanes.iter().map(|lane| lane.check_name.as_str()))
            .collect::<Vec<_>>();
        released.sort_unstable();
        assert_eq!(released, ["legacy-lane", "library-lane"]);
        drop(slot);
    }

    #[test]
    fn absolute_windows_diagnostic_paths_need_a_measured_root() {
        let repo_path = "src-tauri/os/cairn-core/src/lib.rs";
        let entries = [(repo_path.into(), "blob".into())];
        let path = r"C:\cell\checkout\src-tauri\os\cairn-core\src\lib.rs";
        assert_eq!(
            normalize_source_path(path, Some(r"C:\cell\checkout"), &entries).as_deref(),
            Some(repo_path)
        );
        assert!(normalize_source_path(path, None, &entries).is_none());
        assert!(normalize_source_path(path, Some(r"C:\different-cell"), &entries).is_none());
    }

    #[test]
    fn measurements_normalize_to_the_same_source_failure() {
        let entries = [
            (
                "src-tauri/os/cairn-core/src/pages/read.rs".into(),
                "read".into(),
            ),
            (
                "src-tauri/os/cairn-core/src/mcp/api_client.rs".into(),
                "api".into(),
            ),
        ];
        let lib = "error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error";
        let lib_test =
            "error: could not compile \x60cairn-core\x60 (lib test) due to 1 previous error";
        let mac = format!("{SOURCE_ERROR}{SOURCE_ERROR}{lib}\n{lib_test}\nExit code: 101");
        let linux = format!(
            "{SOURCE_ERROR}{lib}\nerror: script \x60check:external-host\x60 exited with code 101"
        );
        let parse = |text| {
            compile_failure(text, |path| normalize_source_path(path, None, &entries))
                .unwrap()
                .fingerprint
        };
        let observed = parse(&mac);
        assert_eq!(observed, parse(&linux));
        assert_eq!(observed.diagnostics.first().unwrap().sites.len(), 2);
        let clipped = format!("…\n{linux}");
        assert!(
            compile_failure(&clipped, |path| normalize_source_path(path, None, &entries)).is_none()
        );
    }
}
