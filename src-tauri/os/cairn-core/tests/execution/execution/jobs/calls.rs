use cairn_core::execution::jobs::calls::{
    admission_backend_name, call_lane_concurrency, call_lease_owner,
    fail_orphaned_calls_on_startup, heal_settled_call_admissions, lease_next_call,
    prepared_call_for, promote_call_lane, promote_call_lanes, reconstructed_call_selection,
    restart_call, seed_user_prompt, start_leased_call,
};
use cairn_core::execution::jobs::PreparedCallRun;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Model;
use cairn_core_base::storage::{LocalDb, RowExt as _};

mod admission_backend_tests_support {
    use super::*;
    use cairn_core::models::{AgentConfig, ConfirmPolicy, OutputSchema, OutputSchemaInfo};

    pub(super) fn prepared_for(run_id: &str) -> PreparedCallRun {
        PreparedCallRun {
            job_id: "j".into(),
            run_id: run_id.into(),
            session_id: "s".into(),
            agent_config: AgentConfig {
                id: "Explore".into(),
                classification: cairn_domain::AgentClassification::Core,
                read_only: false,
                name: "Explore".into(),
                description: String::new(),
                prompt: String::new(),
                models: Vec::new(),
                workspace_id: None,
                project_id: None,
                created_at: 0,
                updated_at: 0,
                skills: None,
                fence: None,
                network: None,
                allowed_mcp_servers: None,
                icon: None,
                selection: None,
                extras: None,
            },
            selected_model: Some(Model::new("sonnet")),
            prompt: "do the thing".into(),
            output_schema: OutputSchemaInfo {
                schema: OutputSchema::Preset("return".into()),
                artifact_name: Some("return".into()),
                confirm_policy: ConfirmPolicy::default(),
                tool_name: None,
                description: None,
            },
            execution_id: None,
        }
    }
}

mod admission_backend_tests {
    use super::*;
    use cairn_core::models::{
        AgentConfig, ConfirmPolicy, Model, ModelSelection, OutputSchema, OutputSchemaInfo,
    };

    fn prepared(selection: Option<ModelSelection>, model: Option<&str>) -> PreparedCallRun {
        PreparedCallRun {
            job_id: "j".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            agent_config: AgentConfig {
                id: "Explore".into(),
                classification: cairn_domain::AgentClassification::Core,
                read_only: false,
                name: "Explore".into(),
                description: String::new(),
                prompt: String::new(),
                models: Vec::new(),
                workspace_id: None,
                project_id: None,
                created_at: 0,
                updated_at: 0,
                skills: None,
                fence: None,
                network: None,
                allowed_mcp_servers: None,
                icon: None,
                selection,
                extras: None,
            },
            selected_model: model.map(Model::new),
            prompt: String::new(),
            output_schema: OutputSchemaInfo {
                schema: OutputSchema::Preset("return".into()),
                artifact_name: Some("return".into()),
                confirm_policy: ConfirmPolicy::default(),
                tool_name: None,
                description: None,
            },
            execution_id: None,
        }
    }

    #[test]
    fn selection_backend_wins_over_model_derivation() {
        for (backend, model) in [("openrouter", "gpt-5"), ("agy", "gemini-4-neon")] {
            let p = prepared(
                Some(ModelSelection::new(backend, Model::new(model))),
                Some(model),
            );
            assert_eq!(admission_backend_name(&p).as_deref(), Some(backend));
        }
    }

    #[test]
    fn model_derivation_answers_a_bare_config() {
        let p = prepared(None, Some("gpt-5"));
        assert_eq!(admission_backend_name(&p).as_deref(), Some("codex"));
    }

    #[test]
    fn claude_model_keys_claude() {
        let p = prepared(None, Some("sonnet"));
        assert_eq!(admission_backend_name(&p).as_deref(), Some("claude"));
    }
}

mod route_calls_tests {
    use super::*;

    #[test]
    fn reconstructed_call_selection_preserves_openrouter_reroute() {
        let s = reconstructed_call_selection(Some("~anthropic/claude-sonnet-latest")).unwrap();
        assert_eq!(s.backend, "openrouter");
        assert_eq!(s.model.as_str(), "~anthropic/claude-sonnet-latest");
        assert_eq!(
            reconstructed_call_selection(Some("openrouter/auto"))
                .unwrap()
                .backend,
            "openrouter"
        );
    }

    #[test]
    fn reconstructed_call_selection_native_models() {
        assert_eq!(
            reconstructed_call_selection(Some("opus")).unwrap().backend,
            "claude"
        );
        assert!(reconstructed_call_selection(None).is_none());
    }
}

mod restart_call_tests {
    use super::*;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    async fn orch_with_db_and_probe(
        system: Option<cairn_core::internal::agent_process::memory::SystemMemory>,
    ) -> Orchestrator {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("calls-probe.db"),
            )
            .await
            .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(local, search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .host_memory(Arc::new(
            cairn_core::internal::agent_process::memory::StubMemoryProbe::new(system),
        ))
        .provider_test_keys()
        .build()
    }

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("restart-call.db"),
            )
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
        .provider_test_keys()
        .build();
        (orch, local)
    }

    async fn seed_call(db: &LocalDb, parent_agent: &str) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)".to_string(),
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)".to_string(),
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1)".to_string(),
            format!("INSERT INTO jobs (id, project_id, issue_id, status, agent_config_id, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','p','i','running','{parent_agent}','wf','Flow',1,1)"),
            "INSERT INTO jobs (id, project_id, issue_id, parent_job_id, status, agent_config_id, output_contract, uri_segment, node_name, created_at, updated_at) VALUES ('j-call','p','i','j-wf','running','Explore','{\"schemaType\":\"return\"}','call','Explore',1,1)".to_string(),
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-call',1,1)".to_string(),
            "INSERT INTO runs (id, job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('call-run','j-call','i','p','live',1,1)".to_string(),
        ] {
            db.execute(&sql, ()).await.unwrap();
        }
    }

    async fn seed_launch_event(db: &LocalDb, event_type: &str, content: &str) {
        let data = serde_json::to_string(
            &cairn_core::internal::agent_process::stream::TranscriptEvent {
                event_type: event_type.to_string(),
                session_id: Some("sess".to_string()),
                parent_tool_use_id: None,
                content: Some(content.to_string()),
                thinking: None,
                tool_name: None,
                tool_input: None,
                tool_uses: None,
                tool_use_id: None,
                tool_result: None,
                is_error: false,
                thinking_ms: None,
                queued_message_id: None,
                raw: None,
            },
        )
        .unwrap();
        db.execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             VALUES('ev-launch','call-run','sess',0,1,?1,?2,1)",
            (event_type, data.as_str()),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_call_restart_recovers_its_launch_prompt_under_either_type() {
        for event_type in ["user", cairn_core::transcripts::LAUNCH_EVENT_TYPE] {
            let (_orch, db) = orch_with_db().await;
            seed_call(&db, "workflow").await;
            seed_launch_event(&db, event_type, "Explore the parser and report back").await;

            let recovered = seed_user_prompt(db.clone(), "call-run".to_string())
                .await
                .unwrap();

            assert_eq!(
                recovered.as_deref(),
                Some("Explore the parser and report back"),
                "a call stored as `{event_type}` must stay restartable"
            );
        }
    }

    #[tokio::test]
    async fn delivered_call_restart_is_rejected() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        restart_call(&orch, "j-call").expect_err("delivered call must be rejected");
    }

    #[tokio::test]
    async fn non_workflow_call_restart_is_rejected() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "Build").await;
        restart_call(&orch, "j-call").expect_err("non-workflow call must be rejected");
    }

    async fn run_status_now(db: &LocalDb, run_id: &str) -> Option<String> {
        let run_id = run_id.to_string();
        db.read(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM runs WHERE id = ?1", (run_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    #[tokio::test]
    async fn startup_fails_an_orphaned_undelivered_call() {
        use cairn_core::workflow_journal::{self, CallLink, JournalStatus};
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        db.execute(
            "UPDATE runs SET status = 'starting' WHERE id = 'call-run'",
            (),
        )
        .await
        .unwrap();
        workflow_journal::store_call_link(
            &db,
            "call-run",
            &CallLink {
                workflow_run_id: "wf-run".into(),
                ordinal: 0,
                prompt_hash: workflow_journal::hash_prompt("do the thing"),
            },
        )
        .await
        .unwrap();

        cairn_core::runs::queries::reconcile_stale_runs(
            &orch,
            orch.services.emitter.as_ref(),
            1_000_000,
            &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
        );
        fail_orphaned_calls_on_startup(
            &orch,
            std::sync::Arc::new(
                cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
            ),
        )
        .await;

        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("crashed")
        );
        assert!(workflow_journal::load_call_link(&db, "call-run")
            .await
            .unwrap()
            .is_none());
        let entry = workflow_journal::get_entry(&db, "wf-run", 0)
            .await
            .unwrap()
            .expect("the crashed call must journal a failure");
        assert_eq!(entry.status, JournalStatus::Failure);
    }

    #[tokio::test]
    async fn startup_leaves_calls_without_a_link_untouched() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        db.execute(
            "UPDATE runs SET status = 'starting' WHERE id = 'call-run'",
            (),
        )
        .await
        .unwrap();

        fail_orphaned_calls_on_startup(
            &orch,
            std::sync::Arc::new(
                cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
            ),
        )
        .await;

        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("starting")
        );
    }

    async fn seed_call_project(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1);
             INSERT INTO jobs (id, project_id, issue_id, status, agent_config_id, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','p','i','running','workflow','wf','Flow',1,1);",
        )
        .await
        .unwrap();
    }

    fn prepared_call_json(run_id: &str, session_id: &str) -> String {
        let mut prepared = super::admission_backend_tests_support::prepared_for(run_id);
        prepared.session_id = session_id.to_string();
        prepared.job_id = format!("j-{run_id}");
        serde_json::to_string(&prepared).unwrap()
    }

    async fn seed_call_admission(
        db: &LocalDb,
        run: &str,
        run_status: &str,
        state: &str,
        owner: Option<&str>,
        seq: i64,
    ) {
        let owner = owner.map_or("NULL".to_string(), |owner| format!("'{owner}'"));
        db.execute_script(format!(
            "INSERT INTO jobs (id, project_id, issue_id, parent_job_id, status, agent_config_id, output_contract, uri_segment, node_name, created_at, updated_at) VALUES ('j-{run}','p','i','j-wf','running','Explore','{{\"schemaType\":\"return\"}}','{run}','Explore',1,1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s-{run}','j-{run}',1,1);
             INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, start_mode, created_at, updated_at) VALUES ('{run}','j-{run}','i','p','s-{run}','{run_status}','fresh',1,1);
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
               VALUES('call-admission:{run}','local-runtime','claude-cli','call:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}',{owner},1,9999999999,1,1);"
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES(?1,?2,?3,1)",
            (
                format!("call-admission:{run}"),
                run.to_string(),
                prepared_call_json(run, &format!("s-{run}")),
            ),
        )
        .await
        .unwrap();
    }

    async fn admission_state(db: &LocalDb, run: &str) -> String {
        cairn_core_base::storage::get_admission_request(db, &format!("call-admission:{run}"))
            .await
            .unwrap()
            .unwrap()
            .state
    }

    fn register_call_process(orch: &Orchestrator, run: &str) {
        use cairn_core::internal::agent_process::process::RunHandle;
        orch.process_state.processes.lock().unwrap().register(
            run.to_string(),
            RunHandle::test_handle(Some(&format!("s-{run}")), Some(&format!("j-{run}"))),
        );
    }

    #[tokio::test]
    async fn a_waiting_call_row_is_cover_and_an_active_one_without_a_process_is_reaped_and_released(
    ) {
        use cairn_core::workflow_journal::{self, CallLink, JournalStatus};
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-queued", "starting", "queued", None, 1).await;
        seed_call_admission(
            &db,
            "call-leased",
            "starting",
            "leased",
            Some("local-call-promoter"),
            2,
        )
        .await;
        seed_call_admission(
            &db,
            "call-starting",
            "starting",
            "starting",
            Some("local-call-promoter"),
            3,
        )
        .await;
        seed_call_admission(
            &db,
            "call-active",
            "live",
            "active",
            Some("local-call-promoter"),
            4,
        )
        .await;
        workflow_journal::store_call_link(
            &db,
            "call-active",
            &CallLink {
                workflow_run_id: "wf-run".into(),
                ordinal: 0,
                prompt_hash: workflow_journal::hash_prompt("do the thing"),
            },
        )
        .await
        .unwrap();
        // WHY: Isolate this lane so closing its lease cannot spawn a real CLI from the test.
        db.execute(
            "UPDATE runtime_admission_requests SET resource_lane='isolated' WHERE request_id='call-admission:call-active'",
            (),
        )
        .await
        .unwrap();

        assert_eq!(cairn_core::runs::reap::reap_stale_runs(&orch), 1);
        for run in ["call-queued", "call-leased", "call-starting"] {
            assert_eq!(
                run_status_now(&db, run).await.as_deref(),
                Some("starting"),
                "{run} is mid-launch and must not be crashed"
            );
        }
        assert_eq!(
            run_status_now(&db, "call-active").await.as_deref(),
            Some("crashed")
        );
        assert_eq!(admission_state(&db, "call-active").await, "released");
        assert_eq!(admission_state(&db, "call-queued").await, "queued");
        let entry = workflow_journal::get_entry(&db, "wf-run", 0)
            .await
            .unwrap()
            .expect("the periodic sweep must journal the vanished workflow call");
        assert_eq!(entry.status, JournalStatus::Failure);
        assert!(workflow_journal::load_call_link(&db, "call-active")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn finalizing_an_already_crashed_call_still_releases_its_row_and_stops_its_process() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(
            &db,
            "call-run",
            "crashed",
            "active",
            Some("local-call-promoter"),
            1,
        )
        .await;
        register_call_process(&orch, "call-run");

        cairn_core::internal::orchestrator::lifecycle::finalize_run(
            &orch,
            "call-run",
            cairn_core::models::RunStatus::Exited,
        );

        assert_eq!(admission_state(&db, "call-run").await, "released");
        assert_eq!(orch.process_state.has_process("call-run"), Some(false));
        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("crashed"),
            "the settled outcome stands"
        );
    }

    #[tokio::test]
    async fn settling_a_stale_run_cancels_its_queued_call_row() {
        let (_orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;

        let settled = db
            .write(|conn| {
                Box::pin(async move {
                    cairn_core::runs::queries::settle_stale_run(
                        conn,
                        "call-run",
                        "crash",
                        cairn_core::runs::queries::StaleRunSettlement::Reaped,
                        5,
                    )
                    .await
                })
            })
            .await
            .unwrap();

        assert!(settled.is_some());
        assert_eq!(admission_state(&db, "call-run").await, "cancelled");
    }

    #[tokio::test]
    async fn boot_recovery_heals_call_rows_whose_runs_are_over_and_stops_their_processes() {
        use cairn_core::internal::agent_process::orphan::RecordingProcessTable;
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        let this_boot = call_lease_owner(&orch);
        seed_call_admission(&db, "dead-queued", "crashed", "queued", None, 1).await;
        seed_call_admission(
            &db,
            "dead-warm",
            "crashed",
            "active",
            Some("local-call-promoter"),
            2,
        )
        .await;
        seed_call_admission(
            &db,
            "dead-orphan",
            "crashed",
            "active",
            Some("local-call-promoter"),
            3,
        )
        .await;
        seed_call_admission(
            &db,
            "live-this-boot",
            "starting",
            "leased",
            Some(&this_boot),
            4,
        )
        .await;
        register_call_process(&orch, "dead-warm");
        let table = std::sync::Arc::new(RecordingProcessTable::new(vec![
            (
                4242,
                "claude --print --session-id s-dead-orphan".to_string(),
            ),
            (4343, "claude --print --session-id s-unrelated".to_string()),
        ]));

        fail_orphaned_calls_on_startup(&orch, table.clone()).await;

        assert_eq!(admission_state(&db, "dead-queued").await, "cancelled");
        assert_eq!(admission_state(&db, "dead-warm").await, "released");
        assert_eq!(orch.process_state.has_process("dead-warm"), Some(false));
        assert_eq!(admission_state(&db, "dead-orphan").await, "released");
        assert_eq!(
            table.stopped(),
            vec![4242],
            "only the orphan naming a dead call's session is stopped"
        );
        let live =
            cairn_core_base::storage::get_admission_request(&db, "call-admission:live-this-boot")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            (live.state.as_str(), live.lease_owner.as_deref()),
            ("leased", Some(this_boot.as_str())),
            "a lease this boot took is not requeued"
        );
        assert_eq!(
            run_status_now(&db, "live-this-boot").await.as_deref(),
            Some("starting")
        );
    }

    #[tokio::test]
    async fn boot_recovery_after_the_stale_run_sweep_still_fails_an_orphaned_workflow_call() {
        use cairn_core::internal::agent_process::orphan::RecordingProcessTable;
        use cairn_core::workflow_journal::{self, CallLink, JournalStatus};
        for run_status in ["starting", "live"] {
            let (orch, db) = orch_with_db().await;
            seed_call_project(&db).await;
            seed_call_admission(
                &db,
                "orphan",
                run_status,
                "active",
                Some("local-call-promoter"),
                1,
            )
            .await;
            db.execute(
                "UPDATE runtime_admission_requests SET resource_lane='isolated' WHERE request_id='call-admission:orphan'",
                (),
            )
            .await
            .unwrap();
            let packet = cairn_core::execution::delegation::create_call_packet(
                cairn_core::execution::delegation::CreateCallPacketInput {
                    parent_job_id: "j-wf",
                    parent_turn_id: None,
                    parent_tool_use_id: None,
                    title: "call",
                    problem_statement: "do the thing",
                    agent_config_id: "Explore",
                    read_only: None,
                    cwd: "/tmp",
                    output_contract:
                        cairn_core::execution::delegation::resolve_delegated_output_contract(None)
                            .unwrap(),
                    result_artifact_job_id: "j-orphan",
                    task_index: Some(0),
                    models: None,
                    background: false,
                },
            );
            db.write(move |conn| {
                let packet = packet.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot) VALUES('e','r','p','running',1,1,'{}')",
                        (),
                    )
                    .await?;
                    conn.execute("UPDATE jobs SET execution_id='e' WHERE id IN ('j-wf','j-orphan')", ())
                        .await?;
                    cairn_workflow::delegated_packets::insert(conn, "e", &packet).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            workflow_journal::store_call_link(
                &db,
                "orphan",
                &CallLink {
                    workflow_run_id: "wf-run".into(),
                    ordinal: 0,
                    prompt_hash: workflow_journal::hash_prompt("do the thing"),
                },
            )
            .await
            .unwrap();

            cairn_core::runs::queries::reconcile_stale_runs(
                &orch,
                orch.services.emitter.as_ref(),
                1_000_000,
                &RecordingProcessTable::default(),
            );
            assert_eq!(
                run_status_now(&db, "orphan").await.as_deref(),
                Some("crashed"),
                "the sweep settles a {run_status} run before call recovery sees it"
            );
            fail_orphaned_calls_on_startup(&orch, Arc::new(RecordingProcessTable::default())).await;

            assert_eq!(
                admission_state(&db, "orphan").await,
                "released",
                "a {run_status} call's active row is closed"
            );
            assert!(
                workflow_journal::load_call_link(&db, "orphan")
                    .await
                    .unwrap()
                    .is_none(),
                "a {run_status} call's workflow_call link must not be left dangling"
            );
            let entry = workflow_journal::get_entry(&db, "wf-run", 0)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("a {run_status} call must journal a failure"));
            assert_eq!(entry.status, JournalStatus::Failure);
            assert_eq!(
                job_status_now(&db, "j-orphan").await.as_deref(),
                Some("failed"),
                "a {run_status} call's job ends terminal"
            );

            fail_orphaned_calls_on_startup(&orch, Arc::new(RecordingProcessTable::default())).await;
            assert!(workflow_journal::list_undelivered_call_run_ids(&db)
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                workflow_journal::get_entry(&db, "wf-run", 0)
                    .await
                    .unwrap()
                    .map(|entry| entry.status),
                Some(JournalStatus::Failure)
            );
            assert_eq!(
                job_status_now(&db, "j-orphan").await.as_deref(),
                Some("failed")
            );
        }
    }

    async fn job_status_now(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    #[tokio::test]
    async fn a_requeued_live_call_fails_without_sending_and_a_starting_call_sends_once() {
        let orch = orch_with_db_and_probe(Some(
            cairn_core::internal::agent_process::memory::SystemMemory {
                total: 16 << 30,
                available: 16 << 30,
            },
        ))
        .await;
        let db = orch.db.local.clone();
        let (prompts, starts, _backend) =
            cairn_core::runs::queries::restart_resume_tests::install_recording_backend(&orch);
        seed_call_project(&db).await;
        seed_call_admission(&db, "interrupted", "live", "queued", None, 1).await;
        seed_call_admission(&db, "fresh", "starting", "queued", None, 2).await;

        let lease = lease_next_call(&orch, "claude-cli", None)
            .unwrap()
            .expect("the interrupted call must be leased first");
        assert_eq!(lease.request_id, "call-admission:interrupted");
        let prepared = prepared_call_for(&orch, &lease.request_id).unwrap();
        let started = start_leased_call(&orch, lease, prepared);
        assert!(
            starts
                .lock()
                .unwrap()
                .iter()
                .all(|start| start.session_id() != "s-interrupted"),
            "the interrupted call must not reach the provider"
        );

        let reason = "call was interrupted by a restart after it was marked live";
        assert_eq!(started.unwrap_err(), reason);
        assert_eq!(admission_state(&db, "interrupted").await, "failed");
        assert_eq!(
            run_status_now(&db, "interrupted").await.as_deref(),
            Some("crashed")
        );
        assert_eq!(
            db.query_opt_text("SELECT exit_reason FROM runs WHERE id='interrupted'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(format!("call start failed: {reason}").as_str())
        );

        let lanes = orch.private_lanes.clone();
        tokio::task::spawn_blocking(move || lanes.wait_for_passes())
            .await
            .unwrap();
        assert_eq!(
            admission_state(&db, "fresh").await,
            "active",
            "finalizing the interrupted call must promote the fresh call"
        );
        assert_eq!(run_status_now(&db, "fresh").await.as_deref(), Some("live"));
        let prompts = prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1, "only the fresh call should send a prompt");
        assert!(prompts[0].contains("do the thing"));
        let starts = starts.lock().unwrap();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].session_id(), "s-fresh");
    }

    #[tokio::test]
    async fn the_sweep_releases_dead_rows_and_promotion_never_launches_a_settled_run() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(
            &db,
            "dead-warm",
            "crashed",
            "active",
            Some("local-call-promoter"),
            1,
        )
        .await;
        register_call_process(&orch, "dead-warm");
        seed_call_admission(&db, "dead-queued", "crashed", "queued", None, 2).await;

        promote_call_lanes(&orch);
        assert_eq!(admission_state(&db, "dead-queued").await, "cancelled");
        assert_eq!(orch.process_state.has_process("dead-queued"), Some(false));

        assert_eq!(heal_settled_call_admissions(&orch, None), 1);
        assert_eq!(admission_state(&db, "dead-warm").await, "released");
        assert_eq!(orch.process_state.has_process("dead-warm"), Some(false));
        assert_eq!(
            heal_settled_call_admissions(&orch, None),
            0,
            "a second pass finds nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_parked_call_claim_folds_every_trigger_and_its_rerun_claims_what_they_enqueued() {
        use cairn_core::execution::jobs::parked_writes::{
            hold_the_only_write_slot, spawn_write, spawned_writes_waiting, until, waiting_from,
        };
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "late", "crashed", "queued", None, 1).await;
        db.execute(
            "UPDATE runtime_admission_requests SET resource_lane='elsewhere' WHERE request_id='call-admission:late'",
            (),
        )
        .await
        .unwrap();
        let (release, holder) = hold_the_only_write_slot(&db).await;

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || promote_call_lane(&orch, "claude-cli", None))
        };
        until("the pass's claim parks", || {
            waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        let enqueue = spawn_write(
            &db,
            "UPDATE runtime_admission_requests SET resource_lane='claude-cli' WHERE request_id='call-admission:late'",
        );
        until("the enqueue waits behind the claim", || {
            spawned_writes_waiting(&db) == 1 && waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || promote_call_lane(&orch, "claude-cli", None))
            })
            .collect();
        for trigger in triggers {
            assert!(!trigger.await.unwrap(), "a folded trigger starts nothing");
        }
        assert_eq!(
            waiting_from(&db, "runtime_admission/claim.rs"),
            1,
            "ten triggers against a parked claim add no claim beside it"
        );

        release.add_permits(1);
        holder.await.unwrap();
        enqueue.await.unwrap();
        first.await.unwrap();
        assert_eq!(
            admission_state(&db, "late").await,
            "cancelled",
            "the rerun claimed the call enqueued mid-pass"
        );
        assert_eq!(waiting_from(&db, "runtime_admission/claim.rs"), 0);
    }

    struct RenewalProbe {
        seen: Arc<std::sync::Mutex<Vec<(bool, cairn_models::interface::session::InputAuthor)>>>,
    }

    impl cairn_core::internal::backends::AgentBackend for RenewalProbe {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(
            &self,
        ) -> Result<Vec<cairn_models::types::catalog::DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: cairn_core::internal::backends::SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            let registered = orch
                .admission_renewal
                .is_registered(&format!("call-admission:{}", config.run_id), 2);
            self.seen
                .lock()
                .unwrap()
                .push((registered, config.opening_author));
            register_call_process(orch, &config.run_id);
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            false
        }
        fn supports_warm_processes(&self) -> bool {
            false
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_lease_is_registered_for_renewal_before_its_backend_starts() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = seen.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || {
                    Box::new(RenewalProbe {
                        seen: probe.clone(),
                    })
                },
            );

        let promoter = orch.clone();
        let leased = tokio::task::spawn_blocking(move || {
            let leased = promote_call_lane(&promoter, "claude-cli", None);
            promoter.private_lanes.wait_for_passes();
            leased
        })
        .await
        .unwrap();

        assert!(leased);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![(true, cairn_models::interface::session::InputAuthor::Cairn)]
        );
        assert_eq!(admission_state(&db, "call-run").await, "active");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_handed_back_at_the_pipe_floor_is_not_leased_again_until_the_floor_clears() {
        use cairn_core::execution::jobs::parked_writes::{
            hold_the_only_write_slot, until, waiting_from,
        };
        let (mut orch, db) = orch_with_db().await;
        cairn_core::execution::jobs::parked_writes::journal_startup_writes_landed(&orch);
        orch.measure_pipe_floor_for_test();
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || {
                    Box::new(RenewalProbe {
                        seen: probe.clone(),
                    })
                },
            );
        let lease = || {
            let db = db.clone();
            async move {
                let request =
                    cairn_core_base::storage::get_admission_request(&db, "call-admission:call-run")
                        .await
                        .unwrap()
                        .unwrap();
                (request.state, request.lease_generation)
            }
        };
        let promote = |orch: &Orchestrator| {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                promote_call_lane(&orch, "claude-cli", None);
                orch.private_lanes.wait_for_passes();
            })
        };

        let (release, holder) = hold_the_only_write_slot(&db).await;
        let pass = promote(&orch);
        until("the claim parks on a healthy floor reading", || {
            waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        orch.engage_pipe_floor_for_test();
        release.add_permits(1);
        holder.await.unwrap();
        pass.await.unwrap();
        assert_eq!(lease().await, ("queued".to_string(), 2));

        let writes = db.write_transaction_count();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(db.write_transaction_count(), writes);
        promote(&orch).await.unwrap();
        assert_eq!(lease().await, ("queued".to_string(), 2));
        assert!(starts.lock().unwrap().is_empty());

        orch.clear_pipe_floor_for_test();
        promote(&orch).await.unwrap();
        assert_eq!(lease().await, ("active".to_string(), 3));
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_session_admission_section_names_a_held_call_with_its_room_and_a_leased_one_as_admitted(
    ) {
        use cairn_core::internal::agent_process::memory::SystemMemory;
        let orch = orch_with_db_and_probe(Some(SystemMemory {
            total: 16 << 30,
            available: 4 << 30,
        }))
        .await;
        let db = orch.db.local.clone();
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        for n in 1..=2 {
            db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
                   VALUES('session-{n}','private-runtime','claude-cli','ordinary:session-{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{},'queued',NULL,0,NULL,1,1);",
                10 + n
            ))
            .await
            .unwrap();
        }
        let concurrency = call_lane_concurrency(None);

        assert!(lease_next_call(&orch, "claude-cli", concurrency)
            .unwrap()
            .is_none());

        db.execute(
            "UPDATE runtime_admission_requests SET state='cancelled' WHERE request_id='session-2'",
            (),
        )
        .await
        .unwrap();
        assert!(lease_next_call(&orch, "claude-cli", concurrency)
            .unwrap()
            .is_some());
    }
}
