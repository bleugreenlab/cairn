use cairn_core::internal::backends::agy::*;
use cairn_core::internal::backends::run_state::run_backend_db;
use cairn_core::internal::backends::AgentBackend;
use cairn_core::internal::backends::SessionConfig;
use cairn_core_base::storage::RowExt;
use cairn_models::interface::session::SessionError;
use cairn_models::interface::session::SessionStart;
use cairn_models::session::agy::FOREIGN_IDENTITY_ENV;
use cairn_models::types::catalog::ServedVerb;
use cairn_models::types::catalog::Verb;
use cairn_models::types::catalog::Wire;
use cairn_models::wire::agy_acp::ProviderRefusal;
use cairn_models::wire::agy_acp::QuotaReset;
use cairn_session::backends::agy::AgyHost;
use cairn_session::backends::agy::{AgyTurnEnd, AnsweredTurn};
use std::sync::Arc;
use std::sync::Mutex;
use std::thread;

const NOW: i64 = 1_796_000_000;

#[test]
fn the_sign_in_script_runs_the_managed_agy_in_the_private_home_without_its_updater() {
    let script = sign_in_script(
        "/Users/o'neil/tools/agy/1.5.22-mac_arm64/agy",
        "/Users/o'neil/My Cairn/agy-home",
    );
    assert!(script.starts_with("#!/bin/sh\n"));
    assert!(script.contains(&format!("\nunset {}\n", FOREIGN_IDENTITY_ENV.join(" "))));
    assert!(script.ends_with(
            "\ncd '/Users/o'\\''neil/My Cairn/agy-home' && exec env HOME='/Users/o'\\''neil/My Cairn/agy-home' AGY_CLI_DISABLE_AUTO_UPDATE=true '/Users/o'\\''neil/tools/agy/1.5.22-mac_arm64/agy'\n"
        ));
    assert!(cairn_common::paths::agy_home().ends_with(cairn_common::paths::AGY_HOME_DIR));
}

#[test]
fn a_quota_waits_only_on_a_future_reset_agy_printed() {
    let hold = refusal_hold(
        &ProviderRefusal::Quota {
            reset: Some(QuotaReset::At("2026-12-08T19:53:36Z".to_string())),
        },
        NOW,
    );
    assert_eq!(hold.retry_not_before, Some(1_796_759_616));
    assert_eq!(hold.gate, None);
    let hold = refusal_hold(
        &ProviderRefusal::Quota {
            reset: Some(QuotaReset::InSeconds(219_027)),
        },
        NOW,
    );
    assert_eq!(hold.retry_not_before, Some(NOW + 219_027));
    assert_eq!(hold.gate, None);

    for reset in [
        None,
        Some(QuotaReset::At("2020-01-01T00:00:00Z".to_string())),
        Some(QuotaReset::At("not a time".to_string())),
        Some(QuotaReset::InSeconds(0)),
    ] {
        let refusal = ProviderRefusal::Quota { reset };
        let hold = refusal_hold(&refusal, NOW);
        assert_eq!(hold.retry_not_before, None, "{refusal:?}");
        assert_eq!(hold.gate, Some(HoldGate::UndeclaredReset), "{refusal:?}");
    }
}

const CONVERSATION: &str = "6f1f2f0a-1111-4222-8333-444455556666";

fn home_holding(conversation: Option<&str>) -> tempfile::TempDir {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".gemini/antigravity-cli/conversations");
    std::fs::create_dir_all(&dir).unwrap();
    if let Some(conversation) = conversation {
        std::fs::write(dir.join(format!("{conversation}.db")), b"").unwrap();
    }
    home
}

#[test]
fn a_conversation_resumes_only_where_it_lives() {
    use cairn_core::sessions::queries::ConversationResidence;
    let recorded = |host: Option<&str>| ConversationResidence {
        host_id: host.map(str::to_string),
        usage_baseline: None,
    };
    let holding = home_holding(Some(CONVERSATION));
    let empty = home_holding(None);
    let here = Some("machine:linux");
    let lives = |host, here, home: &tempfile::TempDir| {
        conversation_lives_here(&recorded(host), here, home.path(), CONVERSATION)
    };

    assert!(
        !lives(Some("machine:mac"), here, &holding),
        "a home made by signing in here does not hold the Mac's conversations"
    );
    for host in [None, Some("0a1b2c3d-device-id"), Some("machine:linux")] {
        assert!(lives(host, here, &holding));
        assert!(
            !lives(host, here, &empty),
            "{host:?}: a conversation agy no longer has cannot resume"
        );
    }
    for host in [None, Some("machine:linux"), Some("0a1b2c3d-device-id")] {
        assert!(
            !lives(host, None, &holding),
            "this machine cannot name itself"
        );
    }
    assert!(!conversation_lives_here(
        &recorded(None),
        here,
        holding.path(),
        "../../../etc/passwd"
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn settle_residence_refuses_cross_machine_resume_and_fork() {
    let db = Arc::new(cairn_db::storage::migrated_test_db("agy-residence-fork.db").await);
    db.execute_batch(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w1', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'w1', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-1', 'p1', 'running', 1, 1);",
    )
    .await
    .unwrap();
    cairn_core::sessions::queries::create_with_id(&db, "src-sess", Some("job-1"), None, "agy")
        .await
        .unwrap();
    cairn_core::sessions::queries::create_with_id(&db, "fork-sess", Some("job-1"), None, "agy")
        .await
        .unwrap();
    db.execute_batch(&format!(
        "UPDATE sessions SET backend_id = '{CONVERSATION}', host_id = 'machine:mac-a' WHERE id = 'src-sess'",
    ))
    .await
    .unwrap();
    let home = home_holding(Some(CONVERSATION));
    let (home_r, home_f, home_ok) = (
        home.path().to_path_buf(),
        home.path().to_path_buf(),
        home.path().to_path_buf(),
    );

    let resume = SessionStart::Resume {
        session_id: "src-sess".to_string(),
        backend_id: CONVERSATION.to_string(),
    };
    let fork = SessionStart::Fork {
        session_id: "fork-sess".to_string(),
        source_backend_id: CONVERSATION.to_string(),
    };

    let db_r = db.clone();
    let err = tokio::task::spawn_blocking(move || {
        settle_residence(&db_r, &resume, Some("machine:mac-b"), &home_r)
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(err.contains("no copy of this conversation"), "{err}");

    let db_f = db.clone();
    let fork_clone = fork.clone();
    let err = tokio::task::spawn_blocking(move || {
        settle_residence(&db_f, &fork_clone, Some("machine:mac-b"), &home_f)
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(err.contains("no copy of this conversation"), "{err}");

    let db_ok = db.clone();
    tokio::task::spawn_blocking(move || {
        settle_residence(&db_ok, &fork, Some("machine:mac-a"), &home_ok)
    })
    .await
    .unwrap()
    .unwrap();
    let forked_host = db
        .query_opt_text("SELECT host_id FROM sessions WHERE id = 'fork-sess'", ())
        .await
        .unwrap();
    assert_eq!(forked_host.as_deref(), Some("machine:mac-a"));
}

#[tokio::test]
async fn every_hold_agy_arms_records_a_boundary_the_table_admits() {
    let db = cairn_db::storage::migrated_test_db("agy-holds.db").await;
    let schema = db
        .query_opt_text(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'provider_limit_holds'",
            (),
        )
        .await
        .unwrap()
        .expect("the hold table");
    for refusal in [
        ProviderRefusal::Quota {
            reset: Some(QuotaReset::At("2026-12-08T19:53:36Z".to_string())),
        },
        ProviderRefusal::Quota { reset: None },
        ProviderRefusal::AuthenticationRequired,
    ] {
        let source = refusal_hold(&refusal, NOW).boundary_source;
        assert!(
            schema.contains(&format!("'{source}'")),
            "{refusal:?} records {source}, which the table refuses"
        );
    }
}

#[test]
fn an_invalid_profile_never_resolves_to_the_legacy_home() {
    assert!(agy_home(Some("acc_google_2")).is_err());
}

#[test]
fn a_signed_out_cli_waits_on_the_operator() {
    let hold = refusal_hold(&ProviderRefusal::AuthenticationRequired, NOW);
    assert_eq!(hold.retry_not_before, None);
    assert_eq!(hold.gate, Some(HoldGate::AuthenticationRequired));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_registered_backend_serves_only_sessions() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let backend = cairn_core::internal::backends::backend_for_name(Some(AGY_BACKEND_KEY));
    assert_eq!(backend.name(), AGY_BACKEND_NAME);
    assert_eq!(
        backend.serves(&orch, None),
        vec![ServedVerb {
            verb: Verb::Session,
            wire: Wire::AgyAcp,
        }]
    );
    assert!(backend
        .response_completion_availability(&orch, None)
        .is_err());
    assert!(backend.native_tools_removed().is_err());
    assert!(backend.takes_input_only_between_turns());
    let declared = backend.declared_models();
    assert_eq!(
        declared.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        cairn_models::types::catalog::AGY_MODELS
    );
    assert!(declared.iter().all(|model| !model.is_default
        && model.context_window
            == Some(cairn_models::types::catalog::AGY_GEMINI_4_CONTEXT_WINDOW)
        && !model.supported_reasoning_efforts.is_empty()
        && model.default_reasoning_effort.as_deref() == Some("high")
        && model.serves
            == Some(vec![ServedVerb {
                verb: Verb::Session,
                wire: Wire::AgyAcp,
            }])));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_explicit_antigravity_model_is_offered_only_for_a_session() {
    use cairn_models::interface::{ModelScope, Models, OfferQuery};
    use cairn_models::types::catalog::{VerbKind, AGY_MODELS};
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let mut enabled = orch.enabled_providers();
    enabled.push(AGY_BACKEND_KEY.to_string());
    orch.update_settings(cairn_core::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let catalog = orch.catalog(&ModelScope::default()).unwrap();
    for slug in AGY_MODELS.iter().copied().chain(["gemini-4-neon-high"]) {
        let requested = format!("{AGY_BACKEND_KEY}/{slug}");
        assert!(
            catalog
                .offer_for(OfferQuery {
                    requested: Some(&requested),
                    ..OfferQuery::new(VerbKind::Session)
                })
                .is_ok(),
            "{requested} as a session"
        );
        for verb in VerbKind::ALL
            .into_iter()
            .filter(|verb| *verb != VerbKind::Session)
        {
            assert!(
                catalog
                    .offer_for(OfferQuery {
                        requested: Some(&requested),
                        ..OfferQuery::new(verb)
                    })
                    .is_err(),
                "{requested} must not serve {verb:?}"
            );
        }
    }
}

#[test]
fn a_gemini_model_selected_under_antigravity_never_lands_on_claude() {
    use cairn_core::models::{Model, ModelSelection};
    for slug in cairn_models::types::catalog::AGY_MODELS
        .iter()
        .copied()
        .chain(["gemini-4-neon-high", "gemini-4-carbon-medium"])
    {
        let selected = ModelSelection::new(AGY_BACKEND_KEY, Model::new(slug));
        assert_eq!(
            cairn_core::internal::backends::effective_backend_name(Some(&selected), Some(slug))
                .as_deref(),
            Some(AGY_BACKEND_KEY)
        );
        assert_eq!(
            cairn_core::execution::jobs::node_selection::pinned(Some(slug), Some(&selected))
                .unwrap()
                .backend,
            AGY_BACKEND_KEY
        );
        assert!(refuse_off_provider(AGY_BACKEND_KEY, Some(slug)).is_ok());

        let inferred =
            cairn_core::internal::backends::effective_backend_name(None, Some(slug)).unwrap();
        assert_eq!(inferred, "claude", "the trap this guards");
        let refused = refuse_off_provider(&inferred, Some(slug)).unwrap_err();
        assert!(refused.contains("only on Antigravity"), "{refused}");
    }
    assert!(refuse_off_provider("claude", Some("sonnet")).is_ok());
}

#[tokio::test]
async fn agy_success_settles_from_reader_thread_when_usage_needs_refresh() {
    assert_eq!(
        settled_without_a_reading("running", AgyTurnEnd::Completed).await,
        ("complete".to_string(), 0)
    );
}

#[tokio::test]
async fn a_silent_end_of_a_turn_already_set_aside_settles_like_any_other() {
    let silent = AgyTurnEnd::Silent {
        tool_in_flight: false,
    };
    let settled = settled_without_a_reading("yielded", silent).await;
    assert_eq!(settled.1, 0);
    assert_eq!(
        settled,
        settled_without_a_reading("yielded", AgyTurnEnd::Completed).await
    );
}

fn answer(host: &AgyReaderHost, end: AgyTurnEnd, terminal_tool_called: bool) {
    let AnsweredTurn::Current(answer) = host.answered_turn(None) else {
        panic!("no later prompt was sent");
    };
    host.complete(end, &answer, terminal_tool_called);
}

async fn settled_without_a_reading(turn_state: &str, end: AgyTurnEnd) -> (String, i64) {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let db = orch.db.local.clone();
    db.execute_batch(&format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','P','/tmp/agy-success',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j','agy','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
               VALUES('r','p','j','s','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j',1,'{turn_state}','initial',1,1);
             UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';"
        )).await.unwrap();
    let process = cairn_core::internal::agent_process::process::ActiveProcess::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(None)),
        Some("s".into()),
        Some("j".into()),
    );
    orch.process_state
        .register_process("r".into(), process)
        .unwrap();
    orch.process_state.begin_turn("r", "t");
    let host = AgyReaderHost {
        transcripts: cairn_core::internal::backends::transcript_host::SessionTranscriptHost {
            orch: orch.clone(),
            emitter: orch.services.emitter.clone(),
            run_id: "r".into(),
            session_id: Some("s".into()),
            run_db: db.clone(),
        },
    };
    // WHY: Leave the runtime unpolled so the detached usage probe cannot execute a real CLI.
    let state = thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        answer(&host, end, false);
        run_backend_db(AGY_BACKEND_NAME, async move {
            db.read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT state FROM turns WHERE id='t'", ())
                        .await?;
                    rows.next().await?.unwrap().text(0)
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
        .unwrap()
    })
    .join()
    .expect("successful ACP completion must not panic");
    assert!(orch.process_state.is_warm("r"));
    assert_eq!(orch.process_state.get_current_turn_id("r"), None);
    assert!(orch
        .provider_usage_captures
        .lock()
        .unwrap()
        .contains(&("agy".to_string(), "agy".to_string())));
    let errors = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE data LIKE '%without a reply%'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    (state, errors)
}

#[tokio::test(flavor = "multi_thread")]
async fn agy_reader_host_keeps_process_warm_when_host_cancel_beats_transition_to_warm() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let run_id = "run-agy-warm-cancel".to_string();
    let job_id = "job-agy-warm-cancel".to_string();
    let control: Arc<Mutex<Option<Box<dyn cairn_models::interface::session::SessionControl>>>> =
        Arc::new(Mutex::new(None));
    let process = cairn_core::internal::agent_process::process::ActiveProcess::new(
        Arc::new(Mutex::new(None)),
        control,
        Some("sess-agy".to_string()),
        Some(job_id.clone()),
    );
    orch.process_state
        .register_process(run_id.clone(), process)
        .unwrap();

    let host = Arc::new(AgyReaderHost {
        transcripts: cairn_core::internal::backends::transcript_host::SessionTranscriptHost {
            orch: orch.clone(),
            emitter: orch.services.emitter.clone(),
            run_id: run_id.clone(),
            session_id: Some("sess-agy".to_string()),
            run_db: orch.db.local.clone(),
        },
    });

    let lock = orch.job_launch_lock(&job_id);
    let guard = lock.lock().unwrap();
    assert!(!orch.process_state.is_warm(&run_id));
    let host_bg = Arc::clone(&host);
    let handle = thread::spawn(move || {
        answer(
            &host_bg,
            AgyTurnEnd::Interrupted {
                message: "Antigravity turn interrupted by operator".to_string(),
                host_requested: true,
            },
            false,
        );
    });
    thread::sleep(std::time::Duration::from_millis(30));
    orch.process_state.transition_to_warm(&run_id);
    drop(guard);
    handle.join().unwrap();

    assert_eq!(
        orch.process_state.has_process(&run_id),
        Some(true),
        "host-requested ACP cancel arriving before transition_to_warm must keep the process warm"
    );
    assert!(orch.process_state.is_warm(&run_id));

    answer(
        &host,
        AgyTurnEnd::Interrupted {
            message: "Antigravity turn stopped after artifact handoff".to_string(),
            host_requested: true,
        },
        true,
    );
    assert_eq!(
        orch.process_state.has_process(&run_id),
        Some(true),
        "artifact handoff ACP cancel must keep the process warm"
    );
    assert!(orch.process_state.is_warm(&run_id));

    let unsolicited_run = "run-agy-unsolicited-cancel".to_string();
    let proc2 = cairn_core::internal::agent_process::process::ActiveProcess::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(None)),
        Some("sess-agy-2".to_string()),
        None,
    );
    orch.process_state
        .register_process(unsolicited_run.clone(), proc2)
        .unwrap();
    let host2 = AgyReaderHost {
        transcripts: cairn_core::internal::backends::transcript_host::SessionTranscriptHost {
            orch: orch.clone(),
            emitter: orch.services.emitter.clone(),
            run_id: unsolicited_run.clone(),
            session_id: Some("sess-agy-2".to_string()),
            run_db: orch.db.local.clone(),
        },
    };
    answer(
        &host2,
        AgyTurnEnd::Interrupted {
            message: "Antigravity cancelled the turn".to_string(),
            host_requested: false,
        },
        false,
    );
    assert_eq!(
        orch.process_state.has_process(&unsolicited_run),
        Some(false),
        "unsolicited provider cancel must retire the process"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn open_time_provider_refused_arms_hold_after_prepared_turn_attachment() {
    use cairn_models::interface::session::{
        LaunchedSession, SessionHost, SessionProvider, SessionSpec,
    };

    struct SignedOutAgy;
    impl SessionProvider for SignedOutAgy {
        fn open(
            &self,
            _host: &dyn SessionHost,
            _spec: SessionSpec,
        ) -> Result<LaunchedSession, SessionError> {
            Err(SessionError::ProviderRefused {
                refusal: ProviderRefusal::AuthenticationRequired,
                evidence: "Authentication required".to_string(),
            })
        }
    }

    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let local_db = cairn_core_base::storage::LocalDb::open_migrated_for_test(root.join("orch.db"))
        .await
        .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    let db_state = Arc::new(cairn_core_base::db::DbState::new(
        Arc::new(local_db),
        search,
    ));
    let services = Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build());
    let base_runtime = cairn_core::internal::orchestrator::models::ModelRuntime::local(
        services.process.clone(),
        cairn_models::managed::ManagedTools::for_host(),
    );
    let runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        agy: Arc::new(SignedOutAgy),
        ..base_runtime
    };
    let orch = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .models_runtime(runtime)
    .build();
    orch.turn_end_tails.set_inline(true);

    let db = orch.db.local.clone();
    db.execute_batch(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w-ref', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p-ref', 'w-ref', 'P', 'PREF', '/tmp/pref', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-ref', 'p-ref', 'running', 1, 1);",
    )
    .await
    .unwrap();
    cairn_core::sessions::queries::create_with_id(&db, "sess-ref", Some("job-ref"), None, "agy")
        .await
        .unwrap();
    db.execute_batch(
            "INSERT INTO runs(id, project_id, job_id, session_id, status, start_mode, created_at, updated_at)
             VALUES ('run-ref', 'p-ref', 'job-ref', 'sess-ref', 'starting', 'new', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES ('turn-ref', 'sess-ref', 'run-ref', 'job-ref', 1, 'pending', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-ref' WHERE id = 'job-ref';",
        )
        .await
        .unwrap();

    let home_uri = "cairn://p/PREF/1/1/builder".to_string();
    let audience = cairn_core::internal::callback::run_bearer::audience_for_host("127.0.0.1");
    let mcp_bearer = orch
        .run_bearers
        .mint("run-ref", &home_uri, audience.clone())
        .unwrap();
    let bearer_token =
        cairn_core::internal::callback::run_bearer::service_credential(&mcp_bearer, &audience)
            .unwrap();
    assert!(orch.run_bearers.verify(&bearer_token, &audience).is_ok());
    let cfg = SessionConfig {
        run_id: "run-ref".to_string(),
        working_dir: "/tmp".to_string(),
        project_id: "p-ref".to_string(),
        project_key: "PREF".to_string(),
        prompt: "hi".to_string(),
        goal_objective: None,
        clear_native_goal: false,
        message_content: cairn_core::internal::agent_process::stdin::MessageContent::text("hi"),
        opening_author: cairn_models::interface::session::InputAuthor::Operator,
        system_prompt_content: None,
        system_prompt_dynamic_tail: None,
        project_preferences: None,
        project_instructions: None,
        model: Some(cairn_core::models::Model::new("gemini-4-neon")),
        session_start: cairn_core::internal::backends::SessionStart::New {
            session_id: "sess-ref".to_string(),
        },
        mcp: cairn_core::config::mcp_setup::stdio_attachment(
            "cairn-cmd",
            3849,
            None,
            "dev",
            None,
            "standard",
        ),
        mcp_bearer: Some(mcp_bearer),
        home_uri,
        max_thinking_tokens: None,
        reasoning_effort: None,
        service_tier: None,
        permissions: cairn_core::internal::backends::AgentPermissions::new(
            cairn_core::models::Fence::Allow,
        ),
        bidirectional: true,
        identity: None,
        account_id: None,
        output_schema: None,
        prompt_profile: cairn_core::system_prompt::PromptProfile::Authoring,
        prepared_turn: None,
        is_ephemeral_call: false,
        held_at_gate: false,
        login_account: None,
        credential_access: cairn_core::credentials::CredentialAccess::PromptAllowed,
    };

    let orch_clone = orch.clone();
    tokio::task::spawn_blocking(move || {
            let lock = orch_clone.job_launch_lock("job-ref");
            let guard = lock.lock().unwrap();
            let admitted = cairn_core::internal::backends::Admitted::for_test(None);
            AgyBackend
                .start_session(cfg, &orch_clone, admitted)
                .expect("open-time ProviderRefused should return Ok for admission handoff");
            let identity = orch_clone
                .process_state
                .capture_process_identity("run-ref")
                .expect("placeholder process registered for admission handoff");
            let db_run = orch_clone.db.local.clone();
            run_backend_db(AGY_BACKEND_NAME, async move {
                db_run
                    .execute(
                        "UPDATE turns SET state = 'running', updated_at = 2 WHERE id = 'turn-ref' AND state = 'pending'",
                        (),
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .unwrap();
            orch_clone
                .process_state
                .begin_turn_if_identity(&identity, "turn-ref")
                .expect("placeholder process adopts prepared turn");
            drop(guard);
        })
        .await
        .unwrap();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let hold_gate = db
                .query_opt_text(
                    "SELECT resume_gate FROM provider_limit_holds WHERE job_id = 'job-ref' AND state = 'active'",
                    (),
                )
                .await
                .unwrap();
        let run_status = db
            .query_opt_text("SELECT status FROM runs WHERE id = 'run-ref'", ())
            .await
            .unwrap();
        if hold_gate.is_some()
            && run_status.as_deref() == Some("exited")
            && orch.process_state.has_process("run-ref") == Some(false)
        {
            assert_eq!(hold_gate.as_deref(), Some("authentication_required"));
            break;
        }
        assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for open-time provider hold (gate={hold_gate:?}, run_status={run_status:?}, has_process={:?})",
                orch.process_state.has_process("run-ref")
            );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let run_status = db
        .query_opt_text("SELECT status FROM runs WHERE id = 'run-ref'", ())
        .await
        .unwrap();
    assert_eq!(run_status.as_deref(), Some("exited"));
    assert!(
        orch.run_bearers.verify(&bearer_token, &audience).is_err(),
        "open-time refusal finalization must revoke the run's MCP bearer"
    );

    let turn_state = db
        .query_opt_text(
            "SELECT state || ':' || COALESCE(yield_reason, '') FROM turns WHERE id = 'turn-ref'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(turn_state.as_deref(), Some("yielded:provider_limit"));

    let error_count = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id = 'run-ref' AND event_type = 'error'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        error_count,
        Some(0),
        "open-time provider refusal must not write an error transcript row"
    );
}
