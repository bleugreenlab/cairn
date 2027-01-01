use cairn_config::allotment::{
    parse_allotment, parse_model_ref, ModelsConfig, Pool, PoolKind, Rung,
};
use cairn_core::execution::jobs::persistence::{load_job, load_session_optional};
use cairn_core::execution::jobs::refusal_failover::*;
use cairn_core::execution::jobs::*;
use cairn_core::internal::agent_process::process::{ProcessTurnOwner, RunHandle};
use cairn_core::internal::orchestrator::lifecycle::ProcessAfterTurn;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::UpdateSettings;
use cairn_core_base::storage::LocalDb;
use cairn_models::types::catalog::{claude_models, DiscoveredModel, ProviderModelCatalog};
use cairn_models::wire::ProviderRefusal;
use cairn_models::wire::ProviderRefusalKind;
use std::collections::BTreeSet;
use std::sync::Arc;

fn chat_model(id: &str) -> DiscoveredModel {
    let mut model = claude_models().remove(0);
    model.id = id.into();
    model.model = id.into();
    model.display_name = id.into();
    model
}

fn three_provider_ladder() -> ModelsConfig {
    let rung = |model: &str, band: &str| Rung {
        model: parse_model_ref(model).unwrap(),
        band: Some(band.into()),
        options: Default::default(),
    };
    ModelsConfig {
        pools: vec![Pool {
            id: "lg".into(),
            name: None,
            description: "large".into(),
            kind: PoolKind::Band,
        }],
        ladder: vec![
            rung("codex/gpt-5.6-sol", "lg"),
            rung("claude/opus", "lg"),
            rung("ollama/qwen3:32b", "lg"),
        ],
        default_models: parse_allotment(&["lg"]).unwrap(),
        ..ModelsConfig::default()
    }
}

async fn seeded_orchestrator(
    models: ModelsConfig,
    providers: &[&str],
) -> (Orchestrator, Arc<LocalDb>) {
    let mut ports = cairn_core::surface_testing::surface_ports();
    ports.resources =
        Arc::new(cairn_core::internal::resource_support::testing::EventSeedResourcePort);
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator_on(
        Arc::new(cairn_models::subscription::Unsubscribed),
        ports,
    )
    .await;
    crate::execution::arm(&orch);
    orch.seed_provider_accounts(
        cairn_core::internal::orchestrator::provider_test_key_store().accounts,
    )
    .unwrap();
    orch.update_settings(UpdateSettings {
        enabled_providers: Some(providers.iter().map(|s| (*s).to_string()).collect()),
        models: Some(models),
        ..Default::default()
    })
    .unwrap();
    for (backend, catalog_models) in [
        ("claude", claude_models()),
        ("codex", vec![chat_model("gpt-5.6-sol")]),
        ("ollama", vec![chat_model("qwen3:32b")]),
    ] {
        if providers.contains(&backend) {
            orch.seed_model_catalog_for_test(ProviderModelCatalog {
                backend: backend.into(),
                models: catalog_models,
                options: Vec::new(),
                refreshed_at: Some(1),
                error: None,
            });
        }
    }
    let db = orch.db.local.clone();
    (orch, db)
}

fn refused_codex_turn<'a>(
    run_id: &'a str,
    session_id: Option<&'a str>,
    owner: &'a ProcessTurnOwner,
    refusal: &'a ProviderRefusal,
) -> RefusedTurn<'a> {
    RefusedTurn {
        run_id,
        session_id,
        provider: "codex",
        owner,
        refusal,
        process: ProcessAfterTurn::Kept,
    }
}

struct SeedJob<'a> {
    job_id: &'a str,
    issue_id: Option<&'a str>,
    thread_id: Option<&'a str>,
    parent_job_id: Option<&'a str>,
    backend: &'a str,
    model: &'a str,
}

async fn seed_job_with_run(orch: &Orchestrator, db: &Arc<LocalDb>, seed: SeedJob<'_>) {
    let SeedJob {
        job_id,
        issue_id,
        thread_id,
        parent_job_id,
        backend,
        model,
    } = seed;
    let issue_sql = issue_id
        .map(|id| format!("'{id}'"))
        .unwrap_or_else(|| "NULL".into());
    let thread_sql = thread_id
        .map(|id| format!("'{id}'"))
        .unwrap_or_else(|| "NULL".into());
    let parent_sql = parent_job_id
        .map(|id| format!("'{id}'"))
        .unwrap_or_else(|| "NULL".into());
    let mut script = "INSERT OR IGNORE INTO workspaces(id,name,created_at,updated_at) VALUES('default','Default',1,1);
            INSERT OR IGNORE INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','default','P','p','/tmp/p',1,1);"
            .to_string();
    if let Some(id) = issue_id {
        script.push_str(&format!(
                "INSERT OR IGNORE INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('{id}','p',1,'Issue','active',1,1);"
            ));
    }
    if let Some(id) = thread_id {
        script.push_str(&format!(
                "INSERT OR IGNORE INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('{id}','p','general','active',1,1);"
            ));
    }
    if let Some(id) = parent_job_id {
        script.push_str(&format!(
                "INSERT OR IGNORE INTO jobs(id,project_id,issue_id,thread_id,status,created_at,updated_at) VALUES('{id}','p',{issue_sql},{thread_sql},'running',1,1);"
            ));
    }
    script.push_str(&format!(
            "INSERT INTO jobs(id,project_id,issue_id,thread_id,parent_job_id,status,model,created_at,updated_at)
             VALUES('{job_id}','p',{issue_sql},{thread_sql},{parent_sql},'running','{model}',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
             VALUES('s-{job_id}','{job_id}','{backend}','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
             VALUES('r-{job_id}','p','{job_id}','s-{job_id}','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
             VALUES('t-{job_id}','s-{job_id}','r-{job_id}','{job_id}',0,'running','initial',1,1);
             UPDATE jobs SET current_session_id='s-{job_id}', current_turn_id='t-{job_id}' WHERE id='{job_id}';"
        ));
    db.execute_script(&script).await.unwrap();
    let handle = RunHandle::test_handle(Some(&format!("s-{job_id}")), Some(job_id));
    orch.process_state
        .register_process(format!("r-{job_id}"), handle)
        .unwrap();
    orch.process_state
        .set_current_turn_id(&format!("r-{job_id}"), Some(&format!("t-{job_id}")));
}

#[tokio::test(flavor = "multi_thread")]
async fn autonomous_issue_job_fails_over_with_notice_and_digest_preserving_tool_history() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-issue",
            issue_id: Some("i-1"),
            thread_id: None,
            parent_job_id: None,
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;

    db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES
             ('e1','r-j-issue','s-j-issue','t-j-issue',101,10,'user','{\"content\":\"Investigate sandbox policy and patch src/policy.rs\"}',10),
             ('e2','r-j-issue','s-j-issue','t-j-issue',102,11,'assistant','{\"content\":\"Applying patch\",\"tool_uses\":[{\"id\":\"call-1\",\"name\":\"mcp__cairn__write\",\"input\":{\"target\":\"file:src/policy.rs\"}}]}',11),
             ('e3','r-j-issue','s-j-issue','t-j-issue',103,12,'tool_result','{\"tool_use_id\":\"call-1\",\"tool_result\":\"Applied edit to src/policy.rs\"}',12);",
        )
        .await
        .unwrap();

    let identity = orch
        .process_state
        .capture_process_identity("r-j-issue")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(
        ProviderRefusalKind::CodexCyberPolicy,
        "This content was flagged for possible cybersecurity risk.",
    );

    let PrepareOutcome::Ready(prepared) = prepare_provider_refusal_failover(
        &orch,
        &db,
        refused_codex_turn("r-j-issue", Some("s-j-issue"), &owner, &refusal),
    ) else {
        panic!("autonomous issue job must prepare cross-provider failover");
    };

    let target_provider = prepared.plan.next_selection.chosen.backend.clone();
    let target_model = prepared
        .plan
        .next_selection
        .chosen
        .model
        .as_str()
        .to_string();
    assert_ne!(target_provider, "codex");
    assert!(prepared.continuation_note.contains("codex"));
    assert!(prepared
        .continuation_note
        .contains("without repeating tool calls that have already completed"));

    let stored_model = db
        .query_opt_text("SELECT model FROM jobs WHERE id='j-issue'", ())
        .await
        .unwrap();
    assert_eq!(stored_model.as_deref(), Some(target_model.as_str()));

    let notice = db
            .query_opt_text(
                "SELECT data FROM events WHERE run_id='r-j-issue' AND event_type='system:message' ORDER BY sequence DESC LIMIT 1",
                (),
            )
            .await
            .unwrap()
            .expect("failover system notice event");
    assert!(notice.contains("provider_refusal_failover"), "{notice}");
    assert!(notice.contains("codex"), "{notice}");
    assert!(
        notice.contains(&format!("{target_provider}/{target_model}")),
        "{notice}"
    );

    let job = load_job(db.clone(), "j-issue".into(), "missing")
        .await
        .unwrap();
    let session = load_session_optional(db.clone(), "s-j-issue".into())
        .await
        .unwrap()
        .unwrap();
    let outcome = lifecycle::force_session_reseed(
        &orch,
        &db,
        &job,
        &session,
        Some(&target_provider),
        cairn_core::sessions::queries::RotationReason::BackendChange,
        None,
    )
    .unwrap();
    let prompt = lifecycle::apply_reseed_seed(prepared.continuation_note, Some(&outcome));
    assert!(
        prompt.contains("Applied edit to src/policy.rs"),
        "digest seed must retain completed tool calls and results: {prompt}"
    );
    assert!(
        prompt.contains("The previous provider (codex) refused this turn"),
        "prompt must carry refusal continuation note: {prompt}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn interactive_thread_does_not_fail_over_while_delegated_task_from_thread_does() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-thread",
            issue_id: None,
            thread_id: Some("th-1"),
            parent_job_id: None,
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-task",
            issue_id: None,
            thread_id: Some("th-1"),
            parent_job_id: Some("j-thread"),
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;

    let refusal = ProviderRefusal::new(
            ProviderRefusalKind::CodexDaybreakHardwareKey,
            "You’re approved for Daybreak Blue, but this response cannot be shown as this session was not authenticated with one of your authorized hardware keys.",
        );

    let thread_identity = orch
        .process_state
        .capture_process_identity("r-j-thread")
        .unwrap();
    let thread_owner = orch
        .process_state
        .capture_turn_owner_for_identity(&thread_identity)
        .unwrap();
    assert!(!handle_provider_refusal(
        &orch,
        &db,
        refused_codex_turn("r-j-thread", Some("s-j-thread"), &thread_owner, &refusal)
    ));
    assert_eq!(
        db.query_opt_text("SELECT model FROM jobs WHERE id='j-thread'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("gpt-5.6-sol")
    );

    let task_identity = orch
        .process_state
        .capture_process_identity("r-j-task")
        .unwrap();
    let task_owner = orch
        .process_state
        .capture_turn_owner_for_identity(&task_identity)
        .unwrap();
    let PrepareOutcome::Ready(prepared) = prepare_provider_refusal_failover(
        &orch,
        &db,
        refused_codex_turn("r-j-task", Some("s-j-task"), &task_owner, &refusal),
    ) else {
        panic!("delegated task spawned by a thread must be eligible for failover");
    };
    assert_ne!(prepared.plan.next_selection.chosen.backend, "codex");

    db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES
             ('e-task-1','r-j-task','s-j-task','t-j-task',101,10,'tool_result','{\"tool_result\":\"task tool done\"}',10);",
        )
        .await
        .unwrap();
    let task_job = load_job(db.clone(), "j-task".into(), "missing")
        .await
        .unwrap();
    let task_session = load_session_optional(db.clone(), "s-j-task".into())
        .await
        .unwrap()
        .unwrap();
    let task_reseed = lifecycle::force_session_reseed(
        &orch,
        &db,
        &task_job,
        &task_session,
        Some(prepared.plan.next_selection.chosen.backend.as_str()),
        cairn_core::sessions::queries::RotationReason::BackendChange,
        None,
    )
    .unwrap();
    assert!(
        task_reseed.seed_content.contains("task tool done"),
        "delegated task spawned by a thread must reseed from its own node transcript: {}",
        task_reseed.seed_content
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn loop_guard_excludes_all_prior_refused_providers_and_stops_cleanly() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-loop",
            issue_id: Some("i-loop"),
            thread_id: None,
            parent_job_id: None,
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;

    let first = plan_provider_refusal_failover(&orch, &db, "r-j-loop", "codex", "t-j-loop")
        .unwrap()
        .expect("first cross-provider hop");
    let second_provider = first.next_selection.chosen.backend.clone();
    let second_model = first.next_selection.chosen.model.as_str().to_string();
    assert_ne!(second_provider, "codex");

    db.execute_script(format!(
            "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s2','j-loop','{second_provider}','open',2,2);
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
             VALUES('t2','s2','j-loop',1,'t-j-loop','running','retry',2,2);
             UPDATE runs SET session_id='s2' WHERE id='r-j-loop';
             UPDATE jobs SET current_session_id='s2', current_turn_id='t2', model='{second_model}' WHERE id='j-loop';"
        ))
        .await
        .unwrap();

    let second = plan_provider_refusal_failover(&orch, &db, "r-j-loop", &second_provider, "t2")
        .unwrap()
        .expect("second cross-provider hop");
    let third_provider = second.next_selection.chosen.backend.clone();
    let third_model = second.next_selection.chosen.model.as_str().to_string();
    assert_ne!(third_provider, "codex");
    assert_ne!(third_provider, second_provider);
    assert_eq!(
        second.excluded_providers,
        BTreeSet::from(["codex".to_string(), second_provider.clone()])
    );

    db.execute_script(format!(
            "INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s3','j-loop','{third_provider}','open',3,3);
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
             VALUES('t3','s3','j-loop',2,'t2','running','retry',3,3);
             UPDATE runs SET session_id='s3' WHERE id='r-j-loop';
             UPDATE jobs SET current_session_id='s3', current_turn_id='t3', model='{third_model}' WHERE id='j-loop';"
        ))
        .await
        .unwrap();

    let third =
        plan_provider_refusal_failover(&orch, &db, "r-j-loop", &third_provider, "t3").unwrap();
    assert!(
        third.is_none(),
        "loop guard must terminate cleanly once every provider in the allotment has refused"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn single_provider_allotment_stops_cleanly_without_failover() {
    let only_codex = ModelsConfig {
        pools: vec![Pool {
            id: "lg".into(),
            name: None,
            description: "large".into(),
            kind: PoolKind::Band,
        }],
        ladder: vec![Rung {
            model: parse_model_ref("codex/gpt-5.6-sol").unwrap(),
            band: Some("lg".into()),
            options: Default::default(),
        }],
        default_models: parse_allotment(&["lg"]).unwrap(),
        ..ModelsConfig::default()
    };
    let (orch, db) = seeded_orchestrator(only_codex, &["codex"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-single",
            issue_id: Some("i-single"),
            thread_id: None,
            parent_job_id: None,
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;

    let plan =
        plan_provider_refusal_failover(&orch, &db, "r-j-single", "codex", "t-j-single").unwrap();
    assert!(plan.is_none());

    let identity = orch
        .process_state
        .capture_process_identity("r-j-single")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(ProviderRefusalKind::CodexCyberPolicy, "flagged");
    assert!(!handle_provider_refusal(
        &orch,
        &db,
        RefusedTurn {
            process: ProcessAfterTurn::Stopped,
            ..refused_codex_turn("r-j-single", Some("s-j-single"), &owner, &refusal)
        },
    ));
    assert!(
        orch.process_state.is_turn_owner_current(&owner),
        "with nowhere to go, the provider keeps its process and its turn"
    );
}

struct NoSpawnHost;

impl cairn_models::interface::session::SessionHost for NoSpawnHost {
    fn name(&self) -> &str {
        "refusal-failover-test-host"
    }
    fn resolve_cli(
        &self,
        cli: cairn_models::interface::session::Cli,
    ) -> Result<String, cairn_models::interface::session::SessionError> {
        Ok(format!("/test/{cli:?}"))
    }
    fn spawn(
        &self,
        _config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        Err("refusal failover test host must not spawn processes".to_string())
    }
    fn place_file(&self, dir: &str, name: &str, _contents: &[u8]) -> Result<String, String> {
        Ok(format!("{dir}/{name}"))
    }
    fn prepare_codex_home(
        &self,
        _models: cairn_models::interface::session::CodexModels<'_>,
    ) -> Result<String, cairn_models::interface::session::SessionError> {
        Err(cairn_models::interface::session::SessionError::Setup(
            "no codex home in refusal failover test".to_string(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn continue_provider_refusal_failover_adopts_retry_turn_records_boundary_and_overrides_stale_snapshot(
) {
    let codex_and_claude = ModelsConfig {
        pools: vec![Pool {
            id: "lg".into(),
            name: None,
            description: "large".into(),
            kind: PoolKind::Band,
        }],
        ladder: vec![
            Rung {
                model: parse_model_ref("codex/gpt-5.6-sol").unwrap(),
                band: Some("lg".into()),
                options: Default::default(),
            },
            Rung {
                model: parse_model_ref("claude/opus").unwrap(),
                band: Some("lg".into()),
                options: Default::default(),
            },
        ],
        default_models: parse_allotment(&["lg"]).unwrap(),
        ..ModelsConfig::default()
    };
    let (mut orch, db) = seeded_orchestrator(codex_and_claude, &["codex", "claude"]).await;
    let runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        host: Arc::new(NoSpawnHost),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    let agents_dir = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents_dir).unwrap();
    std::fs::write(
            agents_dir.join("build.md"),
            "---\nname: Build\ndescription: Implements features and fixes\ntools: mcp__cairn__read, mcp__cairn__write\nmodels: [lg]\nfence: allow\n---\n\nBuild the change.\n",
        )
        .unwrap();
    let repo_dir = tempfile::tempdir().unwrap();
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-launch",
            issue_id: Some("i-launch"),
            thread_id: None,
            parent_job_id: None,
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;
    let repo_path = repo_dir.path().to_string_lossy().replace('\'', "''");
    db.execute_script(format!(
            "UPDATE projects SET repo_path='{repo_path}' WHERE id='p';
             UPDATE jobs SET agent_config_id='build' WHERE id='j-launch';
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES
             ('el1','r-j-launch','s-j-launch','t-j-launch',101,10,'user','{{\"content\":\"Patch src/policy.rs\"}}',10),
             ('el2','r-j-launch','s-j-launch','t-j-launch',102,11,'assistant','{{\"content\":\"Applying patch\",\"tool_uses\":[{{\"id\":\"call-1\",\"name\":\"mcp__cairn__write\",\"input\":{{\"target\":\"file:src/policy.rs\"}}}}]}}',11),
             ('el3','r-j-launch','s-j-launch','t-j-launch',103,12,'tool_result','{{\"tool_use_id\":\"call-1\",\"tool_result\":\"Applied edit to src/policy.rs\"}}',12);"
        ))
        .await
        .unwrap();

    let stale_codex = cairn_core::models::ModelSelection::new(
        "codex",
        cairn_core::models::Model::new("gpt-5.6-sol"),
    );
    cairn_core::execution::jobs::snapshots::seat_job_selection(&orch, "j-launch", &stale_codex)
        .await
        .unwrap();

    let identity = orch
        .process_state
        .capture_process_identity("r-j-launch")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(
        ProviderRefusalKind::CodexCyberPolicy,
        "This content was flagged for possible cybersecurity risk.",
    );
    let PrepareOutcome::Ready(prepared) = prepare_provider_refusal_failover(
        &orch,
        &db,
        refused_codex_turn("r-j-launch", Some("s-j-launch"), &owner, &refusal),
    ) else {
        panic!("autonomous issue job must prepare cross-provider failover");
    };
    assert_eq!(prepared.plan.next_selection.chosen.backend, "claude");
    assert_eq!(prepared.plan.next_selection.chosen.model.as_str(), "opus");

    let updated_job = load_job(db.clone(), "j-launch".into(), "missing")
        .await
        .unwrap();
    let loaded_agent =
        cairn_core::execution::jobs::config_loading::load_agent_config(&orch, &updated_job)
            .unwrap()
            .expect("builder agent config");
    assert_eq!(
        loaded_agent.selection.as_ref(),
        Some(&cairn_core::models::ModelSelection::new(
            "claude",
            cairn_core::models::Model::new("opus"),
        ))
    );

    let new_run = lifecycle::continue_provider_refusal_failover_for_test(
        &orch,
        "j-launch",
        &prepared.retry_turn_id,
        &prepared.continuation_note,
    )
    .unwrap();

    let adopted_session_id = db
        .query_opt_text(
            "SELECT session_id FROM turns WHERE id = ?1",
            (prepared.retry_turn_id.clone(),),
        )
        .await
        .unwrap()
        .expect("retry turn session");
    assert_ne!(adopted_session_id, "s-j-launch");
    assert_eq!(
        db.query_opt_text(
            "SELECT backend FROM sessions WHERE id = ?1",
            (adopted_session_id.clone(),),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("claude")
    );

    assert_eq!(
        refused_providers_for_turn_chain(&db, &prepared.retry_turn_id, "claude").unwrap(),
        BTreeSet::from(["codex".to_string(), "claude".to_string()])
    );

    let boundary_json = db
            .query_opt_text(
                "SELECT data FROM events WHERE run_id = ?1 AND event_type = 'system:session_boundary' ORDER BY id DESC LIMIT 1",
                (new_run.id.clone(),),
            )
            .await
            .unwrap()
            .expect("provider_change boundary event");
    let boundary_value: serde_json::Value = serde_json::from_str(&boundary_json).unwrap();
    let raw = boundary_value
        .get("raw")
        .expect("session boundary raw payload");
    assert_eq!(
        raw.get("kind").and_then(serde_json::Value::as_str),
        Some("provider_change")
    );
    assert_eq!(
        raw.get("fromBackend").and_then(serde_json::Value::as_str),
        Some("codex")
    );
    assert_eq!(
        raw.get("toBackend").and_then(serde_json::Value::as_str),
        Some("claude")
    );
    assert_eq!(
        raw.get("model").and_then(serde_json::Value::as_str),
        Some("opus")
    );
    assert_eq!(
        raw.get("reason").and_then(serde_json::Value::as_str),
        Some("provider_refusal")
    );

    let seed_json = db
            .query_opt_text(
                "SELECT data FROM events WHERE run_id = ?1 AND event_type = 'user:seed' ORDER BY id DESC LIMIT 1",
                (new_run.id.clone(),),
            )
            .await
            .unwrap()
            .expect("digest reseed event");
    assert!(
        seed_json.contains("Applied edit to src/policy.rs"),
        "seed event must carry completed tool output: {seed_json}"
    );

    let prepared_launch = cairn_core_base::storage::get_prepared_ordinary_launch(
        &db,
        &format!("ordinary-admission:{}", new_run.id),
    )
    .await
    .unwrap()
    .expect("prepared ordinary launch for failover run");
    assert_eq!(
        prepared_launch.runtime_capability.provider.as_deref(),
        Some("claude")
    );
    assert_eq!(prepared_launch.model, "opus");
    assert_eq!(prepared_launch.session_id, adopted_session_id);
    assert_eq!(prepared_launch.turn_id, prepared.retry_turn_id);
    assert!(prepared_launch
        .prompt
        .contains("Applied edit to src/policy.rs"));
    assert!(prepared_launch
        .prompt
        .contains("without repeating tool calls that have already completed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn abandoning_refusal_failover_settles_delegated_child_without_stranding() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-child",
            issue_id: Some("i-del"),
            thread_id: None,
            parent_job_id: Some("j-parent"),
            backend: "codex",
            model: "gpt-5.6-sol",
        },
    )
    .await;

    let identity = orch
        .process_state
        .capture_process_identity("r-j-child")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(
        ProviderRefusalKind::CodexDaybreakHardwareKey,
        "You’re approved for Daybreak Blue, but this response cannot be shown.",
    );
    let PrepareOutcome::Ready(prepared) = prepare_provider_refusal_failover(
        &orch,
        &db,
        refused_codex_turn("r-j-child", Some("s-j-child"), &owner, &refusal),
    ) else {
        panic!("delegated child must prepare failover");
    };

    abandon_refusal_failover(
        &orch,
        &db,
        FailoverAbandon {
            job_id: "j-child",
            delegated: true,
            run_id: "r-j-child",
            session_id: Some("s-j-child"),
            failed_turn_id: &prepared.plan.cairn_turn_id,
            retry_turn_id: Some(&prepared.retry_turn_id),
            error_message: "original refusal\n\nCross-provider rollover failed to launch",
        },
    );

    assert_eq!(
        db.query_opt_text(
            "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id = ?1",
            (prepared.retry_turn_id.clone(),),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("cancelled:launch_refused")
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT state FROM turns WHERE id = ?1",
            (prepared.plan.cairn_turn_id.clone(),),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("failed")
    );
    assert_eq!(
        db.query_opt_text("SELECT status FROM runs WHERE id = 'r-j-child'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("crashed")
    );
    assert_eq!(
        db.query_opt_text("SELECT status FROM jobs WHERE id = 'j-child'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("failed")
    );
    let error_event = db
            .query_opt_text(
                "SELECT data FROM events WHERE run_id = 'r-j-child' AND event_type = 'system:error' ORDER BY id DESC LIMIT 1",
                (),
            )
            .await
            .unwrap()
            .expect("abandon must record an error event");
    assert!(error_event.contains("Cross-provider rollover failed to launch"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claude_refusal_mid_request_ends_the_process_and_its_exit_leaves_the_retry_alone() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    for (job_id, parent_job_id) in [("j-mid", None), ("j-mid-task", Some("j-mid-parent"))] {
        seed_job_with_run(
            &orch,
            &db,
            SeedJob {
                job_id,
                issue_id: Some("i-mid"),
                thread_id: None,
                parent_job_id,
                backend: "claude",
                model: "opus",
            },
        )
        .await;
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('e-open-' || ?1,'r-' || ?1,'s-' || ?1,'t-' || ?1,101,10,'assistant',?2,10)",
            (
                job_id,
                serde_json::json!({
                    "eventType": "assistant",
                    "isError": false,
                    "toolUses": [{"id": format!("toolu-{job_id}"), "name": "mcp__cairn__run",
                        "input": {"commands": [{"command": "make upload"}]}}]
                })
                .to_string(),
            ),
        )
        .await
        .unwrap();
        let run_id = format!("r-{job_id}");
        let session_id = format!("s-{job_id}");
        let identity = orch
            .process_state
            .capture_process_identity(&run_id)
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();
        let refusal = ProviderRefusal::new(
            ProviderRefusalKind::ClaudeStopReasonRefusal,
            "Claude refused the request (reasoning_extraction)",
        );
        let refused = RefusedTurn {
            run_id: &run_id,
            session_id: Some(&session_id),
            provider: "Claude",
            owner: &owner,
            refusal: &refusal,
            process: ProcessAfterTurn::Stopped,
        };
        let PrepareOutcome::Ready(prepared) =
            prepare_provider_refusal_failover(&orch, &db, refused)
        else {
            panic!("a refused Claude job must prepare a failover");
        };
        assert_ne!(prepared.plan.next_selection.chosen.backend, "claude");
        assert!(
            orch.process_state.get_occupancy(&run_id).is_none(),
            "the CLI must not keep retrying a turn another provider has taken"
        );
        let job = load_job(db.clone(), job_id.into(), "missing")
            .await
            .unwrap();
        let session = load_session_optional(db.clone(), session_id.clone())
            .await
            .unwrap()
            .unwrap();
        let digest = lifecycle::force_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            Some(prepared.plan.next_selection.chosen.backend.as_str()),
            cairn_core::sessions::queries::RotationReason::BackendChange,
            None,
        )
        .unwrap()
        .seed_content;
        assert!(
            digest.contains("Cairn stopped the agent process serving this call"),
            "the next provider must learn that an open call lost its answer: {digest}"
        );

        cairn_core::internal::orchestrator::lifecycle::finalize_run(
            &orch,
            &run_id,
            cairn_core::models::RunStatus::Exited,
        );
        let turns = db
            .query_opt_text(
                "SELECT group_concat(state || ':' || start_reason, ',')
                   FROM (SELECT state, start_reason FROM turns WHERE job_id = ?1 ORDER BY sequence)",
                (job_id,),
            )
            .await
            .unwrap();
        assert_eq!(turns.as_deref(), Some("failed:initial,pending:retry"));
        assert_eq!(
            db.query_opt_text("SELECT current_turn_id FROM jobs WHERE id = ?1", (job_id,))
                .await
                .unwrap(),
            Some(prepared.retry_turn_id.clone())
        );
        let status = db
            .query_opt_text("SELECT status FROM jobs WHERE id = ?1", (job_id,))
            .await
            .unwrap()
            .unwrap();
        assert!(
            !["complete", "failed", "cancelled"].contains(&status.as_str()),
            "{job_id} ended as {status}"
        );
        assert!(
            !handle_provider_refusal(&orch, &db, refused),
            "a late frame from the stopped process must not start a second failover"
        );
    }
}

struct Unkillable;

impl cairn_platform::services::process::ChildProcess for Unkillable {
    fn id(&self) -> u32 {
        0
    }
    fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
        None
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        Ok(None)
    }
    fn kill(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_cannot_be_stopped_keeps_its_turn_and_no_successor_starts() {
    for exit_unconfirmed in [false, true] {
        assert_unstoppable_process_keeps_its_turn(exit_unconfirmed).await;
    }
}

async fn assert_unstoppable_process_keeps_its_turn(exit_unconfirmed: bool) {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-stuck",
            issue_id: Some("i-stuck"),
            thread_id: None,
            parent_job_id: None,
            backend: "claude",
            model: "opus",
        },
    )
    .await;
    if exit_unconfirmed {
        let processes = orch.process_state.processes.lock().unwrap();
        let handle = processes.get("r-j-stuck").unwrap();
        *handle.child.lock().unwrap() = Some(Box::new(Unkillable));
    } else {
        orch.resolution_responses
            .lock()
            .unwrap()
            .insert("r-j-stuck".to_string(), None);
    }
    let identity = orch
        .process_state
        .capture_process_identity("r-j-stuck")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(ProviderRefusalKind::ClaudeStopReasonRefusal, "refused");
    assert!(!handle_provider_refusal(
        &orch,
        &db,
        RefusedTurn {
            run_id: "r-j-stuck",
            session_id: Some("s-j-stuck"),
            provider: "Claude",
            owner: &owner,
            refusal: &refusal,
            process: ProcessAfterTurn::Stopped,
        },
    ));
    assert!(orch.process_state.is_turn_owner_current(&owner));
    assert_eq!(
        db.query_opt_text(
            "SELECT group_concat(state || ':' || start_reason, ',') FROM turns WHERE job_id = 'j-stuck'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("running:initial")
    );
    assert_eq!(
        db.query_opt_text("SELECT model FROM jobs WHERE id = 'j-stuck'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("opus")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unwritten_admission_release_does_not_stop_the_handoff_of_a_dead_process() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    seed_job_with_run(
        &orch,
        &db,
        SeedJob {
            job_id: "j-adm",
            issue_id: Some("i-adm"),
            thread_id: None,
            parent_job_id: None,
            backend: "claude",
            model: "opus",
        },
    )
    .await;
    db.execute_script(
        "INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane, launch_key, claim_json, priority, enqueue_seq, state, lease_owner, lease_generation, lease_expires_at, created_at, updated_at)
           VALUES ('request', 'workspace', 'claude', 'launch', '{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}', 0, 1, 'active', 'owner', 1, 9999999999, 1, 1);",
    )
    .await
    .unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse_releases BEFORE UPDATE ON runtime_admission_requests
         WHEN NEW.state = 'released'
         BEGIN SELECT RAISE(ABORT, 'no releases'); END",
    )
    .await
    .unwrap();
    orch.process_state.prepare_admission_claim(
        "r-j-adm".into(),
        cairn_core::internal::agent_process::process::ProcessAdmissionClaim {
            request_id: "request".into(),
            workspace_key: "workspace".into(),
            launch_key: "launch".into(),
            owner: "owner".into(),
            generation: 1,
        },
    );
    let identity = orch
        .process_state
        .capture_process_identity("r-j-adm")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let refusal = ProviderRefusal::new(ProviderRefusalKind::ClaudeStopReasonRefusal, "refused");
    let outcome = prepare_provider_refusal_failover(
        &orch,
        &db,
        RefusedTurn {
            run_id: "r-j-adm",
            session_id: Some("s-j-adm"),
            provider: "Claude",
            owner: &owner,
            refusal: &refusal,
            process: ProcessAfterTurn::Stopped,
        },
    );
    assert!(matches!(outcome, PrepareOutcome::Ready(_)));
    assert!(orch.process_state.is_warm("r-j-adm"));
    assert!(
        orch.process_state.is_retiring("r-j-adm"),
        "no resume may use the dead process that still holds the claim"
    );

    db.execute_batch("DROP TRIGGER refuse_releases")
        .await
        .unwrap();
    assert!(
        cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "r-j-adm")
    );
    assert!(orch.process_state.get_occupancy("r-j-adm").is_none());
    assert_eq!(
        db.query_opt_text(
            "SELECT state FROM runtime_admission_requests WHERE request_id = 'request'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("released")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failover_that_meets_the_queue_is_held_and_not_reported_as_failed() {
    let (orch, db) =
        seeded_orchestrator(three_provider_ladder(), &["codex", "claude", "ollama"]).await;
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "recipe", "name": "Recipe", "description": null, "trigger": "manual",
            "nodes": [], "edges": []
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": null, "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [], "createdAt": 1
    })
    .to_string();
    for (number, job) in [(7, "j-busy"), (1, "j-held")] {
        let issue = format!("i-{job}");
        db.execute_script(format!(
            "INSERT OR IGNORE INTO workspaces(id,name,created_at,updated_at) VALUES('default','Default',1,1);
             INSERT OR IGNORE INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('{issue}','p',{number},'Issue','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot) VALUES('e-{job}','recipe','{issue}','p','running',1,1,'{snapshot}');"
        ))
        .await
        .unwrap();
        seed_job_with_run(
            &orch,
            &db,
            SeedJob {
                job_id: job,
                issue_id: Some(&issue),
                thread_id: None,
                parent_job_id: None,
                backend: "codex",
                model: "gpt-5.6-sol",
            },
        )
        .await;
        db.execute(
            "UPDATE jobs SET execution_id = 'e-' || id WHERE id = ?1",
            (job.to_string(),),
        )
        .await
        .unwrap();
        cairn_core::execution::queue::testing::seed_stored_status(&db).await;
        orch.update_settings(UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
        let seated = cairn_core::execution::queue::settle(&orch).await.unwrap();
        assert!(seated.runs("e-j-busy"), "{seated:?}");
    }
    let identity = orch
        .process_state
        .capture_process_identity("r-j-held")
        .unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();

    assert!(handle_provider_refusal(
        &orch,
        &db,
        RefusedTurn {
            run_id: "r-j-held",
            session_id: Some("s-j-held"),
            provider: "codex",
            owner: &owner,
            refusal: &ProviderRefusal::new(
                ProviderRefusalKind::CodexCyberPolicy,
                "This content was flagged for possible cybersecurity risk.",
            ),
            process: ProcessAfterTurn::Kept,
        },
    ));
    let held =
        "SELECT h.resume_json || ' ' || t.start_reason || ':' || t.state || ':' || t.end_reason
                  FROM provider_limit_holds h JOIN turns t ON t.id = h.turn_id
                 WHERE h.job_id = 'j-held' AND h.state = 'active' AND h.boundary_source = 'queue'";
    let mut saved = None;
    for _ in 0..1_000 {
        saved = db.query_opt_text(held, ()).await.unwrap();
        if saved.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let saved = saved.expect("the failover waits in a queue hold");
    assert!(
        saved.contains("without repeating tool calls")
            && saved.ends_with("retry:cancelled:launch_refused"),
        "{saved}"
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id = 'r-j-held' AND event_type = 'system:error'",
            (),
        )
        .await
        .unwrap(),
        Some(0),
        "a held failover is not reported as failed"
    );
}
