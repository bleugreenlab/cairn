use cairn_config::allotment::{
    parse_allotment, parse_model_ref, ModelsConfig, Pool, PoolKind, Rung,
};
use cairn_core::execution::jobs::persistence::{load_job, load_session_optional};
use cairn_core::execution::jobs::refusal_failover::*;
use cairn_core::execution::jobs::*;
use cairn_core::internal::agent_process::process::RunHandle;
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
        "r-j-issue",
        Some("s-j-issue"),
        "codex",
        &owner,
        &refusal,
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
        "r-j-thread",
        Some("s-j-thread"),
        "codex",
        &thread_owner,
        &refusal,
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
        "r-j-task",
        Some("s-j-task"),
        "codex",
        &task_owner,
        &refusal,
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
        "r-j-launch",
        Some("s-j-launch"),
        "codex",
        &owner,
        &refusal,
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
        "r-j-child",
        Some("s-j-child"),
        "codex",
        &owner,
        &refusal,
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
