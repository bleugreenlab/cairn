use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, RowExt, SearchIndex, TURSO_MIGRATIONS};
use serde_json::Value;

use super::acp_pipe::{is_real_prompt, AcpPipeHost, QUOTA_NOTICE_SECONDS};
use super::AGY_BACKEND_KEY;
use crate::execution::jobs::lifecycle::continue_job_impl;
use crate::execution::jobs::{ResumeMessage, WakeCause};
use crate::models::{
    ExecutionSnapshot, Model, ModelSelection, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use crate::orchestrator::models::ModelRuntime;
use crate::orchestrator::wakes::release_holds_on_supply_change;
use crate::orchestrator::Orchestrator;

const CONVERSATION: &str = "conv-successor";
const MODEL: &str = "gemini-4-neon";
const EARLIER_WORK: &str = "EARLIER_WORK_CANARY";

async fn agy_job(name: &str) -> (Orchestrator, Arc<AcpPipeHost>) {
    cairn_common::scratch::testing::pin_private_root();
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let search = SearchIndex::open_or_create(root.join("search")).unwrap();
    let services = Arc::new(TestServicesBuilder::new().build());
    let host = Arc::new(AcpPipeHost::default());
    let runtime = ModelRuntime {
        agy: Arc::new(cairn_models::session::agy::AgyCli),
        host: host.clone(),
        ..ModelRuntime::local(
            services.process.clone(),
            cairn_models::managed::ManagedTools::for_host(),
        )
    };
    let mut ports = crate::surface_testing::surface_ports();
    ports.resources = Arc::new(crate::resource_support::testing::EventSeedResourcePort);
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            Arc::new(migrated_test_db(name).await),
            Arc::new(search),
        )),
        services,
        config_dir,
        ports,
    )
    .provider_test_keys()
    .models_runtime(runtime)
    .build();
    let mut enabled = orch.enabled_providers();
    enabled.push(AGY_BACKEND_KEY.to_string());
    orch.update_settings(crate::models::UpdateSettings {
        enabled_providers: Some(enabled),
        ..Default::default()
    })
    .unwrap();
    let agents = orch.config_dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    std::fs::write(
        agents.join("agy-builder.md"),
        "---\nname: Agy Builder\ndescription: Builds on Antigravity\n---\nBuild.\n",
    )
    .unwrap();
    reserve_usage_probe(&orch, AGY_BACKEND_KEY);
    let selected = ModelSelection::new(AGY_BACKEND_KEY, Model::new(MODEL));
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,execution_id,project_id,issue_id,status,node_name,uri_segment,agent_config_id,model,current_session_id,created_at,updated_at)
               VALUES('j','e','p','i','running','builder','builder','agy-builder','{MODEL}','s',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j','agy','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-0','p','j','s','exited',2,'fresh',1,3);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-0','s','run-0','j',1,'complete','initial',1,3,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
               VALUES('e-0','run-0','s','turn-0',1,2,'user','{{\"content\":\"{EARLIER_WORK}\"}}',2);"
        ))
        .await
        .unwrap();
    let roots = orch.library_roots(Some("p")).unwrap();
    let mut agent = crate::config::agents::get_agent(&roots, "agy-builder")
        .unwrap()
        .unwrap()
        .snapshot();
    agent.selection = Some(selected.clone());
    let snapshot = ExecutionSnapshot {
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        continuity: Default::default(),
        recipe: RecipeSnapshot {
            id: "r".into(),
            name: "Session Host".into(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![],
            edges: vec![],
        },
        agents: std::iter::once(("agy-builder".to_string(), agent)).collect(),
        skills: Default::default(),
        trigger_context: TriggerContext {
            issue_id: Some("i".into()),
            project_id: "p".into(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        branch_target: Default::default(),
        created_at: 1,
    };
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='e'",
            (snapshot.to_json().unwrap(),),
        )
        .await
        .unwrap();
    let selection = orch
        .pinned_selection(Some("p"), &selected, Default::default())
        .unwrap();
    orch.store_job_selection("j", &selection).unwrap();
    orch.recover_agy_profiles().await.unwrap();
    (orch, host)
}

// WHY: a usage probe would run the CLI and open the profile's keychain.
fn reserve_usage_probe(orch: &Orchestrator, account: &str) {
    orch.provider_usage_captures
        .lock()
        .unwrap()
        .insert((AGY_BACKEND_KEY.to_string(), account.to_string()));
}

fn sign_in(orch: &Orchestrator, email: &str) -> (String, String) {
    use std::os::unix::fs::DirBuilderExt;
    let uuid = uuid::Uuid::new_v4();
    let id = format!("acc_{uuid}");
    let home = cairn_common::paths::agy_profile_home(uuid);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&home)
        .unwrap();
    reserve_usage_probe(orch, &id);
    let mut store = orch.get_credential_store().unwrap();
    store
        .register_agy_profile(id.clone(), email, None, chrono::Utc::now().timestamp())
        .unwrap();
    orch.save_credential_store(store).unwrap();
    (id, home.to_string_lossy().into_owned())
}

async fn send(orch: &Orchestrator, message: &'static str) {
    let launcher = orch.clone();
    tokio::task::spawn_blocking(move || {
        continue_job_impl(
            WakeCause::Addressed,
            &launcher,
            "j",
            Some(ResumeMessage::operator(message)),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .expect("the continuation is admitted");
}

async fn launch_state(orch: &Orchestrator) -> String {
    let rows = orch
        .db
        .local
        .query_all(
            "SELECT r.state || ':' || COALESCE(r.failure_detail,'') FROM runtime_admission_requests r
             UNION ALL SELECT event_type || ':' || data FROM events WHERE event_type LIKE '%error%'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    rows.join("\n")
}

async fn until_prompted(orch: &Orchestrator, host: &AcpPipeHost, count: usize) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let frames = host.frames.lock().unwrap().clone();
        let prompts: Vec<Value> = frames.into_iter().filter(is_real_prompt).collect();
        if prompts.len() >= count {
            return prompts;
        }
        assert!(
            Instant::now() < deadline,
            "agy received {} of {count} prompts: {}",
            prompts.len(),
            launch_state(orch).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn until_held(orch: &Orchestrator, account: Option<&str>) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let held = orch
            .db
            .local
            .query_opt(
                "SELECT account_id, retry_not_before FROM provider_limit_holds
                  WHERE job_id='j' AND state='active' AND kind='yield'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
            )
            .await
            .unwrap();
        if let Some((held_on, Some(reset))) = held {
            if held_on.as_deref() == account
                && orch.process_state.processes.lock().unwrap().is_empty()
            {
                return reset;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no hold on {account:?}: {}",
            launch_state(orch).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn session_pin(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT s.account_id FROM sessions s JOIN jobs j ON j.current_session_id=s.id WHERE j.id='j'",
            (),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_runs_in_its_pinned_accounts_home() {
    let (orch, host) = agy_job("agy-pinned-home.db").await;
    sign_in(&orch, "first@example.test");
    let (pinned, home) = sign_in(&orch, "second@example.test");
    orch.db
        .local
        .execute(
            "UPDATE sessions SET account_id=?1 WHERE id='s'",
            (pinned.clone(),),
        )
        .await
        .unwrap();

    send(&orch, "begin").await;
    until_prompted(&orch, &host, 1).await;

    assert_eq!(host.spawned_homes(), [home]);
    assert_eq!(session_pin(&orch).await, Some(pinned));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unusable_keychain_holds_the_work_and_the_account_without_starting_agy() {
    let (orch, host) = agy_job("agy-unusable-keychain.db").await;
    let (pinned, _) = sign_in(&orch, "owner@example.test");
    orch.db
        .local
        .execute(
            "UPDATE sessions SET account_id=?1 WHERE id='s'",
            (pinned.clone(),),
        )
        .await
        .unwrap();
    host.unusable_keychains.lock().unwrap().push(pinned.clone());

    send(&orch, "begin").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while orch
        .db
        .local
        .query_opt_i64(
            "SELECT 1 FROM provider_limit_holds WHERE job_id='j' AND state='active' AND kind='yield'",
            (),
        )
        .await
        .unwrap()
        .is_none()
    {
        assert!(Instant::now() < deadline, "{}", launch_state(&orch).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert!(host.spawned_homes().is_empty());
    let hold = orch
        .get_credential_store()
        .unwrap()
        .accounts
        .into_iter()
        .find(|account| account.id == pinned)
        .and_then(|account| account.health?.held)
        .unwrap();
    assert_eq!(hold.detail, super::KEYCHAIN_UNUSABLE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_pinned_before_the_fix_moves_until_an_account_can_serve_it() {
    let (orch, host) = agy_job("agy-legacy-rollover.db").await;
    let legacy_home = cairn_common::paths::agy_home()
        .to_string_lossy()
        .into_owned();
    orch.db
        .local
        .execute(
            "UPDATE sessions SET backend_id=?1, host_id=?2, account_id='acc_1f096822-a7da-4c44-bfd5-158e9373d245' WHERE id='s'",
            (CONVERSATION, super::this_machine().unwrap()),
        )
        .await
        .unwrap();
    let clear_pins = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "clear_unhonoured_agy_pins")
        .expect("the migration is in the lineage");
    orch.db
        .local
        .execute_script(clear_pins.sql())
        .await
        .unwrap();
    host.homes_out_of_quota
        .lock()
        .unwrap()
        .push(legacy_home.clone());

    let before = chrono::Utc::now().timestamp();
    send(&orch, "continue").await;
    let reset = until_held(&orch, None).await;
    let after = chrono::Utc::now().timestamp();
    assert!((before + QUOTA_NOTICE_SECONDS..=after + QUOTA_NOTICE_SECONDS).contains(&reset));
    assert_eq!(host.spawned_homes(), std::slice::from_ref(&legacy_home));
    assert_eq!(release_holds_on_supply_change(&orch, after).await, 0);

    let (same_quota, same_quota_home) = sign_in(&orch, "same-quota@example.test");
    host.homes_out_of_quota
        .lock()
        .unwrap()
        .push(same_quota_home.clone());
    assert_eq!(release_holds_on_supply_change(&orch, after).await, 1);
    let prompts = until_prompted(&orch, &host, 2).await;
    let seeded = prompts[1]["params"]["prompt"][0]["text"].as_str().unwrap();
    assert!(seeded.contains(EARLIER_WORK), "{seeded}");
    let reset = until_held(&orch, Some(&same_quota)).await;
    assert!(reset >= before + QUOTA_NOTICE_SECONDS);
    let blocked_until = orch
        .get_credential_store()
        .unwrap()
        .accounts
        .into_iter()
        .find(|account| account.id == same_quota)
        .and_then(|account| account.health)
        .and_then(|health| health.blocked_until);
    assert_eq!(blocked_until, Some(reset));
    for _ in 0..3 {
        assert_eq!(release_holds_on_supply_change(&orch, after).await, 0);
    }
    assert_eq!(
        host.spawned_homes(),
        [legacy_home.clone(), same_quota_home.clone()],
        "a second refusal waits instead of replacing the conversation again"
    );
    assert_eq!(until_held(&orch, Some(&same_quota)).await, reset);

    let (spare, spare_home) = sign_in(&orch, "spare@example.test");
    assert_eq!(release_holds_on_supply_change(&orch, after).await, 1);
    let prompts = until_prompted(&orch, &host, 3).await;
    let seeded = prompts[2]["params"]["prompt"][0]["text"].as_str().unwrap();
    assert!(seeded.contains(EARLIER_WORK), "{seeded}");
    assert_eq!(
        host.spawned_homes(),
        [legacy_home, same_quota_home, spare_home]
    );
    assert_eq!(session_pin(&orch).await, Some(spare));
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='assistant' AND data LIKE '%quota reached%'",
                (),
            )
            .await
            .unwrap(),
        Some(0),
        "a refusal is a hold, not something the agent said"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_macs_conversation_continues_from_history_on_a_new_machine() {
    for host in ["machine:the-mac", "0a1b2c3d-device-id"] {
        let (orch, host_process) = agy_job("agy-moved-conversation.db").await;
        let (account, home) = sign_in(&orch, "owner@example.test");
        orch.db
            .local
            .execute(
                "UPDATE sessions SET backend_id=?1, host_id=?2, account_id=?3 WHERE id='s'",
                (
                    "6f1f2f0a-1111-4222-8333-444455556666",
                    host,
                    account.clone(),
                ),
            )
            .await
            .unwrap();

        send(&orch, "continue").await;
        let prompts = until_prompted(&orch, &host_process, 1).await;
        let seeded = prompts[0]["params"]["prompt"][0]["text"].as_str().unwrap();
        assert!(seeded.contains(EARLIER_WORK), "{host}: {seeded}");
        assert_eq!(host_process.spawned_homes(), [home]);
        assert!(
            !host_process
                .frames
                .lock()
                .unwrap()
                .iter()
                .any(|frame| frame["method"] == "session/resume"),
            "{host}: a conversation left on the Mac must not be resumed here"
        );
        assert_eq!(session_pin(&orch).await, Some(account));
    }
}
