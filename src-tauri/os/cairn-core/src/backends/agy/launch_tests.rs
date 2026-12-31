use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, RowExt, SearchIndex, TURSO_MIGRATIONS};
use serde_json::Value;

use super::acp_pipe::{
    hold_conversation, is_real_prompt, AcpPipeHost, CONVERSATION, QUOTA_NOTICE_SECONDS,
};
use super::AGY_BACKEND_KEY;
use crate::credentials::CredentialAccess;
use crate::execution::jobs::lifecycle::continue_job_impl;
use crate::execution::jobs::{ResumeMessage, WakeCause};
use crate::models::{
    ExecutionSnapshot, Model, ModelSelection, RecipeSnapshot, RecipeTrigger, TriggerContext,
    TriggerType,
};
use crate::orchestrator::lifecycle::test_hooks::{self, Seam};
use crate::orchestrator::models::ModelRuntime;
use crate::orchestrator::wakes::release_holds_on_supply_change;
use crate::orchestrator::Orchestrator;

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
    orch.edit_provider_metadata(|metadata| {
        metadata.register_agy_profile(id.clone(), email, None, chrono::Utc::now().timestamp())?;
        Ok(((), true))
    })
    .unwrap();
    (id, home.to_string_lossy().into_owned())
}

async fn send(orch: &Orchestrator, message: &'static str) {
    try_send(orch, message)
        .await
        .expect("the continuation is admitted");
}

async fn try_send(orch: &Orchestrator, message: &'static str) -> Result<(), String> {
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
    .map(drop)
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
        .provider_metadata()
        .unwrap()
        .unwrap()
        .store
        .accounts
        .into_iter()
        .find(|account| account.id == pinned)
        .and_then(|account| account.health?.held)
        .unwrap();
    assert_eq!(hold.detail, super::KEYCHAIN_UNUSABLE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_automatic_launch_waits_for_a_sealed_password_and_keeps_its_account() {
    crate::security::secret_store::open_for_test();
    let (orch, host) = agy_job("agy-sealed-password.db").await;
    let (pinned, home) = sign_in(&orch, "owner@example.test");
    sign_in(&orch, "spare@example.test");
    orch.db
        .local
        .execute(
            "UPDATE sessions SET account_id=?1 WHERE id='s'",
            (pinned.clone(),),
        )
        .await
        .unwrap();
    host.sealed_in_a_closed_store
        .lock()
        .unwrap()
        .push(pinned.clone());

    let launcher = orch.clone();
    let _ = tokio::task::spawn_blocking(move || {
        continue_job_impl(
            WakeCause::Addressed,
            &launcher,
            "j",
            Some(ResumeMessage::operator("SEALED_CANARY")),
            None,
            Some(crate::execution::jobs::lifecycle::ResumeContext {
                credential_access: Some(CredentialAccess::NoPrompt),
                ..Default::default()
            }),
        )
        .map(drop)
    })
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
        .await
        .unwrap()
        .is_some_and(|hold| hold.waits_for_sign_ins())
    {
        assert!(Instant::now() < deadline, "{}", launch_state(&orch).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let automatic = (pinned.clone(), CredentialAccess::NoPrompt);
    assert_eq!(*host.unlocks.lock().unwrap(), [automatic]);
    assert!(host.spawned_homes().is_empty());
    assert_eq!(session_pin(&orch).await.as_ref(), Some(&pinned));
    let accounts = orch.provider_metadata().unwrap().unwrap().store.accounts;
    assert!(accounts.iter().all(|account| account.hold().is_none()));

    host.sealed_in_a_closed_store.lock().unwrap().clear();
    let later = chrono::Utc::now().timestamp() + 3600;
    assert_eq!(release_holds_on_supply_change(&orch, later).await, 1);
    let prompts = until_prompted(&orch, &host, 1).await;
    assert!(prompts[0].to_string().contains("SEALED_CANARY"));
    assert_eq!(host.spawned_homes(), [home]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persons_launch_may_ask_for_a_sealed_password() {
    let (orch, host) = agy_job("agy-sealed-asked.db").await;
    let (account, home) = sign_in(&orch, "owner@example.test");
    host.sealed_in_a_closed_store
        .lock()
        .unwrap()
        .push(account.clone());

    send(&orch, "begin").await;
    until_prompted(&orch, &host, 1).await;
    assert_eq!(
        *host.unlocks.lock().unwrap(),
        [(account, CredentialAccess::PromptAllowed)]
    );
    assert_eq!(host.spawned_homes(), [home]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_pinned_before_the_fix_moves_until_an_account_can_serve_it() {
    let (orch, host) = agy_job("agy-legacy-rollover.db").await;
    let legacy_home = cairn_common::paths::agy_home()
        .to_string_lossy()
        .into_owned();
    hold_conversation(&cairn_common::paths::agy_home());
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
        .provider_metadata()
        .unwrap()
        .unwrap()
        .store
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

fn opened_with(host: &AcpPipeHost, method: &str) -> bool {
    let frames = host.frames.lock().unwrap();
    frames.iter().any(|frame| frame["method"] == method)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_conversation_agy_does_not_have_restarts_here() {
    for prompted_before in [true, false] {
        let (orch, host) = agy_job("agy-missing-conversation.db").await;
        let (account, _) = sign_in(&orch, "owner@example.test");
        orch.db
            .local
            .execute(
                "UPDATE sessions SET backend_id=?1, host_id=?2, account_id=?3 WHERE id='s'",
                (CONVERSATION, super::this_machine().unwrap(), account),
            )
            .await
            .unwrap();
        if !prompted_before {
            orch.db
                .local
                .execute_script("DELETE FROM events")
                .await
                .unwrap();
        }

        send(&orch, "CARRY_ON_CANARY").await;
        let prompts = until_prompted(&orch, &host, 1).await;
        let text = prompts[0].to_string();
        assert!(text.contains("CARRY_ON_CANARY"), "{text}");
        assert_eq!(text.contains(EARLIER_WORK), prompted_before, "{text}");
        assert!(opened_with(&host, "session/new") && !opened_with(&host, "session/resume"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_conversation_with_no_account_waits_for_one_and_then_restarts() {
    let (orch, host) = agy_job("agy-missing-accountless.db").await;
    let new_session_refused = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::session::resolve_routed_session_identity(
                &orch,
                crate::credentials::RoutedProvider::Agy,
                "s",
                Some("p"),
                Some(MODEL),
                None,
            )
            .is_err()
        })
        .await
        .unwrap()
    };
    assert!(
        new_session_refused,
        "a new conversation cannot start with no account"
    );
    // WHY: tests share the agy home, and others put the fixed conversation in it.
    let absent = uuid::Uuid::new_v4().to_string();
    orch.db
        .local
        .execute(
            "UPDATE sessions SET backend_id=?1, host_id=?2 WHERE id='s'",
            (absent, super::this_machine().unwrap()),
        )
        .await
        .unwrap();

    let reason = try_send(&orch, "CARRY_ON_CANARY").await.unwrap_err();
    assert!(reason.contains("from its own history"), "{reason}");
    assert!(host.spawned_homes().is_empty());

    let (account, home) = sign_in(&orch, "owner@example.test");
    send(&orch, "CARRY_ON_CANARY").await;
    let prompts = until_prompted(&orch, &host, 1).await;
    let text = prompts[0].to_string();
    assert!(
        text.contains(EARLIER_WORK) && text.contains("CARRY_ON_CANARY"),
        "{text}"
    );
    assert!(opened_with(&host, "session/new") && !opened_with(&host, "session/resume"));
    assert_eq!(host.spawned_homes(), [home]);
    assert_eq!(session_pin(&orch).await, Some(account));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_forks_a_conversation_agy_has_and_rebuilds_one_deleted_meanwhile() {
    for deleted in [false, true] {
        let (orch, host) = agy_job("agy-reopen-fork.db").await;
        let (account, home) = sign_in(&orch, "owner@example.test");
        let database = hold_conversation(std::path::Path::new(&home));
        let here = super::this_machine().unwrap();
        orch.db
            .local
            .execute_script(format!(
                "UPDATE sessions SET backend_id='{CONVERSATION}', host_id='{here}', account_id='{account}',
                    status='closed', terminal_reason='issue_merged', closed_at=3 WHERE id='s';
                 INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at,parent_session_id,account_id)
                   VALUES('s2','j','agy','open',2,4,4,'s','{account}');
                 UPDATE jobs SET current_session_id='s2' WHERE id='j';"
            ))
            .await
            .unwrap();

        let deleting = orch.agy_deletions().write().await;
        let deletion = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(
                host.spawned_homes().is_empty(),
                "agy started during a deletion"
            );
            if deleted {
                std::fs::remove_file(&database).unwrap();
            }
            drop(deleting);
        };
        tokio::join!(send(&orch, "reopen"), deletion);

        let prompts = until_prompted(&orch, &host, 1).await;
        assert_eq!(opened_with(&host, "session/fork"), !deleted);
        assert_eq!(opened_with(&host, "session/new"), deleted);
        assert_eq!(prompts[0].to_string().contains(EARLIER_WORK), deleted);
        let missing = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE data LIKE '%transcript_missing%'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(missing, Some(i64::from(deleted)));
    }
}

const QUEUED: &str = "QUEUED_WHILE_READING_CANARY";
const QUEUED_IN_HOLD: &str = "QUEUED_BEFORE_HOLD_CANARY";

struct FakeAgy {
    home: std::path::PathBuf,
}

impl FakeAgy {
    // WHY: written before the test starts any process, because a fork that inherits the open
    // script makes running it fail with ETXTBSY.
    fn write_cli() -> String {
        use std::os::unix::fs::PermissionsExt;
        let cli = tempfile::tempdir().unwrap().keep().join("agy");
        std::fs::write(
            &cli,
            "#!/bin/sh\n[ \"$1\" = usage ] || exit 1\n: > \"$HOME/usage-asked\"\nwhile [ ! -f \"$HOME/usage-answer\" ]; do sleep 0.02; done\ncat \"$HOME/usage-answer\"\nrm \"$HOME/usage-answer\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o700)).unwrap();
        cli.to_string_lossy().into_owned()
    }

    fn in_home(
        orch: &Orchestrator,
        host: &AcpPipeHost,
        cli: String,
        home: &str,
        key: &str,
    ) -> Self {
        std::fs::create_dir_all(home).unwrap();
        *host.cli.lock().unwrap() = Some(cli);
        orch.provider_usage_captures
            .lock()
            .unwrap()
            .remove(&(AGY_BACKEND_KEY.to_string(), key.to_string()));
        Self { home: home.into() }
    }

    async fn until_asked(&self, orch: &Orchestrator) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while std::fs::remove_file(self.home.join("usage-asked")).is_err() {
            assert!(
                Instant::now() < deadline,
                "no usage reading was taken: {}",
                launch_state(orch).await
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn answer(&self, output: &str) {
        let draft = self.home.join("usage-draft");
        std::fs::write(&draft, output).unwrap();
        std::fs::rename(draft, self.home.join("usage-answer")).unwrap();
    }
}

fn usage(five_hour_left: f64, five_hour_reset: i64) -> String {
    let at = |seconds| {
        chrono::DateTime::from_timestamp(seconds, 0)
            .unwrap()
            .to_rfc3339()
    };
    let command = serde_json::json!({"event": "command_result", "command": {
        "name": "usage", "data": {"groups": [{"name": "Gemini Models", "buckets": [
            {"id": "gemini-5h", "window": "5h", "remaining_fraction": five_hour_left, "reset_time": at(five_hour_reset)},
            {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.4, "reset_time": at(five_hour_reset + 400_000)}
        ]}]}
    }});
    format!("{command}\n")
}

async fn on_legacy_login(orch: &Orchestrator) -> String {
    orch.db
        .local
        .execute(
            "UPDATE sessions SET backend_id=?1, host_id=?2 WHERE id='s'",
            (CONVERSATION, super::this_machine().unwrap()),
        )
        .await
        .unwrap();
    hold_conversation(&cairn_common::paths::agy_home());
    cairn_common::paths::agy_home()
        .to_string_lossy()
        .into_owned()
}

async fn queue(orch: &Orchestrator, message: &str) {
    crate::messages::queued::enqueue_async(
        &orch.db.local,
        "j",
        message,
        crate::messages::queued::Delivery::Queue,
    )
    .await
    .unwrap();
}

async fn until_failed(orch: &Orchestrator, expected: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let state = launch_state(orch).await;
        if state.contains(expected) {
            return;
        }
        assert!(Instant::now() < deadline, "no {expected:?} in {state}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn holds(orch: &Orchestrator) -> i64 {
    orch.db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM provider_limit_holds WHERE kind='yield'",
            (),
        )
        .await
        .unwrap()
        .unwrap()
}

fn cache_headroom(orch: &Orchestrator, account: Option<&str>, reset: i64) {
    let windows =
        cairn_models::usage::agy::parse_agy_usage_stream(&usage(0.9, reset), "", Some(0)).unwrap();
    let cached = cairn_models::types::usage::ProviderUsageSnapshot {
        backend: AGY_BACKEND_KEY.into(),
        source: "agy_usage".into(),
        captured_at: chrono::Utc::now().timestamp(),
        windows,
        ..Default::default()
    };
    match account {
        Some(id) => orch.apply_captured_account_usage(id, cached).unwrap(),
        None => orch.store_provider_account_usage_snapshot(None, cached),
    }
}

async fn exhaustion_moves_the_work(
    orch: &Orchestrator,
    host: &AcpPipeHost,
    fake: &FakeAgy,
    account: Option<&str>,
    reset: i64,
) {
    let prompted = until_prompted(orch, host, 1).await.len();
    fake.until_asked(orch).await;
    queue(orch, QUEUED_IN_HOLD).await;
    let (_hook, stops) = watch_stops(orch);
    fake.answer(&usage(0.0, reset));
    assert_eq!(until_held(orch, account).await, reset);
    assert_eq!(*stops.lock().unwrap(), [LAUNCHES_SHUT_OUT]);

    let (spare, spare_home) = sign_in(orch, "spare@example.test");
    let now = chrono::Utc::now().timestamp();
    assert_eq!(release_holds_on_supply_change(orch, now).await, 1);
    let prompts = until_prompted(orch, host, prompted + 1).await;
    let moved = prompts.last().unwrap().to_string();
    assert!(moved.contains(QUEUED_IN_HOLD), "{moved}");
    assert_eq!(host.spawned_homes().last(), Some(&spare_home));
    assert_eq!(session_pin(orch).await, Some(spare));
}

const LAUNCHES_SHUT_OUT: bool = true;

fn watch_stops(orch: &Orchestrator) -> (test_hooks::HookGuard, Arc<Mutex<Vec<bool>>>) {
    let stops = Arc::new(Mutex::new(Vec::new()));
    let (watched, seen) = (orch.clone(), stops.clone());
    let hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeIdleProcessStops,
        Arc::new(move || {
            let shut_out = watched.job_launch_lock("j").try_lock().is_err();
            seen.lock().unwrap().push(shut_out);
        }),
    );
    (hook, stops)
}

async fn turn_ends(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT state || ':' || COALESCE(end_reason,'') FROM turns WHERE id<>'turn-0' ORDER BY sequence",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn until_turns(orch: &Orchestrator, expected: &[&str]) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let ends = turn_ends(orch).await;
        if ends == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{ends:?}, not {expected:?}: {}",
            launch_state(orch).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn processes_prompted_with(host: &AcpPipeHost, text: &str) -> Vec<usize> {
    let frames = host.frames.lock().unwrap().clone();
    let mut process = 0;
    let mut prompted = Vec::new();
    for frame in &frames {
        process += usize::from(frame["method"] == "initialize");
        if is_real_prompt(frame) && frame.to_string().contains(text) {
            prompted.push(process);
        }
    }
    prompted
}

async fn begun_with_a_message_queued(name: &str) -> (Orchestrator, Arc<AcpPipeHost>, Value) {
    let (orch, host) = agy_job(name).await;
    on_legacy_login(&orch).await;
    *host.stopped_pipes_close_late.lock().unwrap() = Some(Default::default());
    send(&orch, "begin").await;
    let prompt = until_prompted(&orch, &host, 1).await.remove(0);
    queue(&orch, QUEUED).await;
    (orch, host, prompt)
}

async fn the_queued_message_is_acted_on_once(
    orch: &Orchestrator,
    host: &AcpPipeHost,
    stops: &Mutex<Vec<bool>>,
) {
    let prompt = until_prompted(orch, host, 2).await.remove(1);
    assert_eq!(processes_prompted_with(host, QUEUED), [2]);
    assert_eq!(*stops.lock().unwrap(), [LAUNCHES_SHUT_OUT]);
    let resumed = host
        .frames
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| frame["method"] == "session/resume")
        .count();
    assert_eq!(resumed, 2, "both processes serve the same conversation");

    let running = ["interrupted:provider_failure", "running:"];
    until_turns(orch, &running).await;
    assert_eq!(host.close_stopped_pipes(), 1);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        turn_ends(orch).await,
        running,
        "the old process closing leaves the new turn alone"
    );
    let runs = orch
        .db
        .local
        .query_all(
            "SELECT r.status FROM turns t JOIN runs r ON r.id=t.run_id WHERE t.id<>'turn-0' ORDER BY t.sequence",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(runs[1], "live", "{runs:?}");
    assert_ne!(runs[0], "live", "{runs:?}");

    host.reply(&prompt, "Done.");
    until_turns(orch, &["interrupted:provider_failure", "complete:"]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(processes_prompted_with(host, QUEUED), [2]);
    assert_eq!(until_prompted(orch, host, 2).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_queued_behind_a_provider_error_runs_on_a_new_process() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-fail-error.db").await;
    let (_hook, stops) = watch_stops(&orch);
    host.answer(
        &prompt,
        serde_json::json!({"error": {"code": -32000, "message": "model exploded"}}),
    );
    the_queued_message_is_acted_on_once(&orch, &host, &stops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_queued_behind_a_cancel_nobody_asked_for_runs_on_a_new_process() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-fail-cancel.db").await;
    let (_hook, stops) = watch_stops(&orch);
    host.answer(
        &prompt,
        serde_json::json!({"result": {"stopReason": "cancelled"}}),
    );
    the_queued_message_is_acted_on_once(&orch, &host, &stops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_queued_behind_a_refusal_that_cannot_be_held_runs_on_a_new_process() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-fail-unheld.db").await;
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER refuse_holds BEFORE INSERT ON provider_limit_holds
             BEGIN SELECT RAISE(ABORT, 'no holds'); END",
        )
        .await
        .unwrap();
    let (_hook, stops) = watch_stops(&orch);
    host.answer(
        &prompt,
        serde_json::json!({"error": {"code": -32000, "message": "Authentication required"}}),
    );
    the_queued_message_is_acted_on_once(&orch, &host, &stops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_queued_behind_a_turn_agy_died_in_runs_on_a_new_process() {
    let (orch, host, _) = begun_with_a_message_queued("agy-fail-exit.db").await;
    let (_hook, stops) = watch_stops(&orch);
    host.exit();
    the_queued_message_is_acted_on_once(&orch, &host, &stops).await;
}

async fn refuse_admission_releases(orch: &Orchestrator) {
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER refuse_releases BEFORE UPDATE ON runtime_admission_requests
             WHEN NEW.state = 'released'
             BEGIN SELECT RAISE(ABORT, 'no releases'); END",
        )
        .await
        .unwrap();
}

async fn nothing_reaches_a_process_that_would_not_stop(
    orch: &Orchestrator,
    host: &AcpPipeHost,
    stops: &Mutex<Vec<bool>>,
) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while stops.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "{}", launch_state(orch).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(orch.process_state.processes.lock().unwrap().len(), 1);

    let sender = orch.clone();
    let refused = tokio::task::spawn_blocking(move || {
        continue_job_impl(
            WakeCause::Operator,
            &sender,
            "j",
            Some(ResumeMessage::operator("while it would not stop")),
            None,
            None,
        )
        .map(|_| ())
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(refused.contains("could not be stopped"), "{refused}");
    assert_eq!(until_prompted(orch, host, 1).await.len(), 1);
    let waiting = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM queued_messages WHERE delivered_at IS NULL",
            (),
        )
        .await
        .unwrap();
    assert_eq!(waiting, Some(1), "the queued message still shows as queued");

    orch.db
        .local
        .execute_batch("DROP TRIGGER refuse_releases")
        .await
        .unwrap();
    host.homes_out_of_quota.lock().unwrap().clear();
    send(orch, "after").await;
    until_prompted(orch, host, 2).await;
    assert_eq!(processes_prompted_with(host, QUEUED), [2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_process_that_would_not_stop_takes_no_more_messages() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-fail-unstopped.db").await;
    refuse_admission_releases(&orch).await;
    let (_hook, stops) = watch_stops(&orch);
    host.answer(
        &prompt,
        serde_json::json!({"error": {"code": -32000, "message": "model exploded"}}),
    );
    nothing_reaches_a_process_that_would_not_stop(&orch, &host, &stops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_process_that_would_not_stop_takes_no_more_messages() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-held-unstopped.db").await;
    refuse_admission_releases(&orch).await;
    let (_hook, stops) = watch_stops(&orch);
    host.answer(
        &prompt,
        serde_json::json!({"error": {"code": -32000, "message": "Authentication required"}}),
    );
    nothing_reaches_a_process_that_would_not_stop(&orch, &host, &stops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_stop_outranks_the_failure_settling_after_it() {
    let (orch, host, prompt) = begun_with_a_message_queued("agy-fail-stopped.db").await;
    *host.stopped_pipes_close_late.lock().unwrap() = None;
    let stopper = orch.clone();
    let runtime = tokio::runtime::Handle::current();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeFailedTurnSettles,
        Arc::new(move || {
            let _runtime = runtime.enter();
            crate::orchestrator::lifecycle::stop_job(&stopper, "j").unwrap();
        }),
    );
    host.answer(
        &prompt,
        serde_json::json!({"error": {"code": -32000, "message": "model exploded"}}),
    );
    until_turns(&orch, &["interrupted:user_stop"]).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !orch.process_state.processes.lock().unwrap().is_empty() {
        assert!(Instant::now() < deadline, "the failed process was kept");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(turn_ends(&orch).await, ["interrupted:user_stop"]);
    assert!(processes_prompted_with(&host, QUEUED).is_empty());
    let waiting = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM queued_messages WHERE delivered_at IS NULL",
            (),
        )
        .await
        .unwrap();
    assert_eq!(waiting, Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_message_never_starts_on_a_process_being_held() {
    const SENT_DURING_HOLD: &str = "SENT_DURING_HOLD_CANARY";
    let (orch, host) = agy_job("agy-held-message.db").await;
    let home = on_legacy_login(&orch).await;
    host.homes_out_of_quota.lock().unwrap().push(home);
    let (sender, recovered) = (orch.clone(), host.clone());
    let sent = Arc::new(Mutex::new(None));
    let outcome = sent.clone();
    let runtime = tokio::runtime::Handle::current();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeIdleProcessStops,
        Arc::new(move || {
            recovered.homes_out_of_quota.lock().unwrap().clear();
            let (sender, outcome, runtime) = (sender.clone(), outcome.clone(), runtime.clone());
            std::thread::spawn(move || {
                let _runtime = runtime.enter();
                let result = continue_job_impl(
                    WakeCause::Operator,
                    &sender,
                    "j",
                    Some(ResumeMessage::operator(SENT_DURING_HOLD)),
                    None,
                    None,
                );
                *outcome.lock().unwrap() = Some(result.map(|_| ()));
            });
            std::thread::sleep(Duration::from_millis(700));
        }),
    );
    send(&orch, "begin").await;
    let prompts = until_prompted(&orch, &host, 2).await;
    assert!(
        prompts[1].to_string().contains(SENT_DURING_HOLD),
        "{}",
        prompts[1]
    );
    assert_eq!(processes_prompted_with(&host, SENT_DURING_HOLD), [2]);
    assert_eq!(*sent.lock().unwrap(), Some(Ok(())));
}

fn operator_send(
    orch: &Orchestrator,
    message: &'static str,
) -> tokio::task::JoinHandle<Result<(), String>> {
    let sender = orch.clone();
    tokio::task::spawn_blocking(move || {
        continue_job_impl(
            WakeCause::Operator,
            &sender,
            "j",
            Some(ResumeMessage::operator(message)),
            None,
            None,
        )
        .map(|_| ())
    })
}

async fn result_rows(orch: &Orchestrator) -> Vec<(String, Option<i64>)> {
    orch.db
        .local
        .query_all(
            "SELECT e.event_type, t.sequence FROM events e LEFT JOIN turns t ON t.id=e.turn_id
              WHERE e.event_type LIKE 'result:%' ORDER BY e.rowid",
            (),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
}

async fn until_result_rows(orch: &Orchestrator, expected: &[(&str, Option<i64>)]) {
    let expected: Vec<_> = expected
        .iter()
        .map(|(kind, turn)| (kind.to_string(), *turn))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let rows = result_rows(orch).await;
        if rows == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{rows:?}, not {expected:?}; turns {:?}",
            turn_ends(orch).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const CORRECTED: &str = "CORRECTED_AFTER_STOP_CANARY";

async fn stopped_before_agy_answers(
    name: &str,
    after_a_terminal_tool: bool,
) -> (Orchestrator, Arc<AcpPipeHost>, Value) {
    let (orch, host) = agy_job(name).await;
    on_legacy_login(&orch).await;
    send(&orch, "begin").await;
    let stopped = until_prompted(&orch, &host, 1).await.remove(0);
    until_turns(&orch, &["running:"]).await;
    if after_a_terminal_tool {
        let run = orch.process_state.run_ids().remove(0);
        assert!(orch.process_state.arm_terminal_tool(&run));
    }
    let stopper = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::stop_job(&stopper, "j").unwrap()
    })
    .await
    .unwrap();
    (orch, host, stopped)
}

async fn while_it_waits<T>(orch: &Orchestrator, start: impl FnOnce() -> T) -> T {
    let waiting = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reached = waiting.clone();
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforePriorPromptWait,
        Arc::new(move || reached.store(true, std::sync::atomic::Ordering::Release)),
    );
    let started = start();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !waiting.load(std::sync::atomic::Ordering::Acquire) {
        assert!(Instant::now() < deadline, "nothing waits for agy's answer");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    started
}

async fn corrected_before_the_stopped_prompt_is_answered(
    name: &str,
    after_a_terminal_tool: bool,
) -> (
    Orchestrator,
    Arc<AcpPipeHost>,
    Value,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    let (orch, host, stopped) = stopped_before_agy_answers(name, after_a_terminal_tool).await;
    let sending = while_it_waits(&orch, || operator_send(&orch, CORRECTED)).await;
    assert_eq!(turn_ends(&orch).await, ["interrupted:user_stop"]);
    assert_eq!(until_prompted(&orch, &host, 1).await.len(), 1);
    (orch, host, stopped, sending)
}

async fn chat_rows(orch: &Orchestrator) -> Vec<(Option<i64>, String)> {
    orch.db
        .local
        .query_all(
            "SELECT t.sequence, e.data FROM events e LEFT JOIN turns t ON t.id=e.turn_id
              WHERE e.run_id<>'run-0' ORDER BY e.sequence",
            (),
            |row| Ok((row.opt_i64(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
}

async fn undelivered(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT content FROM queued_messages WHERE delivered_at IS NULL ORDER BY created_at, rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

fn deliver_queue(orch: &Orchestrator) -> tokio::task::JoinHandle<()> {
    let nudger = orch.clone();
    tokio::task::spawn_blocking(move || {
        let _ = crate::messages::delivery::nudge_job_for_urgency(
            &nudger,
            "j",
            crate::messages::queued::Delivery::Queue,
        );
    })
}

fn cancelled() -> Value {
    serde_json::json!({"result": {"stopReason": "cancelled"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_agy_streams_for_a_stopped_prompt_stays_above_the_next_message() {
    let (orch, host, stopped, sending) =
        corrected_before_the_stopped_prompt_is_answered("agy-late-stream.db", false).await;
    host.stream_text("LATE_TEXT");
    host.stream(late_tool("LATE_TOOL"));
    host.stream(serde_json::json!({
        "sessionUpdate": "tool_call_update", "toolCallId": "late_tool", "status": "completed",
        "content": [{"type": "content", "content": {"type": "text", "text": "LATE_RESULT"}}]
    }));
    host.stream_text("LATE_CLOSING");
    host.answer(&stopped, cancelled());
    sending.await.unwrap().unwrap();
    let corrected = until_prompted(&orch, &host, 2).await.remove(1);
    host.reply(&corrected, "ANSWER");
    until_turns(&orch, &["interrupted:user_stop", "complete:"]).await;

    let rows = chat_rows(&orch).await;
    let at = |text: &str| {
        let found: Vec<_> = (0..rows.len())
            .filter(|index| rows[*index].1.contains(text))
            .collect();
        assert_eq!(found.len(), 1, "{text} in {rows:#?}");
        found[0]
    };
    let next_message = at(CORRECTED);
    assert_eq!(rows[next_message].0, Some(3));
    for late in ["LATE_TEXT", "LATE_TOOL", "LATE_RESULT", "LATE_CLOSING"] {
        assert!(at(late) < next_message, "{late} is below the next message");
        assert_ne!(rows[at(late)].0, Some(3), "{late} is on the next turn");
    }
    assert!(at("ANSWER") > next_message);
    assert_eq!(rows[at("ANSWER")].0, Some(3));
}

fn late_tool(title: &str) -> Value {
    serde_json::json!({
        "sessionUpdate": "tool_call", "toolCallId": title.to_lowercase(), "title": title,
        "kind": "other", "status": "in_progress", "rawInput": {}
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_whose_output_is_not_yet_stored_lets_no_message_through() {
    let (orch, host, stopped, sending) =
        corrected_before_the_stopped_prompt_is_answered("agy-wait-drain.db", false).await;
    let (release, held) = std::sync::mpsc::channel::<()>();
    let held = Mutex::new(held);
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeReaderStoresRow,
        Arc::new(move || {
            let _ = held.lock().unwrap().recv();
        }),
    );
    host.stream(late_tool("HELD_TOOL"));
    host.stream_text("HELD_TEXT");
    host.stream(late_tool("HELD_LAST_TOOL"));
    host.answer(&stopped, cancelled());
    let refused = sending.await.unwrap().unwrap_err();
    assert!(refused.contains("previous cancelled"), "{refused}");
    let run = orch.process_state.run_ids().remove(0);
    assert_eq!(orch.process_state.get_current_turn_id(&run), None);
    let ends = turn_ends(&orch).await;
    assert!(ends[1].starts_with("failed"), "{ends:?}");

    drop(release);
    until_result_rows(&orch, &[("result:interrupted", None)]).await;
    let rows = chat_rows(&orch).await;
    for late in ["HELD_TOOL", "HELD_TEXT", "HELD_LAST_TOOL"] {
        let turns: Vec<_> = rows
            .iter()
            .filter(|(_, data)| data.contains(late))
            .map(|(turn, _)| *turn)
            .collect();
        assert_eq!(turns, [None], "{late}");
    }
    assert_eq!(until_prompted(&orch, &host, 1).await.len(), 1);

    operator_send(&orch, "again").await.unwrap().unwrap();
    let again = until_prompted(&orch, &host, 2).await.remove(1);
    host.reply(&again, "Done.");
    until_turns(&orch, &[&ends[0], &ends[1], "complete:"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_waiting_behind_a_stopped_prompt_stay_queued_then_go_once_in_order() {
    let (orch, host, stopped) = stopped_before_agy_answers("agy-wait-queued.db", false).await;
    queue(&orch, "FIRST_WAITING").await;
    let first = while_it_waits(&orch, || deliver_queue(&orch)).await;
    queue(&orch, "SECOND_WAITING").await;
    let second = deliver_queue(&orch);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        undelivered(&orch).await,
        ["FIRST_WAITING", "SECOND_WAITING"],
        "a restart here still owes both"
    );
    assert_eq!(turn_ends(&orch).await, ["interrupted:user_stop"]);
    assert!(!chat_rows(&orch)
        .await
        .iter()
        .any(|(_, data)| data.contains("_WAITING")));

    host.answer(&stopped, cancelled());
    let next = until_prompted(&orch, &host, 2).await.remove(1);
    let text = next.to_string();
    let (one, two) = (text.find("FIRST_WAITING"), text.find("SECOND_WAITING"));
    assert!(one.is_some() && one < two, "{text}");
    first.await.unwrap();
    second.await.unwrap();
    host.reply(&next, "Done.");
    until_turns(&orch, &["interrupted:user_stop", "complete:"]).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(until_prompted(&orch, &host, 2).await.len(), 2);
    assert!(undelivered(&orch).await.is_empty());
    for waited in ["FIRST_WAITING", "SECOND_WAITING"] {
        let shown = chat_rows(&orch).await;
        let shown = shown.iter().filter(|(_, data)| data.contains(waited));
        assert_eq!(shown.count(), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agy_dying_ends_the_wait_behind_its_stopped_prompt() {
    let (orch, host, _stopped, sending) =
        corrected_before_the_stopped_prompt_is_answered("agy-wait-dies.db", false).await;
    let died = Instant::now();
    host.exit();
    let refused = sending.await.unwrap().unwrap_err();
    assert!(refused.contains("takes no more messages"), "{refused}");
    assert!(died.elapsed() < Duration::from_secs(4));
    let shown = chat_rows(&orch).await;
    let shown = shown
        .iter()
        .filter(|(_, data)| data.contains("CORRECTED_AFTER_STOP"));
    assert_eq!(shown.count(), 1);
    let ends = turn_ends(&orch).await;
    assert!(ends[1].starts_with("failed"), "{ends:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_during_the_wait_keeps_the_message_from_agy() {
    let (orch, host, stopped, sending) =
        corrected_before_the_stopped_prompt_is_answered("agy-wait-stopped.db", false).await;
    let run = orch.process_state.run_ids().remove(0);
    let before = orch.process_state.stops_requested(&run);
    let stopper = orch.clone();
    let stopping = tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::stop_job(&stopper, "j")
    });
    let deadline = Instant::now() + Duration::from_secs(4);
    while orch.process_state.stops_requested(&run) == before {
        assert!(Instant::now() < deadline, "the stop waited for the send");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    host.answer(&stopped, cancelled());
    let refused = sending.await.unwrap().unwrap_err();
    assert!(refused.contains("stopped by the operator"), "{refused}");
    stopping.await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    let ends = ["interrupted:user_stop", "interrupted:user_stop"];
    assert_eq!(turn_ends(&orch).await, ends);
    assert_eq!(until_prompted(&orch, &host, 1).await.len(), 1);

    operator_send(&orch, "again").await.unwrap().unwrap();
    let again = until_prompted(&orch, &host, 2).await.remove(1);
    host.reply(&again, "Done.");
    until_turns(&orch, &[ends[0], ends[1], "complete:"]).await;
    assert_eq!(host.spawned_homes().len(), 1);
}

async fn a_late_answer_leaves_the_next_turn_alone(
    name: &str,
    after_a_terminal_tool: bool,
    late: Value,
    recorded_as: &str,
) {
    let (orch, host, stopped, sending) =
        corrected_before_the_stopped_prompt_is_answered(name, after_a_terminal_tool).await;
    host.answer(&stopped, late);
    sending.await.unwrap().unwrap();
    let corrected = until_prompted(&orch, &host, 2).await.remove(1);
    until_result_rows(&orch, &[(recorded_as, None)]).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        turn_ends(&orch).await,
        ["interrupted:user_stop", "running:"]
    );
    assert_eq!(holds(&orch).await, 0);
    assert_eq!(orch.process_state.processes.lock().unwrap().len(), 1);

    host.reply(&corrected, "Done.");
    until_turns(&orch, &["interrupted:user_stop", "complete:"]).await;
    until_result_rows(&orch, &[(recorded_as, None), ("result:success", Some(3))]).await;
    assert_eq!(processes_prompted_with(&host, CORRECTED), [1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_error_leaves_the_next_turn_alone() {
    let late = serde_json::json!({"error": {"code": -32000, "message": "cancel failed"}});
    a_late_answer_leaves_the_next_turn_alone("agy-late-error.db", false, late, "result:error")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_cancel_leaves_the_next_turn_alone() {
    for after_a_terminal_tool in [false, true] {
        let late = serde_json::json!({"result": {"stopReason": "cancelled"}});
        a_late_answer_leaves_the_next_turn_alone(
            "agy-late-cancel.db",
            after_a_terminal_tool,
            late,
            "result:interrupted",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_normal_end_leaves_the_next_turn_alone() {
    let late = serde_json::json!({"result": {"stopReason": "end_turn"}});
    a_late_answer_leaves_the_next_turn_alone("agy-late-end.db", false, late, "result:success")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_refusal_leaves_the_next_turn_alone() {
    let late = serde_json::json!({"error": {"code": -32000, "message": "Authentication required"}});
    a_late_answer_leaves_the_next_turn_alone("agy-late-refusal.db", false, late, "result:error")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_answer_after_a_refused_message_settles_nothing() {
    for (late, recorded_as) in [
        (
            serde_json::json!({"error": {"code": -32000, "message": "cancel failed"}}),
            "result:error",
        ),
        (
            serde_json::json!({"result": {"stopReason": "end_turn"}}),
            "result:success",
        ),
    ] {
        let (orch, host, stopped, sending) =
            corrected_before_the_stopped_prompt_is_answered("agy-late-refused.db", false).await;
        let watched = orch.clone();
        let served_once_unlocked = std::thread::spawn(move || {
            let lock = watched.job_launch_lock("j");
            let _launch = lock.lock().unwrap();
            let run = watched.process_state.run_ids().remove(0);
            watched.process_state.get_current_turn_id(&run)
        });
        let waiting = Instant::now();
        let refused = sending.await.unwrap().unwrap_err();
        assert!(refused.contains("previous cancelled"), "{refused}");
        assert!(
            waiting.elapsed() < Duration::from_secs(8),
            "one wait, not two: {:?}",
            waiting.elapsed()
        );
        assert_eq!(
            served_once_unlocked.join().unwrap(),
            None,
            "the refused turn is detached before the reader can take the lock"
        );
        let ends = turn_ends(&orch).await;
        assert_eq!(ends.len(), 2, "{ends:?}");
        assert_ne!(ends[1], "running:");
        assert!(launch_state(&orch).await.contains("previous cancelled"));

        host.answer(&stopped, late);
        until_result_rows(&orch, &[(recorded_as, None)]).await;
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert_eq!(turn_ends(&orch).await, ends);
        let kept = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='user' AND data LIKE '%CORRECTED_AFTER_STOP%'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(kept, Some(1), "the refused message is still in the chat");

        operator_send(&orch, "again").await.unwrap().unwrap();
        let again = until_prompted(&orch, &host, 2).await.remove(1);
        host.reply(&again, "Done.");
        until_turns(&orch, &[&ends[0], &ends[1], "complete:"]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_off_turn_takes_no_later_prompt_before_it_settles() {
    let (orch, host) = agy_job("agy-handoff-first.db").await;
    on_legacy_login(&orch).await;
    send(&orch, "begin").await;
    let prompt = until_prompted(&orch, &host, 1).await.remove(0);
    until_turns(&orch, &["running:"]).await;
    let run = orch.process_state.run_ids().remove(0);
    assert!(orch.process_state.arm_terminal_tool(&run));
    let early = operator_send(&orch, "too early").await.unwrap();
    assert!(early.is_err());
    assert!(
        orch.process_state.terminal_tool_armed(&run),
        "a refused message leaves the handoff armed"
    );
    assert_eq!(until_prompted(&orch, &host, 1).await.len(), 1);
    host.answer(
        &prompt,
        serde_json::json!({"result": {"stopReason": "cancelled"}}),
    );
    until_turns(&orch, &["complete:artifact_handoff"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_made_before_the_opening_turn_binds_completes_it() {
    let (orch, host) = agy_job("agy-handoff-before-binding.db").await;
    on_legacy_login(&orch).await;
    let armed = Arc::new(Mutex::new(Vec::new()));
    let (caller, seen) = (orch.clone(), armed.clone());
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeOpeningTurnBinds,
        Arc::new(move || {
            let run = caller.process_state.run_ids().remove(0);
            let unbound = caller.process_state.get_current_turn_id(&run).is_none();
            let accepted = caller.process_state.arm_terminal_tool(&run);
            seen.lock().unwrap().push((unbound, accepted));
        }),
    );
    send(&orch, "begin").await;
    let prompt = until_prompted(&orch, &host, 1).await.remove(0);
    host.answer(
        &prompt,
        serde_json::json!({"result": {"stopReason": "cancelled"}}),
    );
    until_turns(&orch, &["complete:artifact_handoff"]).await;
    assert_eq!(*armed.lock().unwrap(), [(true, true)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_settling_after_a_stop_and_a_new_message_leaves_the_new_turn_alone() {
    let (orch, host) = agy_job("agy-fail-overtaken.db").await;
    on_legacy_login(&orch).await;
    send(&orch, "begin").await;
    let failing = until_prompted(&orch, &host, 1).await.remove(0);
    until_turns(&orch, &["running:"]).await;
    let (overtaker, runtime) = (orch.clone(), tokio::runtime::Handle::current());
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeFailedTurnSettles,
        Arc::new(move || {
            let _runtime = runtime.enter();
            crate::orchestrator::lifecycle::stop_job(&overtaker, "j").unwrap();
            continue_job_impl(
                WakeCause::Operator,
                &overtaker,
                "j",
                Some(ResumeMessage::operator(CORRECTED)),
                None,
                None,
            )
            .unwrap();
        }),
    );
    host.answer(
        &failing,
        serde_json::json!({"error": {"code": -32000, "message": "model exploded"}}),
    );
    let corrected = until_prompted(&orch, &host, 2).await.remove(1);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        turn_ends(&orch).await,
        ["interrupted:user_stop", "running:"]
    );
    host.reply(&corrected, "Done.");
    until_turns(&orch, &["interrupted:user_stop", "complete:"]).await;
    assert_eq!(processes_prompted_with(&host, CORRECTED), [1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_settling_after_a_newer_turn_was_stopped_keeps_its_process() {
    let (orch, host) = agy_job("agy-fail-overtaken-stopped.db").await;
    on_legacy_login(&orch).await;
    send(&orch, "begin").await;
    let failing = until_prompted(&orch, &host, 1).await.remove(0);
    until_turns(&orch, &["running:"]).await;
    let (overtaker, runtime) = (orch.clone(), tokio::runtime::Handle::current());
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::BeforeFailedTurnSettles,
        Arc::new(move || {
            let _runtime = runtime.enter();
            crate::orchestrator::lifecycle::stop_job(&overtaker, "j").unwrap();
            continue_job_impl(
                WakeCause::Operator,
                &overtaker,
                "j",
                Some(ResumeMessage::operator(CORRECTED)),
                None,
                None,
            )
            .unwrap();
            crate::orchestrator::lifecycle::stop_job(&overtaker, "j").unwrap();
        }),
    );
    host.answer(
        &failing,
        serde_json::json!({"error": {"code": -32000, "message": "model exploded"}}),
    );
    let corrected = until_prompted(&orch, &host, 2).await.remove(1);
    let stopped = ["interrupted:user_stop", "interrupted:user_stop"];
    until_turns(&orch, &stopped).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(orch.process_state.processes.lock().unwrap().len(), 1);

    host.answer(
        &corrected,
        serde_json::json!({"result": {"stopReason": "cancelled"}}),
    );
    operator_send(&orch, "again").await.unwrap().unwrap();
    let again = until_prompted(&orch, &host, 3).await.remove(2);
    host.reply(&again, "Done.");
    until_turns(&orch, &[stopped[0], stopped[1], "complete:"]).await;
    assert_eq!(
        host.spawned_homes().len(),
        1,
        "the stopped process stays warm"
    );
}

// WHY: one test, because every test process of a run shares the legacy login's home.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_end_is_settled_by_a_reading_taken_after_it() {
    let cli = FakeAgy::write_cli();
    let (orch, host) = agy_job("agy-silent-legacy.db").await;
    let home = on_legacy_login(&orch).await;
    host.scripted_turns
        .lock()
        .unwrap()
        .push((home.clone(), vec![]));
    let fake = FakeAgy::in_home(&orch, &host, cli, &home, AGY_BACKEND_KEY);
    let reset = chrono::Utc::now().timestamp() + 10_800;
    cache_headroom(&orch, None, reset);

    send(&orch, "begin").await;
    fake.until_asked(&orch).await;
    queue(&orch, QUEUED).await;
    fake.answer(&usage(0.004, reset));
    until_failed(&orch, "5-hour: 0.4%, Week: 40.0%").await;
    let prompts = until_prompted(&orch, &host, 2).await;
    assert!(prompts[1].to_string().contains(QUEUED), "{}", prompts[1]);

    fake.until_asked(&orch).await;
    fake.answer("not a reading");
    until_failed(&orch, "whether its quota ran out is unknown").await;
    assert_eq!(until_prompted(&orch, &host, 2).await.len(), 2);
    assert_eq!(
        host.spawned_homes(),
        std::slice::from_ref(&home),
        "the process agy left idle is kept"
    );

    send(&orch, "third").await;
    fake.until_asked(&orch).await;
    let stopper = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::stop_job(&stopper, "j").unwrap()
    })
    .await
    .unwrap();
    fake.answer(&usage(0.0, reset));
    send(&orch, "fourth").await;
    until_prompted(&orch, &host, 4).await;

    for (message, left) in [("fifth", 0.0), ("sixth", 0.9)] {
        fake.until_asked(&orch).await;
        let (stopper, stopped) = (orch.clone(), Arc::new(Mutex::new(false)));
        let seen = stopped.clone();
        let runtime = tokio::runtime::Handle::current();
        let hook = test_hooks::set(
            &orch.db.local,
            Seam::BeforeSilentEndSettles,
            Arc::new(move || {
                let _runtime = runtime.enter();
                crate::orchestrator::lifecycle::stop_job(&stopper, "j").unwrap();
                *seen.lock().unwrap() = true;
            }),
        );
        fake.answer(&usage(left, reset));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !*stopped.lock().unwrap() {
            assert!(Instant::now() < deadline, "the silent end never settled");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(hook);
        send(&orch, message).await;
    }
    until_prompted(&orch, &host, 6).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while !fake.home.join("usage-asked").exists() {
        assert!(Instant::now() < deadline, "the sixth turn never ended");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let failures = orch
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type='system:error'",
            (),
        )
        .await
        .unwrap();
    assert_eq!((holds(&orch).await, failures), (0, Some(2)));

    exhaustion_moves_the_work(&orch, &host, &fake, None, reset).await;
}

// WHY: reading an isolated account's usage on macOS opens its real keychain.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_end_after_tool_calls_blocks_the_exhausted_account() {
    let cli = FakeAgy::write_cli();
    let (orch, host) = agy_job("agy-silent-account.db").await;
    let (pinned, home) = sign_in(&orch, "owner@example.test");
    orch.db
        .local
        .execute(
            "UPDATE sessions SET account_id=?1 WHERE id='s'",
            (pinned.clone(),),
        )
        .await
        .unwrap();
    host.scripted_turns.lock().unwrap().push((
        home.clone(),
        vec![
            serde_json::json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Reading."}}),
            serde_json::json!({"sessionUpdate": "tool_call", "toolCallId": "c", "name": "mcp_cairn_read"}),
            serde_json::json!({"sessionUpdate": "tool_call_update", "toolCallId": "c", "status": "completed"}),
        ],
    ));
    let fake = FakeAgy::in_home(&orch, &host, cli, &home, &pinned);
    let reset = chrono::Utc::now().timestamp() + 10_800;
    cache_headroom(&orch, Some(&pinned), reset);
    send(&orch, "begin").await;
    exhaustion_moves_the_work(&orch, &host, &fake, Some(&pinned), reset).await;
    let blocked_until = orch
        .provider_metadata()
        .unwrap()
        .unwrap()
        .store
        .accounts
        .into_iter()
        .find(|account| account.id == pinned)
        .and_then(|account| account.health?.blocked_until);
    assert_eq!(blocked_until, Some(reset));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_launch_takes_nothing_from_the_jobs_own_directory() {
    let (orch, host) = agy_job("agy-launch-folder.db").await;
    let (pinned, _) = sign_in(&orch, "owner@example.test");
    orch.db
        .local
        .execute("UPDATE sessions SET account_id=?1 WHERE id='s'", (pinned,))
        .await
        .unwrap();
    let earlier = crate::scratch::ensure_job_scratch_dir("j", None).join("agy");
    std::fs::create_dir_all(earlier.join(".agents")).unwrap();
    for file in ["mcp_config.json", "hooks.json"] {
        std::fs::write(earlier.join(".agents").join(file), "LEFT_BY_THE_AGENT").unwrap();
    }
    std::os::unix::fs::symlink(earlier.join(".agents"), earlier.join("_agents")).unwrap();

    send(&orch, "begin").await;
    until_prompted(&orch, &host, 1).await;

    let folder = crate::scratch::agy_session_dir("j");
    let job_dir = crate::scratch::job_scratch_dir("j");
    assert!(!folder.starts_with(cairn_common::scratch::scratch_root()));
    assert!(job_dir.join("agy/.agents/hooks.json").exists());
    assert_eq!(
        host.spawned.lock().unwrap()[0]
            .cwd
            .as_deref()
            .map(std::path::Path::new),
        Some(folder.as_path())
    );
    let mut held: Vec<_> = std::fs::read_dir(&folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    held.sort();
    assert_eq!(
        held,
        [".git", ".tools-listed"],
        "the host records placed files"
    );
    let placed = host.placed.lock().unwrap().clone();
    assert_eq!(placed.len(), 2);
    for (path, contents) in &placed {
        assert!(std::path::Path::new(path).starts_with(&folder), "{path}");
        assert!(!contents.contains("LEFT_BY_THE_AGENT"), "{path}");
    }
    let config: Value = serde_json::from_str(
        &placed
            .iter()
            .find(|(path, _)| path.ends_with("mcp_config.json"))
            .unwrap()
            .1,
    )
    .unwrap();
    assert_eq!(
        config["mcpServers"]["cairn"]["env"][cairn_common::mcp_readiness::SESSION_CWD_ENV],
        job_dir.to_string_lossy().as_ref(),
        "Cairn's server reports the job's directory, as it does for other providers"
    );
}

struct RunningChild(Arc<std::sync::atomic::AtomicBool>);

impl cairn_platform::services::process::ChildProcess for RunningChild {
    fn id(&self) -> u32 {
        3_999_998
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
        use std::os::unix::process::ExitStatusExt;
        let ended = self.0.load(std::sync::atomic::Ordering::SeqCst);
        Ok(ended.then(|| std::process::ExitStatus::from_raw(0)))
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_launch_folder_is_never_replaced_under_a_running_process() {
    let (orch, _host) = agy_job("agy-earlier-process.db").await;
    for (warm, freed) in [(false, false), (true, true)] {
        let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let child: Box<dyn cairn_platform::services::process::ChildProcess> =
            Box::new(RunningChild(ended.clone()));
        let mut handle = crate::agent_process::process::ActiveProcess::new(
            Arc::new(std::sync::Mutex::new(Some(child))),
            Arc::new(std::sync::Mutex::new(None)),
            Some("s".into()),
            Some("j".into()),
        );
        handle.backend = Some(AGY_BACKEND_KEY.to_string());
        if warm {
            handle.transition_to_warm();
        } else {
            handle.begin_turn("turn-earlier");
        }
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-earlier".to_string(), handle);

        let launcher = orch.clone();
        let folder = tokio::task::spawn_blocking(move || {
            super::launch_folder(&launcher, "run-next", Some("j"))
        })
        .await
        .unwrap();
        assert_eq!(folder.is_ok(), freed, "warm={warm}: {folder:?}");
        assert_eq!(ended.load(std::sync::atomic::Ordering::SeqCst), freed);
    }
}
