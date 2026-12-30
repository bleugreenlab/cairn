use cairn_attention::wakes::provider_limits::{
    load_active_provider_limit_holds, ProviderLimitHold, SUPPLY_RECHECK_SECS,
};
use cairn_core::credentials::{AccountBlock, ApiProvider, ProviderAuth};
use cairn_core::internal::backends::claude::*;
use cairn_core::internal::orchestrator::wakes::resolve_provider_limit_hold;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

struct Fixture {
    orch: Orchestrator,
    db: Arc<LocalDb>,
    refused: String,
    other: String,
    now: i64,
}

async fn fixture(name: &str) -> Fixture {
    fixture_with(name, None).await
}

async fn fixture_with(name: &str, api_key: Option<&str>) -> Fixture {
    use cairn_core_base::identity::CredentialStoreExt;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('a','p','i','running','builder','builder','session','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session','a','claude','native','open',1,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run','p','i','a','session','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('turn','session','run','a',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id='turn' WHERE id='a';",
        )
        .await
        .unwrap();
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(cairn_core_base::db::DbState::new(
        db.clone(),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search.db")).unwrap(),
        ),
    ));
    let store = cairn_core::credentials::CredentialStore::from_user_identity(
        &cairn_core_base::identity::UserIdentity {
            user_id: "u".to_string(),
            email: "u@example.com".to_string(),
            name: "U".to_string(),
            claude_auth: api_key
                .map(|key| cairn_core::credentials::ClaudeAuth::ApiKey(key.to_string())),
            codex_auth: None,
            github_token: None,
        },
    );
    let orch = Orchestrator::builder(
        state,
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .credential_store(Some(store))
    .build();
    let [refused, other] = ["Work Max", "Personal Max"].map(|label| {
        orch.add_account(
            ApiProvider::Anthropic,
            label.to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id
    });
    db.execute(
        "UPDATE sessions SET account_id=?1 WHERE id='session'",
        params![refused.as_str()],
    )
    .await
    .unwrap();
    Fixture {
        orch,
        db,
        refused,
        other,
        now: chrono::Utc::now().timestamp(),
    }
}

const HOUR: i64 = 60 * 60;

async fn limit_both(f: &Fixture) -> ProviderLimitHold {
    f.orch
        .record_account_health(
            &f.other,
            Vec::new(),
            Some(AccountBlock::Declared(f.now + HOUR)),
        )
        .unwrap();
    let runtime = claude_runtime(
        &f.orch,
        &f.orch.services.emitter,
        "run",
        Some("session".into()),
        f.db.clone(),
    );
    dispatch_claude_result(
        runtime.host.as_ref(),
        true,
        &serde_json::json!({"type":"result","is_error":true,"api_error_status":429,
                                "result":"You've hit your session limit"}),
        ClaudeResultContext {
            blocking_reset: Some(f.now + 2 * HOUR),
            ..Default::default()
        },
        f.now,
    );
    let mut holds = load_active_provider_limit_holds(&f.db).await.unwrap();
    assert_eq!(holds.len(), 1, "the refusal arms one hold");
    holds.remove(0)
}

fn blocked_until(f: &Fixture, account: &str) -> Option<i64> {
    f.orch
        .get_credential_store()
        .unwrap()
        .accounts
        .into_iter()
        .find(|candidate| candidate.id == account)
        .and_then(|candidate| candidate.health)
        .and_then(|health| health.blocked_until)
}

async fn pinned(f: &Fixture) -> Option<String> {
    cairn_core::sessions::queries::get(&f.db, "session")
        .await
        .unwrap()
        .account_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_accounts_limited_waits_for_the_earliest_reset_and_reselects() {
    let f = fixture("earliest-reset").await;
    let hold = limit_both(&f).await;
    assert_eq!(hold.retry_not_before, Some(f.now + HOUR));
    assert_eq!(hold.boundary_account_id.as_deref(), Some(f.other.as_str()));
    assert_eq!(hold.boundary_source, "rate_limit_event");
    assert_eq!(hold.account_id.as_deref(), Some(f.refused.as_str()));
    let due = hold.next_due_at().unwrap();
    assert!((f.now + HOUR..=f.now + HOUR + 120).contains(&due), "{due}");
    assert_eq!(blocked_until(&f, &f.refused), Some(f.now + 2 * HOUR));
    assert_eq!(pinned(&f).await.as_deref(), Some(f.refused.as_str()));

    f.orch
        .record_account_health(&f.other, Vec::new(), None)
        .unwrap();
    let _ = resolve_provider_limit_hold(&f.orch, &hold, due).await;
    assert_eq!(
            f.db.query_opt_i64(
                "SELECT COUNT(*) FROM turns WHERE predecessor_id='turn' AND start_reason='wait_resolved'",
                (),
            )
            .await
            .unwrap(),
            Some(1),
            "the due hold claimed its successor"
        );
    assert_eq!(pinned(&f).await.as_deref(), Some(f.other.as_str()));
    assert_eq!(
        blocked_until(&f, &f.refused),
        Some(f.now + 2 * HOUR),
        "the refused account keeps its own reset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explicit_pin_waits_on_its_own_reset() {
    let f = fixture("explicit-own-reset").await;
    f.orch
        .set_project_overrides(
            "p",
            Some(cairn_core::credentials::AccountOverrides {
                anthropic_account_id: Some(f.refused.clone()),
                ..Default::default()
            }),
        )
        .unwrap();
    let hold = limit_both(&f).await;
    assert_eq!(hold.retry_not_before, Some(f.now + 2 * HOUR));
    assert_eq!(hold.boundary_account_id, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limit_hold_is_live_state_and_writes_no_transcript_row() {
    use cairn_models::types::pool::{JobProviderHold, ProviderHold, ProviderHoldReason};
    let f = fixture("hold-is-state").await;
    f.orch
        .set_project_overrides(
            "p",
            Some(cairn_core::credentials::AccountOverrides {
                anthropic_account_id: Some(f.refused.clone()),
                ..Default::default()
            }),
        )
        .unwrap();
    limit_both(&f).await;
    let reset = f.now + 2 * HOUR;

    assert_eq!(
        f.db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id='run' AND event_type='system:message'",
            (),
        )
        .await
        .unwrap(),
        Some(0),
        "arming writes no notice"
    );
    assert_eq!(
        f.orch.job_provider_hold("a").await,
        Some(JobProviderHold {
            backend: "claude".to_string(),
            reason: ProviderHoldReason::UsageLimit,
            resumes_at: Some(reset),
            rechecks_at: None,
            account_label: Some("Work Max".to_string()),
            account_hold: None,
        })
    );
    assert_eq!(
        f.orch
            .provider_usage_pool_with_holds("claude", None)
            .await
            .provider_holds,
        vec![ProviderHold {
            reason: ProviderHoldReason::UsageLimit,
            jobs: 1,
            resumes_at: Some(reset),
        }],
        "a hold on an account counts on the provider's lane"
    );

    cairn_attention::wakes::provider_limits::cancel_provider_limit_holds_for_job(&f.db, "a")
        .await
        .unwrap();
    assert_eq!(f.orch.job_provider_hold("a").await, None);
}

async fn successors(f: &Fixture) -> Option<i64> {
    f.db.query_opt_i64(
        "SELECT COUNT(*) FROM turns WHERE predecessor_id='turn' AND start_reason='wait_resolved'",
        (),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_healthy_pin_launches_though_the_policy_names_an_unavailable_account() {
    let f = fixture("healthy-pin-launches").await;
    let hold = limit_both(&f).await;
    f.orch
        .set_project_overrides(
            "p",
            Some(cairn_core::credentials::AccountOverrides {
                anthropic_account_id: Some(f.other.clone()),
                ..Default::default()
            }),
        )
        .unwrap();
    f.orch
        .record_account_health(
            &f.other,
            Vec::new(),
            Some(AccountBlock::Declared(f.now + 3 * HOUR)),
        )
        .unwrap();
    f.orch
        .record_account_health(&f.refused, Vec::new(), None)
        .unwrap();

    let _ = resolve_provider_limit_hold(&f.orch, &hold, hold.next_due_at().unwrap()).await;
    assert_eq!(successors(&f).await, Some(1), "the healthy pin launches");
    assert_eq!(pinned(&f).await.as_deref(), Some(f.refused.as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_api_key_fallback_launches_under_automatic() {
    let f = fixture_with("api-key-fallback-launches", Some("test-key")).await;
    let hold = limit_both(&f).await;
    f.orch
        .record_account_health(
            &f.other,
            Vec::new(),
            Some(AccountBlock::Declared(f.now + 3 * HOUR)),
        )
        .unwrap();

    let _ = resolve_provider_limit_hold(&f.orch, &hold, hold.next_due_at().unwrap()).await;
    assert_eq!(
        successors(&f).await,
        Some(1),
        "the API-key fallback launches"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_boundary_rearms_instead_of_burning_launch_attempts() {
    let f = fixture("stale-boundary").await;
    let hold = limit_both(&f).await;
    f.orch
        .record_account_health(
            &f.other,
            Vec::new(),
            Some(AccountBlock::Declared(f.now + 3 * HOUR)),
        )
        .unwrap();
    let due = hold.next_due_at().unwrap();
    assert!(!resolve_provider_limit_hold(&f.orch, &hold, due)
        .await
        .unwrap());

    let rearmed = load_active_provider_limit_holds(&f.db)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(rearmed.id, hold.id);
    assert_eq!(rearmed.retry_not_before, Some(f.now + 2 * HOUR));
    assert_eq!(rearmed.boundary_account_id, None);
    assert_eq!(rearmed.launch_attempts, 0);
    assert_eq!(
        f.db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id='a'", ())
            .await
            .unwrap(),
        Some(1),
        "nothing was claimed"
    );

    for account in [&f.refused, &f.other] {
        f.orch
            .record_account_health(
                account,
                Vec::new(),
                Some(AccountBlock::Reprobe(f.now + 4 * HOUR)),
            )
            .unwrap();
    }
    let due = rearmed.next_due_at().unwrap();
    assert!(!resolve_provider_limit_hold(&f.orch, &rearmed, due)
        .await
        .unwrap());
    let timerless = load_active_provider_limit_holds(&f.db)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(timerless.retry_not_before, None);
    assert_eq!(
        timerless.next_due_at(),
        Some(timerless.updated_at + SUPPLY_RECHECK_SECS)
    );
    assert_eq!(timerless.launch_attempts, 0);
}
