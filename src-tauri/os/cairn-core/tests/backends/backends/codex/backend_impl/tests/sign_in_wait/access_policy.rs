use super::*;
use cairn_core::credentials::{ApiProvider, ProviderAuth};

struct Keyed {
    orch: Orchestrator,
    scripted: Arc<ScriptedAppServer>,
    secrets: Arc<LockableSecrets>,
    account: String,
    auth: CodexAuth<SecretRef>,
}

async fn keyed() -> Keyed {
    let (seeded, _, scripted) = pooled_fixture().await;
    let secrets = Arc::new(LockableSecrets {
        inner: cairn_models::subscription::ModelHost::account_secrets(&seeded).unwrap(),
        reads: Mutex::new(Reads::Open),
        prompts: Default::default(),
    });
    let orch = restarted(&seeded, secrets.clone());
    orch.edit_provider_metadata(|metadata| {
        metadata.accounts.clear();
        Ok(((), true))
    })
    .unwrap();
    let account = orch
        .add_account(
            ApiProvider::OpenAI,
            "Key".into(),
            ProviderAuth::ApiKey {
                value: "sk-policy".into(),
            },
            None,
        )
        .unwrap()
        .id;
    orch.db
        .local
        .execute_script(
            "UPDATE sessions SET account_id = NULL WHERE id = 'session-pool';
             UPDATE jobs SET model = 'gpt-5.4' WHERE id = 'job-pool';",
        )
        .await
        .unwrap();
    let auth = orch.get_identity().unwrap().codex_auth.unwrap();
    assert!(matches!(auth, CodexAuth::ApiKey(_)));
    Keyed {
        orch,
        scripted,
        secrets,
        account,
        auth,
    }
}

async fn acquire_as_the_store_closes(keyed: &Keyed, access: CredentialAccess) -> LoginError {
    let (orch, auth, secrets) = (
        keyed.orch.clone(),
        keyed.auth.clone(),
        keyed.secrets.clone(),
    );
    secrets.set(Reads::Open);
    tokio::task::spawn_blocking(move || {
        BEFORE_ACQUIRE_SHARD.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || secrets.set(Reads::Locked)));
        });
        acquire_shard(&orch, &auth, None, access)
            .err()
            .expect("the server needs a key it can no longer read")
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_closes_after_placement_read_the_key_prompts_only_for_a_person() {
    let keyed = keyed().await;
    let error = acquire_as_the_store_closes(&keyed, CredentialAccess::NoPrompt).await;
    assert!(matches!(error, LoginError::Unavailable(_)), "{error:?}");
    assert_eq!(keyed.secrets.prompts(), 0);

    let error = acquire_as_the_store_closes(&keyed, CredentialAccess::PromptAllowed).await;
    assert!(matches!(error, LoginError::Unavailable(_)), "{error:?}");
    assert!(keyed.secrets.prompts() > 0);
    assert_eq!(keyed.scripted.servers_started(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn placement_names_the_account_whose_key_it_could_not_read() {
    let keyed = keyed().await;
    keyed.secrets.set(Reads::Locked);
    let refusal = CodexBackend
        .ordinary_placement(&keyed.orch, None, CredentialAccess::NoPrompt)
        .unwrap_err();
    assert!(matches!(refusal.error, LoginError::Unavailable(_)));
    assert_eq!(refusal.account_id.as_deref(), Some(keyed.account.as_str()));
    assert_eq!(keyed.secrets.prompts(), 0);

    keyed
        .orch
        .edit_provider_metadata(|metadata| {
            metadata.accounts.clear();
            Ok(((), true))
        })
        .unwrap();
    let identity = cairn_core_base::identity::RuntimeIdentity {
        user_id: "user".into(),
        email: String::new(),
        name: String::new(),
        claude_auth: None,
        codex_auth: Some(keyed.auth.clone()),
        github_token: None,
    };
    let placement = CodexBackend
        .ordinary_placement(&keyed.orch, Some(&identity), CredentialAccess::NoPrompt)
        .unwrap()
        .unwrap();
    assert_eq!(placement.pool_ineligible_reason, Some("unknown_auth"));
}

async fn own_by_execution(orch: &Orchestrator) {
    let recipe = serde_json::json!({
        "recipe": {"id": "pool", "name": "Pool", "trigger": "manual", "edges": [],
            "nodes": [{"id": "builder", "name": "Builder", "nodeType": "agent",
                "position": {"x": 0, "y": 0}}]},
        "agents": {}, "skills": {}, "tools": {},
        "triggerContext": {"projectId": "project-pool", "issueId": "issue-pool", "triggerType": "manual"},
        "createdAt": 0
    });
    orch.db
        .local
        .execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
             VALUES ('exec-pool', 'pool', 'issue-pool', 'project-pool', 'running', 1, 1, ?1)",
            (recipe.to_string(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET execution_id='exec-pool', recipe_node_id='builder' WHERE id='job-pool'",
            (),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_launch_keeps_its_api_key_when_another_becomes_preferred() {
    for (case, prompt_allowed) in [
        ("waited", false),
        ("missing slot", false),
        ("fresh", false),
        ("removed", false),
        ("removed", true),
    ] {
        let mut keyed = keyed().await;
        let preferred = keyed
            .orch
            .add_account(
                ApiProvider::OpenAI,
                "Preferred".into(),
                ProviderAuth::ApiKey {
                    value: "sk-preferred".into(),
                },
                None,
            )
            .unwrap()
            .id;
        keyed
            .orch
            .edit_provider_metadata(|metadata| {
                for account in &mut metadata.accounts {
                    account.sort_order = if account.id == preferred { 0 } else { 9 };
                }
                if case == "removed" {
                    metadata.accounts.retain(|account| account.id == preferred);
                }
                Ok(((), true))
            })
            .unwrap();
        keyed.orch = restarted(&keyed.orch, keyed.secrets.clone());
        own_by_execution(&keyed.orch).await;
        let (lease, mut snapshot) = leased_launch(&keyed.orch, None).await;
        snapshot.credential_prompt_allowed = prompt_allowed;
        snapshot.provider_account_id = None;
        snapshot.login_account_id = (case != "fresh").then(|| keyed.account.clone());
        if case == "missing slot" {
            let locator = cairn_core::credentials::provider_locator(&keyed.account).unwrap();
            let held = keyed.secrets.inner.lookup(&locator).unwrap().unwrap();
            assert!(keyed
                .secrets
                .remove_if(&locator, &Expected::from(&held))
                .unwrap());
        } else {
            keyed.secrets.set(Reads::Locked);
        }
        let orch = keyed.orch.clone();
        let refused = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::start_leased_for_test(&orch, lease, snapshot, None)
        })
        .await
        .unwrap()
        .unwrap_err();
        let hold = active_supply_hold(&keyed.orch.db.local, "job-pool")
            .await
            .unwrap();
        assert!(
            !refused.contains("no longer configured"),
            "{case}: {refused}"
        );
        let chosen = match case {
            "fresh" | "removed" => &preferred,
            _ => &keyed.account,
        };
        assert_eq!(
            hold.unwrap().login_account_id.as_ref(),
            Some(chosen),
            "{case}"
        );
        assert_eq!(keyed.secrets.prompts() > 0, prompt_allowed, "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_delivery_says_it_waits_only_when_its_hold_came_back() {
    use cairn_attention::wakes::provider_limits::{
        SIGN_INS_UNAVAILABLE, SIGN_INS_UNAVAILABLE_SUPERSEDED, SIGN_INS_UNAVAILABLE_UNHELD,
    };
    for (case, told, hold_state, turn, errors) in [
        ("restored", SIGN_INS_UNAVAILABLE, "active", "cancelled", 0),
        (
            "superseded",
            SIGN_INS_UNAVAILABLE_SUPERSEDED,
            "resolved",
            "pending",
            0,
        ),
        ("lost", SIGN_INS_UNAVAILABLE_UNHELD, "resolved", "failed", 1),
    ] {
        let keyed = keyed().await;
        let (mut lease, mut snapshot) = leased_launch(&keyed.orch, None).await;
        own_by_execution(&keyed.orch).await;
        let db = keyed.orch.db.local.clone();
        db.execute_script(
            "UPDATE runtime_admission_requests SET lease_owner='promoter' WHERE request_id='req-pool';
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
               VALUES('held-turn','session-pool',NULL,'job-pool',0,'yielded','provider_limit','initial',1,1);
             UPDATE turns SET predecessor_id='held-turn',start_reason='wait_resolved',started_at=NULL WHERE id='turn-pool';
             INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,kind,backend,boundary_source,state,created_at,updated_at,resolved_at)
               VALUES('limited','job-pool','run-pool','held-turn','yield','codex','rate_limit_event','resolved',1,1,1);",
        )
        .await
        .unwrap();
        db.execute_script(match case {
            "superseded" => {
                "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES('newer','session-pool','job-pool',2,'pending','user',2,2);
                 UPDATE jobs SET current_turn_id='newer' WHERE id='job-pool';"
            }
            "lost" => "UPDATE turns SET state='complete',yield_reason=NULL WHERE id='held-turn';",
            _ => "SELECT 1;",
        })
        .await
        .unwrap();
        lease.lease_owner = Some("promoter".into());
        snapshot.credential_prompt_allowed = false;
        snapshot.provider_account_id = None;
        keyed.secrets.set(Reads::Locked);
        let orch = keyed.orch.clone();
        let refused = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::start_leased_for_test(&orch, lease, snapshot, None)
        })
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(refused, told, "{case}");
        let text = |sql: &'static str| {
            let db = db.clone();
            async move { db.query_opt_text(sql, ()).await.unwrap().unwrap() }
        };
        assert_eq!(
            text("SELECT state FROM provider_limit_holds WHERE id='limited'").await,
            hold_state,
            "{case}"
        );
        assert_eq!(
            text("SELECT state FROM turns WHERE id='turn-pool'").await,
            turn,
            "{case}"
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT count(*) FROM events WHERE run_id='run-pool' AND event_type='system:error'",
                ()
            )
            .await
            .unwrap(),
            Some(errors),
            "{case}"
        );
        assert_eq!(
            db.query_opt_i64("SELECT count(*) FROM provider_limit_holds", ())
                .await
                .unwrap(),
            Some(1),
            "{case}: no second hold is armed"
        );
        if case == "lost" {
            assert_eq!(
                text("SELECT failure_reason FROM turns WHERE id='turn-pool'").await,
                told
            );
            assert_eq!(
                text("SELECT status || ':' || exit_reason FROM runs WHERE id='run-pool'").await,
                "crashed:session_start_failed"
            );
        }
        assert_eq!(keyed.secrets.prompts(), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_automatic_launch_refused_at_placement_rests_on_its_sign_in() {
    let keyed = keyed().await;
    let (mut lease, mut snapshot) = leased_launch(&keyed.orch, None).await;
    own_by_execution(&keyed.orch).await;
    keyed
        .orch
        .db
        .local
        .execute(
            "UPDATE runtime_admission_requests SET lease_owner='promoter' WHERE request_id='req-pool'",
            (),
        )
        .await
        .unwrap();
    lease.lease_owner = Some("promoter".into());
    snapshot.credential_prompt_allowed = false;
    snapshot.provider_account_id = None;
    keyed.secrets.set(Reads::Locked);
    let orch = keyed.orch.clone();
    let refused = tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::start_leased_for_test(&orch, lease, snapshot, None)
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        refused,
        cairn_attention::wakes::provider_limits::SIGN_INS_UNAVAILABLE
    );

    let hold = active_supply_hold(&keyed.orch.db.local, "job-pool")
        .await
        .unwrap()
        .expect("the launch rests on a hold");
    assert!(hold.waits_for_sign_ins());
    assert_eq!(hold.kind, HoldKind::Launch);
    assert_eq!(hold.launch_attempts, 0);
    assert_eq!(
        hold.login_account_id.as_deref(),
        Some(keyed.account.as_str())
    );
    assert_eq!(keyed.secrets.prompts(), 0);
    assert_eq!(keyed.scripted.servers_started(), 0);
    assert_eq!(
        admission_row(&keyed.orch).await.0,
        "failed",
        "its lease is closed, not readmitted onto the dedicated lane"
    );
}
