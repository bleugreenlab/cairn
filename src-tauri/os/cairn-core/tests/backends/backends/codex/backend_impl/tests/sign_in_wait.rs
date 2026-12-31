use super::*;
use cairn_attention::wakes::provider_limits::{active_supply_hold, HoldKind, ProviderLimitHold};
use cairn_core::credentials::{
    AccountSecrets, AccountSlotSnapshot, CredentialAccess, Expected, Locator, LoginError,
    Provenance, SlotMeta, SlotValue, StoreError, Unavailable,
};
use cairn_core::internal::orchestrator::lifecycle::{
    stop_job, CODEX_POOLED_RESUME_DEFERRED_EXIT_REASON,
};
use cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change;
use std::time::Duration;

mod access_policy;
mod interrupted;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reads {
    Open,
    Locked,
    LockedAfterTheProbe,
}

struct LockableSecrets {
    inner: Arc<dyn AccountSecrets>,
    reads: Mutex<Reads>,
    prompts: std::sync::atomic::AtomicUsize,
}

impl LockableSecrets {
    fn prompts(&self) -> usize {
        self.prompts.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn set(&self, reads: Reads) {
        *self.reads.lock().unwrap() = reads;
    }
}

impl AccountSecrets for LockableSecrets {
    fn open_without_prompting(&self) -> Result<(), Unavailable> {
        Ok(())
    }

    fn resolve(
        &self,
        slot: &SecretRef,
        field: &str,
        provider: &str,
        account_id: &str,
        purpose: &str,
    ) -> Result<Option<cairn_common::security::BrokeredSecret>, Unavailable> {
        Ok(self
            .read_slot(slot, &[field], provider, account_id, purpose)?
            .and_then(|(_, mut values)| values.remove(field)))
    }

    fn put(
        &self,
        provider: &str,
        locator: Locator,
        label: String,
        value: SlotValue,
        provenance: Provenance,
    ) -> Result<SlotMeta, StoreError> {
        self.inner.put(provider, locator, label, value, provenance)
    }

    fn read_slot(
        &self,
        slot: &SecretRef,
        fields: &[&str],
        provider: &str,
        account_id: &str,
        purpose: &str,
    ) -> Result<Option<AccountSlotSnapshot>, Unavailable> {
        self.read_slot_with_access(
            slot,
            fields,
            provider,
            account_id,
            purpose,
            CredentialAccess::PromptAllowed,
        )
    }

    fn read_slot_with_access(
        &self,
        slot: &SecretRef,
        fields: &[&str],
        provider: &str,
        account_id: &str,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<Option<AccountSlotSnapshot>, Unavailable> {
        let probing = purpose == "sign-in availability";
        match *self.reads.lock().unwrap() {
            Reads::Open => {}
            Reads::LockedAfterTheProbe if probing => {}
            _ => {
                if access == CredentialAccess::PromptAllowed {
                    self.prompts
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                return Err(Unavailable::new("the test store is locked"));
            }
        }
        self.inner
            .read_slot_with_access(slot, fields, provider, account_id, purpose, access)
    }

    fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
        self.inner.lookup(locator)
    }

    fn ready_to_replace(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError> {
        self.inner.ready_to_replace(locator, expected)
    }

    fn put_if(
        &self,
        provider: &str,
        locator: Locator,
        label: String,
        value: SlotValue,
        provenance: Provenance,
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError> {
        self.inner
            .put_if(provider, locator, label, value, provenance, expected)
    }

    fn remove_if(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError> {
        self.inner.remove_if(locator, expected)
    }
}

fn restarted(orch: &Orchestrator, secrets: Arc<LockableSecrets>) -> Orchestrator {
    let mut next = OrchestratorBuilder::new(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        orch.config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_secrets(secrets)
    .subscriptions(Arc::new(RenewingCodex::default()))
    .build();
    next.turn_end_tails.set_inline(true);
    next.set_models_runtime_for_test(orch.models_runtime().clone());
    next.run_bearers.mark_callback_socket_live();
    next.mark_startup_recovery_ready();
    next
}

struct Waiting {
    orch: Orchestrator,
    scripted: Arc<ScriptedAppServer>,
    secrets: Arc<LockableSecrets>,
    accounts: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lost {
    Idle,
    MidTurn,
    MidToolCall,
}

fn accounts_file(orch: &Orchestrator) -> std::path::PathBuf {
    orch.config_dir.join("provider-accounts.yaml")
}

impl Waiting {
    async fn attached(lost: Lost) -> Self {
        let (seeded, _, scripted) = pooled_fixture().await;
        let secrets = Arc::new(LockableSecrets {
            inner: cairn_models::subscription::ModelHost::account_secrets(&seeded).unwrap(),
            reads: Mutex::new(Reads::Open),
            prompts: Default::default(),
        });
        let orch = restarted(&seeded, secrets.clone());
        orch.db
            .local
            .execute("UPDATE jobs SET model='gpt-5.4' WHERE id='job-pool'", ())
            .await
            .unwrap();
        start_pooled(
            &orch,
            cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
        )
        .await;
        match lost {
            Lost::Idle => {
                make_idle(&orch).await;
                orch.db
                    .local
                    .execute(
                        "UPDATE turns SET state='complete', ended_at=2 WHERE id='turn-pool'",
                        (),
                    )
                    .await
                    .unwrap();
            }
            Lost::MidTurn | Lost::MidToolCall => orch
                .process_state
                .set_current_turn_id("run-pool", Some("turn-pool")),
        }
        if lost == Lost::MidToolCall {
            let call = serde_json::json!({
                "eventType": "assistant",
                "isError": false,
                "toolUses": [{"id": "call-1", "name": "mcp__cairn__write", "input": {}}],
            });
            orch.db
                .local
                .execute(
                    "INSERT INTO events(id, run_id, session_id, turn_id, sequence, event_type, data, timestamp, created_at)
                     VALUES ('open-call', 'run-pool', 'session-pool', 'turn-pool', 900, 'assistant', ?1, 1, 1)",
                    (call.to_string(),),
                )
                .await
                .unwrap();
        }
        let accounts = std::fs::read(accounts_file(&orch)).unwrap();
        Self {
            orch,
            scripted,
            secrets,
            accounts,
        }
    }

    async fn after_losing(lost: Lost, accounts_too: bool) -> Self {
        let waiting = Self::attached(lost).await;
        waiting.secrets.set(Reads::Locked);
        if accounts_too {
            std::fs::write(accounts_file(&waiting.orch), "damaged").unwrap();
            assert!(waiting.orch.provider_metadata().is_err());
        }
        waiting.scripted.streams.lock().unwrap().clear();
        waiting
            .until("the lost run ends", |waiting| async move {
                waiting
                    .text("SELECT exit_reason FROM runs WHERE id='run-pool' AND status='exited'")
                    .await
                    .as_deref()
                    == Some(CODEX_POOLED_RESUME_DEFERRED_EXIT_REASON)
            })
            .await;
        waiting
    }

    async fn until<'a, F, Fut>(&'a self, what: &str, done: F)
    where
        F: Fn(&'a Self) -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !done(self).await {
            assert!(
                std::time::Instant::now() < deadline,
                "{what}: turns {:?}, hold {:?}",
                self.turns().await,
                self.hold().await
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn text(&self, sql: &'static str) -> Option<String> {
        self.orch.db.local.query_opt_text(sql, ()).await.unwrap()
    }

    async fn hold(&self) -> Option<ProviderLimitHold> {
        active_supply_hold(&self.orch.db.local, "job-pool")
            .await
            .unwrap()
    }

    async fn turns(&self) -> Vec<String> {
        self.orch
            .db
            .local
            .query_all(
                "SELECT state || ':' || COALESCE(end_reason, '') || ':' || COALESCE(failure_reason, '')
                   FROM turns WHERE job_id='job-pool' ORDER BY created_at, rowid",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap()
    }

    async fn release_at(&self, later: i64) -> usize {
        release_holds_on_supply_change(&self.orch, chrono::Utc::now().timestamp() + later).await
    }

    fn readable(&self) {
        self.secrets.set(Reads::Open);
        std::fs::write(accounts_file(&self.orch), &self.accounts).unwrap();
        assert!(self.orch.provider_metadata().is_ok());
    }

    fn sent_since_loss(&self, method: &str) -> Vec<serde_json::Value> {
        (1..self.scripted.servers_started())
            .flat_map(|server| self.scripted.sent_to(server))
            .filter(|request| request["method"] == method)
            .collect()
    }

    async fn resumed_once(&self) {
        self.until("one successor turn runs", |waiting| async move {
            !waiting.sent_since_loss("turn/start").is_empty()
                && waiting
                    .turns()
                    .await
                    .last()
                    .is_some_and(|turn| turn.starts_with("running"))
        })
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(self.release_at(3600).await, 0, "nothing is left to release");
        assert_eq!(self.sent_since_loss("turn/start").len(), 1, "one turn");
        let resumes = self.sent_since_loss("thread/resume");
        assert!(!resumes.is_empty());
        assert!(resumes
            .iter()
            .all(|request| request["params"]["threadId"] == "thread-fresh"));
        assert!(self.sent_since_loss("thread/start").is_empty());
        assert_eq!(
            self.text("SELECT current_session_id FROM jobs WHERE id='job-pool'")
                .await
                .as_deref(),
            Some("session-pool")
        );
        assert!(self.hold().await.is_none());
    }

    async fn say_in_chat(&self, text: &'static str) {
        let orch = self.orch.clone();
        let launched = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::continue_job_impl(
                cairn_core::execution::jobs::WakeCause::Operator,
                &orch,
                "job-pool",
                Some(cairn_core::execution::jobs::ResumeMessage::operator(text)),
                None,
                None,
            )
            .map(|_| ())
        })
        .await
        .unwrap();
        self.waits_again().await;
        let kept = self.hold().await.unwrap().resume_json.unwrap_or_default();
        assert!(kept.contains(text), "{launched:?}: {kept}");
    }

    async fn queue(&self, text: &'static str) {
        self.orch
            .db
            .local
            .execute(
                "INSERT INTO queued_messages(id, job_id, content, delivery, created_at, operator_author_provenance)
                 VALUES('queued-wait', 'job-pool', ?1, 'queue', 3,
                        json_object('kind','operator','principal',json_object('kind','machine','device_id','fixture')))",
                (text,),
            )
            .await
            .unwrap();
        let orch = self.orch.clone();
        let _ = tokio::task::spawn_blocking(move || {
            cairn_core::messages::delivery::flush_pending_directs_on_idle(&orch, "run-pool")
        })
        .await
        .unwrap();
        self.waits_again().await;
    }

    async fn waits_again(&self) {
        self.until("the session waits again", |waiting| async move {
            let launching = waiting
                .turns()
                .await
                .last()
                .is_some_and(|turn| turn.starts_with("pending") || turn.starts_with("running"));
            !launching
                && waiting
                    .hold()
                    .await
                    .is_some_and(|hold| hold.waits_for_sign_ins())
        })
        .await;
    }

    fn heard(&self, text: &str) -> usize {
        self.sent_since_loss("turn/start")
            .iter()
            .map(|request| request["params"]["input"].to_string().matches(text).count())
            .sum()
    }

    async fn assert_told_to_wait(&self) {
        let hold = self.hold().await.expect("the session rests on a hold");
        assert_eq!(hold.kind, HoldKind::Resume);
        assert_eq!(hold.turn_id.as_deref(), Some("turn-pool"));
        assert_eq!(hold.resume_gate, None);
        assert!(hold.waits_for_sign_ins());
        assert!(hold.next_due_at().is_some(), "its timer is the fallback");
        assert_eq!(
            self.orch
                .job_provider_hold("job-pool")
                .await
                .map(|hold| hold.reason),
            Some(cairn_models::types::pool::ProviderHoldReason::SignInsUnavailable)
        );
        let described =
            cairn_core::messages::delivery::describe_hold(&self.orch.db.local, "job-pool")
                .await
                .unwrap()
                .render();
        assert!(described.contains("resumes by itself"), "{described}");
        let told = self
            .orch
            .db
            .local
            .query_all(
                "SELECT detail_json FROM operator_notifications
                  WHERE job_id='job-pool' AND kind='agent_failed' AND cause_open=1",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
        for text in told
            .iter()
            .chain([&described])
            .chain(hold.observed_text.iter())
        {
            assert!(!text.contains("Continue"), "{text}");
            assert!(!text.to_lowercase().contains("sign in"), "{text}");
        }
        assert!(told.is_empty(), "nothing asks for the operator: {told:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_lost_while_sign_ins_are_unavailable_resumes_once_after_a_restart() {
    for accounts_too in [false, true] {
        let mut waiting = Waiting::after_losing(Lost::MidTurn, accounts_too).await;
        waiting.assert_told_to_wait().await;
        assert_eq!(waiting.release_at(0).await, 0, "still unavailable");

        waiting.orch = restarted(&waiting.orch, waiting.secrets.clone());
        cairn_core::internal::orchestrator::wakes::recover_held_work(
            &waiting.orch,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
        assert_eq!(waiting.release_at(0).await, 0, "still unavailable");
        waiting.assert_told_to_wait().await;
        assert_eq!(waiting.scripted.servers_started(), 1);

        waiting.readable();
        assert_eq!(waiting.release_at(0).await, 1);
        waiting.resumed_once().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sign_ins_lost_again_just_after_release_back_off_and_keep_the_wait() {
    let waiting = Waiting::after_losing(Lost::MidTurn, false).await;
    let first = waiting.hold().await.unwrap();
    waiting.secrets.set(Reads::LockedAfterTheProbe);
    let prompts = waiting.secrets.prompts();
    for backs_off in [false, true] {
        assert_eq!(waiting.release_at(0).await, 1, "the probe reads a sign-in");
        waiting
            .until("the refused launch is handed back", |waiting| async move {
                waiting.hold().await.is_some_and(|hold| {
                    hold.launch_failures_json.contains("sign_in_wait")
                        && hold.launch_backoff_until().is_some() == backs_off
                })
            })
            .await;
        waiting.assert_told_to_wait().await;
        let hold = waiting.hold().await.unwrap();
        assert_eq!((hold.id, hold.launch_attempts), (first.id.clone(), 0));
    }
    assert_eq!(waiting.secrets.prompts(), prompts, "nothing may prompt");
    let turns = waiting.turns().await.len();
    assert_eq!(waiting.release_at(0).await, 0, "it backs off");
    assert_eq!(waiting.turns().await.len(), turns);
    assert!(waiting.sent_since_loss("turn/start").is_empty());

    waiting.readable();
    assert_eq!(waiting.release_at(400).await, 1);
    waiting.resumed_once().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_on_a_removed_account_continues_on_another() {
    for by_a_person in [false, true] {
        let waiting = Waiting::after_losing(Lost::MidTurn, false).await;
        waiting.secrets.set(Reads::LockedAfterTheProbe);
        assert_eq!(waiting.release_at(0).await, 1, "the probe reads a sign-in");
        waiting
            .until("the wait names its account", |waiting| async move {
                waiting
                    .hold()
                    .await
                    .is_some_and(|hold| hold.login_account_id.is_some())
            })
            .await;
        let removed = waiting.hold().await.unwrap().login_account_id.unwrap();
        waiting.secrets.set(Reads::Open);
        waiting
            .orch
            .add_account(
                cairn_core::credentials::ApiProvider::OpenAI,
                "Other".into(),
                cairn_core::credentials::ProviderAuth::ApiKey {
                    value: "sk-other".into(),
                },
                None,
            )
            .unwrap();
        waiting.orch.remove_account(&removed).unwrap();

        if by_a_person {
            let orch = waiting.orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::continue_job_impl(
                    cairn_core::execution::jobs::WakeCause::Operator,
                    &orch,
                    "job-pool",
                    None,
                    None,
                    None,
                )
                .map(|_| ())
            })
            .await
            .unwrap()
            .unwrap();
        } else {
            assert_eq!(waiting.release_at(3600).await, 1);
        }
        waiting
            .until("the turn runs on the other account", |waiting| async move {
                !waiting.sent_since_loss("turn/start").is_empty()
                    && waiting
                        .turns()
                        .await
                        .last()
                        .is_some_and(|turn| turn.starts_with("running"))
            })
            .await;
        assert_eq!(waiting.sent_since_loss("turn/start").len(), 1);
        assert!(waiting.hold().await.is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_while_sign_ins_are_unavailable_ends_the_wait() {
    let waiting = Waiting::after_losing(Lost::MidTurn, false).await;
    let orch = waiting.orch.clone();
    tokio::task::spawn_blocking(move || stop_job(&orch, "job-pool"))
        .await
        .unwrap()
        .unwrap();
    let turns = waiting.turns().await;
    waiting.readable();
    assert_eq!(waiting.release_at(3600).await, 0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(waiting.turns().await, turns);
    assert_eq!(waiting.scripted.servers_started(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_sent_while_sign_ins_are_unavailable_is_read_once_in_one_turn() {
    for (lost, in_chat) in [
        (Lost::MidTurn, true),
        (Lost::MidTurn, false),
        (Lost::Idle, true),
        (Lost::Idle, false),
    ] {
        let waiting = Waiting::after_losing(lost, false).await;
        if in_chat {
            waiting.say_in_chat("also check the tests").await;
        } else {
            waiting.queue("also check the tests").await;
        }
        waiting.readable();
        assert_eq!(waiting.release_at(3600).await, 1);
        waiting.resumed_once().await;
        assert_eq!(
            waiting.heard("also check the tests"),
            1,
            "in chat: {in_chat}, idle: {}, sent {:?}",
            lost == Lost::Idle,
            waiting.sent_since_loss("turn/start")
        );
        assert_eq!(waiting.heard("intentional self-suspend"), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_session_lost_while_sign_ins_are_unavailable_starts_no_turn() {
    let waiting = Waiting::after_losing(Lost::Idle, false).await;
    assert!(waiting.hold().await.is_none());
    waiting.readable();
    assert_eq!(waiting.release_at(3600).await, 0);
    assert_eq!(waiting.turns().await.len(), 1);
    assert_eq!(waiting.scripted.servers_started(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_tool_call_still_waits_for_continue_once_sign_ins_return() {
    let waiting = Waiting::after_losing(Lost::MidToolCall, false).await;
    assert_eq!(
        turn_end_reason(&waiting.orch, "turn-pool").await.as_deref(),
        Some("codex_server_lost_tool_outstanding")
    );
    assert!(waiting.hold().await.is_none());
    waiting.readable();
    assert_eq!(waiting.release_at(3600).await, 0);
    assert_eq!(waiting.scripted.servers_started(), 1);
    let continue_as = |cause| {
        let orch = waiting.orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::continue_job_impl(
                cause, &orch, "job-pool", None, None, None,
            )
            .map(|_| ())
        })
    };
    use cairn_core::execution::jobs::WakeCause;
    let refused = continue_as(WakeCause::System).await.unwrap().unwrap_err();
    assert!(refused.contains("explicit continuation"), "{refused}");
    continue_as(WakeCause::Operator).await.unwrap().unwrap();
    waiting.resumed_once().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sign_ins_that_become_readable_wake_what_waits_for_them() {
    let waiting = Waiting::after_losing(Lost::MidTurn, true).await;
    let changed = waiting.orch.supply_changed();
    let woken = || tokio::time::timeout(Duration::from_millis(200), changed.notified());
    waiting.orch.advance_provider_startup(false);
    while woken().await.is_ok() {}
    waiting.orch.advance_provider_startup(false);
    assert!(woken().await.is_err(), "nothing became readable");
    waiting.readable();
    waiting.orch.advance_provider_startup(true);
    assert!(woken().await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_endpoint_waits_only_for_what_it_seals_and_a_missing_slot_is_not_readable() {
    use cairn_core::credentials::{
        provider_locator, ActualTargetKind, ApiProvider, CustomModelPolicy, CustomProtocol,
        CustomSampling, ProviderAuth,
    };

    let waiting = Waiting::after_losing(Lost::Idle, false).await;
    waiting.readable();
    let add = |provider: ApiProvider, auth: ProviderAuth| {
        let id = waiting
            .orch
            .add_account(provider, "Endpoint".into(), auth, None)
            .unwrap()
            .id;
        let backend = match provider {
            ApiProvider::Custom => cairn_models::types::catalog::custom_key(&id),
            _ => "actual".to_string(),
        };
        (id, backend)
    };
    let custom = |headers: &[(String, String)]| {
        ProviderAuth::custom_endpoint(
            "http://127.0.0.1:9",
            CustomProtocol::OpenAiChatCompletions,
            None,
            headers,
            CustomModelPolicy::Explicit {
                ids: vec!["fixture".into()],
            },
            CustomSampling::default(),
            4_096,
        )
        .unwrap()
    };
    let actual = |api_key: Option<&str>| ProviderAuth::ActualTarget {
        kind: ActualTargetKind::Local,
        base_url: "http://127.0.0.1:9".into(),
        api_key: api_key.map(str::to_string),
        cluster_id: None,
    };
    let sealed = [
        add(
            ApiProvider::Custom,
            custom(&[("X-Gateway-Key".into(), "fixture-header-2Qm8".into())]),
        ),
        add(ApiProvider::Actual, actual(Some("fixture-actual-5Zt1"))),
    ];
    let keyless = [
        add(ApiProvider::Custom, custom(&[])),
        add(ApiProvider::Actual, actual(None)),
    ];
    let unavailable = |(id, backend): &(String, String)| {
        waiting
            .orch
            .sign_ins_unavailable(backend, Some(id.as_str()))
            .is_some()
    };

    assert!(!sealed.iter().chain(&keyless).any(unavailable));
    waiting.secrets.set(Reads::Locked);
    assert!(sealed.iter().all(unavailable));
    assert!(!keyless.iter().any(unavailable));

    waiting.secrets.set(Reads::Open);
    for (id, _) in &sealed {
        let locator = provider_locator(id).unwrap();
        let held = waiting.secrets.inner.lookup(&locator).unwrap().unwrap();
        assert!(waiting
            .secrets
            .remove_if(&locator, &Expected::from(&held))
            .unwrap());
    }
    assert!(sealed.iter().all(unavailable));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_api_key_that_cannot_be_read_is_unavailable_and_a_missing_one_is_not() {
    let waiting = Waiting::after_losing(Lost::Idle, false).await;
    waiting.readable();
    waiting
        .orch
        .add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Key".into(),
            cairn_core::credentials::ProviderAuth::ApiKey {
                value: "sk-wait".into(),
            },
            None,
        )
        .unwrap();
    let slot = waiting
        .orch
        .provider_metadata()
        .unwrap()
        .unwrap()
        .accounts
        .iter()
        .find_map(|account| match &account.auth {
            cairn_core::credentials::ProviderAuth::ApiKey { value }
                if account.api_provider == cairn_core::credentials::ApiProvider::OpenAI =>
            {
                Some(value.clone())
            }
            _ => None,
        })
        .unwrap();
    let auth = CodexAuth::ApiKey(slot);
    waiting.secrets.set(Reads::Locked);
    for access in [CredentialAccess::PromptAllowed, CredentialAccess::NoPrompt] {
        assert!(matches!(
            codex_login(&waiting.orch, &auth, None, access),
            Err(LoginError::Unavailable(_))
        ));
        assert!(matches!(
            acquire_shard(&waiting.orch, &auth, None, access),
            Err(LoginError::Unavailable(_))
        ));
    }
    waiting.readable();
    waiting
        .orch
        .edit_provider_metadata(|metadata| {
            metadata.accounts.clear();
            Ok(((), true))
        })
        .unwrap();
    assert!(matches!(
        codex_login(&waiting.orch, &auth, None, CredentialAccess::NoPrompt),
        Err(LoginError::Other(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_expired_limit_waits_for_a_locked_sign_in_without_prompting() {
    use cairn_attention::wakes::provider_limits::ProviderLimitObservation;
    use cairn_core::internal::orchestrator::wakes::{
        recover_held_work, resolve_provider_limit_hold, yield_and_arm_provider_limit_hold,
    };
    for continues in [false, true] {
        let mut waiting = Waiting::attached(Lost::MidTurn).await;
        let now = chrono::Utc::now().timestamp();
        let limited = yield_and_arm_provider_limit_hold(
            &waiting.orch.db.local,
            ProviderLimitObservation {
                job_id: "job-pool".into(),
                run_id: "run-pool".into(),
                turn_id: "turn-pool".into(),
                backend: "codex".into(),
                account_id: None,
                retry_not_before: Some(now - 600),
                boundary_source: "rate_limit_event".into(),
                observed_text: None,
                resume_gate: None,
                boundary_account_id: None,
                now: now - 900,
            },
        )
        .await
        .unwrap();
        waiting
            .orch
            .db
            .local
            .execute(
                "UPDATE runs SET status='exited', exited_at=2 WHERE id='run-pool'",
                (),
            )
            .await
            .unwrap();
        waiting.orch = restarted(&waiting.orch, waiting.secrets.clone());
        waiting.secrets.set(Reads::Locked);
        let prompts = waiting.secrets.prompts();
        let _ = resolve_provider_limit_hold(&waiting.orch, &limited, now).await;
        let resting = || async {
            waiting.orch
                .db
                .local
                .query_opt(
                    "SELECT h.launch_attempts, j.current_turn_id, h.subject
                       FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id
                      WHERE h.id=?1 AND h.state='active' AND h.subject LIKE 'sign_ins_unavailable:%'",
                    (limited.id.clone(),),
                    |row| {
                        use cairn_db::storage::RowExt;
                        Ok((row.i64(0)?, row.text(1)?, row.text(2)?))
                    },
                )
                .await
                .unwrap()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let rested = loop {
            if let Some(rested) = resting().await {
                break rested;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "turns {:?}",
                waiting.turns().await
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!((rested.0, rested.1.as_str()), (0, "turn-pool"));
        assert_eq!(waiting.secrets.prompts(), prompts, "nobody asked for this");
        if continues {
            let orch = waiting.orch.clone();
            let _ = tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::continue_job_impl(
                    cairn_core::execution::jobs::WakeCause::Operator,
                    &orch,
                    "job-pool",
                    None,
                    None,
                    None,
                )
                .map(|_| ())
            })
            .await
            .unwrap();
            waiting
                .until("the person is asked", |waiting| async move {
                    waiting.secrets.prompts() > prompts
                })
                .await;
            continue;
        }

        waiting.orch = restarted(&waiting.orch, waiting.secrets.clone());
        recover_held_work(&waiting.orch, now).await.unwrap();
        assert_eq!(waiting.release_at(0).await, 0, "still locked");
        waiting.readable();
        assert_eq!(waiting.release_at(0).await, 1);
        waiting.resumed_once().await;
        assert_eq!(waiting.secrets.prompts(), prompts);
    }
}
