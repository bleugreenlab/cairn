use super::testing::SyntheticBroker;
use super::*;
use std::time::Instant;

use cairn_platform::services::process::{ProcessSpawner, RealProcessSpawner};

use crate::accounts::{
    AccountInfo, AccountSecrets, AccountSource, ApiProvider, CredentialStore,
    CredentialStoreHandle, Provenance, ProviderAccount, ProviderAuth, ProviderMetadata,
    RoutedProvider, SecretRef, Via, OAUTH_FIELD,
};
use crate::claude::tokens::ClaudeOAuth;
use crate::interface::session::{SessionControl, SessionInput};
use crate::subscription::testing::RotatingClaude;
use crate::subscription::{SignInOutcome, SignInRecordError, SignInTarget};
use crate::wire::MessageContent;

const ACCOUNT: &str = "acc_claude";
const OTHER: &str = "acc_other";
const HOUR_MS: i64 = 60 * 60 * 1000;

type Pushes = Arc<Mutex<Vec<(u64, String)>>>;

struct RecordingControl(Pushes);

impl SessionControl for RecordingControl {
    fn open_turn(
        &mut self,
        _content: &MessageContent,
        _author: crate::interface::session::InputAuthor,
    ) -> Result<(), crate::interface::session::InputError> {
        Ok(())
    }
    fn send(
        &mut self,
        _input: &SessionInput<'_>,
    ) -> Result<(), crate::interface::session::InputError> {
        Ok(())
    }
    fn interrupt(
        &mut self,
        _cause: crate::interface::session::InterruptCause,
    ) -> Result<crate::interface::session::InterruptDisposition, String> {
        Ok(crate::interface::session::InterruptDisposition::SessionStays)
    }
    fn set_model(&mut self, _model: &str) -> Result<(), String> {
        Ok(())
    }
    fn set_permission_mode(&mut self, _mode: &str) -> Result<(), String> {
        Ok(())
    }
    fn update_credential(&mut self, env: &SecretEnv, generation: u64) -> Result<(), String> {
        assert_eq!(
            env.names().collect::<Vec<_>>(),
            vec![crate::claude::tokens::OAUTH_TOKEN_ENV]
        );
        let expected = format!("at-{generation}");
        let token = if env.contains_value(&expected) {
            expected
        } else {
            "<a token from another generation>".to_string()
        };
        self.0.lock().unwrap().push((generation, token));
        Ok(())
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[derive(Clone)]
struct Host {
    store: CredentialStoreHandle,
    broker: Option<SyntheticBroker>,
    registered: Arc<Mutex<Vec<String>>>,
    feeds: ClaudeCredentialFeeds,
    root: Arc<tempfile::TempDir>,
}

impl Host {
    fn broker(&self) -> &SyntheticBroker {
        self.broker.as_ref().unwrap()
    }

    fn another_process(&self) -> Self {
        Self {
            store: CredentialStoreHandle::new(self.root.path().to_path_buf(), None),
            registered: Arc::default(),
            feeds: ClaudeCredentialFeeds::default(),
            ..self.clone()
        }
    }
}

impl ModelHost for Host {
    fn store(&self) -> &CredentialStoreHandle {
        &self.store
    }
    fn account_secrets(&self) -> Option<Arc<dyn AccountSecrets>> {
        let broker = self.broker.clone()?;
        Some(Arc::new(broker))
    }
    fn credential_provenance(&self, via: Via) -> Result<Provenance, String> {
        Ok(Provenance {
            requester: None,
            supplier: None,
            supplier_appearance: None,
            writer: cairn_common::identity::PrincipalRef::Machine {
                device_id: "dev_feeds".to_string(),
            },
            supplied_at: 0,
            via,
        })
    }
    fn process_spawner(&self) -> &dyn ProcessSpawner {
        &RealProcessSpawner
    }
    fn claude_path(&self) -> Result<String, String> {
        Err("no CLI in this test".into())
    }
    fn codex_path(&self) -> Result<String, String> {
        Err("no CLI in this test".into())
    }
    fn credentials_published(&self) {
        self.feeds.published(self, Arc::new(rotating(&[])));
    }
    fn register_secret(&self, _provider: &str, _key: &str, value: &str) {
        self.registered.lock().unwrap().push(value.to_string());
    }
    fn is_managed_claude_account(&self, _id: &str, _project_id: Option<&str>) -> bool {
        false
    }
    fn add_claude_profile_account(
        &self,
        _project_id: Option<String>,
    ) -> Result<AccountInfo, String> {
        Err("not in this test".into())
    }
    fn remove_account(&self, _id: &str) {}
    fn record_claude_sign_in(
        &self,
        _id: &str,
        _email: Option<String>,
        _plan: Option<String>,
    ) -> Result<AccountInfo, String> {
        Err("not in this test".into())
    }
    fn record_codex_sign_in(
        &self,
        _auth_json: String,
        _project_id: Option<String>,
        _target: &SignInTarget,
    ) -> Result<AccountInfo, SignInRecordError> {
        Err(SignInRecordError::from("not in this test".to_string()))
    }
    fn sign_in_settled(
        &self,
        _sign_in_ref: &str,
        _provider: RoutedProvider,
        _outcome: SignInOutcome,
    ) {
    }
}

fn signed_in(id: &str, slot: SecretRef) -> ProviderAccount<SecretRef> {
    ProviderAccount {
        id: id.to_string(),
        label: "Claude".to_string(),
        api_provider: ApiProvider::Anthropic,
        source: AccountSource::Configured,
        auth: ProviderAuth::ClaudeProfile { oauth: Some(slot) },
        project_id: None,
        sort_order: 0,
        created_at: 0,
        last_used_at: None,
        email: None,
        plan: None,
        plan_choice: None,
        health: None,
    }
}

fn host() -> Host {
    let root = Arc::new(tempfile::tempdir().unwrap());
    let store = CredentialStoreHandle::new(root.path().to_path_buf(), None);
    let broker = SyntheticBroker::default();
    let first = ClaudeOAuth::parse(
        &serde_json::json!({
            "accessToken": "at-1",
            "expiresAt": now_ms() + 8 * HOUR_MS,
        })
        .to_string(),
    )
    .unwrap()
    .stamped(1, now_ms())
    .to_json();
    let metadata = ProviderMetadata::from(CredentialStore {
        user_id: "feeds-test".to_string(),
        accounts: [ACCOUNT, OTHER]
            .map(|id| signed_in(id, broker.seal(id, OAUTH_FIELD, &first)))
            .to_vec(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: root.path().to_path_buf(),
    });
    store
        .update_metadata(|| Ok(metadata), |_| Ok(((), true)))
        .unwrap();
    Host {
        store,
        broker: Some(broker),
        registered: Arc::default(),
        feeds: ClaudeCredentialFeeds::default(),
        root,
    }
}

fn live(host: &Host, session_id: &str, account_id: &str) -> (Pushes, FeedRegistration) {
    let pushes = Pushes::default();
    let control: Box<dyn SessionControl> = Box::new(RecordingControl(pushes.clone()));
    let registration = host.feeds.register(
        session_id,
        account_id,
        1,
        Arc::new(Mutex::new(Some(control))),
    );
    (pushes, registration)
}

fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn pushed(pushes: &Pushes) -> Vec<(u64, String)> {
    pushes.lock().unwrap().clone()
}

fn rotating(due: &[&str]) -> RotatingClaude {
    RotatingClaude {
        due: due.iter().map(|id| id.to_string()).collect(),
    }
}

#[test]
fn a_launch_triggered_renewal_pushes_to_an_already_live_session() {
    let host = host();
    let (pushes, registration) = live(&host, "run-live", ACCOUNT);

    let launched = rotating(&[])
        .claude_session_credential(
            &host,
            ACCOUNT,
            crate::accounts::CredentialAccess::PromptAllowed,
        )
        .unwrap();
    assert_eq!(launched.generation, 2);

    wait_for("the push", || !pushed(&pushes).is_empty());
    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
    assert_eq!(registration.feed().pushed(), 2);
    assert_eq!(
        registration.feed().acknowledged(),
        1,
        "not held until the CLI says so"
    );

    host.feeds.acknowledged("run-live", 2);
    assert_eq!(registration.feed().acknowledged(), 2);
}

#[test]
fn a_sweep_pushes_every_session_on_a_renewed_account_once_and_no_other() {
    let host = host();
    let subscriptions = rotating(&[ACCOUNT]);
    let (first, _first) = live(&host, "run-a", ACCOUNT);
    let (second, _second) = live(&host, "run-b", ACCOUNT);
    let (other, other_registration) = live(&host, "run-c", OTHER);

    host.feeds.sweep(&host, &subscriptions);
    std::thread::sleep(Duration::from_millis(200));

    assert_eq!(pushed(&first), vec![(2, "at-2".to_string())]);
    assert_eq!(pushed(&second), vec![(2, "at-2".to_string())]);
    assert!(pushed(&other).is_empty());
    assert_eq!(other_registration.feed().pushed(), 1);

    host.feeds.sweep(&host, &subscriptions);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        pushed(&first),
        vec![(2, "at-2".to_string()), (3, "at-3".to_string())]
    );
}

#[test]
fn a_401_on_the_current_generation_renews_and_pushes_the_account() {
    let host = host();
    let (rejected, _rejected) = live(&host, "run-rejected", ACCOUNT);
    let (sibling, _sibling) = live(&host, "run-sibling", ACCOUNT);

    host.feeds.rejected(&host, &rotating(&[]), "run-rejected");
    wait_for("the sibling push", || !pushed(&sibling).is_empty());

    assert_eq!(pushed(&rejected), vec![(2, "at-2".to_string())]);
    assert_eq!(pushed(&sibling), vec![(2, "at-2".to_string())]);
}

#[test]
fn a_401_on_a_superseded_generation_is_answered_without_renewing() {
    let host = host();
    let (pushes, registration) = live(&host, "run-behind", ACCOUNT);
    RotatingClaude::rotate(&host.another_process(), ACCOUNT);

    host.feeds.rejected(&host, &rotating(&[]), "run-behind");

    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
    assert_eq!(registration.feed().pushed(), 2);
    assert_eq!(
        rotating(&[])
            .current_claude_credential(&host, ACCOUNT, CredentialAccess::NoPrompt)
            .unwrap()
            .unwrap()
            .generation,
        2,
        "nothing was spent"
    );
}

#[test]
fn a_publication_by_another_process_is_pushed_once_by_the_next_sweep() {
    let host = host();
    let (pushes, registration) = live(&host, "run-here", ACCOUNT);

    RotatingClaude::rotate(&host.another_process(), ACCOUNT);
    assert!(pushed(&pushes).is_empty(), "no wake crosses a process");

    host.feeds.sweep(&host, &rotating(&[]));
    host.feeds.sweep(&host, &rotating(&[]));

    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
    assert_eq!(registration.feed().pushed(), 2);
    assert!(
        host.registered
            .lock()
            .unwrap()
            .contains(&"at-2".to_string()),
        "the token is registered on its own, not only inside the sealed JSON"
    );
}

#[test]
fn an_unavailable_broker_pushes_nothing_until_it_answers_again() {
    let host = host();
    let (pushes, registration) = live(&host, "run-locked", ACCOUNT);
    RotatingClaude::rotate(&host.another_process(), ACCOUNT);

    host.broker().set_unavailable(true);
    host.feeds
        .reconcile(&host, &rotating(&[]), None, CredentialAccess::NoPrompt);
    host.feeds.rejected(&host, &rotating(&[]), "run-locked");
    assert!(pushed(&pushes).is_empty());
    assert_eq!(registration.feed().pushed(), 1);

    host.broker().set_unavailable(false);
    host.feeds
        .reconcile(&host, &rotating(&[]), None, CredentialAccess::NoPrompt);
    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
}

#[test]
fn a_missing_slot_or_store_pushes_nothing_and_leaves_other_accounts_fed() {
    let host = host();
    let (missing, _missing) = live(&host, "run-missing", ACCOUNT);
    let (other, _other) = live(&host, "run-other", OTHER);
    RotatingClaude::rotate(&host.another_process(), OTHER);
    host.broker().remove(ACCOUNT);

    let without_store = Host {
        broker: None,
        ..host.clone()
    };
    host.feeds.reconcile(
        &without_store,
        &rotating(&[]),
        None,
        CredentialAccess::NoPrompt,
    );
    assert!(pushed(&other).is_empty());

    host.feeds
        .reconcile(&host, &rotating(&[]), None, CredentialAccess::NoPrompt);
    assert!(pushed(&missing).is_empty());
    assert_eq!(pushed(&other), vec![(2, "at-2".to_string())]);
}

#[test]
fn a_dropped_registration_is_no_longer_fed() {
    let host = host();
    let (pushes, registration) = live(&host, "run-gone", ACCOUNT);
    drop(registration);

    host.feeds.sweep(&host, &rotating(&[ACCOUNT]));
    std::thread::sleep(Duration::from_millis(200));

    assert!(pushed(&pushes).is_empty());
}

#[test]
fn dropping_a_displaced_registration_keeps_its_successor() {
    let host = host();
    let (_, displaced) = live(&host, "run-again", ACCOUNT);
    let (pushes, _successor) = live(&host, "run-again", ACCOUNT);
    drop(displaced);

    host.feeds.sweep(&host, &rotating(&[ACCOUNT]));
    wait_for("the push", || !pushed(&pushes).is_empty());

    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
}

#[test]
fn an_observed_acknowledgement_is_recorded() {
    let host = host();
    let (_, registration) = live(&host, "run-ack", ACCOUNT);

    host.feeds.observe(
        &host,
        &rotating(&[]),
        "run-ack",
        &SessionEvent::CredentialAcknowledged { generation: 4 },
    );

    assert_eq!(registration.feed().acknowledged(), 4);
    assert_eq!(registration.feed().pushed(), 4);
}

#[test]
fn sweeps_and_publications_on_a_locked_broker_ask_nobody_and_catch_up_when_it_opens() {
    let host = host();
    let (pushes, _registration) = live(&host, "run-closed", ACCOUNT);
    RotatingClaude::rotate(&host.another_process(), ACCOUNT);
    host.broker().set_unavailable(true);

    for _ in 0..3 {
        host.feeds.sweep(&host, &rotating(&[]));
        host.feeds.published(&host, Arc::new(rotating(&[])));
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(host.broker().prompts(), 0);
    assert!(pushed(&pushes).is_empty());

    host.broker().set_unavailable(false);
    host.feeds.sweep(&host, &rotating(&[]));
    assert_eq!(pushed(&pushes), vec![(2, "at-2".to_string())]);
}
