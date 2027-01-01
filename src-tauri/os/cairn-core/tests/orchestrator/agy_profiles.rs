use std::collections::HashSet;
use std::process::Output;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use cairn_core::credentials::AccountHoldKind;
use cairn_core::internal::orchestrator::agy_profiles::testing::*;
use cairn_core::internal::orchestrator::{account_events, Orchestrator};
use cairn_models::accounts::{AccountInfo, ProviderAuth, RoutedProvider};
use cairn_models::subscription::{
    SignInError, SignInStart, SignInStatus, SignInTarget, SubmitCodeResult,
};

const EMAIL: &str = "owner@example.invalid";
const KEYCHAIN_LOCKED: &str = "Could not unlock the Antigravity Keychain (OSStatus -25293)";
const LINK: &str = "https://accounts.google.com/o/oauth2/auth?state=fixture";

async fn signed_in_output(identity: &str, plan: &str) -> Result<Output, String> {
    tokio::process::Command::new("/bin/sh")
        .args([
            "-c",
            r#"printf 'Signed in as %s (%s).\n' "$1" "$2""#,
            "fake-agy",
            identity,
            plan,
        ])
        .output()
        .await
        .map_err(|error| error.to_string())
}

struct FakeCli {
    calls: Mutex<Vec<(String, &'static str)>>,
    fail_initialize: AtomicBool,
    fail_purge: AtomicBool,
    wrong_status: AtomicBool,
    pause_login: AtomicBool,
    fail_login: AtomicBool,
    fail_logout: AtomicBool,
    asks_for_code: AtomicBool,
    homeless: Mutex<HashSet<String>>,
    keychain_unusable: AtomicBool,
    login_named: AtomicBool,
}

impl FakeCli {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::default(),
            fail_initialize: AtomicBool::new(false),
            fail_purge: AtomicBool::new(false),
            wrong_status: AtomicBool::new(false),
            pause_login: AtomicBool::new(false),
            fail_login: AtomicBool::new(false),
            fail_logout: AtomicBool::new(false),
            asks_for_code: AtomicBool::new(false),
            homeless: Mutex::default(),
            keychain_unusable: AtomicBool::new(false),
            login_named: AtomicBool::new(false),
        })
    }

    fn record(&self, id: &str, action: &'static str) {
        self.calls.lock().unwrap().push((id.to_string(), action));
    }

    fn actions(&self, id: &str) -> Vec<&'static str> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(held, _)| held == id)
            .map(|(_, action)| *action)
            .collect()
    }
}

#[async_trait::async_trait]
impl StandInCli for FakeCli {
    fn qualify(&self) -> Result<(), String> {
        Ok(())
    }

    fn asks_for_code(&self) -> bool {
        self.asks_for_code.load(Ordering::Relaxed)
    }

    fn has_home(&self, id: &str) -> bool {
        !self.homeless.lock().unwrap().contains(id)
    }

    async fn login(
        &self,
        _: &Orchestrator,
        id: &str,
        prompt: SignInPrompt<'_>,
    ) -> Result<Output, LoginError> {
        self.record(id, "login");
        if self.pause_login.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if self.fail_login.load(Ordering::Relaxed) {
            return Err(LoginError::Failed("agy could not start".into()));
        }
        if self.asks_for_code() {
            prompt.link.send_replace(Some(LINK.into()));
            let code = prompt.code.lock().await.recv().await.unwrap();
            prompt.link.send_replace(None);
            if code != "good" {
                return Err(LoginError::CodeRefused);
            }
        }
        Ok(signed_in_output(EMAIL, "Google AI Ultra").await?)
    }

    async fn initialize(&self, id: &str, _: PrincipalRef) -> Result<(), String> {
        self.homeless.lock().unwrap().remove(id);
        self.record(id, "initialize");
        if self.fail_initialize.load(Ordering::Relaxed) {
            return Err(KEYCHAIN_LOCKED.into());
        }
        Ok(())
    }

    async fn run(
        &self,
        _: &Orchestrator,
        id: &str,
        operation: IsolatedOperation,
    ) -> Result<Output, IsolatedFailure> {
        let (action, identity, plan) = match operation {
            IsolatedOperation::Status => (
                "status",
                if self.wrong_status.load(Ordering::Relaxed) {
                    "wrong@example.invalid"
                } else {
                    EMAIL
                },
                "Google OAuth",
            ),
            IsolatedOperation::Logout => ("logout", EMAIL, "Google OAuth"),
            IsolatedOperation::Usage => panic!("account operation must not query usage"),
        };
        self.record(id, action);
        if self.keychain_unusable.load(Ordering::Relaxed) {
            return Err(IsolatedFailure::KeychainUnusable);
        }
        if action == "logout" && self.fail_logout.load(Ordering::Relaxed) {
            return Err("agy could not sign out".into());
        }
        Ok(signed_in_output(identity, plan).await?)
    }

    async fn adopt(&self, id: &str) -> Result<(), IsolatedFailure> {
        if !self.login_named.swap(false, Ordering::Relaxed) {
            return Ok(());
        }
        self.record(id, "adopt");
        Err(IsolatedFailure::KeychainUnusable)
    }

    async fn renew(&self, id: &str, _: PrincipalRef, unusable: bool) -> Result<(), String> {
        if unusable {
            self.record(id, "replace");
            self.keychain_unusable.store(false, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn purge(&self, id: &str) -> Result<(), String> {
        self.record(id, "purge");
        if self.fail_purge.load(Ordering::Relaxed) {
            return Err("purge failed".into());
        }
        Ok(())
    }
}

async fn fixture() -> Orchestrator {
    cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await
}

async fn begin(orch: &Orchestrator, cli: Arc<FakeCli>, target: SignInTarget) -> (String, String) {
    let reference = uuid::Uuid::new_v4().to_string();
    let started = start_agy_sign_in_with(
        orch,
        cli,
        reference.clone(),
        target,
        None,
        account_events::SignInInitiator::unattributed(),
    )
    .await
    .unwrap();
    let SignInStart::Pending {
        account_id: Some(id),
        ..
    } = started
    else {
        panic!("expected a pending login");
    };
    (reference, id)
}

async fn finish(orch: &Orchestrator, reference: &str) -> Result<AccountInfo, SignInError> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match orch.provider_sign_in_status(reference)? {
                SignInStatus::Connected { account } => return Ok(*account),
                SignInStatus::Pending { .. } | SignInStatus::Reconnecting { .. } => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
            }
        }
    })
    .await
    .expect("sign-in should settle")
}

#[tokio::test]
async fn duplicate_sign_in_reconnects_original_home_and_refuses_unverified_identity() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let (first, id) = begin(&orch, cli.clone(), SignInTarget::New).await;
    assert_eq!(finish(&orch, &first).await.unwrap().id, id);
    let (second, staging) = begin(&orch, cli.clone(), SignInTarget::New).await;
    assert_ne!(id, staging);
    assert_eq!(finish(&orch, &second).await.unwrap().id, id);
    assert_eq!(
        cli.actions(&staging),
        ["initialize", "login", "status", "logout", "purge"]
    );
    assert_eq!(
        cli.actions(&id),
        ["initialize", "login", "status", "logout", "login", "status"]
    );
    assert!(agy_account(&orch, &staging).is_none());

    cli.wrong_status.store(true, Ordering::Relaxed);
    let (third, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    assert!(finish(&orch, &third).await.is_err());
    assert!(cli
        .actions(&id)
        .ends_with(&["logout", "login", "status", "logout"]));
    assert_eq!(
        agy_account(&orch, &id).unwrap().email.as_deref(),
        Some(EMAIL)
    );
    assert!(!orch.clear_account_hold(&id).unwrap().id.is_empty());
    assert_eq!(
        agy_account(&orch, &id)
            .unwrap()
            .health
            .unwrap()
            .held
            .unwrap()
            .kind,
        AccountHoldKind::SignInExpired
    );
}

#[tokio::test]
async fn a_failed_setup_keeps_its_own_reason_whether_or_not_cleanup_or_recording_works() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    cli.fail_initialize.store(true, Ordering::Relaxed);
    for fail_purge in [false, true] {
        cli.fail_purge.store(fail_purge, Ordering::Relaxed);
        let (reference, id) = begin(&orch, cli.clone(), SignInTarget::New).await;
        let error = finish(&orch, &reference).await.unwrap_err();
        assert_eq!(error.message(), KEYCHAIN_LOCKED);
        assert!(agy_account(&orch, &id).is_none());
        let history = orch.account_sign_in_history(&id).await.unwrap();
        assert_eq!(
            history.last().unwrap().failure_reason.as_deref(),
            Some(KEYCHAIN_LOCKED)
        );
    }

    cli.fail_purge.store(false, Ordering::Relaxed);
    orch.db
        .local
        .execute_batch(
            "CREATE TRIGGER refuse_failures BEFORE INSERT ON account_credential_events
                 WHEN NEW.kind = 'sign_in_failed' BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .await
        .unwrap();
    let (reference, id) = begin(&orch, cli.clone(), SignInTarget::New).await;
    let error = finish(&orch, &reference).await.unwrap_err();
    assert_eq!(error.message(), KEYCHAIN_LOCKED);
    assert!(orch.account_sign_in_history(&id).await.unwrap().is_empty());
}

#[tokio::test]
async fn cancellation_and_restart_do_not_purge_committed_homes() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    cli.pause_login.store(true, Ordering::Relaxed);
    let (reference, staged) = begin(&orch, cli.clone(), SignInTarget::New).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cli.actions(&staged).contains(&"login") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(orch.cancel_provider_sign_in(&reference));
    assert!(finish(&orch, &reference)
        .await
        .unwrap_err()
        .message()
        .contains("cancelled"));
    assert_eq!(
        cli.actions(&staged),
        ["initialize", "login", "logout", "purge"]
    );
    assert!(agy_phase(&orch, &staged).await.unwrap().is_none());

    let committed = format!("acc_{}", uuid::Uuid::new_v4());
    let abandoned = format!("acc_{}", uuid::Uuid::new_v4());
    for (sign_in_ref, id) in [("committed", &committed), ("abandoned", &abandoned)] {
        account_events::testing::append_started(
            &orch.db.local,
            sign_in_ref,
            RoutedProvider::Agy,
            None,
            &account_events::SignInInitiator::unattributed(),
            1,
        )
        .await
        .unwrap();
        set_agy_phase(&orch, id, Some(sign_in_ref), "staging_login")
            .await
            .unwrap();
    }
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(committed.clone(), EMAIL, None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert!(cli.actions(&committed).is_empty());
    assert_eq!(cli.actions(&abandoned), ["logout", "purge"]);
    assert!(agy_phase(&orch, &committed).await.unwrap().is_none());
    assert_eq!(
        orch.account_sign_in_history(&committed).await.unwrap()[1].kind,
        account_events::CredentialEventKind::Completed,
    );
}

#[tokio::test]
async fn restart_blocks_admission_for_journaled_removal_before_the_hold() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    let other = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)?;
        store.register_agy_profile(other.clone(), "other@example.invalid", None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert!(acquire_agy_profile(&orch, &id).is_ok());
    assert_eq!(
        journal_agy_removal(&orch, &id).await.unwrap(),
        "remove_logout"
    );
    assert!(agy_account(&orch, &id).unwrap().health.is_none());
    assert!(acquire_agy_profile(&orch, &id).is_err());
    assert!(acquire_agy_profile(&orch, &other).is_ok());

    let restarted = cairn_core::internal::orchestrator::OrchestratorBuilder::new(
        orch.db.clone(),
        orch.services.clone(),
        orch.config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    drop(orch);
    let orch = restarted;
    assert!(agy_account(&orch, &id).unwrap().health.is_none());
    assert!(acquire_agy_profile(&orch, &id).is_err());
    let reconnect = start_agy_sign_in_with(
        &orch,
        cli.clone(),
        uuid::Uuid::new_v4().to_string(),
        SignInTarget::Account(id.clone()),
        None,
        account_events::SignInInitiator::unattributed(),
    )
    .await;
    assert!(reconnect.unwrap_err().message().contains("cleanup"));
    cli.fail_purge.store(true, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();

    assert_eq!(cli.actions(&id), ["logout", "purge"]);
    assert!(acquire_agy_profile(&orch, &id).is_err());
    assert!(acquire_agy_profile(&orch, &other).is_ok());
    assert_eq!(
        agy_account(&orch, &id)
            .unwrap()
            .health
            .unwrap()
            .held
            .unwrap()
            .kind,
        AccountHoldKind::SignInExpired
    );
}

fn held(orch: &Orchestrator, id: &str) -> Option<String> {
    let hold = agy_account(orch, id)?.health?.held?;
    assert_eq!(hold.kind, AccountHoldKind::SignInExpired);
    Some(hold.detail)
}

#[tokio::test]
async fn a_moved_keychain_that_will_not_open_is_held_once_and_replaced_on_reconnect() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)
    })
    .unwrap();
    cli.login_named.store(true, Ordering::Relaxed);
    cli.keychain_unusable.store(true, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert_eq!(held(&orch, &id).as_deref(), Some(KEYCHAIN_UNUSABLE));
    assert!(acquire_agy_profile(&orch, &id).is_err());
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert_eq!(cli.actions(&id), ["adopt"]);

    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    assert_eq!(finish(&orch, &reference).await.unwrap().id, id);
    assert_eq!(cli.actions(&id), ["adopt", "replace", "login", "status"]);
    assert_eq!(held(&orch, &id), None);
    assert!(acquire_agy_profile(&orch, &id).is_ok());
}

#[tokio::test]
async fn a_known_unusable_keychain_is_never_tried_again_by_removal() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let removed = format!("acc_{}", uuid::Uuid::new_v4());
    let journaled = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(removed.clone(), EMAIL, None, 1)?;
        store.register_agy_profile(journaled.clone(), "other@example.invalid", None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    cli.keychain_unusable.store(true, Ordering::Relaxed);
    journal_agy_removal(&orch, &journaled).await.unwrap();
    for id in [&removed, &journaled] {
        hold_agy_profile_with_unusable_keychain(&orch, id);
    }

    cli.fail_purge.store(true, Ordering::Relaxed);
    assert!(remove_agy_profile(&orch, cli.clone(), &removed)
        .await
        .is_err());
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    cli.fail_purge.store(false, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert_eq!(cli.actions(&removed), ["purge", "purge", "purge"]);
    assert_eq!(cli.actions(&journaled), ["purge", "purge"]);
    assert!(agy_account(&orch, &removed).is_none() && agy_account(&orch, &journaled).is_none());
}

#[tokio::test]
async fn a_failed_sign_in_after_replacement_signs_the_new_container_out_next_time() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    hold_agy_profile_with_unusable_keychain(&orch, &id);
    cli.wrong_status.store(true, Ordering::Relaxed);
    let (first, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    assert!(finish(&orch, &first).await.is_err());
    assert_eq!(held(&orch, &id).as_deref(), Some(OLD_LOGIN_KEPT));
    cli.wrong_status.store(false, Ordering::Relaxed);
    let (second, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    finish(&orch, &second).await.unwrap();
    assert_eq!(
        cli.actions(&id),
        ["replace", "login", "status", "logout", "logout", "login", "status"]
    );
}

#[tokio::test]
async fn removal_finishes_when_the_keychain_will_not_open() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    cli.keychain_unusable.store(true, Ordering::Relaxed);
    cli.fail_purge.store(true, Ordering::Relaxed);
    assert!(remove_agy_profile(&orch, cli.clone(), &id).await.is_err());
    assert_eq!(
        agy_phase(&orch, &id).await.unwrap().as_deref(),
        Some("purge")
    );
    cli.fail_purge.store(false, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert_eq!(cli.actions(&id), ["logout", "purge", "purge"]);
    assert!(agy_account(&orch, &id).is_none());
}

#[tokio::test]
async fn removal_waits_for_profile_readers_and_retries_after_logout() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)
    })
    .unwrap();
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    let lease = acquire_agy_profile(&orch, &id).unwrap();
    cli.fail_purge.store(true, Ordering::Relaxed);
    let removing = {
        let orch = orch.clone();
        let cli = cli.clone();
        let id = id.clone();
        cairn_common::task::spawn(async move { remove_agy_profile(&orch, cli.clone(), &id).await })
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while agy_phase(&orch, &id).await.unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(cli.actions(&id).is_empty());
    assert!(acquire_agy_profile(&orch, &id).is_err());
    drop(lease);
    assert!(removing.await.unwrap().is_err());
    assert_eq!(
        agy_phase(&orch, &id).await.unwrap().as_deref(),
        Some("purge")
    );
    assert_eq!(cli.actions(&id), ["logout", "purge"]);

    cli.fail_purge.store(false, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert_eq!(cli.actions(&id), ["logout", "purge", "purge"]);
    assert!(agy_account(&orch, &id).is_none());
    assert!(agy_phase(&orch, &id).await.unwrap().is_none());
}

async fn until_link(orch: &Orchestrator, reference: &str) -> Option<String> {
    for _ in 0..500 {
        match orch.provider_sign_in_status(reference).unwrap() {
            SignInStatus::Pending { open_url, .. }
            | SignInStatus::Reconnecting { open_url, .. }
                if open_url.is_some() =>
            {
                return open_url
            }
            _ => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    None
}

#[tokio::test]
async fn a_pasted_code_finishes_the_sign_in_and_a_refused_one_ends_it() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    cli.asks_for_code.store(true, Ordering::Relaxed);

    let (refused, staged) = begin(&orch, cli.clone(), SignInTarget::New).await;
    assert_eq!(until_link(&orch, &refused).await.as_deref(), Some(LINK));
    assert!(matches!(
        orch.submit_provider_sign_in_code(refused.clone(), " ".into())
            .await,
        Ok(SubmitCodeResult::InvalidCode { .. })
    ));
    let error = orch
        .submit_provider_sign_in_code(refused, "wrong".into())
        .await
        .unwrap_err();
    assert!(error.message().contains("new link"), "{error}");
    assert_eq!(
        cli.actions(&staged),
        ["initialize", "login", "logout", "purge"]
    );
    assert!(agy_account(&orch, &staged).is_none());

    let (accepted, id) = begin(&orch, cli.clone(), SignInTarget::New).await;
    until_link(&orch, &accepted).await.unwrap();
    let Ok(SubmitCodeResult::Connected { account }) = orch
        .submit_provider_sign_in_code(accepted, " good ".into())
        .await
    else {
        panic!("the code is accepted");
    };
    assert_eq!(account.id, id);

    let (again, duplicate) = begin(&orch, cli.clone(), SignInTarget::New).await;
    until_link(&orch, &again).await.unwrap();
    let error = orch
        .submit_provider_sign_in_code(again, "good".into())
        .await
        .unwrap_err();
    assert!(error.message().contains("already in this list"), "{error}");
    assert!(agy_account(&orch, &duplicate).is_none());
    assert!(agy_account(&orch, &id).unwrap().hold().is_none());
}

#[tokio::test]
async fn a_sign_in_that_fails_before_its_link_is_refused_without_waiting_for_one() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    cli.asks_for_code.store(true, Ordering::Relaxed);
    cli.fail_login.store(true, Ordering::Relaxed);
    let started = tokio::time::timeout(
        LINK_IN_REPLY / 2,
        start_agy_sign_in_with(
            &orch,
            cli,
            uuid::Uuid::new_v4().to_string(),
            SignInTarget::New,
            None,
            account_events::SignInInitiator::unattributed(),
        ),
    )
    .await
    .expect("the start answers as soon as the sign-in ends");
    assert_eq!(started.unwrap_err().message(), "agy could not start");
}

#[tokio::test]
async fn an_account_from_another_machine_signs_in_here_or_is_removed_without_a_home() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let ids = [(); 2].map(|_| format!("acc_{}", uuid::Uuid::new_v4()));
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(ids[0].clone(), EMAIL, None, 1)?;
        store.register_agy_profile(ids[1].clone(), "other@example.invalid", None, 1)?;
        for account in &mut store.accounts {
            if matches!(account.auth, ProviderAuth::AgyProfile { .. }) {
                account.auth = ProviderAuth::AgyProfile {
                    host_id: "the-mac".into(),
                };
            }
        }
        Ok(())
    })
    .unwrap();
    cli.homeless.lock().unwrap().extend(ids.clone());
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert!(acquire_agy_profile(&orch, &ids[0]).is_err());

    cli.pause_login.store(true, Ordering::Relaxed);
    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(ids[0].clone())).await;
    while !cli.actions(&ids[0]).contains(&"login") {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    orch.cancel_provider_sign_in(&reference);
    assert!(finish(&orch, &reference).await.is_err());
    let account = agy_account(&orch, &ids[0]).unwrap();
    assert!(account.signed_in_elsewhere());
    assert!(
        account.health.is_none(),
        "an unfinished sign-in here must not block the account on its own machine"
    );

    cli.pause_login.store(false, Ordering::Relaxed);
    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(ids[0].clone())).await;
    finish(&orch, &reference).await.unwrap();
    assert!(!agy_account(&orch, &ids[0]).unwrap().signed_in_elsewhere());
    assert!(acquire_agy_profile(&orch, &ids[0]).is_ok());

    remove_agy_profile(&orch, cli.clone(), &ids[1])
        .await
        .unwrap();
    assert_eq!(cli.actions(&ids[1]), ["purge"]);
    assert!(agy_account(&orch, &ids[1]).is_none());
}

#[tokio::test]
async fn a_home_left_here_must_sign_out_before_it_is_used_and_never_holds_the_account() {
    let orch = fixture().await;
    let cli = FakeCli::new();
    let id = format!("acc_{}", uuid::Uuid::new_v4());
    edit_agy_store(&orch, |store| {
        store.register_agy_profile(id.clone(), EMAIL, None, 1)?;
        for account in &mut store.accounts {
            if account.id == id {
                account.auth = ProviderAuth::AgyProfile {
                    host_id: "the-linux-box".into(),
                };
            }
        }
        Ok(())
    })
    .unwrap();
    cli.login_named.store(true, Ordering::Relaxed);
    recover_agy_profiles_with(&orch, cli.clone()).await.unwrap();
    assert!(cli.actions(&id).is_empty());

    cli.fail_logout.store(true, Ordering::Relaxed);
    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    assert!(finish(&orch, &reference).await.is_err());
    assert_eq!(cli.actions(&id), ["logout"]);
    assert!(agy_account(&orch, &id).unwrap().health.is_none());

    hold_agy_profile_with_unusable_keychain(&orch, &id);
    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    assert!(finish(&orch, &reference).await.is_err());
    assert_eq!(cli.actions(&id), ["logout", "logout"]);

    cli.fail_logout.store(false, Ordering::Relaxed);
    cli.keychain_unusable.store(true, Ordering::Relaxed);
    let (reference, _) = begin(&orch, cli.clone(), SignInTarget::Account(id.clone())).await;
    finish(&orch, &reference).await.unwrap();
    assert_eq!(
        cli.actions(&id),
        ["logout", "logout", "logout", "replace", "login", "status"]
    );
    assert!(!agy_account(&orch, &id).unwrap().signed_in_elsewhere());
}

#[test]
fn the_login_warning_follows_the_account_commands_run_under() {
    let host = |colocated, machine, account| CommandHost {
        colocated,
        machine,
        account,
    };
    let judge = |hosts: Vec<CommandHost<'static>>| {
        judge_command_account(hosts.into_iter(), "here", Some(1000))
    };
    assert_eq!(judge(vec![host(true, None, None)]), CommandAccount::Shared);
    assert_eq!(
        judge(vec![host(false, Some("here\n"), Some(1000))]),
        CommandAccount::Shared
    );
    assert_eq!(
        judge(vec![
            host(false, Some("here"), Some(1002)),
            host(false, Some("elsewhere"), Some(1000)),
        ]),
        CommandAccount::Separate
    );
    for unclear in [
        host(false, Some("here"), None),
        host(false, None, Some(1002)),
    ] {
        assert_eq!(judge(vec![unclear]), CommandAccount::Unknown);
    }
}
