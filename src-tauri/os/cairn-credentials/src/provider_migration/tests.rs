use std::sync::Arc;
use std::time::Duration;

use cairn_common::identity::PrincipalRef;
use cairn_secret_store::custody::{KeyCustody, MemoryCustody};
use cairn_secret_store::{
    BrokerKey, MigrationObserver, MigrationState, OutstandingState, SealedFileStore, SecretBackend,
    Via,
};
use serde_json::Value;

use super::*;
use crate::crypto::encrypt_credential;
use crate::store::{
    read_provider_metadata, restore_provider_marker, update_provider_metadata,
    PROVIDER_METADATA_FILENAME,
};
use crate::{SignInExpirySource, API_KEY_FIELD, OAUTH_FIELD};

const V1: &str = include_str!("../../tests/fixtures/provider-migration/v1-identity.yaml");
const V1_RETIRED: &str =
    include_str!("../../tests/fixtures/provider-migration/v1-retired-claude-identity.yaml");
const V2: &str = include_str!("../../tests/fixtures/provider-migration/v2-credentials.yaml");
const EXPECTED: &str = include_str!("../../tests/fixtures/provider-migration/expected.json");

fn expected() -> Value {
    serde_json::from_str(EXPECTED).unwrap()
}

fn machine() -> String {
    expected()["machineId"].as_str().unwrap().into()
}

fn provenance() -> Provenance {
    Provenance {
        requester: None,
        supplier: None,
        supplier_appearance: None,
        writer: PrincipalRef::Machine {
            device_id: "dev_test".into(),
        },
        supplied_at: 1_764_979_200,
        via: Via::Migration,
    }
}

struct Quiet;

impl MigrationObserver for Quiet {
    fn sealing(&self, _write: &SlotWrite) {}
}

struct Home {
    dir: tempfile::TempDir,
    custody: Arc<dyn KeyCustody>,
}

impl Home {
    fn with(files: &[(&str, &str)]) -> Self {
        let home = Self {
            dir: tempfile::tempdir().unwrap(),
            custody: Arc::new(MemoryCustody::new()),
        };
        for (name, content) in files {
            home.write(name, content);
        }
        home
    }

    fn write(&self, name: &str, content: &str) {
        std::fs::write(self.dir.path().join(name), content).unwrap();
    }

    fn text(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.dir.path().join(name)).ok()
    }

    fn source(&self) -> ProviderCredentialSource {
        ProviderCredentialSource {
            machine_id: Box::new(machine),
            ..ProviderCredentialSource::new(
                self.dir.path().to_path_buf(),
                Box::new(|| Ok(provenance())),
            )
        }
    }

    fn open(&self) -> SealedFileStore {
        SealedFileStore::open(
            self.dir.path(),
            self.custody.clone(),
            Duration::from_secs(10),
        )
    }

    fn run(&self, source: &dyn LegacySource) -> SealedFileStore {
        let store = self.open();
        store
            .migrate(&BrokerKey::new(), source, false, &Quiet)
            .unwrap();
        store
    }

    fn migrate(&self) -> SealedFileStore {
        self.run(&self.source())
    }

    fn refuse(&self) -> String {
        let store = self.open();
        let error = store
            .migrate(&BrokerKey::new(), &self.source(), false, &Quiet)
            .unwrap_err();
        assert!(
            store.list(Family::Provider, None).is_err(),
            "a refused home never looks signed out"
        );
        assert!(!is_done(&store));
        error.to_string()
    }

    fn assert_finished(&self, store: &SealedFileStore) {
        assert!(is_done(store), "{:?}", store.outstanding().unwrap());
        assert_eq!(
            self.text(CREDENTIALS_FILENAME).as_deref(),
            Some("version: 3\n")
        );
        assert!(!self.dir.path().join(LEGACY_FILENAME).exists());
        assert!(!self.dir.path().join(PIN_FILENAME).exists());
    }

    fn metadata(&self) -> ProviderMetadata {
        read_provider_metadata(self.dir.path()).unwrap().unwrap()
    }

    fn accounts(&self, store: &SealedFileStore) -> CredentialStore {
        map_account_secrets(self.metadata().store, |_, field, slot| {
            store
                .unseal_slot(&BrokerKey::new(), &slot)
                .unwrap()
                .and_then(|unsealed| unsealed.value.field(field).map(str::to_string))
                .ok_or_else(|| format!("no {field}"))
        })
        .unwrap()
    }
}

fn is_done(store: &SealedFileStore) -> bool {
    store.migration(CREDENTIALS_FILENAME).unwrap() == Some(MigrationState::Done)
}

fn states(store: &SealedFileStore) -> Vec<OutstandingState> {
    store
        .outstanding()
        .unwrap()
        .into_iter()
        .map(|outstanding| outstanding.state)
        .collect()
}

fn without_generated(mut store: Value) -> Value {
    for (list, keys) in [
        ("accounts", &["id", "createdAt", "plan"][..]),
        ("gitIdentities", &["id"]),
        ("retiredLogins", &["retiredAt"]),
    ] {
        for row in store
            .get_mut(list)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            for key in keys {
                row.as_object_mut().unwrap().remove(*key);
            }
        }
    }
    store
}

fn snapshot(case: &str) -> Value {
    let mut case = expected()["cases"][case].take();
    for (list, key, value) in [
        ("accounts", "id", Value::from("x")),
        ("accounts", "createdAt", Value::from(0)),
        ("gitIdentities", "id", Value::from("x")),
        ("retiredLogins", "retiredAt", Value::from(0)),
    ] {
        for row in case[list].as_array_mut().unwrap() {
            let row = row.as_object_mut().unwrap();
            row.entry(key).or_insert_with(|| value.clone());
        }
    }
    let mut store: CredentialStore = serde_json::from_value(case).unwrap();
    for account in &mut store.accounts {
        if let ProviderAuth::AgyProfile { host_id } = &mut account.auth {
            *host_id = crate::crypto::machine_marker(host_id);
        }
    }
    serde_json::to_value(store).unwrap()
}

fn same(actual: &CredentialStore, expected: Value, generated: bool) -> bool {
    let actual = serde_json::to_value(actual).unwrap();
    if generated {
        without_generated(actual) == without_generated(expected)
    } else {
        actual == expected
    }
}

enum StopAfter {
    Sealing,
    Metadata,
    Marker,
}

struct Stops {
    inner: ProviderCredentialSource,
    after: StopAfter,
}

impl LegacySource for Stops {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn families(&self) -> &'static [Family] {
        self.inner.families()
    }

    fn group_prefixes(&self) -> &'static [&'static str] {
        self.inner.group_prefixes()
    }

    fn lock(&self) -> Result<SourceGuard, Unavailable> {
        self.inner.lock()
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        self.inner.list()
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        self.inner.read(entry)
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        if !matches!(self.after, StopAfter::Sealing) {
            self.inner.record_accounts(&moved[0]).unwrap();
        }
        if matches!(self.after, StopAfter::Marker) {
            write_provider_refusal_marker(&self.inner.config_dir).unwrap();
        }
        vec![Err("stopped".into())]
    }
}

fn stop(home: &Home, after: StopAfter) -> SealedFileStore {
    let store = home.run(&Stops {
        inner: home.source(),
        after,
    });
    assert!(!is_done(&store));
    store
}

fn v2_with(token: &str, extra: &str) -> String {
    let encrypted = encrypt_credential(token, &machine()).unwrap();
    format!(
        "version: 2\nuserId: user\naccounts:\n  - id: acc_codex\n    label: Codex\n    \
         apiProvider: openai\n    source: configured\n    sortOrder: 0\n    createdAt: 1\n    \
         auth:\n      type: oauth_token\n      encrypted: {encrypted}\n{extra}"
    )
}

fn codex_token(accounts: &CredentialStore) -> &str {
    match &accounts.accounts[0].auth {
        ProviderAuth::OAuthToken { value } => value,
        _ => panic!("expected the Codex login"),
    }
}

#[test]
fn the_v2_file_moves_whole_and_keeps_no_secret_outside_its_slots() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let store = home.migrate();
    home.assert_finished(&store);
    let accounts = home.accounts(&store);
    assert!(same(&accounts, snapshot("v2-credentials.yaml"), false));

    let slots = store.list(Family::Provider, None).unwrap();
    let fields = |id: &str| {
        let meta = slots.iter().find(|slot| slot.locator.owner == id).unwrap();
        let account = accounts.accounts.iter().find(|account| account.id == id);
        let (locator, label) = provider_slot(account.unwrap()).unwrap();
        assert_eq!((&meta.locator, &meta.label), (&locator, &label));
        let unsealed = store
            .unseal_slot(&BrokerKey::new(), &meta.slot_ref)
            .unwrap()
            .unwrap();
        let names: Vec<String> = unsealed.value.field_names().map(str::to_string).collect();
        names
    };
    assert_eq!(slots.len(), 6, "one slot for each account with a secret");
    assert_eq!(fields("acc_fixture_claude"), [OAUTH_FIELD]);
    assert_eq!(fields("acc_fixture_relay"), [API_KEY_FIELD]);
    assert_eq!(
        fields("acc_fixture_custom"),
        [API_KEY_FIELD, "header:x-a-fixture", "header:x-z-fixture"]
    );

    let metadata = home.text(PROVIDER_METADATA_FILENAME).unwrap();
    let sealed = home.text(cairn_secret_store::SECRET_STORE_FILE).unwrap();
    assert!(!metadata.contains("synthetic-foreign-agy-machine"));
    assert!(accounts
        .accounts
        .iter()
        .any(|account| account.api_provider == ApiProvider::Agy && account.signed_in_elsewhere()));
    for token in ["synthetic-claude-refresh", "synthetic-codex-refresh"] {
        assert!(!metadata.contains(token) && !sealed.contains(token));
    }
    map_account_secrets(accounts, |id, field, secret| {
        assert!(!metadata.contains(&secret), "{id} {field}");
        assert!(!sealed.contains(&secret), "{id} {field}");
        Ok::<_, ()>(())
    })
    .unwrap();
    #[cfg(unix)]
    for name in [PROVIDER_METADATA_FILENAME, CREDENTIALS_FILENAME] {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(home.dir.path().join(name))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
}

#[test]
fn v1_files_move_from_either_name() {
    for (name, case, content) in [
        (LEGACY_FILENAME, "v1-identity.yaml", V1),
        (CREDENTIALS_FILENAME, "v1-identity.yaml", V1),
        (
            LEGACY_FILENAME,
            "v1-retired-claude-identity.yaml",
            V1_RETIRED,
        ),
    ] {
        let home = Home::with(&[(name, content)]);
        let store = home.migrate();
        home.assert_finished(&store);
        assert!(
            same(&home.accounts(&store), snapshot(case), true),
            "{name} {case}"
        );
    }
}

#[test]
fn subscription_details_are_readable_without_opening_a_slot() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    drop(home.migrate());
    let metadata = home.metadata();
    assert_eq!(
        metadata.subscriptions.keys().collect::<Vec<_>>(),
        ["acc_fixture_claude", "acc_fixture_codex"]
    );
    let claude = &metadata.subscriptions["acc_fixture_claude"];
    let expiry = claude.sign_in_expiry.unwrap();
    assert_eq!(expiry.expires_at, 1_901_000_000);
    assert_eq!(expiry.source, SignInExpirySource::Provider);
    assert_eq!(
        claude.rate_limit_tier.as_deref(),
        Some("default_claude_max_5x")
    );
    assert_eq!(claude.expired_slot, None);
    let codex = &metadata.subscriptions["acc_fixture_codex"];
    assert_eq!(
        codex.chatgpt_account_id.as_deref(),
        Some("synthetic-chatgpt-account")
    );

    let home = Home::with(&[(LEGACY_FILENAME, V1)]);
    drop(home.migrate());
    let metadata = home.metadata();
    let codex = metadata
        .accounts
        .iter()
        .find(|account| account.api_provider == ApiProvider::OpenAI)
        .unwrap();
    assert_eq!(
        codex.plan.as_deref(),
        Some("plus"),
        "a plan recorded only inside the login"
    );
}

#[test]
fn an_expired_sign_in_stays_held_against_the_login_that_moved() {
    let hold = "    health:\n      capturedAt: 1\n      held:\n        since: 1\n        \
                kind: sign_in_expired\n        detail: expired\n";
    let home = Home::with(&[(CREDENTIALS_FILENAME, &v2_with("token", hold))]);
    let store = home.migrate();
    home.assert_finished(&store);
    let slot = &store.list(Family::Provider, None).unwrap()[0];
    let metadata = home.metadata();
    assert_eq!(
        metadata.accounts[0].health.as_ref().unwrap().held.as_ref(),
        Some(&crate::AccountHold {
            since: 1,
            kind: AccountHoldKind::SignInExpired,
            detail: "expired".into(),
        })
    );
    assert_eq!(
        metadata.subscriptions["acc_codex"].expired_slot,
        Some(ProviderSlotVersion {
            slot_ref: slot.slot_ref.clone(),
            generation: slot.generation,
        })
    );
}

#[test]
fn the_codex_account_id_comes_from_the_access_token_before_the_stored_copy() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let claims = r#"{"https://api.openai.com/auth":{"chatgpt_account_id":"claimed"}}"#;
    let token = format!("h.{}.s", URL_SAFE_NO_PAD.encode(claims));
    let login = |access: &str| {
        serde_json::json!({"tokens": {"access_token": access, "account_id": "stored"}}).to_string()
    };
    assert_eq!(
        chatgpt_account_id(&login(&token)).as_deref(),
        Some("claimed")
    );
    assert_eq!(
        chatgpt_account_id(&login("opaque")).as_deref(),
        Some("stored")
    );
}

#[test]
fn a_file_with_no_secrets_still_moves() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, "version: 2\nuserId: user\n")]);
    let store = home.migrate();
    home.assert_finished(&store);
    assert_eq!(home.accounts(&store).user_id, "user");
    assert!(store.list(Family::Provider, None).unwrap().is_empty());
}

#[test]
fn an_empty_home_is_signed_out_and_writes_no_account_files() {
    let home = Home::with(&[]);
    let store = home.migrate();
    assert!(store.list(Family::Provider, None).unwrap().is_empty());
    assert!(!is_done(&store), "a file that appears later is still moved");
    for name in [
        CREDENTIALS_FILENAME,
        PROVIDER_METADATA_FILENAME,
        PIN_FILENAME,
    ] {
        assert!(!home.dir.path().join(name).exists(), "{name}");
    }
}

#[test]
fn a_bad_canonical_file_blocks_and_never_falls_back_to_the_shadow() {
    let truncated = V2.replacen("encryptedOauth: \"AZ", "encryptedOauth: \"BZ", 1);
    assert_ne!(truncated, V2);
    for content in ["version: 999\n", ": not yaml: [", truncated.as_str()] {
        let home = Home::with(&[(CREDENTIALS_FILENAME, content), (LEGACY_FILENAME, V1)]);
        let reason = home.refuse();
        assert!(reason.contains(CREDENTIALS_FILENAME), "{reason}");
        assert_eq!(home.text(CREDENTIALS_FILENAME).as_deref(), Some(content));
        assert_eq!(home.text(LEGACY_FILENAME).as_deref(), Some(V1));
        assert!(!home.dir.path().join(PROVIDER_METADATA_FILENAME).exists());
    }
}

#[cfg(unix)]
#[test]
fn a_dangling_canonical_file_blocks_and_never_falls_back_to_the_shadow() {
    let home = Home::with(&[(LEGACY_FILENAME, V1)]);
    let canonical = home.dir.path().join(CREDENTIALS_FILENAME);
    std::os::unix::fs::symlink("missing", &canonical).unwrap();
    home.refuse();
    assert_eq!(home.text(LEGACY_FILENAME).as_deref(), Some(V1));
    assert!(canonical.symlink_metadata().unwrap().is_symlink());
}

#[test]
fn another_computers_file_is_kept_and_blocks() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let store = home.open();
    let source = ProviderCredentialSource {
        machine_id: Box::new(|| "another-machine".into()),
        ..home.source()
    };
    assert!(store
        .migrate(&BrokerKey::new(), &source, false, &Quiet)
        .is_err());
    assert!(store.list(Family::Provider, None).is_err());
    assert_eq!(home.text(CREDENTIALS_FILENAME).as_deref(), Some(V2));
    let store = home.migrate();
    home.assert_finished(&store);
}

#[test]
fn duplicate_accounts_and_headers_block_without_naming_a_value() {
    let accounts = v2_with("one", "");
    let row = accounts.split_once("accounts:\n").unwrap().1;
    let twice = format!("{accounts}{row}");
    let headers = V2.replacen("\"x-a-fixture\"", "\"X-Z-Fixture\"", 1);
    assert_ne!(headers, V2);
    for content in [twice, headers] {
        let home = Home::with(&[(CREDENTIALS_FILENAME, &content)]);
        let reason = home.refuse();
        assert!(!reason.contains("synthetic"), "{reason}");
        assert_eq!(
            home.text(CREDENTIALS_FILENAME).as_deref(),
            Some(content.as_str())
        );
    }
}

#[test]
fn a_stop_at_any_step_is_finished_by_the_next_run_with_the_same_slots() {
    for after in [StopAfter::Sealing, StopAfter::Metadata, StopAfter::Marker] {
        let home = Home::with(&[(CREDENTIALS_FILENAME, V2), (LEGACY_FILENAME, V1)]);
        let marked = matches!(after, StopAfter::Marker);
        let store = stop(&home, after);
        let slots = store.list(Family::Provider, None).unwrap();
        assert_eq!(home.text(LEGACY_FILENAME).as_deref(), Some(V1));
        if !marked {
            assert_eq!(home.text(CREDENTIALS_FILENAME).as_deref(), Some(V2));
            assert!(read_provider_metadata(home.dir.path()).is_err());
        }
        drop(store);

        let store = home.migrate();
        home.assert_finished(&store);
        assert_eq!(store.list(Family::Provider, None).unwrap(), slots);
        assert!(same(
            &home.accounts(&store),
            snapshot("v2-credentials.yaml"),
            false
        ));
    }
}

#[test]
fn a_metadata_write_that_fails_leaves_the_original_and_retries() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let blocker = home.dir.path().join(PROVIDER_METADATA_FILENAME);
    let store = home.open();
    let source = home.source();
    let blocked = Stops {
        inner: home.source(),
        after: StopAfter::Sealing,
    };
    store
        .migrate(&BrokerKey::new(), &blocked, false, &Quiet)
        .unwrap();
    std::fs::create_dir(&blocker).unwrap();
    store
        .migrate(&BrokerKey::new(), &source, false, &Quiet)
        .unwrap();
    assert!(matches!(
        states(&store)[..],
        [OutstandingState::OriginalRemains(Some(_))]
    ));
    assert_eq!(home.text(CREDENTIALS_FILENAME).as_deref(), Some(V2));

    std::fs::remove_dir(&blocker).unwrap();
    store
        .migrate(&BrokerKey::new(), &source, false, &Quiet)
        .unwrap();
    home.assert_finished(&store);
}

#[test]
fn a_shadow_that_cannot_be_removed_is_retried_after_the_marker_lands() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let shadow = home.dir.path().join(LEGACY_FILENAME);
    std::fs::create_dir(&shadow).unwrap();
    let store = home.migrate();
    assert!(!is_done(&store));
    assert_eq!(
        home.text(CREDENTIALS_FILENAME).as_deref(),
        Some("version: 3\n")
    );
    let accounts = home.accounts(&store);
    drop(store);

    std::fs::remove_dir(&shadow).unwrap();
    home.write(LEGACY_FILENAME, V1);
    let store = home.migrate();
    home.assert_finished(&store);
    let after = serde_json::to_value(home.accounts(&store)).unwrap();
    assert!(same(&accounts, after, false));
}

#[test]
fn a_file_changed_after_sealing_blocks_and_keeps_both_logins() {
    for after in [StopAfter::Sealing, StopAfter::Metadata] {
        let home = Home::with(&[(CREDENTIALS_FILENAME, &v2_with("spent", ""))]);
        drop(stop(&home, after));
        let renewed = v2_with("renewed", "");
        home.write(CREDENTIALS_FILENAME, &renewed);

        for _ in 0..2 {
            let store = home.migrate();
            assert!(!is_done(&store));
            let states = states(&store);
            assert!(
                states.iter().any(
                    |state| matches!(state, OutstandingState::Failed(reason) if reason == CHANGED)
                ),
                "{states:?}"
            );
            assert_eq!(
                home.text(CREDENTIALS_FILENAME).as_deref(),
                Some(renewed.as_str())
            );
            assert!(read_provider_metadata(home.dir.path()).is_err());
        }
    }
}

#[test]
fn a_file_changed_before_anything_was_sealed_is_imported() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, &v2_with("spent", ""))]);
    home.source().pin("digest-of-a-file-never-sealed").unwrap();
    let store = home.migrate();
    home.assert_finished(&store);
    assert_eq!(codex_token(&home.accounts(&store)), "spent");
}

#[test]
fn an_old_file_put_back_after_the_move_is_never_imported() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, &v2_with("current", ""))]);
    let store = home.migrate();
    home.assert_finished(&store);
    store
        .write(|tx| {
            tx.set_migration(CREDENTIALS_FILENAME, MigrationState::Pending);
            Ok(())
        })
        .unwrap();
    drop(store);

    home.write(CREDENTIALS_FILENAME, &v2_with("older", ""));
    let store = home.migrate();
    home.assert_finished(&store);
    assert_eq!(codex_token(&home.accounts(&store)), "current");
}

#[test]
fn an_overwritten_marker_is_restored_after_the_move_is_done_without_importing() {
    let restores: [fn(&Path); 2] = [
        |home| assert!(restore_provider_marker(home).unwrap()),
        |home| {
            let unused = || panic!("the existing metadata must be read");
            update_provider_metadata(home, unused, |_| Ok(((), false))).unwrap();
        },
    ];
    for restore in restores {
        let home = Home::with(&[(CREDENTIALS_FILENAME, &v2_with("current", ""))]);
        let store = home.migrate();
        home.assert_finished(&store);
        let before = home.text(PROVIDER_METADATA_FILENAME);
        let slots = store.list(Family::Provider, None).unwrap();
        drop(store);

        home.write(CREDENTIALS_FILENAME, &v2_with("older", ""));
        let store = home.migrate();
        assert_eq!(
            codex_token(&home.accounts(&store)),
            "current",
            "readable before the marker is back"
        );
        restore(home.dir.path());
        home.assert_finished(&store);
        assert!(!restore_provider_marker(home.dir.path()).unwrap());
        assert_eq!(home.text(PROVIDER_METADATA_FILENAME), before);
        assert_eq!(store.list(Family::Provider, None).unwrap(), slots);
    }
}

#[test]
fn provider_usage_health_and_plan_metadata_do_not_write_sealed_slots() {
    use cairn_models_types::usage::{ProviderUsageScope, ProviderUsageWindow};

    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let store = home.migrate();
    let slots = store.list(Family::Provider, None).unwrap();
    let sealed_path = home.dir.path().join(cairn_secret_store::SECRET_STORE_FILE);
    let bytes = std::fs::read(&sealed_path).unwrap();

    update_provider_metadata(
        home.dir.path(),
        || panic!("migration published the metadata"),
        |metadata| {
            let account = metadata
                .accounts
                .iter_mut()
                .find(|account| account.id == "acc_fixture_claude")
                .unwrap();
            account.plan = Some("pro".into());
            let health = account.health.get_or_insert_with(Default::default);
            health.captured_at = 42;
            health.windows.push(ProviderUsageWindow {
                id: "synthetic-session".into(),
                label: "Session".into(),
                scope: ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 10.0,
                remaining_percent: 90.0,
                resets_at: None,
                reset_at_text: None,
                window_duration_mins: None,
            });
            Ok(((), true))
        },
    )
    .unwrap();

    let metadata = home.metadata();
    let account = metadata
        .accounts
        .iter()
        .find(|account| account.id == "acc_fixture_claude")
        .unwrap();
    assert_eq!(account.plan.as_deref(), Some("pro"));
    let health = account.health.as_ref().unwrap();
    assert_eq!(health.captured_at, 42);
    assert!(health
        .windows
        .iter()
        .any(|window| window.id == "synthetic-session"));
    assert!(std::fs::read(&sealed_path).unwrap() == bytes);
    assert_eq!(store.list(Family::Provider, None).unwrap(), slots);
}

#[test]
fn account_details_are_read_without_waiting_for_a_writer() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    drop(home.migrate());
    let _writer =
        acquire_credential_lease(home.dir.path(), CREDENTIAL_STORE_LEASE, Duration::ZERO).unwrap();
    let started = Instant::now();
    home.metadata();
    assert!(!restore_provider_marker(home.dir.path()).unwrap());
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn an_unfinished_move_is_not_restored_as_finished() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    drop(stop(&home, StopAfter::Metadata));
    assert!(!restore_provider_marker(home.dir.path()).unwrap());
    assert_eq!(home.text(CREDENTIALS_FILENAME).as_deref(), Some(V2));
}

#[cfg(unix)]
#[test]
fn a_moved_store_opens_on_another_machine_only_with_its_key_file() {
    use cairn_secret_store::custody::KeyFileCustody;
    use std::os::unix::fs::DirBuilderExt;

    let key_name = "secret-store-prod.key";
    let with_keys = |keys: &Path| Home {
        dir: tempfile::tempdir().unwrap(),
        custody: Arc::new(KeyFileCustody::new(keys.join(key_name))),
    };
    let keys = tempfile::tempdir().unwrap();
    let private = |name: &str| {
        let path = keys.path().join(name);
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        path
    };
    let (source_keys, target_keys, no_keys) =
        (private("source"), private("target"), private("none"));

    let source = with_keys(&source_keys);
    source.write(CREDENTIALS_FILENAME, V2);
    let store = source.migrate();
    source.assert_finished(&store);
    let slots = store.list(Family::Provider, None).unwrap();
    let metadata = serde_json::to_value(source.metadata()).unwrap();
    drop(store);

    let transfer = |to: &Home| {
        for name in [
            PROVIDER_METADATA_FILENAME,
            CREDENTIALS_FILENAME,
            cairn_secret_store::SECRET_STORE_FILE,
        ] {
            std::fs::copy(source.dir.path().join(name), to.dir.path().join(name)).unwrap();
        }
    };
    let reopen = |home: &Home| {
        let store = home.open();
        let unrelated = ProviderCredentialSource {
            machine_id: Box::new(|| panic!("the old machine ID is not needed after the move")),
            ..home.source()
        };
        store.govern(&[&unrelated]);
        let moved = store.migrate(&BrokerKey::new(), &unrelated, false, &Quiet);
        (store, moved)
    };

    let target = with_keys(&target_keys);
    transfer(&target);
    std::fs::copy(source_keys.join(key_name), target_keys.join(key_name)).unwrap();
    let (store, moved) = reopen(&target);
    moved.unwrap();
    target.assert_finished(&store);
    assert_eq!(store.list(Family::Provider, None).unwrap(), slots);
    assert_eq!(serde_json::to_value(target.metadata()).unwrap(), metadata);
    assert!(same(
        &target.accounts(&store),
        snapshot("v2-credentials.yaml"),
        false
    ));

    let keyless = with_keys(&no_keys);
    transfer(&keyless);
    let (store, moved) = reopen(&keyless);
    assert!(moved.is_err());
    assert!(
        store.list(Family::Provider, None).is_err(),
        "unavailable, not signed out"
    );
    assert!(store.lookup(&slots[0].locator).is_err());
    assert!(store
        .unseal_slot(&BrokerKey::new(), &slots[0].slot_ref)
        .is_err());
    assert!(!no_keys.join(key_name).exists(), "no replacement key");
    assert_eq!(
        keyless.text(cairn_secret_store::SECRET_STORE_FILE),
        source.text(cairn_secret_store::SECRET_STORE_FILE)
    );
}

#[test]
fn a_marker_without_its_metadata_blocks() {
    let home = Home::with(&[
        (CREDENTIALS_FILENAME, "version: 3\n"),
        (LEGACY_FILENAME, V1),
    ]);
    home.refuse();
    assert_eq!(home.text(LEGACY_FILENAME).as_deref(), Some(V1));
}

#[test]
fn a_file_that_disappears_after_sealing_blocks() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    drop(stop(&home, StopAfter::Sealing));
    std::fs::remove_file(home.dir.path().join(CREDENTIALS_FILENAME)).unwrap();
    let reason = home.refuse();
    assert!(reason.contains("disappeared"), "{reason}");
}

#[cfg(any(unix, windows))]
#[test]
fn the_lock_waits_for_a_renewal_and_holds_out_new_ones() {
    let home = Home::with(&[(CREDENTIALS_FILENAME, V2)]);
    let source = home.source();
    let soon = || Instant::now() + Duration::from_millis(100);
    let take = |scope: &str| acquire_credential_lease(home.dir.path(), scope, Duration::ZERO);
    let scopes = [
        "claude-oauth-acc_fixture_claude",
        "openai-oauth-acc_fixture_codex",
        CREDENTIAL_STORE_LEASE,
    ];
    for scope in scopes {
        let renewing = take(scope).unwrap();
        assert!(source.lock_by(soon()).is_err(), "{scope}");
        drop(renewing);
    }
    let held = source.lock_by(soon()).unwrap();
    for scope in scopes {
        assert!(take(scope).is_err(), "{scope}");
    }
    drop(held);
    for scope in scopes {
        take(scope).unwrap();
    }
}
