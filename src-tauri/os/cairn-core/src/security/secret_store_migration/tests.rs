use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use cairn_secret_store::custody::MemoryCustody;
use cairn_secret_store::{
    Expected, GroupGeneration, LegacySource, MigrationState, OutstandingState, SealedFileStore,
    SecretBackend, SlotKind, DEFAULT_DEADLINE,
};
use zeroize::Zeroizing;

use super::inference::InferenceKeySource;
use super::items::{ItemRead, Items};
use super::keychain::KeychainSource;
use super::{home_role, HomeRole};
use crate::config::secrets::Place;
use crate::security::broker::store::migrate;
use crate::security::mcp_oauth::store::{AUTH_FIELD, PENDING_FIELD};
use cairn_core_base::keychain_items::ItemId;

const REPO: &str = "/Users/me/repo";

#[derive(Clone)]
enum Held {
    Text(String),
    NotText,
    Denied,
}

#[derive(Clone, Default)]
struct Keychain {
    items: Arc<Mutex<BTreeMap<(String, String), Held>>>,
    absent: Arc<Mutex<bool>>,
    touched: Arc<Mutex<usize>>,
    shared_checkout: Arc<Mutex<bool>>,
    unidentified: Arc<Mutex<bool>>,
    reads: Arc<Mutex<usize>>,
}

impl Keychain {
    fn hold(&self, family: &str, account: &str, held: Held) {
        self.items
            .lock()
            .unwrap()
            .insert((format!("computer.cairn.{family}"), account.into()), held);
    }

    fn text(&self, family: &str, account: &str, value: &str) {
        self.hold(family, account, Held::Text(value.into()));
    }

    fn accounts(&self) -> Vec<String> {
        self.items
            .lock()
            .unwrap()
            .keys()
            .map(|(service, account)| format!("{service} {account}"))
            .collect()
    }

    fn source(&self, copies: bool) -> KeychainSource {
        let shared = self.shared_checkout.clone();
        let unidentified = self.unidentified.clone();
        KeychainSource {
            env: "prod".into(),
            copies,
            items: Box::new(self.clone()),
            projects_at: Box::new(move |path| {
                Ok(match (path == REPO, *shared.lock().unwrap()) {
                    (false, _) => Vec::new(),
                    (true, false) => vec!["p-1".into()],
                    (true, true) => vec!["p-1".into(), "p-2".into()],
                })
            }),
            endpoint_is_live: Box::new(|id| Ok(id == "src_live")),
            installation_id: Box::new(move || match *unidentified.lock().unwrap() {
                false => Ok("installation-1".into()),
                true => Err("this installation's id could not be read".into()),
            }),
            left: Mutex::new(Vec::new()),
        }
    }

    fn inference(&self, copies: bool) -> InferenceKeySource {
        InferenceKeySource {
            env: "prod".into(),
            copies,
            items: Box::new(self.clone()),
            installation_id: Box::new(|| Ok("installation-1".into())),
        }
    }
}

impl Items for Keychain {
    fn list(&self) -> Result<Option<Vec<ItemId>>, String> {
        *self.touched.lock().unwrap() += 1;
        if *self.absent.lock().unwrap() {
            return Ok(None);
        }
        Ok(Some(
            self.items
                .lock()
                .unwrap()
                .keys()
                .map(|(service, account)| ItemId {
                    service: service.clone(),
                    account: account.clone(),
                })
                .collect(),
        ))
    }

    fn read(&self, id: &ItemId) -> ItemRead {
        *self.reads.lock().unwrap() += 1;
        let key = (id.service.clone(), id.account.clone());
        match self.items.lock().unwrap().get(&key) {
            Some(Held::Text(value)) => ItemRead::Value(Zeroizing::new(value.clone())),
            Some(Held::NotText) => ItemRead::NotText,
            Some(Held::Denied) => ItemRead::Unavailable("access was denied"),
            None => ItemRead::Gone,
        }
    }

    fn delete(&self, id: &ItemId) -> Result<(), String> {
        let key = (id.service.clone(), id.account.clone());
        self.items.lock().unwrap().remove(&key);
        Ok(())
    }
}

struct Home {
    dir: tempfile::TempDir,
    custody: Arc<MemoryCustody>,
}

impl Home {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            custody: Arc::new(MemoryCustody::new()),
        }
    }

    fn open(&self, source: &dyn LegacySource) -> SealedFileStore {
        let store = SealedFileStore::open(self.dir.path(), self.custody.clone(), DEFAULT_DEADLINE);
        store.govern(&[source]);
        store
    }
}

fn run(store: &SealedFileStore, source: &dyn LegacySource) {
    migrate(store, source, true, &|| {}).unwrap();
}

fn place(key: &str) -> Place {
    Place::resolve(key, |path| Ok((path == REPO).then(|| "p-1".to_string())))
        .unwrap()
        .unwrap()
}

fn text(store: &SealedFileStore, at: &cairn_secret_store::Locator, field: &str) -> Option<String> {
    let meta = store.lookup(at).unwrap()?;
    crate::security::broker::store::text_for_test(store, &meta.slot_ref, field)
}

fn witness(counter: u64, state: &str) -> String {
    format!(r#"{{"v":1,"incarnation":"inc-1","counter":{counter},"state":"{state}"}}"#)
}

fn auth(token: &str) -> serde_json::Value {
    serde_json::json!({
        "issuer": "https://issuer.test",
        "resource": "https://mcp.test",
        "authorization_endpoint": "https://issuer.test/authorize",
        "token_endpoint": "https://issuer.test/token",
        "client_id": "client",
        "client_secret": "client-secret-value",
        "access_token": token,
        "refresh_token": "refresh-value",
        "scopes": ["read"],
    })
}

fn witnessed(token: &str, counter: u64) -> String {
    serde_json::json!({
        "auth": auth(token),
        "generation": {"incarnation": "oauth-1", "counter": counter},
    })
    .to_string()
}

fn generation(incarnation: &str, counter: u64) -> Option<GroupGeneration> {
    Some(GroupGeneration {
        incarnation: incarnation.into(),
        counter,
    })
}

#[test]
fn every_account_shape_moves_with_its_exact_generation_and_other_items_are_untouched() {
    let keychain = Keychain::default();
    let project = format!("project/{REPO}/linear");
    let values = [
        ("linear", "LINEAR_KEY", SlotKind::Secret),
        (project.as_str(), "LINEAR_KEY", SlotKind::Secret),
        ("pack:tavily/api-key", "TAVILY_KEY", SlotKind::Secret),
        ("channel/telegram", "BOT_TOKEN", SlotKind::Secret),
        ("matlab", "MATLAB_BIN", SlotKind::Configuration),
    ];
    for (key, var, kind) in values {
        let prefix = match kind {
            SlotKind::Secret => "",
            SlotKind::Configuration => "config:",
        };
        keychain.text(
            "mcp.prod",
            &format!("{prefix}{key}/{var}"),
            &format!("value of {key}"),
        );
    }
    keychain.text("mcp-witness.prod", "linear", &witness(14, "stable"));
    keychain.text("mcp-witness.prod", &project, &witness(8, "updating"));
    keychain.text("mcp-witness.prod", "matlab", "{not json");
    keychain.text("mcp-oauth.prod", "linear", &witnessed("access-value", 5));
    keychain.text(
        "mcp-oauth.prod",
        "notion",
        r#"{"tombstone":{"incarnation":"oauth-2","counter":3}}"#,
    );
    keychain.text("mcp-oauth.prod", "old", &auth("unwitnessed").to_string());
    let now = chrono::Utc::now().timestamp();
    for (pack, created_at) in [("fresh", now), ("stale", now - 3600)] {
        keychain.text(
            "mcp-oauth.prod",
            &format!("pack:{pack}/login/pending"),
            &format!(r#"{{"state":"s","code_verifier":"v","created_at":{created_at}}}"#),
        );
    }
    keychain.text("ingress-endpoint.prod", "src_live", "hook-secret");
    keychain.text("ingress-endpoint.prod", "src_revoked", "dead-secret");
    let foreign = [
        ("mcp.dev", "linear/LINEAR_KEY"),
        ("mcp.prod2", "linear/LINEAR_KEY"),
        ("inference-deployment.prod", "d-1"),
        ("secret-store.prod", "data-key"),
    ];
    for (family, account) in foreign {
        keychain.text(family, account, "foreign");
    }

    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);

    for (key, var, kind) in values {
        assert_eq!(
            text(&store, &place(key).value(var, kind).unwrap(), "value"),
            Some(format!("value of {key}")),
            "{key}"
        );
    }
    let group = |name: String| store.group_generation(&name).unwrap();
    let linear = place("linear");
    assert_eq!(group(linear.static_group()), generation("inc-1", 14));
    assert_eq!(
        group(place(&project).static_group()),
        generation("inc-1", 9)
    );
    assert_eq!(group(place("matlab").static_group()).unwrap().counter, 0);
    assert_eq!(group(linear.oauth_group()), generation("oauth-1", 5));
    let signed_in = linear.oauth(AUTH_FIELD).unwrap();
    for (field, value) in [
        ("access_token", "access-value"),
        ("refresh_token", "refresh-value"),
        ("client_secret", "client-secret-value"),
    ] {
        assert_eq!(text(&store, &signed_in, field).as_deref(), Some(value));
    }
    let signed_out = place("notion");
    assert_eq!(group(signed_out.oauth_group()), generation("oauth-2", 3));
    assert!(store
        .lookup(&signed_out.oauth(AUTH_FIELD).unwrap())
        .unwrap()
        .is_none());
    assert!(group(place("old").oauth_group()).is_some());
    for (pack, kept) in [("fresh", true), ("stale", false)] {
        let at = place(&format!("pack:{pack}/login"))
            .oauth(PENDING_FIELD)
            .unwrap();
        assert_eq!(store.lookup(&at).unwrap().is_some(), kept, "{pack}");
    }
    for (id, secret) in [("src_live", Some("hook-secret")), ("src_revoked", None)] {
        let at = crate::ingress::custody::locator(id).unwrap();
        assert_eq!(text(&store, &at, "secret").as_deref(), secret);
    }

    let mut kept: Vec<_> = foreign
        .map(|(family, account)| format!("computer.cairn.{family} {account}"))
        .into();
    kept.sort();
    assert_eq!(keychain.accounts(), kept);
    assert_eq!(
        store.migration("keychain").unwrap(),
        Some(MigrationState::Done)
    );
    let file = std::fs::read_to_string(store.path()).unwrap();
    assert!(!file.contains("access-value") && !file.contains("hook-secret"));
}

#[test]
fn unreadable_items_are_reported_and_never_absent() {
    let keychain = Keychain::default();
    keychain.hold("mcp.prod", "denied/KEY", Held::Denied);
    keychain.hold("mcp.prod", "garbled/KEY", Held::NotText);
    keychain.text("mcp-oauth.prod", "broken", "{corrupt");
    keychain.text("mcp.prod", "fine/KEY", "fine-value");
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);

    let value = |key: &str| place(key).value("KEY", SlotKind::Secret).unwrap();
    assert_eq!(
        text(&store, &value("fine"), "value").as_deref(),
        Some("fine-value")
    );
    assert!(store.lookup(&value("denied")).is_err());
    assert!(store.presence(&value("garbled")).is_err());
    assert!(store
        .presence(&place("broken").oauth(AUTH_FIELD).unwrap())
        .is_err());
    assert_eq!(keychain.accounts().len(), 3);
    let labels: Vec<_> = store
        .outstanding()
        .unwrap()
        .into_iter()
        .filter_map(|left| left.label)
        .collect();
    assert_eq!(
        labels,
        ["Sign-in for broken", "KEY for denied", "KEY for garbled"]
    );
}

#[test]
fn a_second_home_copies_values_but_never_sign_ins_and_leaves_every_original() {
    let keychain = Keychain::default();
    keychain.text("mcp.prod", "linear/KEY", "shared-value");
    keychain.text("mcp-witness.prod", "linear", &witness(14, "stable"));
    keychain.text("mcp-oauth.prod", "notion", &witnessed("access-value", 5));
    let before = keychain.accounts();

    let (home, source) = (Home::new(), keychain.source(true));
    let store = home.open(&source);
    run(&store, &source);
    let value = place("linear").value("KEY", SlotKind::Secret).unwrap();
    assert_eq!(
        text(&store, &value, "value").as_deref(),
        Some("shared-value")
    );
    assert!(store
        .lookup(&place("notion").oauth(AUTH_FIELD).unwrap())
        .unwrap()
        .is_none());
    assert_eq!(source.left_behind(&store), ["notion"]);
    store.delete(&value, &[]).unwrap();
    assert_eq!(keychain.accounts(), before);

    let later = Home::new();
    let emptied = Keychain::default().source(true);
    let store = later.open(&emptied);
    run(&store, &emptied);
    assert!(store.lookup(&value).unwrap().is_none());
    assert_eq!(
        store.migration("keychain").unwrap(),
        Some(MigrationState::Done)
    );
}

#[test]
fn a_machine_with_no_keychain_reads_writes_and_never_revives_a_deleted_value() {
    let keychain = Keychain::default();
    keychain.text("mcp.prod", "linear/KEY", "from-before");
    *keychain.absent.lock().unwrap() = true;
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    let at = place("linear").value("KEY", SlotKind::Secret).unwrap();
    assert!(store.lookup(&at).unwrap().is_none());
    assert!(store.outstanding().unwrap().is_empty());
    store.delete(&at, &[]).unwrap();

    *keychain.absent.lock().unwrap() = false;
    let reopened = home.open(&source);
    run(&reopened, &source);
    assert!(reopened.lookup(&at).unwrap().is_none());
    assert!(keychain.accounts().is_empty());
}

#[test]
fn a_project_cairn_no_longer_has_keeps_its_value_under_its_old_key() {
    let keychain = Keychain::default();
    keychain.text("mcp.prod", "project//gone/linear/KEY", "orphan-value");
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    let at = Place::unknown_project("project//gone/linear")
        .value("KEY", SlotKind::Secret)
        .unwrap();
    assert_eq!(text(&store, &at, "value").as_deref(), Some("orphan-value"));
    assert!(keychain.accounts().is_empty());
}

#[test]
fn only_the_modes_own_default_home_takes_the_items() {
    let user = Path::new("/Users/me");
    for (home, env, role) in [
        ("/Users/me/.cairn", "prod", HomeRole::Owns),
        ("/Users/me/.cairn-dev", "dev", HomeRole::Owns),
        ("/srv/cairn", "prod", HomeRole::Copies),
        ("/Users/me/.cairn-dev", "prod", HomeRole::Copies),
        ("/Users/me/.cairn-dev-feature", "dev", HomeRole::Ignores),
        ("/tmp/anything", "dev", HomeRole::Ignores),
        ("/Users/me/.cairn", "dev", HomeRole::Ignores),
    ] {
        assert_eq!(home_role(Path::new(home), user, env), role, "{home} {env}");
    }
}

#[test]
fn a_refresh_racing_a_sign_out_after_the_move_cannot_restore_the_token() {
    let keychain = Keychain::default();
    keychain.text("mcp-oauth.prod", "linear", &witnessed("access-value", 5));
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    let linear = place("linear");
    let at = linear.oauth(AUTH_FIELD).unwrap();
    let started = Expected::from(&store.lookup(&at).unwrap().unwrap());
    store.delete(&at, &[&linear.oauth_group()]).unwrap();
    let auth: crate::security::mcp_oauth::store::StoredAuth =
        serde_json::from_value(auth("refreshed")).unwrap();
    let refreshed = crate::security::mcp_oauth::store::auth_slot(
        &linear,
        "linear",
        &auth,
        crate::security::broker::store::from_this_machine(cairn_secret_store::Via::Refresh)
            .unwrap(),
    )
    .unwrap();
    assert!(store
        .put_if(refreshed, &[&linear.oauth_group()], &started)
        .unwrap()
        .is_none());
    assert!(store.lookup(&at).unwrap().is_none());
    assert_eq!(
        store.group_generation(&linear.oauth_group()).unwrap(),
        generation("oauth-1", 6)
    );
}

#[test]
fn a_catalog_bound_before_the_move_still_matches_after_it() {
    use cairn_packs::server_config::{
        CatalogCredentialContext, CatalogOAuthContext, CatalogOAuthState, CredentialGeneration,
    };

    use crate::config::secrets::{static_witness, StaticWitness};
    use crate::security::mcp_oauth::store::{witness as oauth_witness, OAuthWitness};

    let bound = |incarnation: &str, counter| CredentialGeneration {
        incarnation: incarnation.into(),
        counter,
    };
    let server = "binding-survives";
    let keychain = Keychain::default();
    keychain.text("mcp-witness.prod", server, &witness(14, "stable"));
    keychain.text("mcp-oauth.prod", server, &witnessed("access-value", 5));
    let source = keychain.source(false);
    crate::security::secret_store::open_for_test();
    run(&crate::security::secret_store::sealed().unwrap(), &source);

    let StaticWitness::Stable(static_generation) = static_witness(server) else {
        panic!("the static witness moved");
    };
    let OAuthWitness::SignedIn(oauth) = oauth_witness(server) else {
        panic!("the sign-in moved");
    };
    assert_eq!(
        CatalogCredentialContext {
            static_generation: Some(static_generation),
            oauth: CatalogOAuthState::SignedIn(oauth),
        },
        CatalogCredentialContext {
            static_generation: Some(bound("inc-1", 14)),
            oauth: CatalogOAuthState::SignedIn(CatalogOAuthContext {
                issuer: Some("https://issuer.test".into()),
                resource: "https://mcp.test".into(),
                client_id: "client".into(),
                scopes: vec!["read".into()],
                generation: bound("oauth-1", 5),
            }),
        }
    );
}

#[test]
fn a_checkout_two_projects_share_holds_only_its_own_credentials() {
    let keychain = Keychain::default();
    let project = format!("project/{REPO}/linear");
    keychain.text("mcp.prod", &format!("{project}/KEY"), "project-value");
    keychain.text("mcp-witness.prod", &project, &witness(8, "stable"));
    keychain.text("mcp.prod", "linear/KEY", "workspace-value");
    keychain.text("mcp.prod", "channel/telegram/BOT_TOKEN", "channel-value");
    keychain.text("ingress-endpoint.prod", "src_live", "hook-secret");
    *keychain.shared_checkout.lock().unwrap() = true;

    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    let value = |key: &str, var: &str| place(key).value(var, SlotKind::Secret).unwrap();
    for (at, field, moved) in [
        (value("linear", "KEY"), "value", "workspace-value"),
        (
            value("channel/telegram", "BOT_TOKEN"),
            "value",
            "channel-value",
        ),
        (
            crate::ingress::custody::locator("src_live").unwrap(),
            "secret",
            "hook-secret",
        ),
    ] {
        assert_eq!(text(&store, &at, field).as_deref(), Some(moved));
    }
    for id in ["p-1", "p-2"] {
        let either = Place::resolve(&project, |_| Ok(Some(id.into())))
            .unwrap()
            .unwrap();
        let at = either.value("KEY", SlotKind::Secret).unwrap();
        assert!(store.lookup(&at).is_err(), "{id}");
        assert!(
            store.group_generation(&either.static_group()).is_err(),
            "{id}"
        );
        assert!(
            store.list(at.family, Some(&at.scope)).is_ok(),
            "{id} can still be deleted"
        );
    }
    assert_eq!(keychain.accounts().len(), 2);
    assert!(store.outstanding().unwrap().iter().all(|left| matches!(
        &left.state,
        OutstandingState::Failed(reason) if reason.contains("More than one project")
    )));

    *keychain.shared_checkout.lock().unwrap() = false;
    migrate(&store, &source, false, &|| {}).unwrap();
    assert_eq!(
        text(&store, &value(&project, "KEY"), "value").as_deref(),
        Some("project-value")
    );
    assert_eq!(
        store
            .group_generation(&place(&project).static_group())
            .unwrap(),
        generation("inc-1", 8)
    );
    assert!(keychain.accounts().is_empty());
}

#[test]
fn an_item_whose_name_fits_no_slot_is_kept_and_reported() {
    let keychain = Keychain::default();
    keychain.text("mcp.prod", "no-variable", "odd-value");
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    assert_eq!(keychain.accounts().len(), 1);
    assert_eq!(store.outstanding().unwrap().len(), 1);
    assert_ne!(
        store.migration("keychain").unwrap(),
        Some(MigrationState::Done)
    );
}

#[test]
fn a_moved_secret_names_this_installation_and_waits_unread_until_it_can() {
    let keychain = Keychain::default();
    keychain.text("mcp.prod", "linear/KEY", "linear-value");
    keychain.text("mcp-oauth.prod", "notion", &witnessed("access-value", 5));
    keychain.text("ingress-endpoint.prod", "src_live", "hook-secret");
    *keychain.unidentified.lock().unwrap() = true;
    let (home, source) = (Home::new(), keychain.source(false));
    let store = home.open(&source);
    run(&store, &source);
    let slots = [
        place("linear").value("KEY", SlotKind::Secret).unwrap(),
        place("notion").oauth(AUTH_FIELD).unwrap(),
        crate::ingress::custody::locator("src_live").unwrap(),
    ];
    for at in &slots {
        let refused = store.lookup(at).unwrap_err();
        assert!(refused.reason().contains("installation's id"), "{refused}");
    }
    assert_eq!(*keychain.reads.lock().unwrap(), 0);
    assert_eq!(keychain.accounts().len(), 3);

    *keychain.unidentified.lock().unwrap() = false;
    run(&store, &source);
    for at in &slots {
        assert_eq!(
            store.lookup(at).unwrap().unwrap().provenance.writer,
            cairn_common::identity::PrincipalRef::Machine {
                device_id: "installation-1".into()
            }
        );
    }
    assert!(keychain.accounts().is_empty());
}

const INFERENCE: &str = "inference-deployment.prod";

fn inference_key(store: &SealedFileStore, deployment: &str) -> Option<String> {
    let at = crate::orchestrator::inference_keys::locator(deployment).unwrap();
    text(store, &at, "key")
}

#[test]
fn inference_keys_move_after_the_other_credentials_are_already_done() {
    let keychain = Keychain::default();
    keychain.text(INFERENCE, "d-1", "cairn-inference-one");
    keychain.text(INFERENCE, "team/d-2", "cairn-inference-two");
    keychain.hold(INFERENCE, "d-garbled", Held::NotText);
    keychain.text("inference-deployment.dev", "d-1", "dev-key");
    let (home, credentials) = (Home::new(), keychain.source(false));
    let store = home.open(&credentials);
    run(&store, &credentials);
    assert_eq!(
        store.migration("keychain").unwrap(),
        Some(MigrationState::Done)
    );
    assert_eq!(keychain.accounts().len(), 4);

    let inference = keychain.inference(false);
    let store = home.open(&inference);
    let at = crate::orchestrator::inference_keys::locator("d-1").unwrap();
    assert!(store.lookup(&at).is_err(), "not absent before it is listed");
    run(&store, &inference);
    assert_eq!(
        inference_key(&store, "d-1").as_deref(),
        Some("cairn-inference-one")
    );
    assert_eq!(
        inference_key(&store, "team/d-2").as_deref(),
        Some("cairn-inference-two")
    );
    assert_eq!(inference_key(&store, "d-garbled"), None);
    assert_eq!(
        keychain.accounts(),
        ["computer.cairn.inference-deployment.dev d-1"]
    );
    assert_eq!(
        store.migration("inference-keychain").unwrap(),
        Some(MigrationState::Done)
    );
    let file = std::fs::read_to_string(store.path()).unwrap();
    assert!(!file.contains("cairn-inference-one"));
}

#[test]
fn a_start_never_replaces_an_inference_key_that_has_not_moved() {
    use crate::orchestrator::inference_keys::{ensure, key};

    let id = cairn_inference::DeploymentId::from("d-denied");
    let keychain = Keychain::default();
    keychain.hold(INFERENCE, id.as_str(), Held::Denied);
    let source = keychain.inference(false);
    crate::security::secret_store::open_for_test();
    let store = crate::security::secret_store::sealed().unwrap();
    run(&store, &source);
    assert!(key(&id).is_err());
    assert!(ensure(&id).is_err());
    assert_eq!(keychain.accounts().len(), 1);

    keychain.text(INFERENCE, id.as_str(), "cairn-inference-running");
    run(&store, &source);
    assert_eq!(ensure(&id).unwrap().expose(), "cairn-inference-running");
    assert!(keychain.accounts().is_empty());
}

#[test]
fn inference_keys_work_at_once_with_no_keychain() {
    use crate::orchestrator::inference_keys::{ensure, forget, key};

    let keychain = Keychain::default();
    *keychain.absent.lock().unwrap() = true;
    crate::security::secret_store::open_for_test();
    let store = crate::security::secret_store::sealed().unwrap();
    run(&store, &keychain.inference(false));
    let id = cairn_inference::DeploymentId::from("d-headless");
    assert_eq!(key(&id).unwrap(), None);
    let minted = ensure(&id).unwrap();
    assert_eq!(key(&id).unwrap(), Some(minted));
    forget(&id).unwrap();
    assert_eq!(key(&id).unwrap(), None);
    assert_eq!(*keychain.reads.lock().unwrap(), 0);
}

#[test]
fn an_inference_key_forgotten_before_its_move_does_not_come_back() {
    let keychain = Keychain::default();
    keychain.text(INFERENCE, "d-1", "cairn-inference-stopped");
    let (home, source) = (Home::new(), keychain.inference(false));
    let store = home.open(&source);
    let at = crate::orchestrator::inference_keys::locator("d-1").unwrap();
    store.delete(&at, &[]).unwrap();
    run(&store, &source);
    assert_eq!(inference_key(&store, "d-1"), None);
    assert!(keychain.accounts().is_empty());
}

#[test]
fn a_second_home_copies_inference_keys_and_leaves_the_originals() {
    let keychain = Keychain::default();
    keychain.text(INFERENCE, "d-1", "cairn-inference-shared");
    let (home, source) = (Home::new(), keychain.inference(true));
    let store = home.open(&source);
    run(&store, &source);
    assert_eq!(
        inference_key(&store, "d-1").as_deref(),
        Some("cairn-inference-shared")
    );
    assert_eq!(keychain.accounts().len(), 1);
}

#[test]
fn a_moved_inference_key_is_scrubbed_under_its_own_identity_before_it_is_ever_read() {
    use cairn_common::security::registry::{registry, Detections};
    use cairn_common::security::secret::{SecretCategory, SecretId};

    let moved = "cairn-inference-Zr8pQ1xKq2vW9yHn4tR7s";
    let keychain = Keychain::default();
    keychain.text(INFERENCE, "d-moved", moved);
    let (home, source) = (Home::new(), keychain.inference(false));
    run(&home.open(&source), &source);

    let mut found = Detections::new();
    let scrubbed = registry()
        .snapshot()
        .scrub_str(&format!("the log said {moved}"), &mut found)
        .expect("the key is found");
    assert!(!scrubbed.contains(moved), "{scrubbed}");
    let identities: Vec<_> = found
        .entries()
        .iter()
        .map(|entry| (entry.secret_id.clone(), entry.category))
        .collect();
    assert_eq!(
        identities,
        [(
            Some(SecretId::new("inference-deployment:d-moved")),
            Some(SecretCategory::InferenceDeploymentKey)
        )]
    );
}

#[cfg(target_os = "linux")]
#[test]
fn the_runner_broker_migrates_provider_slots_and_reopens_them_with_file_custody() {
    use std::os::unix::fs::DirBuilderExt;

    use cairn_common::security::registry::{registry, Detections};
    use cairn_secret_store::custody::KeyFileCustody;
    use cairn_secret_store::Via;

    use crate::credentials::store::{read_provider_metadata, save_credential_store};
    use crate::credentials::{
        provider_slot, ProviderAuth, ProviderCredentialSource, API_KEY_FIELD,
    };

    let home = tempfile::tempdir().unwrap();
    let keys = home.path().join("keys");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&keys)
        .unwrap();
    let key = keys.join("test.key");
    let open = || {
        SealedFileStore::open(
            home.path(),
            Arc::new(KeyFileCustody::new(key.clone())),
            DEFAULT_DEADLINE,
        )
    };
    let mut fixture = crate::orchestrator::provider_test_key_store();
    fixture.accounts.truncate(1);
    let synthetic = format!("synthetic-provider-{}", uuid::Uuid::new_v4());
    fixture.accounts[0].auth = ProviderAuth::ApiKey {
        value: synthetic.clone(),
    };
    let id = fixture.accounts[0].id.clone();
    save_credential_store(home.path(), &fixture).unwrap();
    drop(fixture);
    let source = ProviderCredentialSource::new(
        home.path().to_path_buf(),
        Box::new(|| {
            Ok(crate::security::broker::store::from_installation(
                "dev_provider_migration_test".into(),
                Via::Migration,
            ))
        }),
    );
    let store = open();
    store.govern(&[&source]);
    run(&store, &source);

    let mut found = Detections::new();
    assert!(registry()
        .snapshot()
        .scrub_str(&synthetic, &mut found)
        .is_some());
    let metadata = read_provider_metadata(home.path()).unwrap().unwrap();
    assert_eq!(metadata.accounts[0].id, id);
    let (locator, _) = provider_slot(&metadata.accounts[0]).unwrap();
    let before = store.lookup(&locator).unwrap().unwrap();
    drop(store);

    let reopened = open();
    reopened.govern(&[&source]);
    run(&reopened, &source);
    let after = reopened.lookup(&locator).unwrap().unwrap();
    assert_eq!(after.slot_ref, before.slot_ref);
    assert_eq!(after.generation, before.generation);
    assert!(text(&reopened, &locator, API_KEY_FIELD).as_deref() == Some(synthetic.as_str()));
}
