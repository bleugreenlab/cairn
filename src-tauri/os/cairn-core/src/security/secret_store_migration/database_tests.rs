use cairn_core_base::storage::migrated_test_db;
use cairn_secret_store::custody::MemoryCustody;
use cairn_secret_store::{
    Outstanding, OutstandingState, SealedFileStore, SecretBackend, SlotState,
};
use rand::RngCore;

use super::*;
use crate::ingress::seal;
use crate::security::broker::store::{migrate, text_for_test};

const MACHINE: &str = "machine-A";
const DEVICE: &str = "device-1";
const CHANNEL: &str = "ch-1";
const PEM: &str = "-----BEGIN RSA PRIVATE KEY-----\nMIIabc\n-----END RSA PRIVATE KEY-----";

fn seal_as_before(value: &str, machine_id: &str, domain: &[u8]) -> String {
    let cipher = ChaCha20Poly1305::new_from_slice(&derive_key(machine_id, domain)).unwrap();
    let mut nonce = [0u8; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce);
    let mut out = vec![VERSION];
    out.extend_from_slice(&nonce);
    out.extend(
        cipher
            .encrypt(Nonce::from_slice(&nonce), value.as_bytes())
            .unwrap(),
    );
    BASE64.encode(out)
}

fn mask_as_before(value: &str, machine_id: &str) -> String {
    let key = derive_key(machine_id, RELAY_KEY_DOMAIN);
    let masked: Vec<u8> = value
        .bytes()
        .enumerate()
        .map(|(i, byte)| byte ^ key[i % 32])
        .collect();
    BASE64.encode(masked)
}

struct Keys {
    current: (String, Zeroizing<String>),
    pending: (String, Zeroizing<String>),
    sealing: (String, Zeroizing<String>),
    pending_sealing: (String, Zeroizing<String>),
}

impl Keys {
    fn new() -> Self {
        let sealing = || {
            let seed = seal::generate_sealing_seed();
            (seal::sealing_public_key(&seed).unwrap(), seed)
        };
        Self {
            current: seal::generate_keypair(),
            pending: seal::generate_keypair(),
            sealing: sealing(),
            pending_sealing: sealing(),
        }
    }

    fn expected(&self) -> Vec<(Locator, &'static str, String)> {
        let key = |kind, (public, private): &(String, Zeroizing<String>)| {
            (
                relay_keys::key_locator(CHANNEL, kind, public).unwrap(),
                "value",
                private.to_string(),
            )
        };
        vec![
            (
                token_locator(TokenKind::Account, "account-device").unwrap(),
                "token",
                "account.jwt".into(),
            ),
            (
                token_locator(TokenKind::Account, "account-device").unwrap(),
                "expires_at",
                "1234".into(),
            ),
            (
                token_locator(TokenKind::Anonymous, DEVICE).unwrap(),
                "token",
                "anon.jwt".into(),
            ),
            (
                credentials::locator(42, AppSecret::PrivateKey).unwrap(),
                "value",
                PEM.into(),
            ),
            (
                credentials::locator(42, AppSecret::Webhook).unwrap(),
                "value",
                "whsec_top_secret".into(),
            ),
            (
                relay_keys::secret_locator(CHANNEL).unwrap(),
                "value",
                "relay-shared-secret".into(),
            ),
            key(KeyKind::X25519, &self.current),
            key(KeyKind::X25519, &self.pending),
            key(KeyKind::Sealing, &self.sealing),
            key(KeyKind::Sealing, &self.pending_sealing),
        ]
    }
}

const COLUMNS: [(&str, &str); 9] = [
    ("account", "jwt_encrypted"),
    ("anon_device", "jwt_encrypted"),
    ("github_app", "private_key"),
    ("github_app", "webhook_secret"),
    ("relay_channel", "secret"),
    ("relay_channel", "private_key_encrypted"),
    ("relay_channel", "pending_private_key_encrypted"),
    ("relay_channel", "sealing_seed_encrypted"),
    ("relay_channel", "pending_sealing_seed_encrypted"),
];

async fn seed(db: &LocalDb, keys: &Keys) {
    let token = |value| seal_as_before(value, MACHINE, TOKEN_DOMAIN);
    db.execute(
        "INSERT INTO account (user_id, email, name, device_id, plan, jwt_encrypted,
             jwt_expires_at, connected_at, updated_at)
         VALUES ('u', 'e', 'n', 'account-device', 'free', ?1, 1234, 1, 1)",
        params![token("account.jwt")],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO anon_device (device_id, jwt_encrypted, jwt_expires_at, created_at, updated_at)
         VALUES (?1, ?2, 5678, 1, 1)",
        params![DEVICE, token("anon.jwt")],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO github_app (id, app_id, private_key, webhook_secret)
         VALUES ('default', 42, ?1, ?2)",
        params![
            seal_as_before(PEM, MACHINE, APP_KEY_DOMAIN),
            seal_as_before("whsec_top_secret", MACHINE, WEBHOOK_DOMAIN)
        ],
    )
    .await
    .unwrap();
    let key = |private: &str| seal_as_before(private, MACHINE, RELAY_KEY_DOMAIN);
    db.execute(
        "INSERT INTO relay_channel (id, channel_id, secret, public_key, private_key_encrypted,
             pending_public_key, pending_private_key_encrypted, sealing_public_key,
             sealing_seed_encrypted, pending_sealing_public_key, pending_sealing_seed_encrypted)
         VALUES ('default', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            CHANNEL,
            seal_as_before("relay-shared-secret", MACHINE, RELAY_SECRET_DOMAIN),
            keys.current.0.clone(),
            key(&keys.current.1),
            keys.pending.0.clone(),
            mask_as_before(&keys.pending.1, MACHINE),
            keys.sealing.0.clone(),
            key(&keys.sealing.1),
            keys.pending_sealing.0.clone(),
            key(&keys.pending_sealing.1)
        ],
    )
    .await
    .unwrap();
}

async fn dump(db: &LocalDb) -> Vec<Option<String>> {
    let mut held = Vec::new();
    for (table, column) in COLUMNS {
        held.push(
            db.query_opt(format!("SELECT {column} FROM {table}"), (), |row| {
                row.opt_text(0)
            })
            .await
            .unwrap()
            .flatten(),
        );
    }
    held
}

fn source(db: &Arc<LocalDb>, machine_id: &'static str) -> DatabaseSource {
    let db = db.clone();
    DatabaseSource {
        database: Box::new(move || Some(db.clone())),
        machine_id: Box::new(move || machine_id.to_string()),
        installation_id: Box::new(|| Ok(DEVICE.to_string())),
        found: Mutex::default(),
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

    fn open(&self) -> SealedFileStore {
        SealedFileStore::open(
            self.dir.path(),
            self.custody.clone(),
            std::time::Duration::from_secs(10),
        )
    }
}

fn assert_holds(store: &SealedFileStore, expected: &[(Locator, &'static str, String)]) {
    for (at, field, value) in expected {
        let meta = store
            .lookup(at)
            .unwrap()
            .unwrap_or_else(|| panic!("no slot at {}/{}", at.owner, at.field));
        assert_eq!(
            text_for_test(store, &meta.slot_ref, field).as_deref(),
            Some(value.as_str()),
            "{}",
            at.field
        );
    }
}

fn pass(store: &SealedFileStore, source: &DatabaseSource) -> Vec<Outstanding> {
    migrate(store, source, true, &|| {}).unwrap();
    store.outstanding().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_value_moves_with_equal_contents_and_its_column_clears() {
    let db = Arc::new(migrated_test_db("db-secrets-complete.db").await);
    let keys = Keys::new();
    seed(&db, &keys).await;
    let home = Home::new();
    let store = home.open();
    let from = source(&db, MACHINE);
    store.govern(&[&from]);
    for (at, ..) in keys.expected() {
        assert!(
            store.lookup(&at).is_err(),
            "unmoved must not read as absent"
        );
    }
    assert_eq!(pass(&store, &from), vec![]);
    assert_holds(&store, &keys.expected());
    assert_eq!(dump(&db).await, vec![None; COLUMNS.len()]);
    assert_eq!(
        cairn_core_base::account::device::installation_device_id(&db)
            .await
            .unwrap(),
        DEVICE
    );

    drop(store);
    let reopened = home.open();
    let elsewhere = source(&db, "machine-B");
    reopened.govern(&[&elsewhere]);
    assert_eq!(pass(&reopened, &elsewhere), vec![]);
    assert_holds(&reopened, &keys.expected());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_for_another_machine_needs_reentry_and_keeps_its_column() {
    let db = Arc::new(migrated_test_db("db-secrets-foreign.db").await);
    let keys = Keys::new();
    seed(&db, &keys).await;
    let before = dump(&db).await;
    let home = Home::new();
    let store = home.open();
    for _ in 0..2 {
        let left = pass(&store, &source(&db, "machine-B"));
        assert_eq!(left.len(), COLUMNS.len());
        assert!(left
            .iter()
            .all(|left| matches!(left.state, OutstandingState::NeedsReentry(_))));
    }
    for (at, ..) in keys.expected() {
        assert_eq!(
            store.lookup(&at).unwrap().unwrap().state,
            SlotState::Unrecoverable
        );
    }
    assert_eq!(dump(&db).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plaintext_from_before_encryption_moves() {
    let db = Arc::new(migrated_test_db("db-secrets-plain.db").await);
    db.execute(
        "INSERT INTO github_app (id, app_id, private_key, webhook_secret) VALUES ('default', 7, ?1, 'plain-secret')",
        params![PEM],
    )
    .await
    .unwrap();
    let store = Home::new().open();
    assert_eq!(pass(&store, &source(&db, MACHINE)), vec![]);
    assert_holds(
        &store,
        &[
            (
                credentials::locator(7, AppSecret::PrivateKey).unwrap(),
                "value",
                PEM.into(),
            ),
            (
                credentials::locator(7, AppSecret::Webhook).unwrap(),
                "value",
                "plain-secret".into(),
            ),
        ],
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_key_stays_deleted_until_an_older_database_brings_it_back() {
    for (passes_before_restore, unrelated_is_unreadable) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let case = format!("{passes_before_restore}-{unrelated_is_unreadable}");
        let db = Arc::new(migrated_test_db(&format!("db-secrets-deleted-{case}.db")).await);
        let keys = Keys::new();
        let unreadable = seal_as_before("whsec", "machine-B", WEBHOOK_DOMAIN);
        let fill = |db: Arc<LocalDb>| {
            let (keys, unreadable) = (&keys, unreadable.clone());
            async move {
                seed(&db, keys).await;
                if unrelated_is_unreadable {
                    db.execute(
                        "UPDATE github_app SET webhook_secret = ?1",
                        params![unreadable],
                    )
                    .await
                    .unwrap();
                }
            }
        };
        fill(db.clone()).await;
        let left = usize::from(unrelated_is_unreadable);
        let home = Home::new();
        let store = home.open();
        let from = source(&db, MACHINE);
        store.govern(&[&from]);
        let deleted = relay_keys::key_locator(CHANNEL, KeyKind::X25519, &keys.current.0).unwrap();
        assert!(store.forget_original(&from, &deleted).unwrap(), "{case}");
        store.delete(&deleted, &[]).unwrap();
        assert_eq!(dump(&db).await[5], None, "{case}");
        if passes_before_restore {
            assert_eq!(pass(&store, &from).len(), left, "{case}");
            assert!(store.lookup(&deleted).unwrap().is_none(), "{case}");
        }
        drop(store);

        let restored = Arc::new(migrated_test_db(&format!("db-secrets-older-{case}.db")).await);
        fill(restored.clone()).await;
        let reopened = home.open();
        let from = source(&restored, MACHINE);
        reopened.govern(&[&from]);
        assert_eq!(pass(&reopened, &from).len(), left, "{case}");
        let mut expected = keys.expected();
        if unrelated_is_unreadable {
            expected.retain(|(at, ..)| at.field != "webhook-secret");
        }
        assert_holds(&reopened, &expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_public_key_holds_back_only_its_own_secret() {
    let db = Arc::new(migrated_test_db("db-secrets-misnamed.db").await);
    let keys = Keys::new();
    seed(&db, &keys).await;
    let sealed = dump(&db).await[7].clone();
    db.execute(
        "UPDATE relay_channel SET sealing_public_key = 'not a key!'",
        (),
    )
    .await
    .unwrap();
    let store = Home::new().open();
    let left = pass(&store, &source(&db, MACHINE));
    assert!(
        matches!(&left[..], [one] if one.state == OutstandingState::NeedsReentry(MISNAMED)),
        "{left:?}"
    );
    let mut held = vec![None; COLUMNS.len()];
    held[7] = sealed;
    assert_eq!(dump(&db).await, held);
    let sealing = relay_keys::key_locator(CHANNEL, KeyKind::Sealing, &keys.sealing.0).unwrap();
    let mut expected = keys.expected();
    expected.retain(|(at, ..)| at != &sealing);
    assert_holds(&store, &expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_waits_for_the_first_listing_and_then_scrubs_a_moved_token() {
    use crate::security::secret_store::visit_export_secrets_in;
    use crate::teardown::export::scrub::ExportScrubSeed;

    let token = "legacy-account-token-7Qm2xR9v";
    let db = Arc::new(migrated_test_db("db-secrets-export.db").await);
    db.execute(
        "INSERT INTO account (user_id, email, name, device_id, plan, jwt_encrypted,
             jwt_expires_at, connected_at, updated_at)
         VALUES ('u', 'e', 'n', 'account-device', 'free', ?1, 1234, 1, 1)",
        params![seal_as_before(token, MACHINE, TOKEN_DOMAIN)],
    )
    .await
    .unwrap();
    let store = Home::new().open();
    let from = source(&db, MACHINE);
    store.govern(&[&from]);
    assert!(!store.path().exists());
    assert!(visit_export_secrets_in(&store, |_, _| Ok(())).is_err());

    assert_eq!(pass(&store, &from), vec![]);
    let mut seed = ExportScrubSeed::default();
    let locator = cairn_common::workspace_teardown::SecretLocator::SecretStoreSlot {
        slot: "account-token".into(),
    };
    visit_export_secrets_in(&store, |_, value| seed.add_credential(&locator, value)).unwrap();
    let text = seed
        .finish()
        .unwrap()
        .text(format!("a message quoting {token} in full"));
    assert!(!text.contains(token), "{text}");

    let empty = Arc::new(migrated_test_db("db-secrets-export-empty.db").await);
    let fresh = Home::new().open();
    let from = source(&empty, MACHINE);
    fresh.govern(&[&from]);
    assert_eq!(pass(&fresh, &from), vec![]);
    visit_export_secrets_in(&fresh, |_, _| panic!("a fresh install holds nothing")).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_column_that_changed_while_it_moved_is_not_cleared() {
    let db = Arc::new(migrated_test_db("db-secrets-changed.db").await);
    seed(&db, &Keys::new()).await;
    let from = source(&db, MACHINE);
    let Listing::Entries(entries) = from.list().unwrap() else {
        panic!("the database lists")
    };
    db.execute("UPDATE github_app SET webhook_secret = 'newer'", ())
        .await
        .unwrap();
    let moved: Vec<Moved> = entries
        .into_iter()
        .filter(|entry| entry.id.starts_with("github_app"))
        .map(|entry| Moved {
            entry,
            slots: Vec::new(),
        })
        .collect();
    let retired = from.retire(&moved);
    assert!(retired[0].is_ok());
    assert!(retired[1].is_err());
    assert_eq!(dump(&db).await[3].as_deref(), Some("newer"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_whose_row_names_nothing_is_dropped() {
    let db = Arc::new(migrated_test_db("db-secrets-unnamed.db").await);
    db.execute(
        "INSERT INTO github_app (id, private_key) VALUES ('default', 'left-behind')",
        (),
    )
    .await
    .unwrap();
    let store = Home::new().open();
    assert_eq!(pass(&store, &source(&db, MACHINE)), vec![]);
    assert_eq!(dump(&db).await[2], None);
}
