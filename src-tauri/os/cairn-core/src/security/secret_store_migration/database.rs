use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use cairn_core_base::account::{StoredToken, TokenKind};
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_secret_store::{
    Family, LegacyEntry, LegacyRead, LegacySource, Listing, Locator, Moved, Provenance, SlotWrite,
    Target, Unavailable, Via,
};
use chacha20poly1305::{
    aead::{Aead, KeyInit},
    ChaCha20Poly1305, Nonce,
};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::github::credentials::{self, AppSecret};
use crate::ingress::relay_keys::{self, KeyKind};
use crate::security::broker::store::{from_installation, token_locator, token_slot};

const VERSION: u8 = 0x01;
const HEADER: usize = 13;
const MIN_SEALED: usize = HEADER + 16;

const TOKEN_DOMAIN: &[u8] = b"cairn-team-v1";
const APP_KEY_DOMAIN: &[u8] = b"cairn-github-app-key-v1";
const WEBHOOK_DOMAIN: &[u8] = b"cairn-webhook-secret-v1";
const RELAY_SECRET_DOMAIN: &[u8] = b"cairn-relay-secret-v1";
const RELAY_KEY_DOMAIN: &[u8] = b"cairn-relay-key-v1";

const UNOPENABLE: &str = "it was encrypted for another machine, or is damaged";

const MISNAMED: &str = "the database row that says what it belongs to is damaged";

static DATABASE: OnceLock<Arc<LocalDb>> = OnceLock::new();

pub(crate) fn set_database(db: Arc<LocalDb>) {
    let _ = DATABASE.set(db);
}

type Database = Box<dyn Fn() -> Option<Arc<LocalDb>> + Send + Sync>;
type MachineId = Box<dyn Fn() -> String + Send + Sync>;
type InstallationId = Box<dyn Fn() -> Result<String, String> + Send + Sync>;

pub(super) struct DatabaseSource {
    pub(super) database: Database,
    pub(super) machine_id: MachineId,
    pub(super) installation_id: InstallationId,
    pub(super) found: Mutex<BTreeMap<String, Column>>,
}

#[derive(Clone, Copy)]
enum Holds {
    Token(TokenKind),
    App(AppSecret),
    RelaySecret,
    RelayKey(KeyKind),
}

// WHY: no Debug: some of these columns still hold plaintext.
#[derive(Clone)]
pub(super) struct Column {
    table: &'static str,
    column: &'static str,
    holds: Holds,
    named: Option<Name>,
    row_key: Option<String>,
    stored: Zeroizing<String>,
    expires_at: Option<i64>,
}

#[derive(Clone)]
struct Name {
    owner: String,
    public_key: Option<String>,
}

impl Column {
    fn id(&self) -> String {
        match &self.row_key {
            Some(key) => format!("{}.{}/{key}", self.table, self.column),
            None => format!("{}.{}", self.table, self.column),
        }
    }

    fn label(&self) -> &'static str {
        match self.holds {
            Holds::Token(TokenKind::Account) => "Cairn account sign-in",
            Holds::Token(TokenKind::Anonymous) => "Anonymous device token",
            Holds::App(secret) => secret.label(),
            Holds::RelaySecret => "Webhook relay channel secret",
            Holds::RelayKey(_) => "Webhook relay channel key",
        }
    }

    fn locator(&self) -> Result<Locator, String> {
        let Some(name) = &self.named else {
            return self.unnamed();
        };
        match self.holds {
            Holds::Token(kind) => token_locator(kind, &name.owner),
            Holds::App(secret) => credentials::locator(name.owner.parse().unwrap_or(0), secret),
            Holds::RelaySecret => relay_keys::secret_locator(&name.owner),
            Holds::RelayKey(kind) => match &name.public_key {
                Some(public_key) => relay_keys::key_locator(&name.owner, kind, public_key),
                None => self.unnamed(),
            },
        }
    }

    fn unnamed(&self) -> Result<Locator, String> {
        match self.holds {
            Holds::Token(kind) => token_locator(kind, "unnamed"),
            Holds::App(secret) => credentials::locator(0, secret),
            Holds::RelaySecret | Holds::RelayKey(_) => {
                relay_keys::secret_locator(&format!("unnamed-{}", self.column))
            }
        }
    }

    // WHY: an entry needs a target even when its row gives it no name or a damaged one, and one bad
    // row must not keep the others from being listed.
    fn target(&self) -> Result<Locator, String> {
        self.locator().or_else(|_| self.unnamed())
    }

    fn open(&self, machine_id: &str) -> Option<Zeroizing<String>> {
        match self.holds {
            Holds::Token(_) => open_sealed(
                &BASE64.decode(&*self.stored).ok()?,
                machine_id,
                TOKEN_DOMAIN,
            ),
            Holds::App(AppSecret::PrivateKey) => {
                open_or_plain(&self.stored, machine_id, APP_KEY_DOMAIN)
            }
            Holds::App(AppSecret::Webhook) => {
                open_or_plain(&self.stored, machine_id, WEBHOOK_DOMAIN)
            }
            Holds::RelaySecret => open_or_plain(&self.stored, machine_id, RELAY_SECRET_DOMAIN),
            Holds::RelayKey(kind) => {
                let public_key = self.named.as_ref()?.public_key.as_deref()?;
                open_relay_key(&self.stored, machine_id).filter(|private| {
                    kind.public_key_of(private)
                        .is_ok_and(|derived| derived == public_key)
                })
            }
        }
    }

    fn slot(&self, value: Zeroizing<String>, provenance: Provenance) -> Result<SlotWrite, String> {
        match (self.holds, &self.named) {
            (Holds::Token(kind), Some(name)) => {
                let token = StoredToken {
                    token: value.to_string(),
                    expires_at: self.expires_at,
                };
                token_slot(kind, &name.owner, &token, provenance)
            }
            (Holds::App(secret), Some(name)) => {
                let app_id = name
                    .owner
                    .parse()
                    .map_err(|_| "its App id is not a number")?;
                credentials::slot(app_id, secret, value, provenance)
            }
            _ => Ok(relay_keys::slot(self.locator()?, value, provenance)),
        }
    }
}

fn derive_key(machine_id: &str, domain: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(machine_id.as_bytes());
    hasher.update(domain);
    hasher.finalize().into()
}

fn open_sealed(bytes: &[u8], machine_id: &str, domain: &[u8]) -> Option<Zeroizing<String>> {
    if bytes.len() < MIN_SEALED || bytes[0] != VERSION {
        return None;
    }
    let cipher = ChaCha20Poly1305::new_from_slice(&derive_key(machine_id, domain)).ok()?;
    let plaintext = cipher
        .decrypt(Nonce::from_slice(&bytes[1..HEADER]), &bytes[HEADER..])
        .ok()?;
    String::from_utf8(plaintext).ok().map(Zeroizing::new)
}

// WHY: these columns once held plaintext, and a value that was never rewritten still does.
fn open_or_plain(stored: &str, machine_id: &str, domain: &[u8]) -> Option<Zeroizing<String>> {
    let plain = || Some(Zeroizing::new(stored.to_string()));
    if stored.contains("-----BEGIN") {
        return plain();
    }
    match BASE64.decode(stored) {
        Ok(bytes) if bytes.first() == Some(&VERSION) && bytes.len() >= MIN_SEALED => {
            open_sealed(&bytes, machine_id, domain)
        }
        _ => plain(),
    }
}

// WHY: the oldest relay keys were masked with the derived key, unauthenticated, so the caller
// checks what comes back against the row's public key.
fn open_relay_key(stored: &str, machine_id: &str) -> Option<Zeroizing<String>> {
    let bytes = BASE64.decode(stored).ok()?;
    if bytes.first() == Some(&VERSION) && bytes.len() >= MIN_SEALED {
        return open_sealed(&bytes, machine_id, RELAY_KEY_DOMAIN);
    }
    let key = derive_key(machine_id, RELAY_KEY_DOMAIN);
    let masked = bytes.iter().enumerate().map(|(i, byte)| byte ^ key[i % 32]);
    String::from_utf8(masked.collect()).ok().map(Zeroizing::new)
}

async fn columns(db: &LocalDb) -> Result<Vec<Column>, String> {
    let mut found = Vec::new();
    let tokens = db
        .query_all(
            "SELECT 'account', device_id, jwt_encrypted, jwt_expires_at FROM account
              WHERE jwt_encrypted IS NOT NULL
             UNION ALL
             SELECT 'anon_device', device_id, jwt_encrypted, jwt_expires_at FROM anon_device
              WHERE jwt_encrypted IS NOT NULL",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_i64(3)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    for (table, device_id, stored, expires_at) in tokens {
        let (table, kind) = match table.as_str() {
            "account" => ("account", TokenKind::Account),
            _ => ("anon_device", TokenKind::Anonymous),
        };
        found.push(Column {
            table,
            column: "jwt_encrypted",
            holds: Holds::Token(kind),
            named: Some(Name {
                owner: device_id.clone(),
                public_key: None,
            }),
            row_key: Some(device_id),
            stored: Zeroizing::new(stored),
            expires_at,
        });
    }

    let app = db
        .query_opt(
            "SELECT app_id, private_key, webhook_secret FROM github_app WHERE id = 'default'",
            (),
            |row| Ok((row.opt_i64(0)?, [row.opt_text(1)?, row.opt_text(2)?])),
        )
        .await
        .map_err(|error| error.to_string())?;
    if let Some((app_id, stored)) = app {
        let held = [
            ("private_key", AppSecret::PrivateKey),
            ("webhook_secret", AppSecret::Webhook),
        ];
        for ((column, secret), stored) in held.into_iter().zip(stored) {
            found.extend(stored.map(|stored| Column {
                table: "github_app",
                column,
                holds: Holds::App(secret),
                named: app_id.map(|app_id| Name {
                    owner: app_id.to_string(),
                    public_key: None,
                }),
                row_key: None,
                stored: Zeroizing::new(stored),
                expires_at: None,
            }));
        }
    }

    let relay = db
        .query_opt(
            "SELECT channel_id, secret, public_key, private_key_encrypted, pending_public_key,
                    pending_private_key_encrypted, sealing_public_key, sealing_seed_encrypted,
                    pending_sealing_public_key, pending_sealing_seed_encrypted
               FROM relay_channel WHERE id = 'default'",
            (),
            |row| {
                let pair = |at| {
                    Ok::<_, cairn_db::storage::DbError>((row.opt_text(at)?, row.opt_text(at + 1)?))
                };
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    [pair(2)?, pair(4)?, pair(6)?, pair(8)?],
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    if let Some((channel_id, secret, pairs)) = relay {
        let column = |column, holds, public_key: Option<String>, stored| Column {
            table: "relay_channel",
            column,
            holds,
            named: channel_id
                .clone()
                .filter(|_| matches!(holds, Holds::RelaySecret) || public_key.is_some())
                .map(|owner| Name { owner, public_key }),
            row_key: None,
            stored: Zeroizing::new(stored),
            expires_at: None,
        };
        found.extend(secret.map(|stored| column("secret", Holds::RelaySecret, None, stored)));
        let held = [
            ("private_key_encrypted", KeyKind::X25519),
            ("pending_private_key_encrypted", KeyKind::X25519),
            ("sealing_seed_encrypted", KeyKind::Sealing),
            ("pending_sealing_seed_encrypted", KeyKind::Sealing),
        ];
        for ((name, kind), (public_key, stored)) in held.into_iter().zip(pairs) {
            found.extend(
                stored.map(|stored| column(name, Holds::RelayKey(kind), public_key, stored)),
            );
        }
    }
    Ok(found)
}

// WHY: one transaction, and each column only while it still holds the value that was moved. One that
// is already empty is what the caller wanted.
async fn clear(db: &LocalDb, moved: Vec<Column>) -> Result<Vec<bool>, String> {
    db.write(|conn| {
        let moved = moved.clone();
        Box::pin(async move {
            let mut cleared = Vec::with_capacity(moved.len());
            for column in &moved {
                let expiry = match column.holds {
                    Holds::Token(_) => ", jwt_expires_at = NULL",
                    _ => "",
                };
                let (key, value) = match &column.row_key {
                    Some(device_id) => ("device_id", device_id.as_str()),
                    None => ("id", "default"),
                };
                let (table, name) = (column.table, column.column);
                let changed = conn
                    .execute(
                        &format!(
                            "UPDATE {table} SET {name} = NULL{expiry} WHERE {key} = ?1 AND {name} = ?2"
                        ),
                        params![value, column.stored.as_str()],
                    )
                    .await?;
                let gone = changed > 0 || {
                    let mut rows = conn
                        .query(
                            &format!(
                                "SELECT 1 FROM {table} WHERE {key} = ?1 AND {name} IS NOT NULL"
                            ),
                            params![value],
                        )
                        .await?;
                    rows.next().await?.is_none()
                };
                cleared.push(gone);
            }
            Ok(cleared)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

impl DatabaseSource {
    #[cfg(not(any(test, feature = "test-utils")))]
    pub(super) fn system() -> Self {
        Self {
            database: Box::new(|| DATABASE.get().cloned()),
            machine_id: Box::new(cairn_models::accounts::crypto::get_machine_id),
            installation_id: Box::new(crate::security::broker::slot::installation_id),
            found: Mutex::default(),
        }
    }

    fn db(&self) -> Result<Arc<LocalDb>, String> {
        (self.database)().ok_or_else(|| "the database has not been opened yet".to_string())
    }

    fn found(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Column>> {
        self.found
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl LegacySource for DatabaseSource {
    fn name(&self) -> &'static str {
        "database"
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Account, Family::GithubApp, Family::Relay]
    }

    fn repeats(&self) -> bool {
        true
    }

    fn forget(&self, locator: &Locator) -> Result<bool, String> {
        let db = self.db()?;
        run_db_blocking(move || async move {
            let mut originals = columns(&db).await?;
            originals.retain(|column| column.target().is_ok_and(|at| &at == locator));
            if originals.is_empty() {
                return Ok(false);
            }
            if clear(&db, originals).await?.contains(&false) {
                return Err("its database column changed while it was removed".to_string());
            }
            Ok(true)
        })
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        let db = self.db().map_err(Unavailable::new)?;
        let columns = run_db_blocking(move || async move { columns(&db).await })
            .map_err(|error| Unavailable::new(format!("the database cannot be read: {error}")))?;
        let entries = columns
            .iter()
            .map(|column| {
                Ok(LegacyEntry {
                    id: column.id(),
                    label: column.label().into(),
                    targets: vec![Target::Slot(column.target().map_err(Unavailable::new)?)],
                    unresolved: None,
                })
            })
            .collect::<Result<_, Unavailable>>()?;
        *self.found() = columns
            .into_iter()
            .map(|column| (column.id(), column))
            .collect();
        Ok(Listing::Entries(entries))
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        let Some(column) = self.found().get(&entry.id).cloned() else {
            return LegacyRead::Gone;
        };
        if column.named.is_none() || column.stored.is_empty() {
            return LegacyRead::Discard("its row names nothing that could use it");
        }
        let provenance = match (self.installation_id)() {
            Ok(id) => from_installation(id, Via::Migration),
            Err(error) => return LegacyRead::Unavailable(error),
        };
        if column.locator().is_err() {
            return LegacyRead::Undecodable {
                reason: MISNAMED,
                provenance: Box::new(provenance),
            };
        }
        let Some(value) = column.open(&(self.machine_id)()) else {
            return LegacyRead::Undecodable {
                reason: UNOPENABLE,
                provenance: Box::new(provenance),
            };
        };
        match column.slot(value, provenance) {
            Ok(slot) => LegacyRead::Value {
                slots: vec![slot],
                groups: Vec::new(),
            },
            Err(error) => LegacyRead::Unavailable(error),
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        let columns: Option<Vec<Column>> = {
            let found = self.found();
            moved
                .iter()
                .map(|moved| found.get(&moved.entry.id).cloned())
                .collect()
        };
        let cleared = columns
            .ok_or_else(|| "the database was not listed".to_string())
            .and_then(|columns| {
                let db = self.db()?;
                run_db_blocking(move || async move { clear(&db, columns).await })
            });
        match cleared {
            Ok(cleared) => cleared
                .into_iter()
                .map(|cleared| {
                    cleared
                        .then_some(())
                        .ok_or_else(|| "its database column changed while it was moved".to_string())
                })
                .collect(),
            Err(error) => moved.iter().map(|_| Err(error.clone())).collect(),
        }
    }
}

#[cfg(test)]
#[path = "database_tests.rs"]
mod tests;
