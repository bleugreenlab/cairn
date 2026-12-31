use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use cairn_common::auth::PROVIDER_MIGRATION_FILE as PIN_FILENAME;
use cairn_secret_store::{
    Family, GroupGeneration, GroupSeed, LegacyEntry, LegacyRead, LegacySource, Listing, Locator,
    Moved, Provenance, Scope, SlotKind, SlotMeta, SlotValue, SlotWrite, SourceGuard, StoreError,
    Target, Unavailable,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::lease::{acquire_credential_lease, CredentialLease, DEFAULT_LEASE_WAIT};
use crate::plan::{claude_plan_and_tier, codex_claimed_plan, jwt_claims};
use crate::store::{
    decode_legacy_content, file_entry_exists, legacy_account_scopes, provider_marker_is_current,
    provider_move_finished, read_metadata_file, remove_credential_file, restore_marker_under_lease,
    write_credential_file, write_provider_metadata, write_provider_refusal_marker,
    CREDENTIALS_FILENAME, CREDENTIAL_STORE_LEASE, LEGACY_FILENAME,
};
use crate::{
    AccountHoldKind, ApiProvider, CredentialStore, ProviderAccount, ProviderAuth, ProviderMetadata,
    ProviderSlotVersion, SubscriptionMetadata,
};

const SLOT_FIELD: &str = "credential";
const GROUP_PREFIX: &str = "provider-accounts/";

const ACCOUNTS: &str = "accounts";
const EARLIER_IMPORT: &str = "earlier-import";
const FINISH: &str = "finish";

const CHANGED: &str =
    "the old credentials file changed after its logins were sealed, so the sealed \
     copies may be older than the file; both are kept and neither is used";
const CHANGED_NOW: &str = "the old credentials file changed while it was being moved";

pub fn provider_locator(account_id: &str) -> Result<Locator, StoreError> {
    Locator::new(Family::Provider, Scope::Workspace, account_id, SLOT_FIELD)
}

pub fn provider_slot<S>(account: &ProviderAccount<S>) -> Result<(Locator, String), StoreError> {
    provider_locator(&account.id).map(|locator| (locator, account.label.clone()))
}

pub type ProvenanceSource = Box<dyn Fn() -> Result<Provenance, String> + Send + Sync>;

pub struct ProviderCredentialSource {
    config_dir: PathBuf,
    machine_id: Box<dyn Fn() -> String + Send + Sync>,
    provenance: ProvenanceSource,
    lease_wait: Duration,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pin {
    source_sha256: String,
}

enum SourceInput {
    Nothing,
    Finished,
    Legacy {
        name: &'static str,
        pinned: Option<String>,
    },
}

enum Found {
    Nothing,
    Legacy(Box<Import>),
    Finished,
}

struct Import {
    accounts: CredentialStore,
    slots: Vec<Sealable>,
    digest: String,
    pinned: Option<String>,
}

struct Sealable {
    locator: Locator,
    label: String,
    value: SlotValue,
}

// WHY: a parser error can quote the value it stopped at, so none is passed on.
fn undecodable(name: &str) -> String {
    format!("{name} cannot be decoded; it is damaged, from a newer Cairn, or from another computer")
}

fn import_group(digest: &str) -> String {
    format!("{GROUP_PREFIX}import/{digest}")
}

fn group_entry(id: &str, label: &str, group: String) -> LegacyEntry {
    LegacyEntry {
        id: id.into(),
        label: label.into(),
        targets: vec![Target::Group(group)],
        unresolved: None,
    }
}

fn seed(group: String) -> GroupSeed {
    GroupSeed {
        group,
        generation: GroupGeneration::first(),
    }
}

pub(crate) fn map_account_secrets<S, T, E>(
    store: CredentialStore<S>,
    mut map: impl FnMut(&str, &str, S) -> Result<T, E>,
) -> Result<CredentialStore<T>, E> {
    let CredentialStore {
        user_id,
        accounts,
        git_identities,
        project_overrides,
        retired_logins,
        config_dir,
    } = store;
    let accounts = accounts
        .into_iter()
        .map(|account| {
            let ProviderAccount {
                id,
                label,
                api_provider,
                source,
                auth,
                project_id,
                sort_order,
                created_at,
                last_used_at,
                email,
                plan,
                plan_choice,
                health,
            } = account;
            Ok(ProviderAccount {
                auth: auth.try_map_secrets(|field, secret| map(&id, field, secret))?,
                id,
                label,
                api_provider,
                source,
                project_id,
                sort_order,
                created_at,
                last_used_at,
                email,
                plan,
                plan_choice,
                health,
            })
        })
        .collect::<Result<_, E>>()?;
    Ok(CredentialStore {
        user_id,
        accounts,
        git_identities,
        project_overrides,
        retired_logins,
        config_dir,
    })
}

impl Import {
    fn new(
        accounts: CredentialStore,
        digest: String,
        pinned: Option<String>,
    ) -> Result<Self, String> {
        let mut ids = BTreeSet::new();
        let mut slots = Vec::new();
        for account in &accounts.accounts {
            if !ids.insert(account.id.as_str()) {
                return Err("two accounts in the old credentials file share one ID".into());
            }
            let mut value = SlotValue::empty();
            account.auth.clone().try_map_secrets(|field, secret| {
                if value.field(field).is_some() {
                    return Err("an account in the old credentials file sets one header twice");
                }
                value = std::mem::replace(&mut value, SlotValue::empty())
                    .with(field, Zeroizing::new(secret));
                Ok(())
            })?;
            if !value.is_empty() {
                let (locator, label) = provider_slot(account)
                    .map_err(|_| "an account ID cannot name a secret store slot")?;
                slots.push(Sealable {
                    locator,
                    label,
                    value,
                });
            }
        }
        Ok(Self {
            accounts,
            slots,
            digest,
            pinned,
        })
    }

    fn superseded_pin(&self) -> Option<&str> {
        self.pinned
            .as_deref()
            .filter(|pinned| *pinned != self.digest)
    }

    fn entry(&self) -> LegacyEntry {
        LegacyEntry {
            id: ACCOUNTS.into(),
            label: "Provider accounts".into(),
            targets: self
                .slots
                .iter()
                .map(|slot| Target::Slot(slot.locator.clone()))
                .chain([Target::Group(import_group(&self.digest))])
                .collect(),
            unresolved: None,
        }
    }

    fn metadata(mut self, sealed: &[SlotMeta]) -> Result<ProviderMetadata, String> {
        let slots: BTreeMap<&str, &SlotMeta> = sealed
            .iter()
            .map(|meta| (meta.locator.owner.as_str(), meta))
            .collect();
        let mut subscriptions = BTreeMap::new();
        for account in &mut self.accounts.accounts {
            if let ProviderAuth::AgyProfile { host_id } = &mut account.auth {
                if !host_id.starts_with(crate::crypto::MACHINE_MARKER_PREFIX) {
                    *host_id = crate::crypto::machine_marker(host_id);
                }
            }
            let slot = slots.get(account.id.as_str()).copied();
            if let Some((plan, metadata)) = subscription(account, slot) {
                account.plan = plan.or(account.plan.take());
                subscriptions.insert(account.id.clone(), metadata);
            }
        }
        let accounts = map_account_secrets(self.accounts, |id, _, _| {
            slots
                .get(id)
                .map(|meta| meta.slot_ref.clone())
                .ok_or_else(|| "an account's login is not in the secret store".to_string())
        })?;
        Ok(ProviderMetadata {
            subscriptions,
            ..ProviderMetadata::from(accounts)
        })
    }
}

fn subscription(
    account: &ProviderAccount,
    slot: Option<&SlotMeta>,
) -> Option<(Option<String>, SubscriptionMetadata)> {
    let (plan, metadata) = match (&account.api_provider, &account.auth) {
        (ApiProvider::Anthropic, ProviderAuth::ClaudeProfile { oauth: Some(oauth) }) => {
            let (plan, rate_limit_tier) = claude_plan_and_tier(oauth);
            let metadata = SubscriptionMetadata {
                sign_in_expiry: account.sign_in_expiry(),
                rate_limit_tier,
                ..Default::default()
            };
            (plan, metadata)
        }
        (ApiProvider::OpenAI, ProviderAuth::OAuthToken { value }) => {
            let metadata = SubscriptionMetadata {
                chatgpt_account_id: chatgpt_account_id(value),
                ..Default::default()
            };
            (codex_claimed_plan(value), metadata)
        }
        _ => return None,
    };
    let expired = account
        .health
        .as_ref()
        .and_then(|health| health.held.as_ref())
        .is_some_and(|hold| hold.kind == AccountHoldKind::SignInExpired);
    let expired_slot = slot.filter(|_| expired).map(|meta| ProviderSlotVersion {
        slot_ref: meta.slot_ref.clone(),
        generation: meta.generation,
    });
    Some((
        plan,
        SubscriptionMetadata {
            expired_slot,
            ..metadata
        },
    ))
}

// WHY: the access token's own claim comes first because a renewal can leave the stored
// `account_id` behind; `cairn-models` reads a live login in the same order.
fn chatgpt_account_id(oauth: &str) -> Option<String> {
    let auth: serde_json::Value = serde_json::from_str(oauth).ok()?;
    let text = |value: Option<&serde_json::Value>| Some(value?.as_str()?.to_string());
    text(auth.pointer("/tokens/access_token"))
        .and_then(|token| jwt_claims(&token))
        .and_then(|claims| {
            text(claims.pointer("/https:~1~1api.openai.com~1auth/chatgpt_account_id"))
        })
        .or_else(|| text(auth.pointer("/tokens/account_id")))
}

impl ProviderCredentialSource {
    pub fn new(config_dir: PathBuf, provenance: ProvenanceSource) -> Self {
        Self {
            config_dir,
            machine_id: Box::new(crate::crypto::get_machine_id),
            provenance,
            lease_wait: DEFAULT_LEASE_WAIT,
        }
    }

    pub fn with_lease_wait(self, lease_wait: Duration) -> Self {
        Self { lease_wait, ..self }
    }

    fn exists(&self, name: &str) -> Result<bool, String> {
        file_entry_exists(&self.config_dir.join(name))
    }

    fn pinned(&self) -> Result<Option<String>, String> {
        if !self.exists(PIN_FILENAME)? {
            return Ok(None);
        }
        std::fs::read_to_string(self.config_dir.join(PIN_FILENAME))
            .ok()
            .and_then(|text| serde_yaml::from_str::<Pin>(&text).ok())
            .map(|pin| Some(pin.source_sha256))
            .ok_or_else(|| format!("{PIN_FILENAME} cannot be read"))
    }

    fn pin(&self, digest: &str) -> Result<(), String> {
        let text = serde_yaml::to_string(&Pin {
            source_sha256: digest.into(),
        })
        .map_err(|_| "the migration record cannot be written".to_string())?;
        write_credential_file(&self.config_dir, PIN_FILENAME, text.as_bytes())
    }

    fn input(&self) -> Result<SourceInput, String> {
        if provider_move_finished(&self.config_dir)? {
            read_metadata_file(&self.config_dir)?;
            return Ok(SourceInput::Finished);
        }
        let pinned = self.pinned()?;
        let name = if self.exists(CREDENTIALS_FILENAME)? {
            CREDENTIALS_FILENAME
        } else if self.exists(LEGACY_FILENAME)? {
            LEGACY_FILENAME
        } else if pinned.is_some() {
            return Err("the old credentials file disappeared while it was being moved".into());
        } else {
            return Ok(SourceInput::Nothing);
        };
        Ok(SourceInput::Legacy { name, pinned })
    }

    fn find(&self) -> Result<Found, String> {
        match self.input()? {
            SourceInput::Nothing => Ok(Found::Nothing),
            SourceInput::Finished => Ok(Found::Finished),
            SourceInput::Legacy { name, pinned } => self
                .decode(&self.config_dir.join(name), name, pinned)
                .map(|import| Found::Legacy(Box::new(import))),
        }
    }

    fn decode(&self, path: &Path, name: &str, pinned: Option<String>) -> Result<Import, String> {
        let content =
            std::fs::read_to_string(path).map_err(|_| format!("{name} cannot be read"))?;
        let digest = Sha256::digest(content.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let (accounts, _) = decode_legacy_content(&self.config_dir, &content, &(self.machine_id)())
            .map_err(|_| undecodable(name))?;
        Import::new(accounts, digest, pinned)
    }

    // WHY: a renewal in an older build holds only its account's lease while it spends the
    // refresh token, so the store lease alone does not keep one out. No lease is held yet, so
    // nothing here may decrypt.
    fn lease_scopes(&self) -> Result<BTreeSet<String>, String> {
        match self.input()? {
            SourceInput::Nothing | SourceInput::Finished => Ok(BTreeSet::new()),
            SourceInput::Legacy { name, .. } => {
                let raw = std::fs::read_to_string(self.config_dir.join(name))
                    .map_err(|_| format!("{name} cannot be read"))?;
                legacy_account_scopes(&raw).map_err(|_| undecodable(name))
            }
        }
    }

    fn lease(&self, scope: &str, deadline: Instant) -> Result<CredentialLease, String> {
        let wait = deadline.saturating_duration_since(Instant::now());
        acquire_credential_lease(&self.config_dir, scope, wait).map_err(|error| error.to_string())
    }

    fn lock_by(&self, deadline: Instant) -> Result<Vec<CredentialLease>, String> {
        loop {
            let scopes = self.lease_scopes()?;
            let mut held = scopes
                .iter()
                .map(|scope| self.lease(scope, deadline))
                .collect::<Result<Vec<_>, _>>()?;
            held.push(self.lease(CREDENTIAL_STORE_LEASE, deadline)?);
            if self.lease_scopes()? == scopes {
                return Ok(held);
            }
            if Instant::now() >= deadline {
                return Err("the provider accounts kept changing while they were locked".into());
            }
        }
    }

    fn import(&self, entry: &LegacyEntry) -> Result<Import, String> {
        match self.find()? {
            Found::Legacy(import) if import.entry() != *entry => Err(CHANGED_NOW.into()),
            Found::Legacy(import) if import.superseded_pin().is_some() => Err(CHANGED.into()),
            Found::Legacy(import) => Ok(*import),
            Found::Nothing | Found::Finished => Err(CHANGED_NOW.into()),
        }
    }

    fn read_accounts(&self, entry: &LegacyEntry) -> Result<LegacyRead, String> {
        let import = self.import(entry)?;
        let provenance = (self.provenance)()?;
        if import.pinned.is_none() {
            self.pin(&import.digest)?;
        }
        Ok(LegacyRead::Value {
            groups: vec![seed(import_group(&import.digest))],
            slots: import
                .slots
                .into_iter()
                .map(|slot| SlotWrite {
                    locator: slot.locator,
                    kind: SlotKind::Secret,
                    label: slot.label,
                    provenance: provenance.clone(),
                    audience: None,
                    value: slot.value,
                })
                .collect(),
        })
    }

    fn record_accounts(&self, moved: &Moved) -> Result<(), String> {
        let import = self.import(&moved.entry)?;
        if import.pinned.is_none() {
            return Err("the record of which file was sealed is missing".into());
        }
        let metadata = import.metadata(&moved.slots)?;
        let comparable = |metadata: &ProviderMetadata| {
            serde_json::to_value(metadata)
                .map_err(|_| "the account metadata cannot be compared".to_string())
        };
        let expected = comparable(&metadata)?;
        write_provider_metadata(&self.config_dir, metadata)?;
        if comparable(&read_metadata_file(&self.config_dir)?)? != expected {
            return Err("the account metadata did not read back as it was written".into());
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), String> {
        read_metadata_file(&self.config_dir)?;
        if !provider_marker_is_current(&self.config_dir) {
            write_provider_refusal_marker(&self.config_dir)?;
        }
        remove_credential_file(&self.config_dir, LEGACY_FILENAME)?;
        remove_credential_file(&self.config_dir, PIN_FILENAME)
    }

    fn finish_again(&self) -> Result<(), String> {
        if !matches!(self.find()?, Found::Finished) {
            return Err(CHANGED_NOW.into());
        }
        restore_marker_under_lease(&self.config_dir)?;
        self.finish()
    }
}

impl LegacySource for ProviderCredentialSource {
    fn name(&self) -> &'static str {
        CREDENTIALS_FILENAME
    }

    fn families(&self) -> &'static [Family] {
        &[Family::Provider]
    }

    fn group_prefixes(&self) -> &'static [&'static str] {
        &[GROUP_PREFIX]
    }

    // WHY: account leases come before the store's, the order a renewal takes them in.
    fn lock(&self) -> Result<SourceGuard, Unavailable> {
        self.lock_by(Instant::now() + self.lease_wait)
            .map(|held| Box::new(held) as SourceGuard)
            .map_err(Unavailable::new)
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        Ok(match self.find().map_err(Unavailable::new)? {
            Found::Nothing => Listing::NoStore,
            Found::Finished => Listing::Entries(vec![group_entry(
                FINISH,
                "Old provider credentials file",
                format!("{GROUP_PREFIX}finished"),
            )]),
            // WHY: whether the pinned import was ever sealed shows only in which call its group
            // gets: `read` when it is absent, `retire` when it is there.
            Found::Legacy(import) => Listing::Entries(
                import
                    .superseded_pin()
                    .map(|pinned| {
                        group_entry(
                            EARLIER_IMPORT,
                            "An earlier copy of the provider accounts",
                            import_group(pinned),
                        )
                    })
                    .into_iter()
                    .chain([import.entry()])
                    .collect(),
            ),
        })
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        let read = match entry.id.as_str() {
            ACCOUNTS => self.read_accounts(entry),
            EARLIER_IMPORT => {
                remove_credential_file(&self.config_dir, PIN_FILENAME).map(|()| LegacyRead::Gone)
            }
            _ => Ok(LegacyRead::Value {
                slots: Vec::new(),
                groups: entry
                    .targets
                    .iter()
                    .filter_map(|target| match target {
                        Target::Group(group) => Some(seed(group.clone())),
                        Target::Slot(_) => None,
                    })
                    .collect(),
            }),
        };
        read.unwrap_or_else(LegacyRead::Unavailable)
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        moved
            .iter()
            .map(|moved| match moved.entry.id.as_str() {
                ACCOUNTS => self.record_accounts(moved).and_then(|()| self.finish()),
                EARLIER_IMPORT => Err(CHANGED.into()),
                _ => self.finish_again(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
