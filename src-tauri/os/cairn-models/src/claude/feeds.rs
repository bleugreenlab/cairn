use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::accounts::{ApiProvider, CredentialAccess, ProviderAuth, OAUTH_FIELD};
use crate::claude::tokens::{ClaudeOAuth, ClaudeSessionCredential};
use crate::interface::session::{SecretEnv, SharedControl, NO_SESSION_CONTROL};
use crate::session::events::SessionEvent;
use crate::subscription::{ModelHost, Subscriptions};

pub const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

fn sealed_login(
    host: &dyn ModelHost,
    account_id: &str,
    access: CredentialAccess,
) -> Result<Option<ClaudeOAuth>, String> {
    let Some(metadata) = host.store().metadata()? else {
        return Ok(None);
    };
    let slot = metadata
        .accounts
        .iter()
        .find(|account| account.id == account_id)
        .and_then(|account| match (account.api_provider, &account.auth) {
            (ApiProvider::Anthropic, ProviderAuth::ClaudeProfile { oauth }) => oauth.as_ref(),
            _ => None,
        });
    let Some(slot) = slot else {
        return Ok(None);
    };
    let provider = ApiProvider::Anthropic.as_str();
    let (_, mut fields) = host
        .account_secrets()
        .ok_or("the secret store is not available in this process")?
        .read_slot_with_access(
            slot,
            &[OAUTH_FIELD],
            provider,
            account_id,
            "Claude session",
            access,
        )
        .map_err(|unavailable| unavailable.to_string())?
        .ok_or("its sign-in is missing from the secret store")?;
    let sealed = fields
        .remove(OAUTH_FIELD)
        .ok_or("its secret store slot holds no sign-in")?;
    let oauth = ClaudeOAuth::parse(sealed.expose())
        .map_err(|_| "its sealed sign-in is not a Claude credential")?;
    // WHY: the broker registers the sealed JSON as one value, so the token a session is
    // given is registered here before that session can print it on its own.
    host.register_secret(
        provider,
        &format!("{account_id}/access"),
        oauth.access_token(),
    );
    Ok(Some(oauth))
}

fn published_login(
    host: &dyn ModelHost,
    account_id: &str,
    access: CredentialAccess,
) -> Option<ClaudeOAuth> {
    sealed_login(host, account_id, access).unwrap_or_else(|error| {
        log::warn!(
            "Claude account {account_id}: running sessions keep their current credential because the published one cannot be read: {error}"
        );
        None
    })
}

#[derive(Debug)]
pub struct CredentialFeed {
    pushed: AtomicU64,
    acknowledged: AtomicU64,
}

impl CredentialFeed {
    pub fn launched_on(generation: u64) -> Self {
        Self {
            pushed: AtomicU64::new(generation),
            acknowledged: AtomicU64::new(generation),
        }
    }

    pub fn pushed(&self) -> u64 {
        self.pushed.load(Ordering::Acquire)
    }

    pub fn acknowledged(&self) -> u64 {
        self.acknowledged.load(Ordering::Acquire)
    }

    pub fn record_push(&self, generation: u64) {
        self.pushed.fetch_max(generation, Ordering::AcqRel);
    }

    pub fn record_ack(&self, generation: u64) {
        self.acknowledged.fetch_max(generation, Ordering::AcqRel);
        self.record_push(generation);
    }
}

struct FedSession {
    session_id: String,
    account_id: String,
    feed: CredentialFeed,
    control: SharedControl,
}

impl FedSession {
    fn push(&self, env: &SecretEnv, generation: u64) -> Result<bool, String> {
        let mut control = self.control.lock().map_err(|e| e.to_string())?;
        if self.feed.pushed() >= generation {
            return Ok(false);
        }
        let control = control
            .as_mut()
            .ok_or_else(|| NO_SESSION_CONTROL.to_string())?;
        control.update_credential(env, generation)?;
        self.feed.record_push(generation);
        Ok(true)
    }

    fn deliver(&self, credential: &ClaudeSessionCredential) {
        match self.push(&credential.env, credential.generation) {
            Ok(false) => {}
            Ok(true) => log::info!(
                "Claude account {}: pushed credential generation {} to run {}",
                self.account_id,
                credential.generation,
                short(&self.session_id)
            ),
            Err(error) => log::info!(
                "Claude account {}: run {} did not take credential generation {}: {error}",
                self.account_id,
                short(&self.session_id),
                credential.generation
            ),
        }
    }
}

#[derive(Default)]
struct Inner {
    sessions: Mutex<HashMap<String, Arc<FedSession>>>,
    renewal_in_flight: AtomicBool,
}

#[derive(Clone, Default)]
pub struct ClaudeCredentialFeeds {
    inner: Arc<Inner>,
}

impl ClaudeCredentialFeeds {
    pub fn register(
        &self,
        session_id: impl Into<String>,
        account_id: impl Into<String>,
        launched_generation: u64,
        control: SharedControl,
    ) -> FeedRegistration {
        let session = Arc::new(FedSession {
            session_id: session_id.into(),
            account_id: account_id.into(),
            feed: CredentialFeed::launched_on(launched_generation),
            control,
        });
        if let Ok(mut sessions) = self.inner.sessions.lock() {
            sessions.insert(session.session_id.clone(), session.clone());
        }
        FeedRegistration {
            feeds: Arc::downgrade(&self.inner),
            session,
        }
    }

    pub fn observe(
        &self,
        host: &dyn ModelHost,
        subscriptions: &dyn Subscriptions,
        session_id: &str,
        event: &SessionEvent,
    ) {
        match event {
            SessionEvent::CredentialRejected => self.rejected(host, subscriptions, session_id),
            SessionEvent::CredentialAcknowledged { generation } => {
                self.acknowledged(session_id, *generation)
            }
            _ => {}
        }
    }

    fn fed(&self, account_id: Option<&str>) -> Vec<Arc<FedSession>> {
        let Ok(sessions) = self.inner.sessions.lock() else {
            return Vec::new();
        };
        sessions
            .values()
            .filter(|session| !account_id.is_some_and(|wanted| wanted != session.account_id))
            .cloned()
            .collect()
    }

    fn session(&self, session_id: &str) -> Option<Arc<FedSession>> {
        self.inner.sessions.lock().ok()?.get(session_id).cloned()
    }

    pub fn reconcile(
        &self,
        host: &dyn ModelHost,
        account_id: Option<&str>,
        access: CredentialAccess,
    ) {
        let mut published = HashMap::new();
        for session in self.fed(account_id) {
            let current = published
                .entry(session.account_id.clone())
                .or_insert_with(|| {
                    published_login(host, &session.account_id, access)
                        .map(|oauth| ClaudeSessionCredential::for_push(&oauth))
                });
            if let Some(current) = current {
                session.deliver(current);
            }
        }
    }

    pub fn rejected(
        &self,
        host: &dyn ModelHost,
        subscriptions: &dyn Subscriptions,
        session_id: &str,
    ) {
        let Some(session) = self.session(session_id) else {
            return;
        };
        let access = CredentialAccess::PromptAllowed;
        let held = session.feed.acknowledged();
        if let Some(current) = published_login(host, &session.account_id, access) {
            if current.generation() > held {
                log::info!(
                    "Claude account {}: run {} was refused on superseded generation {held}, {} ms after generation {} was published",
                    session.account_id,
                    short(session_id),
                    current
                        .published_at_ms()
                        .map_or(-1, |at| now_ms() - at),
                    current.generation()
                );
            }
        }
        match subscriptions.claude_credential_rejected(host, &session.account_id, held) {
            Ok(credential) if credential.generation > held => {
                session.deliver(&credential);
                self.reconcile(host, Some(&session.account_id), access);
            }
            Ok(_) => log::warn!(
                "Claude account {}: run {} was refused on its current credential and there is no newer one to give it",
                session.account_id,
                short(session_id)
            ),
            Err(error) => log::warn!("{error}"),
        }
    }

    pub fn acknowledged(&self, session_id: &str, generation: u64) {
        if let Some(session) = self.session(session_id) {
            session.feed.record_ack(generation);
            log::info!(
                "Claude account {}: run {} acknowledged credential generation {generation}",
                session.account_id,
                short(session_id)
            );
        }
    }

    pub fn sweep(&self, host: &dyn ModelHost, subscriptions: &dyn Subscriptions) {
        if self.inner.renewal_in_flight.swap(true, Ordering::AcqRel) {
            return;
        }
        struct Clear<'a>(&'a AtomicBool);
        impl Drop for Clear<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _clear = Clear(&self.inner.renewal_in_flight);
        let advanced = subscriptions.renew_claude_credentials(host, CredentialAccess::NoPrompt);
        if !advanced.is_empty() {
            log::info!("Renewed Claude credentials for {}", advanced.join(", "));
        }
        self.reconcile(host, None, CredentialAccess::NoPrompt);
    }

    pub fn published<H: ModelHost + Clone + 'static>(&self, host: &H) {
        if self.fed(None).is_empty() {
            return;
        }
        let feeds = self.clone();
        let host = host.clone();
        std::thread::spawn(move || feeds.reconcile(&host, None, CredentialAccess::NoPrompt));
    }

    pub fn migrate_homes(&self, host: &dyn ModelHost, subscriptions: &dyn Subscriptions) {
        let migrated = subscriptions.migrate_claude_homes(host);
        if !migrated.is_empty() {
            log::info!(
                "Took over the Claude credentials of {} managed account(s): {}",
                migrated.len(),
                migrated.join(", ")
            );
        }
    }
}

pub struct FeedRegistration {
    feeds: Weak<Inner>,
    session: Arc<FedSession>,
}

impl FeedRegistration {
    pub fn feed(&self) -> &CredentialFeed {
        &self.session.feed
    }
}

impl std::fmt::Debug for FeedRegistration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedRegistration")
            .field("session_id", &self.session.session_id)
            .field("account_id", &self.session.account_id)
            .field("feed", &self.session.feed)
            .finish()
    }
}

impl Drop for FeedRegistration {
    fn drop(&mut self) {
        let Some(inner) = self.feeds.upgrade() else {
            return;
        };
        let Ok(mut sessions) = inner.sessions.lock() else {
            return;
        };
        if sessions
            .get(&self.session.session_id)
            .is_some_and(|current| Arc::ptr_eq(current, &self.session))
        {
            sessions.remove(&self.session.session_id);
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex, MutexGuard};

    use cairn_common::security::{BrokeredSecret, SecretId};

    use crate::accounts::{
        provider_locator, AccountSecrets, AccountSlotSnapshot, CredentialAccess, Expected, Locator,
        Provenance, SecretRef, SlotKind, SlotMeta, SlotState, SlotValue, StoreError, Unavailable,
    };

    #[derive(Clone)]
    struct Slot {
        version: Expected,
        fields: BTreeMap<String, String>,
    }

    #[derive(Default)]
    struct Slots {
        by_account: BTreeMap<String, Slot>,
        minted: u64,
        unavailable: bool,
        prompts: usize,
    }

    #[derive(Clone, Default)]
    pub struct SyntheticBroker(Arc<Mutex<Slots>>);

    impl SyntheticBroker {
        fn slots(&self) -> MutexGuard<'_, Slots> {
            self.0.lock().unwrap()
        }

        pub fn set_unavailable(&self, unavailable: bool) {
            self.slots().unavailable = unavailable;
        }

        pub fn prompts(&self) -> usize {
            self.slots().prompts
        }

        pub fn seal(&self, account_id: &str, field: &str, value: &str) -> SecretRef {
            let fields = BTreeMap::from([(field.to_string(), value.to_string())]);
            self.slots().write(account_id, fields).slot_ref
        }

        pub fn remove(&self, account_id: &str) {
            self.slots().by_account.remove(account_id);
        }
    }

    impl Slots {
        fn available(&self) -> Result<(), Unavailable> {
            if self.unavailable {
                return Err(Unavailable::new("the synthetic broker is locked"));
            }
            Ok(())
        }

        fn ask(&mut self) -> Result<(), Unavailable> {
            self.prompts += usize::from(self.unavailable);
            self.available()
        }

        fn read(
            &self,
            slot: &SecretRef,
            fields: &[&str],
            account_id: &str,
        ) -> Result<Option<AccountSlotSnapshot>, Unavailable> {
            let owner = provider_locator(account_id)
                .map_err(|error| Unavailable::new(error.to_string()))?
                .owner;
            let Some((held_by, found)) = self
                .by_account
                .iter()
                .find(|(_, held)| held.version.slot_ref == *slot)
            else {
                return Ok(None);
            };
            if *held_by != owner {
                return Err(Unavailable::new("the slot belongs to another account"));
            }
            let values = fields
                .iter()
                .filter_map(|field| {
                    let value = found.fields.get(*field)?.clone();
                    let secret = BrokeredSecret::registered(value, SecretId::new(*field));
                    Some((field.to_string(), secret))
                })
                .collect();
            Ok(Some((
                Expected {
                    slot_ref: found.version.slot_ref.clone(),
                    generation: found.version.generation,
                },
                values,
            )))
        }

        fn holds(&self, locator: &Locator, expected: &Expected) -> bool {
            self.by_account.get(&locator.owner).is_some_and(|slot| {
                slot.version.slot_ref == expected.slot_ref
                    && slot.version.generation == expected.generation
            })
        }

        fn write(&mut self, account_id: &str, fields: BTreeMap<String, String>) -> Expected {
            let version = match self.by_account.get(account_id) {
                Some(slot) => Expected {
                    slot_ref: slot.version.slot_ref.clone(),
                    generation: slot.version.generation + 1,
                },
                None => {
                    self.minted += 1;
                    let slot_ref = format!("{}sl_{:032x}", SecretRef::PREFIX, self.minted);
                    Expected {
                        slot_ref: SecretRef::parse(&slot_ref).unwrap(),
                        generation: 1,
                    }
                }
            };
            let slot = Slot { version, fields };
            self.by_account.insert(account_id.to_string(), slot.clone());
            slot.version
        }

        fn put(
            &mut self,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
        ) -> SlotMeta {
            let fields = value
                .field_names()
                .map(|name| (name.to_string(), value.field(name).unwrap().to_string()))
                .collect();
            let version = self.write(&locator.owner, fields);
            SlotMeta {
                slot_ref: version.slot_ref,
                locator,
                kind: SlotKind::Secret,
                state: SlotState::Present,
                generation: version.generation,
                label,
                provenance,
                audience: None,
            }
        }
    }

    impl AccountSecrets for SyntheticBroker {
        fn open_without_prompting(&self) -> Result<(), Unavailable> {
            self.slots().available()
        }

        fn read_slot_with_access(
            &self,
            slot: &SecretRef,
            fields: &[&str],
            _provider: &str,
            account_id: &str,
            _purpose: &str,
            access: CredentialAccess,
        ) -> Result<Option<AccountSlotSnapshot>, Unavailable> {
            let mut slots = self.slots();
            match access {
                CredentialAccess::PromptAllowed => slots.ask()?,
                CredentialAccess::NoPrompt => slots.available()?,
            }
            slots.read(slot, fields, account_id)
        }

        fn resolve(
            &self,
            slot: &SecretRef,
            field: &str,
            provider: &str,
            account_id: &str,
            purpose: &str,
        ) -> Result<Option<BrokeredSecret>, Unavailable> {
            Ok(self
                .read_slot(slot, &[field], provider, account_id, purpose)?
                .and_then(|(_, mut values)| values.remove(field)))
        }

        fn put(
            &self,
            _provider: &str,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
        ) -> Result<SlotMeta, StoreError> {
            let mut slots = self.slots();
            slots.ask()?;
            Ok(slots.put(locator, label, value, provenance))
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

        fn ready_to_replace(
            &self,
            locator: &Locator,
            expected: &Expected,
        ) -> Result<bool, StoreError> {
            let mut slots = self.slots();
            slots.ask()?;
            Ok(slots.holds(locator, expected))
        }

        fn put_if(
            &self,
            _provider: &str,
            locator: Locator,
            label: String,
            value: SlotValue,
            provenance: Provenance,
            expected: &Expected,
        ) -> Result<Option<SlotMeta>, StoreError> {
            let mut slots = self.slots();
            slots.ask()?;
            if !slots.holds(&locator, expected) {
                return Ok(None);
            }
            Ok(Some(slots.put(locator, label, value, provenance)))
        }

        fn remove_if(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError> {
            let mut slots = self.slots();
            slots.ask()?;
            if !slots.holds(locator, expected) {
                return Ok(false);
            }
            slots.by_account.remove(&locator.owner);
            Ok(true)
        }
    }
}

#[cfg(test)]
mod tests;
