use std::sync::Mutex;

use cairn_packs::server_config::CredentialGeneration;
use cairn_secret_store::{
    Family, GroupGeneration, GroupSeed, LegacyEntry, LegacyRead, LegacySource, Listing, Locator,
    Moved, Provenance, SealedFileStore, SecretBackend, SlotKind, SlotValue, SlotWrite, Target,
    Unavailable, Via,
};
use serde::Deserialize;
use zeroize::Zeroizing;

use super::items::{ItemRead, Items};
use crate::config::secrets::{
    project_part, value_label, Place, OAUTH_GROUPS, STATIC_GROUPS, VALUE_FIELD,
};
use crate::security::broker::slot::shared_checkout;
use crate::security::broker::store::from_installation;
use crate::security::mcp_oauth::store::{
    auth_slot, pending_slot, PendingAuthorization, StoredAuth, AUTH_FIELD, PENDING_FIELD,
    PENDING_MAX_AGE_SECS,
};
use crate::teardown::keychain::ItemId;

const CONFIG_PREFIX: &str = "config:";
const PENDING_SUFFIX: &str = "/pending";

type ProjectsAt = Box<dyn Fn(&str) -> Result<Vec<String>, String> + Send + Sync>;
type InstallationId = Box<dyn Fn() -> Result<String, String> + Send + Sync>;
type EndpointIsLive = Box<dyn Fn(&str) -> Result<bool, String> + Send + Sync>;

pub(super) struct KeychainSource {
    pub(super) env: String,
    pub(super) copies: bool,
    pub(super) items: Box<dyn Items>,
    pub(super) projects_at: ProjectsAt,
    pub(super) endpoint_is_live: EndpointIsLive,
    pub(super) installation_id: InstallationId,
    pub(super) left: Mutex<Vec<(String, Locator)>>,
}

enum Kind {
    Keyed { key: String, held: Held },
    Ingress { endpoint_id: String },
}

enum Held {
    Value { var: String, kind: SlotKind },
    Witness,
    Auth,
    Pending,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum WitnessState {
    Stable,
    Updating,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WitnessRecord {
    v: u32,
    incarnation: String,
    counter: u64,
    state: WitnessState,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AuthRecord {
    Tombstone(Tombstone),
    Witnessed(Witnessed),
    Unwitnessed(StoredAuth),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tombstone {
    tombstone: CredentialGeneration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Witnessed {
    auth: StoredAuth,
    generation: CredentialGeneration,
}

fn seed(generation: CredentialGeneration) -> GroupGeneration {
    GroupGeneration {
        incarnation: generation.incarnation,
        counter: generation.counter,
    }
}

fn witness_seed(raw: &str) -> GroupGeneration {
    match serde_json::from_str::<WitnessRecord>(raw) {
        Ok(record) if record.v == 1 && !record.incarnation.is_empty() => {
            let counter = match record.state {
                WitnessState::Stable => Some(record.counter),
                // WHY: a change was cut short, so which value it left is unknown and nothing
                // bound to the old generation may still match.
                WitnessState::Updating => record.counter.checked_add(1),
            };
            match counter {
                Some(counter) => GroupGeneration {
                    incarnation: record.incarnation,
                    counter,
                },
                None => GroupGeneration::first(),
            }
        }
        _ => GroupGeneration::first(),
    }
}

fn ambiguous(key: &str) -> String {
    shared_checkout(project_part(key).map_or(key, |(path, _)| path))
}

impl Held {
    fn label(&self, key: &str) -> String {
        match self {
            Self::Value { var, .. } => value_label(key, var),
            Self::Witness => format!("Credential history for {key}"),
            Self::Auth => format!("Sign-in for {key}"),
            Self::Pending => format!("Unfinished sign-in for {key}"),
        }
    }

    fn targets(&self, place: &Place) -> Vec<Target> {
        let (slot, group) = match self {
            Self::Value { var, kind } => (Some(place.value(var, *kind)), None),
            Self::Witness => (None, Some(place.static_group())),
            Self::Auth => (Some(place.oauth(AUTH_FIELD)), Some(place.oauth_group())),
            Self::Pending => (Some(place.oauth(PENDING_FIELD)), None),
        };
        match slot.transpose() {
            Ok(slot) => slot
                .map(Target::Slot)
                .into_iter()
                .chain(group.map(Target::Group))
                .collect(),
            Err(_) => Vec::new(),
        }
    }
}

impl KeychainSource {
    #[cfg(not(any(test, feature = "test-utils")))]
    pub(super) fn system(env: &str, copies: bool) -> Self {
        Self {
            env: env.to_string(),
            copies,
            items: Box::new(super::items::SystemItems),
            projects_at: Box::new(crate::security::broker::slot::projects_at),
            endpoint_is_live: Box::new(crate::security::broker::slot::endpoint_is_live),
            installation_id: Box::new(crate::security::broker::slot::installation_id),
            left: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn left_behind(&self, store: &SealedFileStore) -> Vec<String> {
        self.left
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|(_, at)| matches!(store.lookup(at), Ok(None)))
            .map(|(label, _)| label.clone())
            .collect()
    }

    fn places(&self, key: &str) -> Result<Vec<Place>, String> {
        let ids = match project_part(key) {
            Some((path, _)) => (self.projects_at)(path)?,
            None => Vec::new(),
        };
        let resolve = |id: Option<String>| {
            Ok(Place::resolve(key, |_| Ok(id.clone()))?
                .unwrap_or_else(|| Place::unknown_project(key)))
        };
        if ids.is_empty() {
            return Ok(vec![resolve(None)?]);
        }
        ids.into_iter().map(|id| resolve(Some(id))).collect()
    }

    fn only_place(&self, key: &str) -> Result<Place, String> {
        let mut places = self.places(key)?;
        match (places.pop(), places.is_empty()) {
            (Some(place), true) => Ok(place),
            _ => Err(ambiguous(key)),
        }
    }

    fn kind(&self, item: &ItemId) -> Option<Kind> {
        let family = item
            .service
            .strip_prefix("computer.cairn.")?
            .strip_suffix(self.env.as_str())?
            .strip_suffix('.')?;
        let account = item.account.as_str();
        let keyed = |key: &str, held| Kind::Keyed {
            key: key.to_string(),
            held,
        };
        Some(match family {
            "mcp" => {
                let (account, kind) = match account.strip_prefix(CONFIG_PREFIX) {
                    Some(rest) => (rest, SlotKind::Configuration),
                    None => (account, SlotKind::Secret),
                };
                let (key, var) = account.rsplit_once('/').unwrap_or((account, ""));
                let var = var.to_string();
                keyed(key, Held::Value { var, kind })
            }
            "mcp-witness" => keyed(account, Held::Witness),
            "mcp-oauth" => {
                // WHY: a project's server can itself be named `pending`; only pack
                // credentials ever had a pending sign-in stored.
                let pending = account
                    .strip_suffix(PENDING_SUFFIX)
                    .filter(|_| !account.starts_with("project/"));
                match pending {
                    Some(key) => keyed(key, Held::Pending),
                    None => keyed(account, Held::Auth),
                }
            }
            "ingress-endpoint" => Kind::Ingress {
                endpoint_id: account.to_string(),
            },
            _ => return None,
        })
    }

    fn entry(&self, item: &ItemId, kind: &Kind) -> Result<LegacyEntry, String> {
        let mut unresolved = None;
        let (label, targets) = match kind {
            Kind::Ingress { endpoint_id } => (
                format!("Webhook secret for endpoint {endpoint_id}"),
                crate::ingress::custody::locator(endpoint_id)
                    .map(Target::Slot)
                    .into_iter()
                    .collect(),
            ),
            Kind::Keyed { key, held } => {
                let places = self.places(key)?;
                if places.len() > 1 {
                    unresolved = Some(ambiguous(key));
                }
                (
                    held.label(key),
                    places
                        .iter()
                        .flat_map(|place| held.targets(place))
                        .collect(),
                )
            }
        };
        Ok(LegacyEntry {
            id: format!("{}/{}", item.service, item.account),
            label,
            targets,
            unresolved,
        })
    }

    fn item(entry: &LegacyEntry) -> ItemId {
        let (service, account) = entry.id.split_once('/').unwrap_or((&entry.id, ""));
        ItemId {
            service: service.to_string(),
            account: account.to_string(),
        }
    }

    fn decode(
        key: &str,
        held: &Held,
        place: &Place,
        raw: Zeroizing<String>,
        provenance: Provenance,
    ) -> Result<LegacyRead, String> {
        let undecodable = |reason| LegacyRead::Undecodable {
            reason,
            provenance: Box::new(provenance.clone()),
        };
        let value = |slots, groups| LegacyRead::Value { slots, groups };
        Ok(match held {
            Held::Value { var, kind } => value(
                vec![SlotWrite {
                    locator: place.value(var, *kind)?,
                    kind: *kind,
                    label: value_label(key, var),
                    provenance: provenance.clone(),
                    audience: None,
                    value: SlotValue::single(VALUE_FIELD, raw),
                }],
                Vec::new(),
            ),
            Held::Witness => value(
                Vec::new(),
                vec![GroupSeed {
                    group: place.static_group(),
                    generation: witness_seed(&raw),
                }],
            ),
            Held::Auth => {
                let (auth, generation) = match serde_json::from_str(&raw) {
                    Ok(AuthRecord::Tombstone(Tombstone { tombstone })) => (None, seed(tombstone)),
                    Ok(AuthRecord::Witnessed(Witnessed { auth, generation })) => {
                        (Some(auth), seed(generation))
                    }
                    Ok(AuthRecord::Unwitnessed(auth)) => (Some(auth), GroupGeneration::first()),
                    Err(_) => return Ok(undecodable("its stored sign-in does not parse")),
                };
                value(
                    auth.map(|auth| auth_slot(place, key, &auth, provenance.clone()))
                        .transpose()?
                        .into_iter()
                        .collect(),
                    vec![GroupSeed {
                        group: place.oauth_group(),
                        generation,
                    }],
                )
            }
            Held::Pending => match serde_json::from_str::<PendingAuthorization>(&raw) {
                Ok(pending)
                    if chrono::Utc::now().timestamp() - pending.created_at
                        <= PENDING_MAX_AGE_SECS =>
                {
                    value(
                        vec![pending_slot(place, key, &pending, provenance.clone())?],
                        Vec::new(),
                    )
                }
                _ => LegacyRead::Discard("an unfinished sign-in that can no longer complete"),
            },
        })
    }

    fn decode_ingress(
        &self,
        endpoint_id: &str,
        raw: &Zeroizing<String>,
        provenance: Provenance,
    ) -> Result<LegacyRead, String> {
        if !(self.endpoint_is_live)(endpoint_id)? {
            return Ok(LegacyRead::Discard("the secret of a revoked endpoint"));
        }
        Ok(LegacyRead::Value {
            slots: vec![crate::ingress::custody::slot(endpoint_id, raw, provenance)?],
            groups: Vec::new(),
        })
    }
}

impl LegacySource for KeychainSource {
    fn name(&self) -> &'static str {
        "keychain"
    }

    fn families(&self) -> &'static [Family] {
        &[
            Family::Mcp,
            Family::McpConfig,
            Family::McpOAuth,
            Family::Pack,
            Family::Channel,
            Family::Ingress,
        ]
    }

    fn group_prefixes(&self) -> &'static [&'static str] {
        &[STATIC_GROUPS, OAUTH_GROUPS]
    }

    fn keeps_originals(&self) -> bool {
        self.copies
    }

    fn list(&self) -> Result<Listing, Unavailable> {
        let Some(items) = self.items.list().map_err(Unavailable::new)? else {
            return Ok(Listing::NoStore);
        };
        let mut entries = Vec::new();
        let mut left = Vec::new();
        for item in items {
            let Some(kind) = self.kind(&item) else {
                continue;
            };
            // WHY: two homes renewing one rotating refresh token can get the whole grant
            // revoked, so a second home signs in for itself.
            if self.copies {
                match &kind {
                    Kind::Keyed {
                        key,
                        held: Held::Auth,
                    } => {
                        let places = self.places(key).map_err(Unavailable::new)?;
                        if let Some(Ok(at)) = places.first().map(|place| place.oauth(AUTH_FIELD)) {
                            left.push((key.clone(), at));
                        }
                        continue;
                    }
                    Kind::Keyed {
                        held: Held::Pending,
                        ..
                    } => continue,
                    _ => {}
                }
            }
            entries.push(self.entry(&item, &kind).map_err(Unavailable::new)?);
        }
        *self
            .left
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = left;
        Ok(Listing::Entries(entries))
    }

    fn read(&self, entry: &LegacyEntry) -> LegacyRead {
        let item = Self::item(entry);
        let Some(kind) = self.kind(&item) else {
            return LegacyRead::Gone;
        };
        let place = match &kind {
            Kind::Keyed { key, .. } => match self.only_place(key) {
                Ok(place) => Some(place),
                Err(error) => return LegacyRead::Unavailable(error),
            },
            Kind::Ingress { .. } => None,
        };
        let provenance = match (self.installation_id)() {
            Ok(id) => from_installation(id, Via::Migration),
            Err(error) => return LegacyRead::Unavailable(error),
        };
        let decode = |raw| {
            let provenance = provenance.clone();
            match (&kind, &place) {
                (Kind::Keyed { key, held }, Some(place)) => {
                    Self::decode(key, held, place, raw, provenance)
                }
                (Kind::Keyed { key, .. }, None) => Err(ambiguous(key)),
                (Kind::Ingress { endpoint_id }, _) => {
                    self.decode_ingress(endpoint_id, &raw, provenance)
                }
            }
            .unwrap_or_else(LegacyRead::Unavailable)
        };
        match self.items.read(&item) {
            ItemRead::Value(raw) => decode(raw),
            ItemRead::Gone => LegacyRead::Gone,
            ItemRead::NotText
                if matches!(
                    kind,
                    Kind::Keyed {
                        held: Held::Witness,
                        ..
                    }
                ) =>
            {
                decode(Zeroizing::new(String::new()))
            }
            ItemRead::NotText => LegacyRead::Undecodable {
                reason: "its stored value is not text",
                provenance: Box::new(provenance.clone()),
            },
            ItemRead::Unavailable(reason) => LegacyRead::Unavailable(reason.to_string()),
        }
    }

    fn retire(&self, moved: &[Moved]) -> Vec<Result<(), String>> {
        moved
            .iter()
            .map(|moved| self.items.delete(&Self::item(&moved.entry)))
            .collect()
    }
}
