use std::collections::BTreeMap;
use std::fmt;

use cairn_common::identity::{CredentialRef, PrincipalRef};
use rand::RngCore;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use zeroize::Zeroizing;

macro_rules! families {
    ($($variant:ident),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(rename_all = "camelCase")]
        pub enum Family {
            $($variant),+
        }

        impl Family {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
        }
    };
}

families!(
    Mcp, McpConfig, McpOAuth, Pack, Channel, Provider, GithubApp, Relay, Ingress, Inference,
    Account, Operator, Linear,
);

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Scope {
    Workspace,
    Project(String),
}

const PROJECT_PREFIX: &str = "project:";

impl Scope {
    pub fn project(id: impl Into<String>) -> Result<Self, StoreError> {
        let id = id.into();
        check_text(&id, "project id")?;
        if id.chars().any(char::is_whitespace) {
            return Err(StoreError::Invalid("a project id has no whitespace".into()));
        }
        Ok(Self::Project(id))
    }

    fn to_text(&self) -> String {
        match self {
            Self::Workspace => "workspace".into(),
            Self::Project(id) => format!("{PROJECT_PREFIX}{id}"),
        }
    }

    fn parse(text: &str) -> Result<Self, StoreError> {
        if text == "workspace" {
            return Ok(Self::Workspace);
        }
        match text.strip_prefix(PROJECT_PREFIX) {
            Some(id) => Self::project(id),
            None => Err(StoreError::Invalid(format!("unknown scope {text:?}"))),
        }
    }
}

impl Serialize for Scope {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_text())
    }
}

impl<'de> Deserialize<'de> for Scope {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Locator {
    pub family: Family,
    pub scope: Scope,
    pub owner: String,
    pub field: String,
}

impl Locator {
    pub fn new(
        family: Family,
        scope: Scope,
        owner: impl Into<String>,
        field: impl Into<String>,
    ) -> Result<Self, StoreError> {
        let owner = owner.into();
        let field = field.into();
        check_text(&owner, "owner")?;
        check_text(&field, "field")?;
        Ok(Self {
            family,
            scope,
            owner,
            field,
        })
    }
}

const MAX_TEXT: usize = 512;

fn check_text(text: &str, what: &str) -> Result<(), StoreError> {
    if text.is_empty() || text.len() > MAX_TEXT || text.chars().any(char::is_control) {
        return Err(StoreError::Invalid(format!(
            "a slot {what} is 1 to {MAX_TEXT} bytes with no control characters"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretRef(CredentialRef);

impl SecretRef {
    pub const PREFIX: &'static str = "secret-store/";

    pub fn parse(value: &str) -> Result<Self, StoreError> {
        let invalid = || StoreError::Invalid(format!("{value:?} is not a secret store slot ref"));
        let id = value.strip_prefix(Self::PREFIX).ok_or_else(invalid)?;
        let hex = id.strip_prefix("sl_").ok_or_else(invalid)?;
        if hex.len() != 32 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
            return Err(invalid());
        }
        CredentialRef::new(value).map(Self).map_err(|_| invalid())
    }

    pub(crate) fn mint() -> Self {
        let mut bytes = [0u8; 16];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        Self::parse(&format!("{}sl_{}", Self::PREFIX, hex::encode(bytes)))
            .expect("a minted slot ref is well formed")
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn credential_ref(&self) -> &CredentialRef {
        &self.0
    }
}

impl fmt::Display for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for SecretRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for SecretRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotKind {
    Secret,
    Configuration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotState {
    Present,
    Unrecoverable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Via {
    Settings,
    Migration,
    Request,
    Refresh,
    Minted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Provenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<PrincipalRef>,
    pub supplier: Option<PrincipalRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supplier_appearance: Option<serde_json::Value>,
    pub writer: PrincipalRef,
    pub supplied_at: i64,
    pub via: Via,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SlotMeta {
    pub slot_ref: SecretRef,
    pub locator: Locator,
    pub kind: SlotKind,
    pub state: SlotState,
    pub generation: u64,
    pub label: String,
    pub provenance: Provenance,
    pub audience: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

// WHY: no Debug, Clone, Serialize or equality on a plaintext carrier.
pub struct SlotValue {
    fields: BTreeMap<String, Zeroizing<String>>,
}

impl SlotValue {
    pub fn single(field: impl Into<String>, value: Zeroizing<String>) -> Self {
        Self::empty().with(field, value)
    }

    pub fn empty() -> Self {
        Self {
            fields: BTreeMap::new(),
        }
    }

    pub fn with(mut self, field: impl Into<String>, value: Zeroizing<String>) -> Self {
        self.fields.insert(field.into(), value);
        self
    }

    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields.get(name).map(|value| value.as_str())
    }

    pub fn field_names(&self) -> impl Iterator<Item = &str> {
        self.fields.keys().map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub(crate) fn encode(&self) -> Zeroizing<Vec<u8>> {
        let view: BTreeMap<&str, &str> = self
            .fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        Zeroizing::new(serde_json::to_vec(&view).expect("a string map always serializes"))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let fields: BTreeMap<String, String> = serde_json::from_slice(bytes).ok()?;
        Some(Self {
            fields: fields
                .into_iter()
                .map(|(name, value)| (name, Zeroizing::new(value)))
                .collect(),
        })
    }
}

pub struct SlotWrite {
    pub locator: Locator,
    pub kind: SlotKind,
    pub label: String,
    pub provenance: Provenance,
    pub audience: Option<String>,
    pub value: SlotValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupGeneration {
    pub incarnation: String,
    pub counter: u64,
}

impl GroupGeneration {
    pub fn first() -> Self {
        Self {
            incarnation: uuid::Uuid::new_v4().to_string(),
            counter: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expected {
    pub slot_ref: SecretRef,
    pub generation: u64,
}

impl From<&SlotMeta> for Expected {
    fn from(meta: &SlotMeta) -> Self {
        Self {
            slot_ref: meta.slot_ref.clone(),
            generation: meta.generation,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MigrationState {
    Pending,
    Done,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable {
    reason: String,
}

impl Unavailable {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Secret store unavailable: {}", self.reason)
    }
}

impl std::error::Error for Unavailable {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    Unavailable(Unavailable),
    Invalid(String),
    Write(String),
}

impl From<Unavailable> for StoreError {
    fn from(value: Unavailable) -> Self {
        Self::Unavailable(value)
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(unavailable) => unavailable.fmt(f),
            Self::Invalid(reason) => write!(f, "Invalid secret store request: {reason}"),
            Self::Write(reason) => write!(f, "Secret store write failed: {reason}"),
        }
    }
}

impl std::error::Error for StoreError {}
