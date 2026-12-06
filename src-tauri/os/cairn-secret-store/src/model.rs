//! The store's vocabulary: where a slot sits, what it holds, who supplied it.
//!
//! Everything here except [`SlotValue`] is non-secret metadata.

use std::collections::BTreeMap;
use std::fmt;

use cairn_common::identity::{CredentialRef, PrincipalRef};
use rand::RngCore;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use zeroize::Zeroizing;

/// What kind of credential a slot holds, by the subsystem that owns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Family {
    /// An MCP server's `${VAR}` secret.
    Mcp,
    /// An MCP server's declared non-credential value (a pack's `kind: path`).
    McpConfig,
    /// An MCP or pack OAuth record.
    McpOAuth,
    /// A pack or web-provider credential.
    Pack,
    /// A channel token (Telegram, Discord).
    Channel,
    /// A model provider account's credential.
    Provider,
    /// The GitHub App's signing key and webhook secret.
    GithubApp,
    /// A relay channel's shared secret and keypair.
    Relay,
    /// An ingress endpoint secret.
    Ingress,
    /// An inference deployment's bearer key.
    Inference,
    /// This installation's account and device credentials.
    Account,
    /// A named secret the operator supplied on request.
    Operator,
}

/// Whether a slot belongs to the whole workspace or to one project.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Scope {
    Workspace,
    Project(String),
}

const PROJECT_PREFIX: &str = "project:";

impl Scope {
    /// A project scope. The id is a locator, never a value.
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

/// The readable address of a slot. Unique within a store: at most one slot sits
/// at any `(family, scope, owner, field)`.
///
/// `owner` is the family's non-secret locator (a server name, an account id, an
/// endpoint id) and `field` names the slot within it. A multi-field slot (an
/// OAuth record, a key pair) is still one locator; its fields live inside the
/// sealed value.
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

/// A slot's stable name, minted when the slot is created.
///
/// `secret-store/sl_` plus 32 random lowercase hex digits. It is never derived
/// from the value, survives rotation, and is not reused: deleting a slot and
/// creating one at the same locator mints a new ref, so anything bound to the
/// old ref (a grant) does not silently carry over. Every ref is a valid
/// identity [`CredentialRef`] by construction, since its last segment is a
/// record id.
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

/// Whether resolving a slot registers its value for scrubbing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotKind {
    /// A credential: registered before it is returned.
    Secret,
    /// Ordinary configuration kept here only because a Dock-launched app can
    /// read no other store (a pack's executable path). Never registered.
    Configuration,
}

/// Whether a slot's value can be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SlotState {
    Present,
    /// Metadata only: a migrated value that would not decrypt. Reads are
    /// unavailable until the operator enters it again.
    Unrecoverable,
}

/// How a value reached the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Via {
    Settings,
    Migration,
    Request,
    Refresh,
    Minted,
}

/// Who vouched for a value and who wrote it: two axes, never merged.
///
/// `supplier` is the principal that supplied the value, or `None` when the
/// writer never saw one (a migrated value). `writer` is the process identity
/// that wrote the bytes. `requester` is set only when an agent asked for the
/// value, and is that agent's assertion.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Provenance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<PrincipalRef>,
    pub supplier: Option<PrincipalRef>,
    /// The supplier's verification evidence at the time (Touch ID and the like).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supplier_appearance: Option<serde_json::Value>,
    pub writer: PrincipalRef,
    /// Unix seconds.
    pub supplied_at: i64,
    pub via: Via,
}

/// A slot's metadata. Never carries the value.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotMeta {
    pub slot_ref: SecretRef,
    pub locator: Locator,
    pub kind: SlotKind,
    pub state: SlotState,
    pub generation: u64,
    pub label: String,
    pub provenance: Provenance,
    /// The destination this value is bound to, when it is bound to one.
    pub audience: Option<String>,
}

/// Whether a slot has a readable value. Answered from metadata alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

/// A slot's plaintext: one or more named fields, sealed together.
///
/// Deliberately missing `Debug`, `Clone`, `Serialize` and equality, like every
/// other carrier of plaintext. Each field zeroizes on drop.
pub struct SlotValue {
    fields: BTreeMap<String, Zeroizing<String>>,
}

impl SlotValue {
    /// A one-field value.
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

    /// One field's plaintext. The deliberate exposure.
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

/// A slot to create or rotate.
pub struct SlotWrite {
    pub locator: Locator,
    pub kind: SlotKind,
    pub label: String,
    pub provenance: Provenance,
    pub audience: Option<String>,
    pub value: SlotValue,
}

/// A per-family migration's progress, recorded in the store itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MigrationState {
    Pending,
    Done,
}

/// The store cannot answer right now: its key is locked or lost, its file is
/// unreadable, or the slot needs re-entry.
///
/// Never a reason to fall back to the environment or an empty value. The
/// reason is non-secret and written for the operator.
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

/// Why a write did not happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    Unavailable(Unavailable),
    /// The request itself was malformed.
    Invalid(String),
    /// The file could not be written. Nothing was published.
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
