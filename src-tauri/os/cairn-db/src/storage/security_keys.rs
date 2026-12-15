//! The protected registry of security keys enrolled for operator approvals.
//!
//! One row per enrolled credential, scoped to this desktop installation and its
//! operator credential ([`SecurityKeyScope`]); every lookup and mutation names
//! that scope. A row holds the raw credential id, which for a nonresident key
//! can wrap private-key material, and the canonical COSE public key. Neither
//! leaves this module except through [`ProtectedSecurityKey`], which has no
//! serialization and a redacted `Debug`; the listing type
//! [`SecurityKeySummary`] carries no material at all. The tables are refused to
//! every generic read ([`super::PROTECTED_TABLES`]).
//!
//! Storage verifies no cryptography. [`activate_conn`] records that the caller
//! verified a possession assertion; [`advance_counter_conn`] applies the
//! counter rule to a counter the caller read from an assertion it verified.
//! What storage does enforce, in code and again by trigger: a key moves only
//! pending -> active -> revoked, a revoked key never changes and is never
//! deleted, its material never changes, a raw credential is enrolled at most
//! once per scope (so a revoked one can never return), and the counter's
//! high-water mark never decreases. Enrollment and revocation are journaled
//! with their principal and appearance in the same transaction as the state
//! change, and both require a fresh, undelegated device-owner verification.

use cairn_common::identity::{
    AppearanceSnapshot, PrincipalPosition, PrincipalRef, VerificationMethod, VerificationStatus,
};
use cairn_common::security_key::{KeyAlgorithm, PublicKey, RP_ID};
use serde::Serialize;
use thiserror::Error;

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::{Row, Value};

const ID_PREFIX: &str = "security-key:sk_";
const MAC_ID_PREFIX: &str = "mac-key:mk_";
const SCOPE_MAX_BYTES: usize = 200;
const LABEL_MAX_CHARS: usize = 64;
const CREDENTIAL_ID_MAX_BYTES: usize = 1023;
const ATTESTATION_FORMAT_MAX_BYTES: usize = 32;

/// The opaque registry reference: `security-key:sk_<32 lowercase hex>` for a
/// FIDO2 key, `mac-key:mk_<32 lowercase hex>` for a Mac Secure Enclave key.
/// A typed record id as Cairn's credential references admit one. Random,
/// never derived from the credential, so it reveals nothing about the key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct SecurityKeyId(String);

impl SecurityKeyId {
    pub fn mint() -> Self {
        let bytes: [u8; 16] = rand::random();
        Self(format!("{ID_PREFIX}{}", hex(&bytes)))
    }

    pub fn mint_mac() -> Self {
        let bytes: [u8; 16] = rand::random();
        Self(format!("{MAC_ID_PREFIX}{}", hex(&bytes)))
    }

    pub fn parse(text: &str) -> Option<Self> {
        let digits = text
            .strip_prefix(ID_PREFIX)
            .or_else(|| text.strip_prefix(MAC_ID_PREFIX))?;
        (digits.len() == 32
            && digits
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| Self(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether this names a Mac Secure Enclave key rather than a FIDO2 key.
    pub fn is_mac_key(&self) -> bool {
        self.0.starts_with(MAC_ID_PREFIX)
    }

    /// A Mac key's bare record id, `mk_<32 hex>`: the form on the wire between
    /// the runner and the desktop, and the one its signatures cover
    /// (`mac_key::assertion_message`). `None` for a FIDO2 key.
    pub fn mac_record_id(&self) -> Option<&str> {
        self.0
            .strip_prefix("mac-key:")
            .filter(|_| self.is_mac_key())
    }

    /// The registry reference for a Mac key's bare record id.
    pub fn from_mac_record_id(record: &str) -> Option<Self> {
        Self::parse(&format!("mac-key:{record}")).filter(Self::is_mac_key)
    }
}

impl std::fmt::Display for SecurityKeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a value was refused before it reached the database. Names the field,
/// never the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum SecurityKeyInputError {
    #[error("security key installation id must be 1..=200 bytes of printable text")]
    InstallationId,
    #[error("security key credential scope must be 1..=200 bytes of printable text")]
    CredentialScope,
    #[error("security key label must be 1..=64 printable characters")]
    Label,
    #[error("security key credential id must be 1..=1023 bytes")]
    CredentialId,
    #[error("security key public key is not a canonical COSE key of its algorithm")]
    PublicKey,
    #[error("security key attestation format must be a short lowercase token")]
    AttestationFormat,
}

fn printable(text: &str, max_bytes: usize) -> bool {
    !text.is_empty()
        && text.len() <= max_bytes
        && text.trim() == text
        && !text.chars().any(char::is_control)
}

/// The local installation and desktop operator credential a key is enrolled
/// under. Rows of one scope are invisible to every other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityKeyScope {
    installation_id: String,
    credential_scope: String,
}

impl SecurityKeyScope {
    pub fn new(
        installation_id: impl Into<String>,
        credential_scope: impl Into<String>,
    ) -> Result<Self, SecurityKeyInputError> {
        let (installation_id, credential_scope) = (installation_id.into(), credential_scope.into());
        if !printable(&installation_id, SCOPE_MAX_BYTES) {
            return Err(SecurityKeyInputError::InstallationId);
        }
        if !printable(&credential_scope, SCOPE_MAX_BYTES) {
            return Err(SecurityKeyInputError::CredentialScope);
        }
        Ok(Self {
            installation_id,
            credential_scope,
        })
    }

    pub fn installation_id(&self) -> &str {
        &self.installation_id
    }

    pub fn credential_scope(&self) -> &str {
        &self.credential_scope
    }
}

/// The operator's display name for a key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct SecurityKeyLabel(String);

impl SecurityKeyLabel {
    pub fn new(label: &str) -> Result<Self, SecurityKeyInputError> {
        let label = label.trim();
        if label.is_empty()
            || label.chars().count() > LABEL_MAX_CHARS
            || label.chars().any(char::is_control)
        {
            return Err(SecurityKeyInputError::Label);
        }
        Ok(Self(label.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A credential as enrollment produced it: the raw credential id and the
/// public key, validated by the shared canonical COSE decoder to be of the
/// algorithm it claims. Its `Debug` names only the algorithm.
#[derive(Clone)]
pub struct CredentialMaterial {
    credential_id: Vec<u8>,
    public_key: PublicKey,
}

impl CredentialMaterial {
    pub fn new(
        credential_id: Vec<u8>,
        public_key_cose: &[u8],
        algorithm: KeyAlgorithm,
    ) -> Result<Self, SecurityKeyInputError> {
        if credential_id.is_empty() || credential_id.len() > CREDENTIAL_ID_MAX_BYTES {
            return Err(SecurityKeyInputError::CredentialId);
        }
        let public_key =
            PublicKey::from_cose(public_key_cose).map_err(|_| SecurityKeyInputError::PublicKey)?;
        if public_key.algorithm() != algorithm {
            return Err(SecurityKeyInputError::PublicKey);
        }
        Ok(Self {
            credential_id,
            public_key,
        })
    }

    pub fn algorithm(&self) -> KeyAlgorithm {
        self.public_key.algorithm()
    }
}

impl std::fmt::Debug for CredentialMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialMaterial")
            .field("algorithm", &self.algorithm())
            .finish_non_exhaustive()
    }
}

/// The attestation enrollment returned, captured as evidence and never
/// verified: it says what the authenticator claimed, not that the claim is
/// genuine hardware.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnverifiedAttestation {
    format: String,
    aaguid: [u8; 16],
    chain_sha256: Option<[u8; 32]>,
}

impl UnverifiedAttestation {
    pub fn new(
        format: &str,
        aaguid: [u8; 16],
        chain_sha256: Option<[u8; 32]>,
    ) -> Result<Self, SecurityKeyInputError> {
        let token = !format.is_empty()
            && format.len() <= ATTESTATION_FORMAT_MAX_BYTES
            && format
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'));
        if !token {
            return Err(SecurityKeyInputError::AttestationFormat);
        }
        Ok(Self {
            format: format.to_string(),
            aaguid,
            chain_sha256,
        })
    }
}

/// A key to record as pending, before its possession is established.
#[derive(Debug, Clone)]
pub struct NewSecurityKey {
    pub scope: SecurityKeyScope,
    pub label: SecurityKeyLabel,
    pub material: CredentialMaterial,
    /// The signature counter in the registration's authenticator data; the
    /// initial high-water mark (0: the key reported none).
    pub registration_counter: u32,
    pub attestation: UnverifiedAttestation,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityKeyState {
    Pending,
    Active,
    Revoked,
}

impl SecurityKeyState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Revoked => "revoked",
        }
    }

    pub(super) fn parse(text: &str) -> DbResult<Self> {
        [Self::Pending, Self::Active, Self::Revoked]
            .into_iter()
            .find(|state| state.as_str() == text)
            .ok_or_else(|| DbError::internal(format!("unknown security key state {text}")))
    }
}

pub(super) fn parse_state(text: &str) -> DbResult<SecurityKeyState> {
    SecurityKeyState::parse(text)
}

fn algorithm_str(algorithm: KeyAlgorithm) -> &'static str {
    match algorithm {
        KeyAlgorithm::Es256 => "es256",
        KeyAlgorithm::Ed25519 => "ed25519",
    }
}

fn parse_algorithm(text: &str) -> DbResult<KeyAlgorithm> {
    match text {
        "es256" => Ok(KeyAlgorithm::Es256),
        "ed25519" => Ok(KeyAlgorithm::Ed25519),
        other => Err(DbError::internal(format!(
            "unknown security key algorithm {other}"
        ))),
    }
}

/// The registry's one value for a FIDO2 key's `kind`, so a listing reader
/// never mistakes a Mac key for a USB key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub enum Fido2Kind {
    #[default]
    #[serde(rename = "fido2")]
    Fido2,
}

/// A FIDO2 key as the settings list shows it: no credential id, public key or
/// counter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecurityKeySummary {
    pub kind: Fido2Kind,
    pub id: SecurityKeyId,
    pub label: SecurityKeyLabel,
    pub state: SecurityKeyState,
    pub algorithm: KeyAlgorithm,
    /// The attestation statement format the key returned, captured unverified.
    pub attestation_format: String,
    /// The authenticator model the key claimed, as a UUID; unverified.
    pub aaguid: String,
    /// Whether an attestation certificate chain was captured (its digest is
    /// kept; the chain was never checked).
    pub attestation_chain_captured: bool,
    pub created_at_ms: i64,
    pub activated_at_ms: Option<i64>,
    pub revoked_at_ms: Option<i64>,
    pub last_used_at_ms: Option<i64>,
}

/// A key as the runner's verifier needs it. Holds the raw credential id; not
/// serializable, and its `Debug` names no material.
#[derive(Clone)]
pub struct ProtectedSecurityKey {
    pub id: SecurityKeyId,
    pub state: SecurityKeyState,
    pub credential_id: Vec<u8>,
    /// Decoded from the stored COSE key on every read; a row whose key does not
    /// decode, or disagrees with its algorithm column, is an error.
    pub public_key: PublicKey,
    pub rp_id: String,
    /// The highest nonzero signature counter accepted; 0 when none was seen.
    pub sign_count: u32,
}

impl ProtectedSecurityKey {
    pub fn algorithm(&self) -> KeyAlgorithm {
        self.public_key.algorithm()
    }
}

impl std::fmt::Debug for ProtectedSecurityKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtectedSecurityKey")
            .field("id", &self.id)
            .field("state", &self.state)
            .field("algorithm", &self.algorithm())
            .field("sign_count", &self.sign_count)
            .finish_non_exhaustive()
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn uuid_text(aaguid: &[u8]) -> String {
    let hex = hex(aaguid);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

const SUMMARY_COLUMNS: &str = "id,label,state,algorithm,attestation_format,aaguid,\
     attestation_chain_sha256 IS NOT NULL,created_at_ms,activated_at_ms,revoked_at_ms,\
     last_used_at_ms";

fn summary(row: &Row) -> DbResult<SecurityKeySummary> {
    let id = row.text(0)?;
    let aaguid = row.blob(5)?;
    if aaguid.len() != 16 {
        return Err(DbError::internal("unreadable security key aaguid"));
    }
    Ok(SecurityKeySummary {
        kind: Fido2Kind::Fido2,
        id: SecurityKeyId::parse(&id)
            .ok_or_else(|| DbError::internal("unreadable security key id"))?,
        label: SecurityKeyLabel::new(&row.text(1)?)
            .map_err(|_| DbError::internal("unreadable security key label"))?,
        state: SecurityKeyState::parse(&row.text(2)?)?,
        algorithm: parse_algorithm(&row.text(3)?)?,
        attestation_format: row.text(4)?,
        aaguid: uuid_text(&aaguid),
        attestation_chain_captured: row.i64(6)? != 0,
        created_at_ms: row.i64(7)?,
        activated_at_ms: row.opt_i64(8)?,
        revoked_at_ms: row.opt_i64(9)?,
        last_used_at_ms: row.opt_i64(10)?,
    })
}

const PROTECTED_COLUMNS: &str = "id,state,credential_id,public_key_cose,algorithm,rp_id,sign_count";

fn protected(row: &Row) -> DbResult<ProtectedSecurityKey> {
    let unreadable = |what: &str| DbError::internal(format!("unreadable security key {what}"));
    let id = SecurityKeyId::parse(&row.text(0)?).ok_or_else(|| unreadable("id"))?;
    let public_key = PublicKey::from_cose(&row.blob(3)?).map_err(|_| unreadable("public key"))?;
    if public_key.algorithm() != parse_algorithm(&row.text(4)?)? {
        return Err(unreadable("algorithm"));
    }
    Ok(ProtectedSecurityKey {
        id,
        state: SecurityKeyState::parse(&row.text(1)?)?,
        credential_id: row.blob(2)?,
        public_key,
        rp_id: row.text(5)?,
        sign_count: u32::try_from(row.i64(6)?).map_err(|_| unreadable("counter"))?,
    })
}

pub(super) fn scoped(scope: &SecurityKeyScope, mut values: Vec<Value>) -> Vec<Value> {
    values.push(Value::Text(scope.installation_id.clone()));
    values.push(Value::Text(scope.credential_scope.clone()));
    values
}

pub(super) async fn first<T>(
    conn: &TrackedConnection,
    sql: &str,
    params: Vec<Value>,
    map: fn(&Row) -> DbResult<T>,
) -> DbResult<Option<T>> {
    let mut rows = conn.query(sql, params).await?;
    match rows.next().await? {
        Some(row) => Ok(Some(map(&row)?)),
        None => Ok(None),
    }
}

pub(super) async fn all<T>(
    conn: &TrackedConnection,
    sql: &str,
    params: Vec<Value>,
    map: fn(&Row) -> DbResult<T>,
) -> DbResult<Vec<T>> {
    let mut rows = conn.query(sql, params).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(map(&row)?);
    }
    Ok(out)
}

/// What [`insert_pending`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingInsert {
    Inserted(SecurityKeyId),
    /// The credential is already enrolled in this scope, in any state; a
    /// revoked credential is never enrolled again.
    DuplicateCredential,
}

/// Record a freshly registered key as pending. It authorizes nothing until
/// [`activate_conn`].
pub async fn insert_pending(db: &LocalDb, key: &NewSecurityKey) -> DbResult<PendingInsert> {
    let key = key.clone();
    db.write(move |conn| {
        let key = key.clone();
        Box::pin(async move { insert_pending_conn(conn, &key).await })
    })
    .await
}

pub async fn insert_pending_conn(
    conn: &TrackedConnection,
    key: &NewSecurityKey,
) -> DbResult<PendingInsert> {
    let enrolled = first(
        conn,
        "SELECT 1 FROM security_keys \
         WHERE kind='fido2' AND credential_id=?1 AND installation_id=?2 AND credential_scope=?3",
        scoped(
            &key.scope,
            vec![Value::Blob(key.material.credential_id.clone())],
        ),
        |_| Ok(()),
    )
    .await?;
    if enrolled.is_some() {
        return Ok(PendingInsert::DuplicateCredential);
    }
    let id = SecurityKeyId::mint();
    let (format, aaguid, chain) = (
        &key.attestation.format,
        key.attestation.aaguid,
        key.attestation.chain_sha256,
    );
    conn.execute(
        "INSERT INTO security_keys (id,kind,installation_id,credential_scope,label,credential_id,\
         public_key_cose,algorithm,rp_id,sign_count,attestation_format,aaguid,\
         attestation_chain_sha256,state,created_at_ms) \
         VALUES (?1,'fido2',?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'pending',?13)",
        vec![
            Value::Text(id.0.clone()),
            Value::Text(key.scope.installation_id.clone()),
            Value::Text(key.scope.credential_scope.clone()),
            Value::Text(key.label.0.clone()),
            Value::Blob(key.material.credential_id.clone()),
            Value::Blob(key.material.public_key.to_cose()),
            Value::Text(algorithm_str(key.material.algorithm()).to_string()),
            Value::Text(RP_ID.to_string()),
            Value::Integer(i64::from(key.registration_counter)),
            Value::Text(format.clone()),
            Value::Blob(aaguid.to_vec()),
            chain.map_or(Value::Null, |digest| Value::Blob(digest.to_vec())),
            Value::Integer(key.created_at_ms),
        ],
    )
    .await?;
    Ok(PendingInsert::Inserted(id))
}

/// Delete a key that never became active (an abandoned or failed enrollment).
/// `false` when no pending key of that id is in the scope; an active or
/// revoked key is never deleted.
pub async fn discard_pending(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<bool> {
    let changed = db
        .execute(
            "DELETE FROM security_keys \
             WHERE id=?1 AND state='pending' AND installation_id=?2 AND credential_scope=?3",
            scoped(scope, vec![Value::Text(id.0.clone())]),
        )
        .await?;
    Ok(changed == 1)
}

/// The verification a FIDO2 key's enrollment or removal needs: a fresh
/// device-owner check where no Mac key is active, or this Mac's key.
const FIDO2_MANAGEMENT: &[VerificationMethod] = &[
    VerificationMethod::DeviceOwnerAuthentication,
    VerificationMethod::MacSecureEnclaveUserPresence,
];

fn attribution(principal: &PrincipalRef, appearance: &AppearanceSnapshot) -> DbResult<()> {
    attribution_by(principal, appearance, FIDO2_MANAGEMENT)
}

pub(super) fn attribution_by(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    admits: &[VerificationMethod],
) -> DbResult<()> {
    let refused =
        |why: String| DbError::internal(format!("invalid security key attribution: {why}"));
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|e| refused(e.to_string()))?;
    appearance.validate().map_err(|e| refused(e.to_string()))?;
    if appearance.principal() != principal {
        return Err(refused("principal does not match its appearance".into()));
    }
    if !appearance.delegation().is_empty() || appearance.terminal_represented().is_some() {
        return Err(refused("the operator must act directly".into()));
    }
    let verification = &appearance.evidence().verification;
    if !admits.contains(&verification.method())
        || verification.status() != VerificationStatus::Verified
    {
        return Err(refused(
            "enrollment and removal need a fresh local user verification".into(),
        ));
    }
    Ok(())
}

pub(super) fn to_json<T: Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|e| DbError::internal(e.to_string()))
}

/// An act the journal records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SecurityKeyAct {
    Enrolled,
    Revoked,
    /// A first Mac key enrolled on a device-owner check alone, with no
    /// security key to vouch for it; announced to the operator.
    MacKeyEnrolledUnvouched,
    ForcedRemovalRequested,
    ForcedRemovalCancelled,
    ForcedRemovalCompleted,
}

impl SecurityKeyAct {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Enrolled => "enrolled",
            Self::Revoked => "revoked",
            Self::MacKeyEnrolledUnvouched => "mac_key_enrolled_unvouched",
            Self::ForcedRemovalRequested => "forced_removal_requested",
            Self::ForcedRemovalCancelled => "forced_removal_cancelled",
            Self::ForcedRemovalCompleted => "forced_removal_completed",
        }
    }

    fn parse(text: &str) -> DbResult<Self> {
        [
            Self::Enrolled,
            Self::Revoked,
            Self::MacKeyEnrolledUnvouched,
            Self::ForcedRemovalRequested,
            Self::ForcedRemovalCancelled,
            Self::ForcedRemovalCompleted,
        ]
        .into_iter()
        .find(|act| act.as_str() == text)
        .ok_or_else(|| DbError::internal(format!("unknown security key act {text}")))
    }
}

/// How many of the newest journal entries one management read returns. The
/// journal itself keeps every entry; this bounds only the read.
pub const JOURNAL_READ_BOUND: i64 = 100;

/// One journal entry as key management reads it: the stored row's id, the
/// key's opaque registry reference, the act and when it was recorded. The
/// row's principal and appearance never leave storage through it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecurityKeyEvent {
    pub id: String,
    pub key_id: SecurityKeyId,
    pub act: SecurityKeyAct,
    pub at_ms: i64,
}

pub(super) const EVENT_COLUMNS: &str = "e.id,e.key_id,e.act,e.at_ms";

pub(super) fn event(row: &Row) -> DbResult<SecurityKeyEvent> {
    Ok(SecurityKeyEvent {
        id: row.text(0)?,
        key_id: SecurityKeyId::parse(&row.text(1)?)
            .ok_or_else(|| DbError::internal("unreadable security key journal reference"))?,
        act: SecurityKeyAct::parse(&row.text(2)?)?,
        at_ms: row.i64(3)?,
    })
}

/// Journal an act and return the entry exactly as stored.
pub(super) async fn journal_conn(
    conn: &TrackedConnection,
    id: &SecurityKeyId,
    act: SecurityKeyAct,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    at_ms: i64,
) -> DbResult<SecurityKeyEvent> {
    let entry = SecurityKeyEvent {
        id: uuid::Uuid::new_v4().to_string(),
        key_id: id.clone(),
        act,
        at_ms,
    };
    conn.execute(
        "INSERT INTO security_key_events (id,key_id,act,principal_json,appearance_json,at_ms) \
         VALUES (?1,?2,?3,?4,?5,?6)",
        vec![
            Value::Text(entry.id.clone()),
            Value::Text(id.0.clone()),
            Value::Text(act.as_str().to_string()),
            Value::Text(to_json(principal)?),
            Value::Text(to_json(appearance)?),
            Value::Integer(at_ms),
        ],
    )
    .await?;
    Ok(entry)
}

/// The journal entry of one act on one key in the scope.
async fn event_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    act: SecurityKeyAct,
) -> DbResult<Option<SecurityKeyEvent>> {
    first(
        conn,
        &format!(
            "SELECT {EVENT_COLUMNS} FROM security_key_events e \
             JOIN security_keys k ON k.id=e.key_id \
             WHERE e.key_id=?1 AND e.act=?2 AND k.installation_id=?3 AND k.credential_scope=?4"
        ),
        scoped(
            scope,
            vec![
                Value::Text(id.0.clone()),
                Value::Text(act.as_str().to_string()),
            ],
        ),
        event,
    )
    .await
}

/// The state and counter of one key in a scope, read inside the caller's
/// transaction.
async fn state_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Option<(SecurityKeyState, u32)>> {
    let row = first(
        conn,
        "SELECT state,sign_count FROM security_keys \
         WHERE kind='fido2' AND id=?1 AND installation_id=?2 AND credential_scope=?3",
        scoped(scope, vec![Value::Text(id.0.clone())]),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await?;
    let Some((state, count)) = row else {
        return Ok(None);
    };
    let count =
        u32::try_from(count).map_err(|_| DbError::internal("unreadable security key counter"))?;
    Ok(Some((SecurityKeyState::parse(&state)?, count)))
}

/// Whether a nonzero `observed` counter is acceptable over `high_water`.
fn counter_admits(observed: u32, high_water: u32) -> bool {
    observed == 0 || observed > high_water
}

/// What [`activate_conn`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Activation {
    /// With the enrollment's journal entry.
    Activated(SecurityKeyEvent),
    /// No pending key of that id in the scope: absent, already active, or
    /// revoked (which never becomes active again).
    NotPending,
    /// The possession assertion's nonzero counter was not above the
    /// registration's.
    CounterNotAbove { high_water: u32 },
}

/// Make a pending key active and journal its enrollment, in the caller's
/// transaction. The caller has verified a fresh possession assertion by this
/// key; `possession_counter` is that assertion's signature counter. Storage
/// checks no signature: it applies the state change, the counter rule and the
/// attribution, which must be the operator's fresh device-owner verification.
pub async fn activate_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    possession_counter: u32,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    at_ms: i64,
) -> DbResult<Activation> {
    attribution(principal, appearance)?;
    let Some((SecurityKeyState::Pending, high_water)) = state_conn(conn, scope, id).await? else {
        return Ok(Activation::NotPending);
    };
    if !counter_admits(possession_counter, high_water) {
        return Ok(Activation::CounterNotAbove { high_water });
    }
    let changed = conn
        .execute(
            "UPDATE security_keys SET state='active',activated_at_ms=?1,last_used_at_ms=?1,\
             sign_count=CASE WHEN ?2=0 THEN sign_count ELSE ?2 END \
             WHERE id=?3 AND state='pending' AND installation_id=?4 AND credential_scope=?5",
            scoped(
                scope,
                vec![
                    Value::Integer(at_ms),
                    Value::Integer(i64::from(possession_counter)),
                    Value::Text(id.0.clone()),
                ],
            ),
        )
        .await?;
    if changed != 1 {
        return Ok(Activation::NotPending);
    }
    let entry = journal_conn(
        conn,
        id,
        SecurityKeyAct::Enrolled,
        principal,
        appearance,
        at_ms,
    )
    .await?;
    Ok(Activation::Activated(entry))
}

/// What [`revoke_conn`] did. Both revoked outcomes carry the removal's
/// journal entry: this call's, or the earlier one that already revoked it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Revocation {
    Revoked(SecurityKeyEvent),
    AlreadyRevoked(SecurityKeyEvent),
    /// No active key of that id in the scope (absent or still pending; a
    /// pending key is discarded, not revoked).
    NotActive,
}

/// Revoke an active key and journal it, in the caller's transaction. Works
/// whether or not the key is connected: it ends the registry record, and does
/// not claim to erase anything from the authenticator.
pub async fn revoke_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    at_ms: i64,
) -> DbResult<Revocation> {
    attribution(principal, appearance)?;
    match state_conn(conn, scope, id).await? {
        Some((SecurityKeyState::Active, _)) => {}
        Some((SecurityKeyState::Revoked, _)) => {
            let entry = event_conn(conn, scope, id, SecurityKeyAct::Revoked)
                .await?
                .ok_or_else(|| DbError::internal("a revoked security key has no journal entry"))?;
            return Ok(Revocation::AlreadyRevoked(entry));
        }
        Some((SecurityKeyState::Pending, _)) | None => return Ok(Revocation::NotActive),
    }
    let changed = conn
        .execute(
            "UPDATE security_keys SET state='revoked',revoked_at_ms=?1 \
             WHERE id=?2 AND state='active' AND installation_id=?3 AND credential_scope=?4",
            scoped(
                scope,
                vec![Value::Integer(at_ms), Value::Text(id.0.clone())],
            ),
        )
        .await?;
    if changed != 1 {
        return Ok(Revocation::NotActive);
    }
    let entry = journal_conn(
        conn,
        id,
        SecurityKeyAct::Revoked,
        principal,
        appearance,
        at_ms,
    )
    .await?;
    Ok(Revocation::Revoked(entry))
}

/// What [`advance_counter_conn`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterAdvance {
    /// The nonzero counter was above the high-water mark, which is now it.
    Advanced { previous: u32, now: u32 },
    /// The key reported 0, meaning it keeps no counter. The high-water mark is
    /// unchanged and replay rests on the single-use challenge.
    NoCounter,
    /// A nonzero counter at or below the high-water mark: a replayed or cloned
    /// assertion, refused.
    NotAbove { high_water: u32 },
    /// No active key of that id in the scope.
    NotActive,
}

/// Apply one verified assertion's counter to a key, in the caller's
/// transaction (the one that consumes its ceremony). Every admitted outcome
/// writes the key's row, stamping `last_used_at_ms`, so a revocation or a
/// second use committing concurrently conflicts with this transaction instead
/// of both committing over a stale read.
pub async fn advance_counter_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
    observed: u32,
    at_ms: i64,
) -> DbResult<CounterAdvance> {
    let Some((SecurityKeyState::Active, high_water)) = state_conn(conn, scope, id).await? else {
        return Ok(CounterAdvance::NotActive);
    };
    if !counter_admits(observed, high_water) {
        return Ok(CounterAdvance::NotAbove { high_water });
    }
    let changed = conn
        .execute(
            "UPDATE security_keys SET last_used_at_ms=?1,\
             sign_count=CASE WHEN ?2=0 THEN sign_count ELSE ?2 END \
             WHERE id=?3 AND state='active' AND (?2=0 OR sign_count<?2) \
             AND installation_id=?4 AND credential_scope=?5",
            scoped(
                scope,
                vec![
                    Value::Integer(at_ms),
                    Value::Integer(i64::from(observed)),
                    Value::Text(id.0.clone()),
                ],
            ),
        )
        .await?;
    if changed != 1 {
        return Ok(CounterAdvance::NotActive);
    }
    Ok(if observed == 0 {
        CounterAdvance::NoCounter
    } else {
        CounterAdvance::Advanced {
            previous: high_water,
            now: observed,
        }
    })
}

/// What key management reads, in one snapshot: every FIDO2 key and every Mac
/// key in the scope, oldest first with revoked tombstones included, and the
/// scope's newest [`JOURNAL_READ_BOUND`] journal entries, newest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SecurityKeyRegistry {
    pub keys: Vec<SecurityKeySummary>,
    pub mac_keys: Vec<super::mac_keys::MacKeySummary>,
    pub journal: Vec<SecurityKeyEvent>,
}

/// Settles a forced removal that has come due first, so the listing never
/// shows a key the runner's clock has already removed.
pub async fn registry(db: &LocalDb, scope: &SecurityKeyScope) -> DbResult<SecurityKeyRegistry> {
    let scope = scope.clone();
    db.write(move |conn| {
        let scope = scope.clone();
        Box::pin(async move {
            super::mac_keys::settle_due_conn(conn, &scope, super::mac_keys::now_ms()).await?;
            let keys = all(
                conn,
                &format!(
                    "SELECT {SUMMARY_COLUMNS} FROM security_keys \
                     WHERE kind='fido2' AND installation_id=?1 AND credential_scope=?2 \
                     ORDER BY created_at_ms, id"
                ),
                scoped(&scope, Vec::new()),
                summary,
            )
            .await?;
            let mac_keys = super::mac_keys::summaries_conn(conn, &scope).await?;
            // The journal has no scope of its own: an entry belongs to the
            // scope of the key it names.
            let journal = all(
                conn,
                &format!(
                    // Newest inserted first, as `mac_keys::journal_of_conn`
                    // explains; across keys this is insertion order, not a
                    // claim about which concurrent act committed first.
                    "SELECT {EVENT_COLUMNS} FROM security_key_events e \
                     JOIN security_keys k ON k.id=e.key_id \
                     WHERE k.installation_id=?1 AND k.credential_scope=?2 \
                     ORDER BY e.rowid DESC LIMIT ?3"
                ),
                scoped(&scope, Vec::new())
                    .into_iter()
                    .chain([Value::Integer(JOURNAL_READ_BOUND)])
                    .collect(),
                event,
            )
            .await?;
            Ok(SecurityKeyRegistry {
                keys,
                mac_keys,
                journal,
            })
        })
    })
    .await
}

/// One key's summary, in the caller's transaction.
pub async fn summary_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Option<SecurityKeySummary>> {
    first(
        conn,
        &format!(
            "SELECT {SUMMARY_COLUMNS} FROM security_keys \
             WHERE kind='fido2' AND id=?1 AND installation_id=?2 AND credential_scope=?3"
        ),
        scoped(scope, vec![Value::Text(id.0.clone())]),
        summary,
    )
    .await
}

/// The scope's active FIDO2 keys: the allow-list a ceremony offers. Mac keys
/// are never on it.
pub async fn active_keys(
    db: &LocalDb,
    scope: &SecurityKeyScope,
) -> DbResult<Vec<ProtectedSecurityKey>> {
    let scope = scope.clone();
    db.read(move |conn| {
        let scope = scope.clone();
        Box::pin(async move { active_keys_conn(conn, &scope).await })
    })
    .await
}

pub async fn active_keys_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
) -> DbResult<Vec<ProtectedSecurityKey>> {
    all(
        conn,
        &format!(
            "SELECT {PROTECTED_COLUMNS} FROM security_keys \
             WHERE kind='fido2' AND state='active' AND installation_id=?1 AND credential_scope=?2 \
             ORDER BY created_at_ms, id"
        ),
        scoped(scope, Vec::new()),
        protected,
    )
    .await
}

/// The key in the scope enrolled with this raw credential id, in any state, so
/// the caller refuses a revoked or pending one by name.
pub async fn protected_by_credential(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    credential_id: &[u8],
) -> DbResult<Option<ProtectedSecurityKey>> {
    let (scope, credential_id) = (scope.clone(), credential_id.to_vec());
    db.read(move |conn| {
        let (scope, credential_id) = (scope.clone(), credential_id.clone());
        Box::pin(async move { protected_by_credential_conn(conn, &scope, &credential_id).await })
    })
    .await
}

pub async fn protected_by_credential_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    credential_id: &[u8],
) -> DbResult<Option<ProtectedSecurityKey>> {
    first(
        conn,
        &format!(
            "SELECT {PROTECTED_COLUMNS} FROM security_keys \
             WHERE kind='fido2' AND credential_id=?1 AND installation_id=?2 AND credential_scope=?3"
        ),
        scoped(scope, vec![Value::Blob(credential_id.to_vec())]),
        protected,
    )
    .await
}

/// The key in the scope with this registry id, in any state.
pub async fn protected_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &SecurityKeyId,
) -> DbResult<Option<ProtectedSecurityKey>> {
    first(
        conn,
        &format!(
            "SELECT {PROTECTED_COLUMNS} FROM security_keys \
             WHERE kind='fido2' AND id=?1 AND installation_id=?2 AND credential_scope=?3"
        ),
        scoped(scope, vec![Value::Text(id.0.clone())]),
        protected,
    )
    .await
}

#[cfg(test)]
mod tests {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceTransport, CredentialRef, VerificationRecord,
        VerificationStrength, DEVICE_OWNER_AUTHENTICATION_ISSUER,
    };

    use super::*;
    use crate::storage::{migrated_test_db, AdHocRead};

    fn scope(installation: &str) -> SecurityKeyScope {
        SecurityKeyScope::new(installation, "desktop_operator_credential").unwrap()
    }

    fn new_key(scope: &SecurityKeyScope, credential: &[u8], counter: u32) -> NewSecurityKey {
        let public_key = PublicKey::Ed25519 { x: [7; 32] };
        NewSecurityKey {
            scope: scope.clone(),
            label: SecurityKeyLabel::new("Desk key").unwrap(),
            material: CredentialMaterial::new(
                credential.to_vec(),
                &public_key.to_cose(),
                KeyAlgorithm::Ed25519,
            )
            .unwrap(),
            registration_counter: counter,
            attestation: UnverifiedAttestation::new("packed", [0xab; 16], Some([1; 32])).unwrap(),
            created_at_ms: 1_000,
        }
    }

    fn operator(method: VerificationMethod) -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let device_owner = method == VerificationMethod::DeviceOwnerAuthentication;
        let verification = VerificationRecord::new(
            method,
            VerificationStatus::Verified,
            device_owner.then(|| DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("device").unwrap(),
            5,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            5,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        (principal, appearance)
    }

    async fn inserted(db: &LocalDb, key: &NewSecurityKey) -> SecurityKeyId {
        match insert_pending(db, key).await.unwrap() {
            PendingInsert::Inserted(id) => id,
            other => panic!("not inserted: {other:?}"),
        }
    }

    async fn activate(
        db: &LocalDb,
        scope: &SecurityKeyScope,
        id: &SecurityKeyId,
        counter: u32,
        method: VerificationMethod,
    ) -> DbResult<Activation> {
        let (scope, id) = (scope.clone(), id.clone());
        let (principal, appearance) = operator(method);
        db.write(move |conn| {
            let (scope, id, principal, appearance) = (
                scope.clone(),
                id.clone(),
                principal.clone(),
                appearance.clone(),
            );
            Box::pin(async move {
                activate_conn(conn, &scope, &id, counter, &principal, &appearance, 2_000).await
            })
        })
        .await
    }

    async fn revoke(db: &LocalDb, scope: &SecurityKeyScope, id: &SecurityKeyId) -> Revocation {
        let (scope, id) = (scope.clone(), id.clone());
        let (principal, appearance) = operator(VerificationMethod::DeviceOwnerAuthentication);
        db.write(move |conn| {
            let (scope, id, principal, appearance) = (
                scope.clone(),
                id.clone(),
                principal.clone(),
                appearance.clone(),
            );
            Box::pin(
                async move { revoke_conn(conn, &scope, &id, &principal, &appearance, 3_000).await },
            )
        })
        .await
        .unwrap()
    }

    async fn advance(
        db: &LocalDb,
        scope: &SecurityKeyScope,
        id: &SecurityKeyId,
        observed: u32,
    ) -> CounterAdvance {
        let (scope, id) = (scope.clone(), id.clone());
        db.write(move |conn| {
            let (scope, id) = (scope.clone(), id.clone());
            Box::pin(async move { advance_counter_conn(conn, &scope, &id, observed, 4_000).await })
        })
        .await
        .unwrap()
    }

    async fn journal(db: &LocalDb, id: &SecurityKeyId) -> Vec<String> {
        db.query_all(
            "SELECT act FROM security_key_events WHERE key_id=?1 ORDER BY rowid",
            (id.0.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    /// The whole lifecycle and its counter rule: a key activates once under a
    /// device-owner attribution, journaled atomically; zero never moves the
    /// high-water mark and nonzero must exceed it (jumps allowed); a revoked
    /// key is a tombstone no function or direct statement can revive, rewrite
    /// or delete.
    #[tokio::test]
    async fn a_key_moves_forward_only_and_its_counter_never_falls() {
        let db = migrated_test_db("security_keys_lifecycle").await;
        let scope = scope("install-1");
        let id = inserted(&db, &new_key(&scope, &[9; 64], 5)).await;

        assert!(active_keys(&db, &scope).await.unwrap().is_empty());
        let refused = activate(&db, &scope, &id, 6, VerificationMethod::DesktopCredential).await;
        assert!(refused.is_err());
        assert_eq!(
            activate(
                &db,
                &scope,
                &id,
                5,
                VerificationMethod::DeviceOwnerAuthentication
            )
            .await
            .unwrap(),
            Activation::CounterNotAbove { high_water: 5 }
        );
        assert!(journal(&db, &id).await.is_empty());
        assert!(matches!(
            activate(
                &db,
                &scope,
                &id,
                0,
                VerificationMethod::DeviceOwnerAuthentication
            )
            .await
            .unwrap(),
            Activation::Activated(SecurityKeyEvent {
                act: SecurityKeyAct::Enrolled,
                at_ms: 2_000,
                ..
            })
        ));
        assert_eq!(journal(&db, &id).await, ["enrolled"]);
        assert_eq!(
            activate(
                &db,
                &scope,
                &id,
                9,
                VerificationMethod::DeviceOwnerAuthentication
            )
            .await
            .unwrap(),
            Activation::NotPending
        );

        assert_eq!(
            advance(&db, &scope, &id, 0).await,
            CounterAdvance::NoCounter
        );
        assert_eq!(
            advance(&db, &scope, &id, 5).await,
            CounterAdvance::NotAbove { high_water: 5 }
        );
        assert_eq!(
            advance(&db, &scope, &id, 40).await,
            CounterAdvance::Advanced {
                previous: 5,
                now: 40
            }
        );
        assert_eq!(
            advance(&db, &scope, &id, 0).await,
            CounterAdvance::NoCounter
        );
        let active = active_keys(&db, &scope).await.unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].sign_count, 40);
        assert_eq!(active[0].rp_id, RP_ID);
        assert_eq!(active[0].public_key, PublicKey::Ed25519 { x: [7; 32] });
        assert!(!format!("{:?}", active[0]).contains("credential_id"));
        let lowered = db
            .execute(
                "UPDATE security_keys SET sign_count=39 WHERE id=?1",
                (id.0.clone(),),
            )
            .await;
        assert!(lowered.is_err());

        let Revocation::Revoked(removal) = revoke(&db, &scope, &id).await else {
            panic!("not revoked");
        };
        assert_eq!(
            (removal.act, removal.at_ms),
            (SecurityKeyAct::Revoked, 3_000)
        );
        // A repeated removal answers with the stored entry of the first.
        assert_eq!(
            revoke(&db, &scope, &id).await,
            Revocation::AlreadyRevoked(removal)
        );
        assert_eq!(journal(&db, &id).await, ["enrolled", "revoked"]);
        assert_eq!(
            advance(&db, &scope, &id, 41).await,
            CounterAdvance::NotActive
        );
        assert!(active_keys(&db, &scope).await.unwrap().is_empty());
        for statement in [
            "UPDATE security_keys SET state='active',revoked_at_ms=NULL WHERE id=?1",
            "UPDATE security_keys SET label='renamed' WHERE id=?1",
            "DELETE FROM security_keys WHERE id=?1",
        ] {
            assert!(
                db.execute(statement, (id.0.clone(),)).await.is_err(),
                "{statement}"
            );
        }
        assert!(!discard_pending(&db, &scope, &id).await.unwrap());
        let listed = registry(&db, &scope).await.unwrap().keys;
        assert_eq!(listed[0].state, SecurityKeyState::Revoked);
        assert_eq!(listed[0].aaguid, "abababab-abab-abab-abab-abababababab");
        assert!(listed[0].attestation_chain_captured);
    }

    /// A raw credential is enrolled once per scope, in any state, so a revoked
    /// credential cannot be re-inserted and reactivated; another scope neither
    /// sees nor can change the first scope's keys.
    #[tokio::test]
    async fn keys_are_unique_per_scope_and_invisible_across_scopes() {
        let db = migrated_test_db("security_keys_scope").await;
        let (home, other) = (scope("install-1"), scope("install-2"));
        let id = inserted(&db, &new_key(&home, &[3; 32], 0)).await;
        activate(
            &db,
            &home,
            &id,
            0,
            VerificationMethod::DeviceOwnerAuthentication,
        )
        .await
        .unwrap();

        assert!(protected_by_credential(&db, &other, &[3; 32])
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            advance(&db, &other, &id, 1).await,
            CounterAdvance::NotActive
        );
        assert_eq!(revoke(&db, &other, &id).await, Revocation::NotActive);
        assert_eq!(
            registry(&db, &other).await.unwrap(),
            SecurityKeyRegistry {
                keys: Vec::new(),
                mac_keys: Vec::new(),
                journal: Vec::new()
            }
        );

        assert!(matches!(
            revoke(&db, &home, &id).await,
            Revocation::Revoked(_)
        ));
        assert_eq!(
            insert_pending(&db, &new_key(&home, &[3; 32], 0))
                .await
                .unwrap(),
            PendingInsert::DuplicateCredential
        );
        let found = protected_by_credential(&db, &home, &[3; 32])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.state, SecurityKeyState::Revoked);

        let elsewhere = inserted(&db, &new_key(&other, &[3; 32], 0)).await;
        assert!(!discard_pending(&db, &home, &elsewhere).await.unwrap());
        assert!(discard_pending(&db, &other, &elsewhere).await.unwrap());
    }

    /// Management's journal read returns only the scope's entries, newest
    /// first and capped, each exactly as journaled and naming no principal,
    /// appearance or credential.
    #[tokio::test]
    async fn the_journal_read_is_scoped_bounded_and_redacted() {
        let db = migrated_test_db("security_keys_journal_read").await;
        let (home, other) = (scope("install-1"), scope("install-2"));
        let id = inserted(&db, &new_key(&home, &[4; 32], 0)).await;
        let Activation::Activated(enrolled) = activate(
            &db,
            &home,
            &id,
            0,
            VerificationMethod::DeviceOwnerAuthentication,
        )
        .await
        .unwrap() else {
            panic!("not activated");
        };
        let Revocation::Revoked(removed) = revoke(&db, &home, &id).await else {
            panic!("not revoked");
        };
        let elsewhere = inserted(&db, &new_key(&other, &[4; 32], 0)).await;
        activate(
            &db,
            &other,
            &elsewhere,
            0,
            VerificationMethod::DeviceOwnerAuthentication,
        )
        .await
        .unwrap();

        let other_operator =
            SecurityKeyScope::new("install-1", "another_desktop_operator").unwrap();
        let other_operator_key = inserted(&db, &new_key(&other_operator, &[4; 32], 0)).await;
        activate(
            &db,
            &other_operator,
            &other_operator_key,
            0,
            VerificationMethod::DeviceOwnerAuthentication,
        )
        .await
        .unwrap();

        let read = registry(&db, &home).await.unwrap();
        assert_eq!(read.journal, [removed, enrolled]);
        assert_eq!(read.keys.len(), 1);
        let wire = serde_json::to_value(&read).unwrap();
        let mut fields: Vec<_> = wire["journal"][0]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        fields.sort();
        assert_eq!(fields, ["act", "at_ms", "id", "key_id"]);
        let text = wire.to_string();
        for secret in ["test-device", "desktop_operator_credential", "install-1"] {
            assert!(!text.contains(secret), "{secret}");
        }

        // Past the bound, only the newest entries are read. Raw rows keep the
        // fixture to one transaction; the read does not inspect attribution.
        db.write(|conn| {
            Box::pin(async move {
                for n in 0..JOURNAL_READ_BOUND {
                    let key = format!("{ID_PREFIX}{n:032x}");
                    conn.execute(
                        "INSERT INTO security_keys (id,kind,installation_id,credential_scope,label,\
                         credential_id,public_key_cose,algorithm,rp_id,sign_count,\
                         attestation_format,aaguid,state,created_at_ms,activated_at_ms) \
                         VALUES (?1,'fido2','install-1','desktop_operator_credential','Bulk',?2,\
                         ?3,'ed25519','cairn',0,'none',?4,'active',10,10)",
                        vec![
                            Value::Text(key.clone()),
                            Value::Blob(n.to_be_bytes().to_vec()),
                            Value::Blob(vec![1]),
                            Value::Blob(vec![0; 16]),
                        ],
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO security_key_events \
                         (id,key_id,act,principal_json,appearance_json,at_ms) \
                         VALUES (?1,?2,'enrolled','{}','{}',?3)",
                        vec![
                            Value::Text(format!("bulk-{n}")),
                            Value::Text(key),
                            Value::Integer(10_000 + n),
                        ],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        let journal = registry(&db, &home).await.unwrap().journal;
        assert_eq!(journal.len() as i64, JOURNAL_READ_BOUND);
        assert_eq!(journal[0].id, format!("bulk-{}", JOURNAL_READ_BOUND - 1));
        assert_eq!(journal.last().unwrap().id, "bulk-0");
    }

    /// No ad hoc read (the path `cairn://db?sql=`, wake conditions and search
    /// SQL take) reaches a protected table, however the name is spelled; the
    /// product's own reads still do.
    #[tokio::test]
    async fn ad_hoc_reads_never_reach_the_registry() {
        let db = migrated_test_db("security_keys_ad_hoc").await;
        let read = || AdHocRead {
            bound: std::time::Duration::from_secs(5),
            on_behalf_of: None,
        };
        for sql in [
            "SELECT credential_id FROM security_keys",
            "SELECT * FROM \"Security_Keys\"",
            "SELECT * FROM 'security_key_events'",
            "SELECT 1 FROM (SELECT * FROM [SECURITY_KEYS])",
        ] {
            let refused = db
                .read_ad_hoc(read(), move |conn| {
                    Box::pin(async move {
                        conn.query(sql, ()).await?;
                        Ok(())
                    })
                })
                .await;
            assert!(refused.is_err(), "{sql}");
        }
        let counted = db
            .query_all("SELECT count(*) FROM security_keys", (), |row| row.i64(0))
            .await
            .unwrap();
        assert_eq!(counted, [0]);
    }
}
