//! Single-use security-key ceremonies, and the proof a consumed operator-request
//! ceremony settles with.
//!
//! A ceremony is one physical tap the runner issued a challenge for. Its id is
//! the random challenge id the signed material projection covers, and
//! `client_data_hash` is the exact hash the runner issued for the key to sign;
//! a caller never supplies one at verification. The context names the operation
//! (the request the card showed, or an enrollment stage) in non-secret terms:
//! no secret, raw credential id or unsalted commitment is stored here.
//!
//! Storage enforces, in code and again by trigger: at most one ceremony is open
//! per installation and desktop operator credential across every purpose
//! (preparing another supersedes it), a ceremony lives at most
//! [`CEREMONY_LIFETIME_MS`], it leaves `open` exactly once, and an expired one
//! is never consumed. Cancelling, failing or a materially changed card burns it.
//! [`consume_conn`] runs inside the caller's transaction, so the effect the
//! ceremony authorizes and its consumption commit or roll back together; the
//! request settlement lives in [`super::requests::accept_request_with_key_proof`].
//!
//! Storage verifies no cryptography: the runner's verifier checks the assertion
//! against the issued hash and the enrolled key before settlement.

use cairn_common::identity::{AppearanceSnapshot, PrincipalRef, SignedCoverage};
use cairn_common::requests::RequestKind;
use cairn_common::security_key::KeyAlgorithm;
use serde::{Deserialize, Serialize};

use super::security_keys::{SecurityKeyId, SecurityKeyScope};
use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::{Row, Value};

/// The longest a ceremony stays open, from issue to consumption.
pub const CEREMONY_LIFETIME_MS: i64 = 120_000;

const ID_PREFIX: &str = "skc_";

fn refused(message: impl Into<String>) -> DbError {
    DbError::internal(message)
}

pub(super) fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `skc_<32 lowercase hex>`: 128 bits from the operating system's generator.
/// It is the challenge id the material projection covers, so the hash the key
/// signs is unique to this one ceremony.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CeremonyId(String);

impl CeremonyId {
    pub fn mint() -> Self {
        let mut bytes = [0u8; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
        Self(format!("{ID_PREFIX}{}", lower_hex(&bytes)))
    }

    pub fn parse(text: &str) -> Option<Self> {
        let digits = text.strip_prefix(ID_PREFIX)?;
        (digits.len() == 32
            && digits
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| Self(text.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for CeremonyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CeremonyPurpose {
    OperatorAct,
    OperatorRequest,
    EnrollmentRegistration,
    EnrollmentPossession,
    SecretSlotSupply,
    SecretStore,
    MacKeyEnrollment,
}

impl CeremonyPurpose {
    fn as_str(self) -> &'static str {
        match self {
            Self::MacKeyEnrollment => "mac_key_enrollment",
            Self::OperatorAct => "operator_act",
            Self::OperatorRequest => "operator_request",
            Self::EnrollmentRegistration => "enrollment_registration",
            Self::EnrollmentPossession => "enrollment_possession",
            Self::SecretSlotSupply => "secret_slot_supply",
            Self::SecretStore => "secret_store",
        }
    }
}

/// The request a card showed when its ceremony was issued. The projection the
/// key signs was computed from the facts at `facts_version`; settlement
/// recomputes it from the facts standing then and settles only on identical
/// bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestCeremony {
    pub workspace_id: String,
    pub cohort_id: String,
    /// The request the operator pressed; it must stay a member of the
    /// acceptance.
    pub request_id: String,
    pub kind: RequestKind,
    pub target_identity: String,
    /// The cohort revision the card showed.
    pub revision: i64,
    /// The facts version the card showed and the signature covers.
    pub facts_version: i64,
    /// The named encoding the key signs for this card: its material
    /// projection, or a slot supply's secret-act encoding.
    pub coverage: SignedCoverage,
}

/// A `secret_slot` supply the operator pressed Store on: the card, and the
/// destination and binding source it showed. The values are bound only through
/// the issued hash, by a commitment salted with a secret the runner holds in
/// memory for the ceremony's life, so nothing here or in the hash can be
/// guessed back to a value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotSupplyCeremony {
    pub request: RequestCeremony,
    /// The slot scope's key (`SlotScope::key`).
    pub scope: String,
    pub name: String,
    /// `typed` or `file`.
    pub source: String,
    pub field_names: Vec<String>,
}

/// A secret-store act a key tap may authorize, with its non-secret arguments.
/// A restore's backup and code are bound only through the issued hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "act", rename_all = "snake_case", deny_unknown_fields)]
pub enum SecretStoreAct {
    IssueRecoveryCode {
        /// The code id the operator saw as current.
        replacing_code_id: Option<String>,
    },
    Reset,
    Restore {
        allow_older: bool,
        replace_existing: bool,
    },
}

impl SecretStoreAct {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::IssueRecoveryCode { .. } => "issue_recovery_code",
            Self::Reset => "reset",
            Self::Restore { .. } => "restore",
        }
    }
}

/// What a ceremony was issued for. Every variant is non-secret attribution and
/// identity: the registry, not this record, holds key material.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "purpose", content = "context", rename_all = "snake_case")]
pub enum CeremonyContext {
    OperatorAct {
        act_type: cairn_common::operator_act::OperatorActType,
        version: u32,
        command: String,
    },
    OperatorRequest(RequestCeremony),
    EnrollmentRegistration {
        label: String,
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
        user_handle: [u8; 16],
    },
    EnrollmentPossession {
        key_id: String,
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
    },
    SecretSlotSupply(SlotSupplyCeremony),
    SecretStore(SecretStoreAct),
    /// A Mac key about to be created, and the verification that admitted its
    /// enrollment: a security key's (`vouched`) or the device-owner check.
    MacKeyEnrollment {
        label: String,
        vouched: bool,
        principal: PrincipalRef,
        appearance: AppearanceSnapshot,
    },
}

impl CeremonyContext {
    pub fn purpose(&self) -> CeremonyPurpose {
        match self {
            Self::MacKeyEnrollment { .. } => CeremonyPurpose::MacKeyEnrollment,
            Self::OperatorAct { .. } => CeremonyPurpose::OperatorAct,
            Self::OperatorRequest(_) => CeremonyPurpose::OperatorRequest,
            Self::EnrollmentRegistration { .. } => CeremonyPurpose::EnrollmentRegistration,
            Self::EnrollmentPossession { .. } => CeremonyPurpose::EnrollmentPossession,
            Self::SecretSlotSupply(_) => CeremonyPurpose::SecretSlotSupply,
            Self::SecretStore(_) => CeremonyPurpose::SecretStore,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CeremonyState {
    Open,
    /// Settled the one effect it was issued for.
    Consumed,
    Cancelled,
    /// A presented assertion failed verification, or the key was refused.
    Failed,
    /// The facts it covers moved materially; a fresh ceremony is needed.
    Changed,
    Expired,
    /// Another ceremony was issued for the same installation and credential.
    Superseded,
}

impl CeremonyState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Consumed => "consumed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::Changed => "changed",
            Self::Expired => "expired",
            Self::Superseded => "superseded",
        }
    }

    fn parse(text: &str) -> DbResult<Self> {
        Ok(match text {
            "open" => Self::Open,
            "consumed" => Self::Consumed,
            "cancelled" => Self::Cancelled,
            "failed" => Self::Failed,
            "changed" => Self::Changed,
            "expired" => Self::Expired,
            "superseded" => Self::Superseded,
            other => return Err(refused(format!("unreadable ceremony state {other}"))),
        })
    }
}

/// Why an open ceremony ends without its effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Burn {
    Cancelled,
    Failed,
    Changed,
}

impl Burn {
    fn state(self) -> CeremonyState {
        match self {
            Self::Cancelled => CeremonyState::Cancelled,
            Self::Failed => CeremonyState::Failed,
            Self::Changed => CeremonyState::Changed,
        }
    }
}

/// Which kind of key must answer a ceremony. A Mac key ceremony is bound to
/// the one key it was issued for (for an enrollment, the id minted for the key
/// about to be created), so a FIDO2 assertion never settles it, nor a Mac
/// signature a FIDO2 ceremony.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CeremonySigner {
    SecurityKey,
    MacKey(SecurityKeyId),
}

impl CeremonySigner {
    fn as_str(&self) -> &'static str {
        match self {
            Self::SecurityKey => "security_key",
            Self::MacKey(_) => "mac_key",
        }
    }

    fn key_id(&self) -> Option<&SecurityKeyId> {
        match self {
            Self::SecurityKey => None,
            Self::MacKey(id) => Some(id),
        }
    }
}

/// A ceremony to issue. The caller mints the id first, because the hash the
/// key signs is computed over it.
#[derive(Debug, Clone)]
pub struct NewCeremony {
    pub id: CeremonyId,
    pub scope: SecurityKeyScope,
    pub signer: CeremonySigner,
    pub context: CeremonyContext,
    pub client_data_hash: [u8; 32],
    pub created_at_ms: i64,
    /// At most [`CEREMONY_LIFETIME_MS`] after `created_at_ms`; earlier when a
    /// later stage shares an earlier stage's deadline.
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Ceremony {
    pub id: CeremonyId,
    pub scope: SecurityKeyScope,
    pub signer: CeremonySigner,
    pub context: CeremonyContext,
    pub client_data_hash: [u8; 32],
    pub state: CeremonyState,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub settled_at_ms: Option<i64>,
}

const COLUMNS: &str = "id,installation_id,credential_scope,purpose,client_data_hash,\
     context_json,state,created_at_ms,expires_at_ms,settled_at_ms,signer,key_id";

fn ceremony(row: &Row) -> DbResult<Ceremony> {
    let id = row.text(0)?;
    let context: CeremonyContext = serde_json::from_str(&row.text(5)?)
        .map_err(|e| refused(format!("unreadable ceremony context: {e}")))?;
    if context.purpose().as_str() != row.text(3)? {
        return Err(refused("a ceremony's context disagrees with its purpose"));
    }
    let signer = match (row.text(10)?.as_str(), row.opt_text(11)?) {
        ("security_key", None) => CeremonySigner::SecurityKey,
        ("mac_key", Some(key)) => CeremonySigner::MacKey(
            SecurityKeyId::parse(&key)
                .filter(SecurityKeyId::is_mac_key)
                .ok_or_else(|| refused("unreadable ceremony key"))?,
        ),
        _ => return Err(refused("unreadable ceremony signer")),
    };
    Ok(Ceremony {
        id: CeremonyId::parse(&id).ok_or_else(|| refused("unreadable ceremony id"))?,
        scope: SecurityKeyScope::new(row.text(1)?, row.text(2)?)
            .map_err(|e| refused(e.to_string()))?,
        signer,
        context,
        client_data_hash: row
            .blob(4)?
            .try_into()
            .map_err(|_| refused("unreadable ceremony hash"))?,
        state: CeremonyState::parse(&row.text(6)?)?,
        created_at_ms: row.i64(7)?,
        expires_at_ms: row.i64(8)?,
        settled_at_ms: row.opt_i64(9)?,
    })
}

fn scoped(scope: &SecurityKeyScope, mut values: Vec<Value>) -> Vec<Value> {
    values.push(Value::Text(scope.installation_id().to_string()));
    values.push(Value::Text(scope.credential_scope().to_string()));
    values
}

/// Issue a ceremony in its own transaction. See [`prepare_conn`].
pub async fn prepare(db: &LocalDb, new: &NewCeremony) -> DbResult<()> {
    let new = new.clone();
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { prepare_conn(conn, &new).await })
    })
    .await
}

/// Issue a ceremony in the caller's transaction. Any ceremony still open for
/// the same installation and credential ends first: as expired when its time
/// has passed, otherwise as superseded, so it can never complete later.
pub async fn prepare_conn(conn: &TrackedConnection, new: &NewCeremony) -> DbResult<()> {
    if new.created_at_ms < 0
        || new.expires_at_ms <= new.created_at_ms
        || new.expires_at_ms - new.created_at_ms > CEREMONY_LIFETIME_MS
    {
        return Err(refused("a ceremony lives at most two minutes"));
    }
    let mac_enrollment = new.context.purpose() == CeremonyPurpose::MacKeyEnrollment;
    let fido2_enrollment = matches!(
        new.context.purpose(),
        CeremonyPurpose::EnrollmentRegistration | CeremonyPurpose::EnrollmentPossession
    );
    if (mac_enrollment && new.signer == CeremonySigner::SecurityKey)
        || (fido2_enrollment && new.signer != CeremonySigner::SecurityKey)
        || new.signer.key_id().is_some_and(|id| !id.is_mac_key())
    {
        return Err(refused(
            "a ceremony's signer does not fit what it was issued for",
        ));
    }
    let context = serde_json::to_string(&new.context)
        .map_err(|e| refused(format!("ceremony context encoding: {e}")))?;
    conn.execute(
        "UPDATE security_key_ceremonies SET settled_at_ms=?1,\
         state=CASE WHEN expires_at_ms<=?1 THEN 'expired' ELSE 'superseded' END \
         WHERE state='open' AND installation_id=?2 AND credential_scope=?3",
        scoped(&new.scope, vec![Value::Integer(new.created_at_ms)]),
    )
    .await?;
    conn.execute(
        &format!("INSERT INTO security_key_ceremonies({COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,'open',?7,?8,NULL,?9,?10)"),
        vec![
            Value::Text(new.id.0.clone()),
            Value::Text(new.scope.installation_id().to_string()),
            Value::Text(new.scope.credential_scope().to_string()),
            Value::Text(new.context.purpose().as_str().to_string()),
            Value::Blob(new.client_data_hash.to_vec()),
            Value::Text(context),
            Value::Integer(new.created_at_ms),
            Value::Integer(new.expires_at_ms),
            Value::Text(new.signer.as_str().to_string()),
            new.signer
                .key_id()
                .map_or(Value::Null, |id| Value::Text(id.as_str().to_string())),
        ],
    )
    .await?;
    Ok(())
}

/// The ceremony with this id in the scope, in any state.
pub async fn get(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
) -> DbResult<Option<Ceremony>> {
    let (scope, id) = (scope.clone(), id.clone());
    db.read(move |conn| {
        let (scope, id) = (scope.clone(), id.clone());
        Box::pin(async move { get_conn(conn, &scope, &id).await })
    })
    .await
}

pub async fn get_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
) -> DbResult<Option<Ceremony>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT {COLUMNS} FROM security_key_ceremonies \
                 WHERE id=?1 AND installation_id=?2 AND credential_scope=?3"
            ),
            scoped(scope, vec![Value::Text(id.0.clone())]),
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(ceremony(&row)?)),
        None => Ok(None),
    }
}

/// End an open ceremony without its effect. Past its deadline it ends as
/// expired whatever the reason. False when it was not open in this scope.
pub async fn burn(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    why: Burn,
    now_ms: i64,
) -> DbResult<bool> {
    let (scope, id) = (scope.clone(), id.clone());
    db.exclusive(move |conn| {
        let (scope, id) = (scope.clone(), id.clone());
        Box::pin(async move { burn_conn(conn, &scope, &id, why, now_ms).await })
    })
    .await
}

pub async fn burn_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    why: Burn,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE security_key_ceremonies SET settled_at_ms=?1,\
             state=CASE WHEN expires_at_ms<=?1 THEN 'expired' ELSE ?2 END \
             WHERE id=?3 AND state='open' AND installation_id=?4 AND credential_scope=?5",
            scoped(
                scope,
                vec![
                    Value::Integer(now_ms),
                    Value::Text(why.state().as_str().to_string()),
                    Value::Text(id.0.clone()),
                ],
            ),
        )
        .await?;
    Ok(changed == 1)
}

/// Consume an open, unexpired ceremony of `purpose` in the caller's
/// transaction, returning it as it was issued. Anything else is refused, so
/// a second completion, a replay, a late callback after cancel or expiry, and
/// a ceremony from another scope or stage all fail here. The caller commits
/// the effect in the same transaction or nothing at all.
pub async fn consume_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    purpose: CeremonyPurpose,
    now_ms: i64,
) -> DbResult<Ceremony> {
    let ceremony = get_conn(conn, scope, id)
        .await?
        .ok_or_else(|| refused("no such security-key ceremony on this installation"))?;
    if ceremony.context.purpose() != purpose {
        return Err(refused(
            "the security-key ceremony was issued for another purpose",
        ));
    }
    if ceremony.state != CeremonyState::Open {
        return Err(refused(format!(
            "the security-key ceremony already ended ({}); start a new one",
            ceremony.state.as_str()
        )));
    }
    if now_ms >= ceremony.expires_at_ms {
        return Err(refused(
            "the security-key ceremony expired; start a new one",
        ));
    }
    let changed = conn
        .execute(
            "UPDATE security_key_ceremonies SET state='consumed',settled_at_ms=?1 \
             WHERE id=?2 AND state='open' AND expires_at_ms>?1 \
             AND installation_id=?3 AND credential_scope=?4",
            scoped(
                scope,
                vec![Value::Integer(now_ms), Value::Text(id.0.clone())],
            ),
        )
        .await?;
    if changed != 1 {
        return Err(refused("the security-key ceremony was already used"));
    }
    Ok(Ceremony {
        state: CeremonyState::Consumed,
        settled_at_ms: Some(now_ms),
        ..ceremony
    })
}

/// Consume `proof`'s ceremony of `purpose` in the caller's transaction and
/// apply its key: the ceremony must have issued exactly the proof's hash, the
/// key must be active in the scope with the proof's algorithm, and a nonzero
/// counter must rise above the key's high-water mark. Returns the ceremony as
/// issued; the caller checks its context names the effect and commits the
/// effect, or nothing, in the same transaction.
pub(super) async fn consume_for_proof_conn(
    conn: &TrackedConnection,
    scope: &SecurityKeyScope,
    proof: &KeyProof,
    purpose: CeremonyPurpose,
    now_ms: i64,
) -> DbResult<Ceremony> {
    use super::security_keys::{
        advance_counter_conn, protected_conn, CounterAdvance, SecurityKeyState,
    };
    let ceremony = consume_conn(conn, scope, &proof.ceremony_id, purpose, now_ms).await?;
    if ceremony.client_data_hash != proof.client_data_hash {
        return Err(refused(
            "the security-key proof does not cover the ceremony's issued challenge",
        ));
    }
    let ProofKeyAlgorithm::Fido2(algorithm) = proof.algorithm else {
        // A Mac key: the ceremony must have been issued for exactly this key,
        // which must still be the scope's active Mac key.
        if ceremony.signer != CeremonySigner::MacKey(proof.key_id.clone()) {
            return Err(refused("this ceremony was issued for another signer"));
        }
        if !super::mac_keys::mark_used_conn(conn, scope, &proof.key_id, now_ms).await? {
            return Err(refused(
                "this Mac's key is not enrolled and active on this installation",
            ));
        }
        return Ok(ceremony);
    };
    if ceremony.signer != CeremonySigner::SecurityKey {
        return Err(refused("this ceremony was issued for another signer"));
    }
    let inactive = || refused("the security key is not enrolled and active on this installation");
    let key = protected_conn(conn, scope, &proof.key_id)
        .await?
        .filter(|key| key.state == SecurityKeyState::Active)
        .ok_or_else(inactive)?;
    if key.algorithm() != algorithm {
        return Err(refused(
            "the assertion algorithm does not match the enrolled key",
        ));
    }
    match advance_counter_conn(conn, scope, &proof.key_id, proof.sign_count, now_ms).await? {
        CounterAdvance::Advanced { .. } | CounterAdvance::NoCounter => Ok(ceremony),
        CounterAdvance::NotAbove { .. } => Err(refused(
            "the security-key signature counter did not advance past its last use",
        )),
        CounterAdvance::NotActive => Err(inactive()),
    }
}

/// Spend an operator-act challenge before dispatch, with its key counter.
pub async fn consume_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    proof: &KeyProof,
    expected: &CeremonyContext,
) -> DbResult<()> {
    let (scope, proof, expected) = (scope.clone(), proof.clone(), expected.clone());
    db.exclusive(move |conn| {
        let (scope, proof, expected) = (scope.clone(), proof.clone(), expected.clone());
        Box::pin(async move {
            let ceremony = consume_for_proof_conn(
                conn,
                &scope,
                &proof,
                CeremonyPurpose::OperatorAct,
                chrono::Utc::now().timestamp_millis(),
            )
            .await?;
            if ceremony.context != expected {
                return Err(refused(
                    "the security-key ceremony was issued for another act",
                ));
            }
            Ok(())
        })
    })
    .await
}

/// The key algorithm a proof was verified with: a FIDO2 key's, or a Mac key's
/// P-256 and ML-DSA-65 pair, both required.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProofKeyAlgorithm {
    Fido2(KeyAlgorithm),
    P256MlDsa65,
}

impl From<KeyAlgorithm> for ProofKeyAlgorithm {
    fn from(algorithm: KeyAlgorithm) -> Self {
        Self::Fido2(algorithm)
    }
}

impl ProofKeyAlgorithm {
    pub(super) fn protocol(self) -> &'static str {
        match self {
            Self::Fido2(_) => "ctap2",
            Self::P256MlDsa65 => "mac_enclave",
        }
    }
}

/// What the runner checked for one consumed ceremony. Never the raw credential
/// id: the key is named by its registry reference. A Mac key proof has no
/// authenticator data and no counter, its user verification is macOS
/// `.userPresence`, `signature` is its DER P-256 half and `pq_signature` its
/// ML-DSA-65 half.
#[derive(Clone, PartialEq, Eq)]
pub struct KeyProof {
    pub ceremony_id: CeremonyId,
    pub key_id: SecurityKeyId,
    pub algorithm: ProofKeyAlgorithm,
    pub user_verified: bool,
    /// The counter the assertion reported; 0 means the key keeps none.
    pub sign_count: u32,
    /// The named encoding the signature covered, never a bare version.
    pub coverage: SignedCoverage,
    pub client_data_hash: [u8; 32],
    pub authenticator_data: Vec<u8>,
    pub signature: Vec<u8>,
    pub pq_signature: Option<Vec<u8>>,
    pub verified_at_ms: i64,
}

impl std::fmt::Debug for KeyProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyProof")
            .field("ceremony_id", &self.ceremony_id)
            .field("key_id", &self.key_id)
            .field("algorithm", &self.algorithm)
            .field("sign_count", &self.sign_count)
            .finish_non_exhaustive()
    }
}

/// A settled proof and the acceptance it authorized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredProof {
    pub proof: KeyProof,
    pub attempt_id: String,
    pub authorization_event_id: String,
}

pub(super) fn algorithm_str(algorithm: ProofKeyAlgorithm) -> &'static str {
    match algorithm {
        ProofKeyAlgorithm::Fido2(KeyAlgorithm::Es256) => "es256",
        ProofKeyAlgorithm::Fido2(KeyAlgorithm::Ed25519) => "ed25519",
        ProofKeyAlgorithm::P256MlDsa65 => "p256_mldsa65",
    }
}

pub(super) fn parse_algorithm(text: &str) -> Option<ProofKeyAlgorithm> {
    Some(match text {
        "es256" => ProofKeyAlgorithm::Fido2(KeyAlgorithm::Es256),
        "ed25519" => ProofKeyAlgorithm::Fido2(KeyAlgorithm::Ed25519),
        "p256_mldsa65" => ProofKeyAlgorithm::P256MlDsa65,
        _ => return None,
    })
}

const PROOF_COLUMNS: &str = "ceremony_id,key_id,algorithm,user_verified,sign_count,\
     coverage_json,client_data_hash,authenticator_data,signature,verified_at_ms,\
     attempt_id,authorization_event_id,pq_signature";

fn stored_proof(row: &Row) -> DbResult<StoredProof> {
    let unreadable = || refused("unreadable security-key proof");
    Ok(StoredProof {
        proof: KeyProof {
            ceremony_id: CeremonyId::parse(&row.text(0)?).ok_or_else(unreadable)?,
            key_id: SecurityKeyId::parse(&row.text(1)?).ok_or_else(unreadable)?,
            algorithm: parse_algorithm(&row.text(2)?).ok_or_else(unreadable)?,
            user_verified: row.i64(3)? != 0,
            sign_count: u32::try_from(row.i64(4)?).map_err(|_| unreadable())?,
            coverage: serde_json::from_str(&row.text(5)?).map_err(|_| unreadable())?,
            client_data_hash: row.blob(6)?.try_into().map_err(|_| unreadable())?,
            authenticator_data: row.blob(7)?,
            signature: row.blob(8)?,
            pq_signature: row.opt_blob(12)?,
            verified_at_ms: row.i64(9)?,
        },
        attempt_id: row.text(10)?,
        authorization_event_id: row.text(11)?,
    })
}

/// Record a proof for the ceremony the caller consumed in this transaction.
pub(super) async fn insert_proof_conn(
    conn: &TrackedConnection,
    proof: &KeyProof,
    attempt_id: &str,
    authorization_event_id: &str,
) -> DbResult<()> {
    conn.execute(
        &format!(
            "INSERT INTO security_key_proofs({PROOF_COLUMNS},protocol) \
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)"
        ),
        vec![
            Value::Text(proof.ceremony_id.0.clone()),
            Value::Text(proof.key_id.as_str().to_string()),
            Value::Text(algorithm_str(proof.algorithm).to_string()),
            Value::Integer(i64::from(proof.user_verified)),
            Value::Integer(i64::from(proof.sign_count)),
            Value::Text(
                serde_json::to_string(&proof.coverage)
                    .map_err(|e| refused(format!("proof coverage encoding: {e}")))?,
            ),
            Value::Blob(proof.client_data_hash.to_vec()),
            Value::Blob(proof.authenticator_data.clone()),
            Value::Blob(proof.signature.clone()),
            Value::Integer(proof.verified_at_ms),
            Value::Text(attempt_id.to_string()),
            Value::Text(authorization_event_id.to_string()),
            proof.pq_signature.clone().map_or(Value::Null, Value::Blob),
            Value::Text(proof.algorithm.protocol().to_string()),
        ],
    )
    .await?;
    Ok(())
}

async fn proof_where(
    conn: &TrackedConnection,
    column: &str,
    value: &str,
) -> DbResult<Option<StoredProof>> {
    let mut rows = conn
        .query(
            &format!("SELECT {PROOF_COLUMNS} FROM security_key_proofs WHERE {column}=?1"),
            vec![Value::Text(value.to_string())],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(stored_proof(&row)?)),
        None => Ok(None),
    }
}

pub(super) async fn proof_for_attempt_conn(
    conn: &TrackedConnection,
    attempt_id: &str,
) -> DbResult<Option<StoredProof>> {
    proof_where(conn, "attempt_id", attempt_id).await
}

pub(super) async fn proof_for_ceremony_conn(
    conn: &TrackedConnection,
    ceremony_id: &str,
) -> DbResult<Option<StoredProof>> {
    proof_where(conn, "ceremony_id", ceremony_id).await
}

/// The proof that authorized an acceptance attempt, if a key tap did. A
/// chained child attempt has none: its authority is its parent's.
pub async fn proof_for_attempt(db: &LocalDb, attempt_id: &str) -> DbResult<Option<StoredProof>> {
    let attempt_id = attempt_id.to_string();
    db.read(move |conn| {
        let attempt_id = attempt_id.clone();
        Box::pin(async move { proof_for_attempt_conn(conn, &attempt_id).await })
    })
    .await
}
