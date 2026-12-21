//! Security-key verification for the secret acts: a `secret_slot` supply, and
//! the secret store's recovery-code issuance, reset and restore.
//!
//! Each act has its own typed, domain-separated encoding ([`SecretAct`]). The
//! hash a key signs is the SHA-256 of that encoding, which opens with the act's
//! domain and carries the single-use ceremony id and the installation and
//! operator-credential scope. A supply also carries the card's shared material
//! projection (`requests::materiality`), computed under the same ceremony id,
//! so a label-only change to the card still verifies and a material one does
//! not.
//!
//! # Secret-bearing input
//!
//! Supplied values and a typed recovery code never enter an encoding or any
//! record. They are bound by a commitment salted with 32 random bytes the
//! runner holds in memory for the ceremony's life only ([`SALTS`]), so neither
//! the issued hash, nor the stored ceremony, nor the proof is an offline
//! guessing oracle for a low-entropy secret. The native side keeps the bytes it
//! read (the values, the backup) frozen and sends them again with the
//! assertion; the runner recomputes the hash from what arrived and refuses any
//! difference. A runner restart loses the salt, and the ceremony with it.
//!
//! # Verification is not authority
//!
//! [`verify`] checks the assertion and builds the operator's key-verified
//! appearance without consuming anything. Both slot supplies and store acts
//! consume the ceremony in a durable claim before touching the sealed file
//! (`security_key_effect_claims::claim`). A slot's acceptance transaction
//! settles that exact claim without consuming or advancing the counter again
//! (`requests::supply_secret_slot_with_key_proof`).
//!
//! # Signers
//!
//! Every ceremony is issued for one [`Signer`]: an enrolled FIDO2 security
//! key, or this Mac's enrolled Secure Enclave key, bound by id. A ceremony
//! settles only on a [`PresentedProof`] from the signer it was issued for, so
//! a FIDO2 assertion never answers a Mac key ceremony, nor the reverse. Only
//! a FIDO2 key keeps a counter; a Mac key's replay defence is the ceremony's
//! single-use consumption alone.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use cairn_common::identity::{
    AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef, PrincipalRef,
    ProofAlgorithm, SecretActPurpose, SignedCoverage, SignedDigest, VerificationMethod,
    VerificationRecord, VerificationStatus,
};
use cairn_common::mac_key;
use cairn_common::security_key::{ActAssertion, ActChallenge, KeyAlgorithm};
use cairn_core_base::account::device_enrollment::remote_client::KeyBacking;
use cairn_core_base::account::executor_host::HostFacts;
use cairn_db::storage::mac_keys;
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, Burn, Ceremony, CeremonyContext, CeremonyId, CeremonyPurpose,
    CeremonySigner, CeremonyState, KeyProof, NewCeremony, ProofKeyAlgorithm, CEREMONY_LIFETIME_MS,
};
use cairn_db::storage::security_keys::{self as keys, SecurityKeyScope, SecurityKeyState};
use cairn_db::storage::LocalDb;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::mac_key_verification::{self as mac_verifier, EnrolledMacKey};
use super::security_key_verification::{self as verifier, Rejected};

/// Which enrolled key the operator chose to sign an act with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Signer {
    #[default]
    SecurityKey,
    MacKey,
}

/// What a prepare hands the native side to sign: the challenge shape of the
/// signer it was issued for, serialized bare.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum IssuedChallenge {
    SecurityKey(ActChallenge),
    MacKey(mac_key::Challenge),
}

/// What the native side presents for one act ceremony.
#[derive(Debug, Clone)]
pub enum PresentedProof {
    SecurityKey(ActAssertion),
    MacKey(mac_key::Assertion),
}

impl PresentedProof {
    pub fn ceremony_id(&self) -> &str {
        match self {
            Self::SecurityKey(assertion) => &assertion.ceremony_id,
            Self::MacKey(assertion) => &assertion.ceremony_id,
        }
    }
}

impl From<ActAssertion> for PresentedProof {
    fn from(assertion: ActAssertion) -> Self {
        Self::SecurityKey(assertion)
    }
}

impl From<mac_key::Assertion> for PresentedProof {
    fn from(assertion: mac_key::Assertion) -> Self {
        Self::MacKey(assertion)
    }
}

const NOT_A_CEREMONY: &str = "That is not a key-approval ceremony";

/// The version of every secret-act encoding. A verification record names it
/// as the version of what its signature covered.
pub const SECRET_ACT_ENCODING_VERSION: u32 = 1;

const SLOT_SUPPLY_DOMAIN_V1: &[u8] = b"cairn.secret_slot.supply.security_key.v1\0";
const RECOVERY_CODE_DOMAIN_V1: &[u8] = b"cairn.secret_store.issue_recovery_code.security_key.v1\0";
const RESET_DOMAIN_V1: &[u8] = b"cairn.secret_store.reset.security_key.v1\0";
const RESTORE_DOMAIN_V1: &[u8] = b"cairn.secret_store.restore.security_key.v1\0";
const COMMITMENT_DOMAIN_V1: &[u8] = b"cairn.security_key.secret_commitment.v1\0";

/// The credential the desktop operator's invokes carry; only an appearance
/// proven with it may be raised by a key.
pub(crate) const DESKTOP_OPERATOR_CREDENTIAL_REF: &str = "desktop_operator_credential";

/// One secret act, as the key signs it. Borrowed: values and codes are never
/// copied into it.
pub enum SecretAct<'a> {
    SlotSupply {
        /// SHA-256 of the card's material projection under this ceremony.
        request_projection: [u8; 32],
        scope: &'a str,
        name: &'a str,
        /// The bound consumer, as `secret_slot::act_digest` encodes it.
        consumer: &'a str,
        audience: Option<&'a str>,
        source: &'a str,
        source_path: Option<&'a str>,
        values: &'a BTreeMap<String, Zeroizing<String>>,
    },
    IssueRecoveryCode {
        replacing_code_id: Option<&'a str>,
    },
    Reset,
    Restore {
        backup: &'a [u8],
        code: &'a str,
        file_name: Option<&'a str>,
        allow_older: bool,
        replace_existing: bool,
    },
}

/// A big-endian `u32` length and the bytes, the layout of
/// `approvals::put_text` and the material projection.
fn put(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("secret act fields are far below 4 GiB");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn put_optional(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        None => out.push(0),
        Some(value) => {
            out.push(1);
            put(out, value.as_bytes());
        }
    }
}

fn commitment(salt: &[u8; 32], fill: impl FnOnce(&mut Vec<u8>)) -> [u8; 32] {
    let mut bytes = Zeroizing::new(Vec::new());
    bytes.extend_from_slice(COMMITMENT_DOMAIN_V1);
    bytes.extend_from_slice(salt);
    fill(&mut bytes);
    Sha256::digest(bytes.as_slice()).into()
}

impl SecretAct<'_> {
    /// The canonical bytes for `ceremony` in `scope`. Secret inputs appear only
    /// as their salted commitment.
    fn encode(&self, ceremony: &CeremonyId, scope: &SecurityKeyScope, salt: &[u8; 32]) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);
        out.extend_from_slice(match self {
            Self::SlotSupply { .. } => SLOT_SUPPLY_DOMAIN_V1,
            Self::IssueRecoveryCode { .. } => RECOVERY_CODE_DOMAIN_V1,
            Self::Reset => RESET_DOMAIN_V1,
            Self::Restore { .. } => RESTORE_DOMAIN_V1,
        });
        put(&mut out, ceremony.as_str().as_bytes());
        put(&mut out, scope.installation_id().as_bytes());
        put(&mut out, scope.credential_scope().as_bytes());
        match self {
            Self::SlotSupply {
                request_projection,
                scope,
                name,
                consumer,
                audience,
                source,
                source_path,
                values,
            } => {
                out.extend_from_slice(request_projection);
                put(&mut out, scope.as_bytes());
                put(&mut out, name.as_bytes());
                put(&mut out, consumer.as_bytes());
                put_optional(&mut out, *audience);
                put(&mut out, source.as_bytes());
                put_optional(&mut out, *source_path);
                out.extend_from_slice(&(values.len() as u32).to_be_bytes());
                for field in values.keys() {
                    put(&mut out, field.as_bytes());
                }
                out.extend_from_slice(&commitment(salt, |bytes| {
                    for (field, value) in values.iter() {
                        put(bytes, field.as_bytes());
                        put(bytes, value.as_bytes());
                    }
                }));
            }
            Self::IssueRecoveryCode { replacing_code_id } => {
                put_optional(&mut out, *replacing_code_id);
            }
            Self::Reset => {}
            Self::Restore {
                backup,
                code,
                file_name,
                allow_older,
                replace_existing,
            } => {
                // A backup is sealed ciphertext: its digest reveals nothing.
                out.extend_from_slice(&Sha256::digest(backup));
                put_optional(&mut out, *file_name);
                out.push(u8::from(*allow_older));
                out.push(u8::from(*replace_existing));
                out.extend_from_slice(&commitment(salt, |bytes| {
                    put(bytes, code.trim().as_bytes());
                }));
            }
        }
        out
    }

    fn client_data_hash(
        &self,
        ceremony: &CeremonyId,
        scope: &SecurityKeyScope,
        salt: &[u8; 32],
    ) -> [u8; 32] {
        Sha256::digest(self.encode(ceremony, scope, salt)).into()
    }
}

type SecretActSalts = HashMap<String, (Zeroizing<[u8; 32]>, i64)>;

/// Each open secret-act ceremony's salt, in this process only.
static SALTS: Mutex<Option<SecretActSalts>> = Mutex::new(None);

fn salts<T>(f: impl FnOnce(&mut SecretActSalts) -> T) -> T {
    let mut guard = SALTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    f(guard.get_or_insert_with(HashMap::new))
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Issue a ceremony for `act`, superseding any other open one in the scope,
/// and return what the native side asks the key to sign. Refused with nothing
/// issued when the scope has no active key of the chosen signer: the operator
/// chose the key, so the press fails rather than quietly asking for another.
pub async fn prepare(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    act: &SecretAct<'_>,
) -> Result<IssuedChallenge, String> {
    let mut salt = Zeroizing::new([0u8; 32]);
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, salt.as_mut());
    let client_data_hash = act.client_data_hash(&id, scope, &salt);
    let created_at_ms = now_ms();
    salts(|salts| {
        salts.retain(|_, (_, expires)| *expires > created_at_ms);
        salts.insert(
            id.as_str().to_string(),
            (salt, created_at_ms + CEREMONY_LIFETIME_MS),
        );
    });
    let issued = issue(db, scope, signer, id.clone(), context, client_data_hash).await;
    if issued.is_err() {
        salts(|salts| salts.remove(id.as_str()));
    }
    issued
}

/// Issue a ceremony whose key must sign `client_data_hash`, superseding any
/// other open one in the scope, and return the challenge: for a security key
/// with the scope's active credentials as its allow-list, for the Mac key
/// bound to the scope's one active Mac key. Refused with nothing issued when
/// the scope has no active key of that signer: the operator chose the key, so
/// the press fails rather than quietly asking for another.
pub(crate) async fn issue(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    client_data_hash: [u8; 32],
) -> Result<IssuedChallenge, String> {
    issue_at(db, scope, signer, id, context, client_data_hash, now_ms()).await
}

async fn issue_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    client_data_hash: [u8; 32],
    created_at_ms: i64,
) -> Result<IssuedChallenge, String> {
    let expires_at_ms = created_at_ms + CEREMONY_LIFETIME_MS;
    let (ceremony_signer, challenge) = match signer {
        Signer::SecurityKey => {
            let active = keys::active_keys(db, scope)
                .await
                .map_err(|error| error.to_string())?;
            if active.is_empty() {
                return Err(
                    "No security key is enrolled on this Mac; choose another way to approve".into(),
                );
            }
            (
                CeremonySigner::SecurityKey,
                IssuedChallenge::SecurityKey(ActChallenge {
                    ceremony_id: id.as_str().to_string(),
                    client_data_hash,
                    allow_credentials: active.into_iter().map(|key| key.credential_id).collect(),
                    expires_at_ms,
                }),
            )
        }
        Signer::MacKey => {
            let key = active_mac_key(db, scope, created_at_ms)
                .await
                .map_err(|error| error.to_string())?
                .ok_or("This Mac has no enrolled key; choose another way to approve")?;
            let record = key
                .id
                .mac_record_id()
                .ok_or("This Mac's key has an unreadable id")?
                .to_string();
            (
                CeremonySigner::MacKey(key.id),
                IssuedChallenge::MacKey(mac_key::Challenge {
                    ceremony_id: id.as_str().to_string(),
                    key_id: record,
                    client_data_hash,
                    expires_at_ms,
                }),
            )
        }
    };
    ceremonies::prepare(
        db,
        &NewCeremony {
            id,
            scope: scope.clone(),
            signer: ceremony_signer,
            context,
            client_data_hash,
            created_at_ms,
            expires_at_ms,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(challenge)
}

/// The scope's active Mac key after settling any forced removal due at `now`,
/// so a key whose cooldown has passed is never bound or verified.
async fn active_mac_key(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now: i64,
) -> cairn_db::storage::DbResult<Option<mac_keys::ProtectedMacKey>> {
    mac_keys::signers(db, scope, now).await?;
    mac_keys::active(db, scope).await
}

/// Issue an operator-act challenge with the actual persisted nonce and times.
pub async fn prepare_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    command: &str,
    encode: impl FnOnce(&CeremonyId, i64, i64) -> Result<cairn_common::operator_act::EncodedAct, String>,
) -> Result<(IssuedChallenge, String), String> {
    let id = CeremonyId::mint();
    let now = now_ms();
    let encoded = encode(&id, now, now + CEREMONY_LIFETIME_MS)?;
    let context = CeremonyContext::OperatorAct {
        act_type: encoded.act_type,
        version: u32::from(cairn_common::operator_act::VERSION),
        command: command.into(),
    };
    let challenge = issue_at(
        db,
        scope,
        signer,
        id,
        context,
        encoded.client_data_hash(),
        now,
    )
    .await?;
    Ok((challenge, encoded.summary))
}

/// Rebuild the issued hash from current facts, verify the signature and
/// spend the challenge before any handler is allowed to apply its act.
pub async fn claim_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    command: &str,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
    encode: impl FnOnce(&CeremonyId, i64, i64) -> Result<cairn_common::operator_act::EncodedAct, String>,
) -> Result<AppearanceSnapshot, Refusal> {
    let (verified, context) =
        verify_operator_act(db, scope, command, presented, template, encode).await?;
    ceremonies::consume_operator_act(db, scope, &verified.proof, &context)
        .await
        .map_err(|error| Refusal::Refused(error.to_string()))?;
    Ok(verified.appearance)
}

pub const REMOTE_CLIENT_ENROLL_COMMAND: &str = "remote_client_enroll";
pub const REMOTE_CLIENT_GRANT_LIFETIME_SECONDS: i64 = 600;

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RemoteClientEnrollmentIntent {
    pub display_name: String,
    pub key_fingerprint: Option<String>,
    pub grant_expires_at: i64,
    #[serde(default)]
    pub key_backing: KeyBacking,
    #[serde(default)]
    pub host_key_fingerprints: Vec<String>,
    #[serde(default)]
    pub host_identifiers: Vec<String>,
}

impl RemoteClientEnrollmentIntent {
    fn host_facts(&self) -> Result<HostFacts, String> {
        use cairn_core_base::account::executor_host::{host_identifier, host_key_fingerprint};
        let mut facts = HostFacts::default();
        for key in &self.host_key_fingerprints {
            facts.host_key_fingerprints.insert(
                host_key_fingerprint(key).ok_or("Invalid remote GUI host key fingerprint")?,
            );
        }
        for identifier in &self.host_identifiers {
            facts
                .identifiers
                .insert(host_identifier(identifier).ok_or("Invalid remote GUI host identifier")?);
        }
        if facts.host_key_fingerprints.len() > 16 || facts.identifiers.len() > 16 {
            return Err("Too many remote GUI host facts".into());
        }
        if self.key_backing == KeyBacking::PrivateFile && facts.host_key_fingerprints.is_empty() {
            return Err("A file-backed remote GUI key needs the probed host's keys".into());
        }
        Ok(facts)
    }
}

fn listed(values: &std::collections::BTreeSet<String>) -> Option<String> {
    (!values.is_empty()).then(|| values.iter().cloned().collect::<Vec<_>>().join(","))
}

impl RemoteClientEnrollmentIntent {
    pub fn encode(
        &self,
        scope: &SecurityKeyScope,
        principal: &PrincipalRef,
        id: &CeremonyId,
        issued: i64,
        expires: i64,
    ) -> Result<cairn_common::operator_act::EncodedAct, String> {
        use cairn_common::operator_act::{encode, Audience, Challenge, OperatorAct};
        cairn_common::identity::display::validate_device_name(&self.display_name)?;
        if self.key_fingerprint.as_ref().is_some_and(|key| {
            key.len() != 64
                || !key
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        }) || self.grant_expires_at <= issued / 1000
            || self.grant_expires_at > issued / 1000 + REMOTE_CLIENT_GRANT_LIFETIME_SECONDS
        {
            return Err("Invalid remote GUI enrollment intent".into());
        }
        let host = self.host_facts()?;
        let (host_keys, host_identifiers) = (
            listed(&host.host_key_fingerprints),
            listed(&host.identifiers),
        );
        let nonce = id
            .as_str()
            .strip_prefix("skc_")
            .and_then(|suffix| suffix.as_bytes().try_into().ok())
            .ok_or("Invalid ceremony nonce")?;
        let key = self
            .key_fingerprint
            .as_deref()
            .unwrap_or("not yet supplied");
        let expiry = self.grant_expires_at.to_string();
        encode(
            &OperatorAct::RemoteClientEnroll {
                display_name: &self.display_name,
                key_fingerprint: self.key_fingerprint.as_deref(),
                grant_expiry: &expiry,
                principal: &serde_json::to_string(principal).map_err(|error| error.to_string())?,
                key_backing: self.key_backing.as_str(),
                host_key_fingerprints: host_keys.as_deref(),
                host_identifiers: host_identifiers.as_deref(),
            },
            Audience {
                installation_id: scope.installation_id(),
                rp_id: cairn_common::security_key::RP_ID,
            },
            Challenge {
                nonce,
                issued_at_ms: u64::try_from(issued).map_err(|error| error.to_string())?,
                expires_at_ms: u64::try_from(expires).map_err(|error| error.to_string())?,
            },
            &format!(
                "Enroll remote GUI device {} (key SHA-256: {key}, {}, host keys: {}, host: {}, expires at Unix time {expiry})",
                self.display_name,
                match self.key_backing {
                    KeyBacking::OsBacked => "OS-backed key required",
                    KeyBacking::PrivateFile => "private file key accepted",
                },
                host_keys.as_deref().unwrap_or("not probed"),
                host_identifiers.as_deref().unwrap_or("not named"),
            ),
        )
        .map_err(|error| error.to_string())
    }
}

pub async fn mint_remote_client_grant(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
    intent: &RemoteClientEnrollmentIntent,
    runner_device_id: &str,
) -> Result<String, Refusal> {
    let principal = template.principal();
    use base64::Engine;
    use cairn_db::turso::params;
    let (verified, context) = verify_operator_act(
        db,
        scope,
        REMOTE_CLIENT_ENROLL_COMMAND,
        presented,
        template,
        |id, issued, expires| intent.encode(scope, principal, id, issued, expires),
    )
    .await?;
    let principal =
        serde_json::to_string(principal).map_err(|error| Refusal::Refused(error.to_string()))?;
    let approval = serde_json::to_string(&verified.appearance)
        .map_err(|error| Refusal::Refused(error.to_string()))?;
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    let grant = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let hash = format!("{:x}", Sha256::digest(grant.as_bytes()));
    let runner = runner_device_id.to_owned();
    let scope = scope.clone();
    let intent = intent.clone();
    let host = intent.host_facts().map_err(Refusal::Refused)?;
    let stored = |values: &std::collections::BTreeSet<String>| {
        (!values.is_empty()).then(|| serde_json::json!(values).to_string())
    };
    let (host_keys, host_identifiers) = (
        stored(&host.host_key_fingerprints),
        stored(&host.identifiers),
    );
    let created = db
        .exclusive(move |conn| {
            let (scope, proof, context) = (scope.clone(), verified.proof.clone(), context.clone());
            let (hash, principal, runner, intent, approval) = (
                hash.clone(), principal.clone(), runner.clone(), intent.clone(), approval.clone(),
            );
            let (host_keys, host_identifiers) = (host_keys.clone(), host_identifiers.clone());
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                if intent.grant_expires_at <= now {
                    return Ok(false);
                }
                ceremonies::consume_operator_act_conn(conn, &scope, &proof, &context).await?;
                conn.execute(
                    "INSERT INTO executor_enrollment_grants
                     (token_hash, device_kind, runner_device_id, expires_at, created_at,
                      enrolling_principal, remote_display_name, remote_key_fingerprint, remote_enrollment_approval,
                      remote_permitted_key_backing, remote_host_key_fingerprints, remote_host_identifiers)
                     VALUES (?1, 'remote_client', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        hash,
                        runner,
                        intent.grant_expires_at,
                        now,
                        principal,
                        intent.display_name,
                        intent.key_fingerprint,
                        approval,
                        intent.key_backing.as_str(),
                        host_keys,
                        host_identifiers
                    ],
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| Refusal::Refused(error.to_string()))?;
    if !created {
        return Err(Refusal::Refused(
            "Remote GUI enrollment grant expired".into(),
        ));
    }
    db.remote_client_changed();
    Ok(grant)
}

async fn verify_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    command: &str,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
    encode: impl FnOnce(&CeremonyId, i64, i64) -> Result<cairn_common::operator_act::EncodedAct, String>,
) -> Result<(VerifiedAct, CeremonyContext), Refusal> {
    desktop_template(template).map_err(Refusal::Refused)?;
    let id = CeremonyId::parse(presented.ceremony_id())
        .ok_or_else(|| Refusal::Refused(NOT_A_CEREMONY.into()))?;
    let ceremony = open_ceremony(db, scope, &id, CeremonyPurpose::OperatorAct).await?;
    let encoded = encode(&id, ceremony.created_at_ms, ceremony.expires_at_ms);
    let matches = encoded.is_ok_and(|encoded| {
        ceremony.context
            == (CeremonyContext::OperatorAct {
                act_type: encoded.act_type,
                version: u32::from(cairn_common::operator_act::VERSION),
                command: command.into(),
            })
            && ceremony.client_data_hash == encoded.client_data_hash()
    });
    if !matches {
        burn(db, scope, &id, Burn::Changed).await;
        return Err(Refusal::Changed);
    }

    let verified = verify_ceremony(db, scope, id, &ceremony, presented, template).await?;
    Ok((verified, ceremony.context))
}

/// A verified, not yet consumed, key assertion for one act.
#[derive(Debug, Clone)]
pub struct VerifiedAct {
    pub proof: KeyProof,
    pub principal: PrincipalRef,
    /// The desktop operator's appearance raised by the key: the record names
    /// the ceremony, the enrolment reference, the algorithm and the hash.
    pub appearance: AppearanceSnapshot,
}

/// Why a presented assertion did not verify. `Changed` means the act's
/// arguments or its card's material facts differ from what was issued.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Changed,
    Refused(String),
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Changed => f.write_str(
                "What the security key was asked to approve changed before it was touched; nothing was done. Press again to approve what is shown now",
            ),
            Self::Refused(why) => f.write_str(why),
        }
    }
}

impl From<Refusal> for String {
    fn from(refusal: Refusal) -> Self {
        refusal.to_string()
    }
}

/// The desktop operator's credential-proven appearance, the only one a key
/// may raise: direct, over the authenticated desktop, by the machine.
pub(crate) fn desktop_template(template: &AppearanceSnapshot) -> Result<(), String> {
    let evidence = template.evidence();
    let verification = &evidence.verification;
    let direct = template.delegation().is_empty() && template.terminal_represented().is_none();
    if !direct
        || evidence.transport != AppearanceTransport::AuthenticatedDesktop
        || verification.method() != VerificationMethod::DesktopCredential
        || verification.status() != VerificationStatus::Verified
        || verification.credential_ref().map(CredentialRef::as_str)
            != Some(DESKTOP_OPERATOR_CREDENTIAL_REF)
        || !matches!(template.principal(), PrincipalRef::Machine { .. })
    {
        return Err("A security key verifies only the desktop app's own operator".into());
    }
    Ok(())
}

/// Check `presented` against the ceremony issued for `expected` and `act`,
/// recomputed from the arguments that arrived now, and raise `template` with
/// the key's verification. Consumes nothing; a failed check ends the
/// ceremony so it can never complete later.
pub async fn verify(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    expected: &CeremonyContext,
    act: &SecretAct<'_>,
    template: &AppearanceSnapshot,
) -> Result<VerifiedAct, Refusal> {
    let refused = |why: &str| Refusal::Refused(why.to_string());
    desktop_template(template).map_err(Refusal::Refused)?;
    let id = CeremonyId::parse(presented.ceremony_id()).ok_or_else(|| refused(NOT_A_CEREMONY))?;
    // Taken, not read: whatever follows, this ceremony is never verified
    // again, so a duplicate completion cannot reach the effect.
    let salt = salts(|salts| salts.remove(id.as_str()));
    let ceremony = open_ceremony(db, scope, &id, expected.purpose()).await?;
    // No salt: another completion of this tap already took it, or the runner
    // restarted. The ceremony is left alone: ending it here would let a
    // duplicate submission spoil the completion that holds the salt, and
    // without the salt nothing else can verify it before it expires.
    let Some((salt, _)) = salt else {
        return Err(refused(
            "This security-key approval is already in use, or Cairn restarted after the key was asked; nothing was done by this request. Press again if nothing happened",
        ));
    };
    if ceremony.context != *expected
        || act.client_data_hash(&id, scope, &salt) != ceremony.client_data_hash
    {
        burn(db, scope, &id, Burn::Changed).await;
        return Err(Refusal::Changed);
    }
    verify_ceremony(db, scope, id, &ceremony, presented, template).await
}

async fn burn(db: &LocalDb, scope: &SecurityKeyScope, id: &CeremonyId, why: Burn) {
    if let Err(error) = ceremonies::burn(db, scope, id, why, now_ms()).await {
        log::warn!("a refused security-key ceremony could not be ended: {error}");
    }
}

/// The ceremony `id`, still open, unexpired and issued for `purpose`. Any
/// other state ends it, so it can never complete later.
async fn open_ceremony(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    purpose: CeremonyPurpose,
) -> Result<Ceremony, Refusal> {
    let refused = |why: &str| Refusal::Refused(why.to_string());
    let ceremony = ceremonies::get(db, scope, id)
        .await
        .map_err(|error| Refusal::Refused(error.to_string()))?
        .ok_or_else(|| refused("No such security-key ceremony on this Mac"))?;
    if ceremony.state != CeremonyState::Open || now_ms() >= ceremony.expires_at_ms {
        burn(db, scope, id, Burn::Failed).await;
        return Err(refused(
            "This security-key approval already ended or expired; nothing was done. Press again",
        ));
    }
    if ceremony.context.purpose() != purpose {
        burn(db, scope, id, Burn::Failed).await;
        return Err(refused(
            "This security-key approval was issued for another act",
        ));
    }
    Ok(ceremony)
}

/// Verify `presented` against an open ceremony of `purpose`, and raise
/// `template` with the key's verification. Consumes nothing; any failure ends
/// the ceremony. For acts whose issued hash the runner can recheck at
/// settlement without a held secret, such as an operator request's material
/// projection, which settlement recomputes from the facts standing then.
pub(crate) async fn verify_issued(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    purpose: CeremonyPurpose,
    template: &AppearanceSnapshot,
) -> Result<VerifiedAct, Refusal> {
    desktop_template(template).map_err(Refusal::Refused)?;
    let id = CeremonyId::parse(presented.ceremony_id())
        .ok_or_else(|| Refusal::Refused(NOT_A_CEREMONY.into()))?;
    let ceremony = open_ceremony(db, scope, &id, purpose).await?;
    verify_ceremony(db, scope, id, &ceremony, presented, template).await
}

/// The named encoding a ceremony's issued hash covers, read from the
/// ceremony itself so a caller can never label one act's signature as
/// another's. Enrollment ceremonies sign no act.
fn coverage(context: &CeremonyContext) -> Option<SignedCoverage> {
    match context {
        CeremonyContext::OperatorAct {
            act_type, version, ..
        } => Some(SignedCoverage::OperatorAct {
            act_type: *act_type,
            version: *version,
        }),
        CeremonyContext::OperatorRequest(request) => Some(request.coverage),
        CeremonyContext::SecretSlotSupply(slot) => Some(slot.request.coverage),
        CeremonyContext::SecretStore(act) => Some(SignedCoverage::SecretAct {
            purpose: match act {
                ceremonies::SecretStoreAct::IssueRecoveryCode { .. } => SecretActPurpose::Issue,
                ceremonies::SecretStoreAct::Reset => SecretActPurpose::Reset,
                ceremonies::SecretStoreAct::Restore { .. } => SecretActPurpose::Restore,
            },
            version: SECRET_ACT_ENCODING_VERSION,
        }),
        CeremonyContext::EnrollmentRegistration { .. }
        | CeremonyContext::EnrollmentPossession { .. }
        | CeremonyContext::MacKeyEnrollment { .. } => None,
    }
}

async fn verify_ceremony(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: CeremonyId,
    ceremony: &Ceremony,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
) -> Result<VerifiedAct, Refusal> {
    let refused = |why: &str| Refusal::Refused(why.to_string());
    let Some(coverage) = coverage(&ceremony.context) else {
        burn(db, scope, &id, Burn::Failed).await;
        return Err(refused("An enrollment ceremony approves no act"));
    };
    let now = now_ms();
    let identity_error = |error: cairn_common::identity::IdentityValidationError| {
        Refusal::Refused(error.to_string())
    };
    let signed = SignedDigest::new(coverage, ceremony.client_data_hash).map_err(identity_error)?;
    let (record, proof) = match presented {
        PresentedProof::SecurityKey(presented) => {
            if ceremony.signer != CeremonySigner::SecurityKey {
                burn(db, scope, &id, Burn::Failed).await;
                return Err(refused(
                    "This approval was issued for this Mac's key, not a security key; nothing was done",
                ));
            }
            verify_security_key(db, scope, &id, ceremony, presented, signed, now).await?
        }
        PresentedProof::MacKey(presented) => {
            let CeremonySigner::MacKey(bound) = &ceremony.signer else {
                burn(db, scope, &id, Burn::Failed).await;
                return Err(refused(
                    "This approval was issued for a security key, not this Mac's key; nothing was done",
                ));
            };
            verify_mac_key(db, scope, &id, ceremony, bound, presented, signed, now).await?
        }
    };
    let evidence = template.evidence();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        evidence.address.clone(),
        record,
        now,
        None,
    )
    .map_err(identity_error)?;
    let principal = template.principal().clone();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, Vec::new(), None)
        .map_err(identity_error)?;
    Ok(VerifiedAct {
        proof,
        principal,
        appearance,
    })
}

/// A FIDO2 assertion over the ceremony's hash by an active security key whose
/// counter, when it keeps one, rises.
async fn verify_security_key(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    ceremony: &Ceremony,
    presented: &ActAssertion,
    signed: SignedDigest,
    now: i64,
) -> Result<(VerificationRecord, KeyProof), Refusal> {
    let refused = |why: &str| Refusal::Refused(why.to_string());
    let identity_error = |error: cairn_common::identity::IdentityValidationError| {
        Refusal::Refused(error.to_string())
    };
    let assertion = &presented.assertion;
    let key = keys::protected_by_credential(db, scope, &assertion.credential_id)
        .await
        .map_err(|error| Refusal::Refused(error.to_string()))?
        .filter(|key| key.state == SecurityKeyState::Active);
    let Some(key) = key else {
        burn(db, scope, id, Burn::Failed).await;
        return Err(refused(
            "That security key is not enrolled and active on this Mac",
        ));
    };
    let checked = match verifier::verify(
        &key.credential_id,
        &key.public_key,
        key.algorithm(),
        &ceremony.client_data_hash,
        assertion,
    )
    .and_then(|checked| {
        verifier::check_counter(key.sign_count, checked.counter()).map(|()| checked)
    }) {
        Ok(checked) => checked,
        Err(rejected) => {
            burn(db, scope, id, Burn::Failed).await;
            return Err(Refusal::Refused(rejected_message(rejected)));
        }
    };
    let algorithm = match checked.algorithm() {
        KeyAlgorithm::Es256 => ProofAlgorithm::P256EcdsaSha256,
        KeyAlgorithm::Ed25519 => ProofAlgorithm::Ed25519,
    };
    let coverage = *signed.coverage();
    let record = VerificationRecord::security_key_user_presence(
        id.as_str().to_string(),
        CredentialRef::new(key.id.as_str()).map_err(identity_error)?,
        algorithm,
        signed,
        now,
    )
    .map_err(identity_error)?;
    let proof = KeyProof {
        ceremony_id: id.clone(),
        key_id: key.id,
        algorithm: ProofKeyAlgorithm::Fido2(checked.algorithm()),
        user_verified: checked.user_verified(),
        sign_count: checked.counter(),
        coverage,
        client_data_hash: ceremony.client_data_hash,
        authenticator_data: assertion.authenticator_data.clone(),
        signature: assertion.signature.clone(),
        pq_signature: None,
        verified_at_ms: now,
    };
    Ok((record, proof))
}

/// Both halves of a Mac key signature over the ceremony's hash, by the one
/// key the ceremony was bound to, which must still be the scope's active Mac
/// key once any forced removal due now has settled. The signed message names
/// the key by its bare record id.
#[allow(clippy::too_many_arguments)]
async fn verify_mac_key(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    id: &CeremonyId,
    ceremony: &Ceremony,
    bound: &keys::SecurityKeyId,
    presented: &mac_key::Assertion,
    signed: SignedDigest,
    now: i64,
) -> Result<(VerificationRecord, KeyProof), Refusal> {
    let identity_error = |error: cairn_common::identity::IdentityValidationError| {
        Refusal::Refused(error.to_string())
    };
    let key = active_mac_key(db, scope, now)
        .await
        .map_err(|error| Refusal::Refused(error.to_string()))?
        .filter(|key| &key.id == bound && key.state == SecurityKeyState::Active);
    let Some((key, record_id)) = key.and_then(|key| {
        let record = key.id.mac_record_id()?.to_string();
        Some((key, record))
    }) else {
        burn(db, scope, id, Burn::Failed).await;
        return Err(Refusal::Refused(
            "This Mac's key is not enrolled and active on this installation; nothing was done"
                .into(),
        ));
    };
    let enrolled = EnrolledMacKey {
        key_id: &record_id,
        p256: &key.p256,
        mldsa65: &key.mldsa65,
    };
    if let Err(rejected) = mac_verifier::verify(
        &enrolled,
        &presented.key_id,
        id.as_str(),
        &ceremony.client_data_hash,
        &presented.signatures,
    ) {
        burn(db, scope, id, Burn::Failed).await;
        return Err(Refusal::Refused(format!("{rejected}; nothing was done")));
    }
    let coverage = *signed.coverage();
    let record = VerificationRecord::mac_key_user_presence(
        id.as_str().to_string(),
        CredentialRef::new(key.id.as_str()).map_err(identity_error)?,
        signed,
        now,
    )
    .map_err(identity_error)?;
    let proof = KeyProof {
        ceremony_id: id.clone(),
        key_id: key.id,
        algorithm: ProofKeyAlgorithm::P256MlDsa65,
        // macOS `.userPresence` gated the signing; which factor answered is
        // not recorded.
        user_verified: true,
        sign_count: 0,
        coverage,
        client_data_hash: ceremony.client_data_hash,
        authenticator_data: Vec::new(),
        signature: presented.signatures.p256.clone(),
        pq_signature: Some(presented.signatures.mldsa65.clone()),
        verified_at_ms: now,
    };
    Ok((record, proof))
}

fn rejected_message(rejected: Rejected) -> String {
    format!("{rejected}; nothing was done")
}

/// End a verified ceremony whose settlement failed, so it cannot complete
/// later. Best effort: an open ceremony also expires on its own.
pub async fn abandon(db: &LocalDb, scope: &SecurityKeyScope, id: &CeremonyId) {
    if let Err(error) = ceremonies::burn(db, scope, id, Burn::Failed, now_ms()).await {
        log::warn!("an unsettled security-key ceremony could not be ended: {error}");
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "security_key_acts/test_authenticator.rs"]
pub mod test_authenticator;

#[cfg(any(test, feature = "test-utils"))]
#[path = "security_key_acts/test_mac_key.rs"]
pub mod test_mac_key;

#[cfg(test)]
#[path = "security_key_acts/tests.rs"]
mod tests;
