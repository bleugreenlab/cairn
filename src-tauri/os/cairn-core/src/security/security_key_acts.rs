use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use cairn_common::identity::KeyBacking;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, ProofAlgorithm, SecretActPurpose, SignedCoverage, SignedDigest,
    VerificationMethod, VerificationRecord, VerificationStatus,
};
use cairn_common::mac_key;
use cairn_common::mac_key_verification::{self as mac_verifier, EnrolledMacKey};
use cairn_common::remote_approval::{self, Shown};
use cairn_common::security_key::{ActAssertion, ActChallenge, KeyAlgorithm};
use cairn_common::security_key_verification::{self as verifier, Rejected};
use cairn_core_base::account::executor_host::{admit, ExecutorHosts, HostFacts, MAX_HOST_FACTS};
use cairn_db::storage::mac_keys;
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, Burn, Ceremony, CeremonyContext, CeremonyId, CeremonyPurpose,
    CeremonySigner, CeremonyState, KeyProof, NewCeremony, ProofKeyAlgorithm, RemoteBinding,
    CEREMONY_LIFETIME_MS,
};
use cairn_db::storage::security_keys::{self as keys, SecurityKeyScope, SecurityKeyState};
use cairn_db::storage::LocalDb;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Signer {
    #[default]
    SecurityKey,
    MacKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum IssuedChallenge {
    SecurityKey(ActChallenge),
    MacKey(mac_key::Challenge),
}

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

pub const SECRET_ACT_ENCODING_VERSION: u32 = 1;

const SLOT_SUPPLY_DOMAIN_V1: &[u8] = b"cairn.secret_slot.supply.security_key.v1\0";
const RECOVERY_CODE_DOMAIN_V1: &[u8] = b"cairn.secret_store.issue_recovery_code.security_key.v1\0";
const RESET_DOMAIN_V1: &[u8] = b"cairn.secret_store.reset.security_key.v1\0";
const BACKUP_CONFIGURATION_DOMAIN_V1: &[u8] =
    b"cairn.secret_store.configure_backup.security_key.v1\0";
const RESTORE_DOMAIN_V2: &[u8] = b"cairn.secret_store.restore.security_key.v2\0";
const COMMITMENT_DOMAIN_V1: &[u8] = b"cairn.security_key.secret_commitment.v1\0";

#[doc(hidden)]
pub use cairn_common::requests::DESKTOP_OPERATOR_CREDENTIAL_REF;

pub enum SecretAct<'a> {
    SlotSupply {
        request_projection: [u8; 32],
        scope: &'a str,
        name: &'a str,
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
    ConfigureBackup(&'a [u8]),
    Restore {
        backup: &'a [u8],
        code: &'a str,
        file_name: Option<&'a str>,
        sibling_index: Option<&'a str>,
        canonical_index: Option<(&'a str, &'a str)>,
        allow_older: bool,
        replace_existing: bool,
    },
}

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
    #[doc(hidden)]
    pub fn encode(
        &self,
        ceremony: &CeremonyId,
        scope: &SecurityKeyScope,
        salt: &[u8; 32],
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);
        out.extend_from_slice(match self {
            Self::SlotSupply { .. } => SLOT_SUPPLY_DOMAIN_V1,
            Self::IssueRecoveryCode { .. } => RECOVERY_CODE_DOMAIN_V1,
            Self::Reset => RESET_DOMAIN_V1,
            Self::ConfigureBackup(_) => BACKUP_CONFIGURATION_DOMAIN_V1,
            Self::Restore { .. } => RESTORE_DOMAIN_V2,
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
            Self::ConfigureBackup(configuration) => put(&mut out, configuration),
            Self::Restore {
                backup,
                code,
                file_name,
                sibling_index,
                canonical_index,
                allow_older,
                replace_existing,
            } => {
                out.extend_from_slice(&Sha256::digest(backup));
                put_optional(&mut out, *file_name);
                match sibling_index {
                    None => out.push(0),
                    Some(encoded) => {
                        out.push(1);
                        out.extend_from_slice(&Sha256::digest(encoded.as_bytes()));
                    }
                }
                match canonical_index {
                    None => out.push(0),
                    Some((instance, encoded)) => {
                        out.push(1);
                        put(&mut out, instance.as_bytes());
                        out.extend_from_slice(&Sha256::digest(encoded.as_bytes()));
                    }
                }
                out.push(u8::from(*allow_older));
                out.push(u8::from(*replace_existing));
                out.extend_from_slice(&commitment(salt, |bytes| {
                    put(bytes, code.trim().as_bytes());
                }));
            }
        }
        out
    }

    #[doc(hidden)]
    pub fn client_data_hash(
        &self,
        ceremony: &CeremonyId,
        scope: &SecurityKeyScope,
        salt: &[u8; 32],
    ) -> [u8; 32] {
        Sha256::digest(self.encode(ceremony, scope, salt)).into()
    }
}

type SecretActSalts = HashMap<String, (Zeroizing<[u8; 32]>, i64)>;

// WHY: salts live in this process only, so neither the issued hash, the stored ceremony nor the
// proof is an offline guessing oracle for a low-entropy secret; a runner restart loses the
// ceremony.
static SALTS: Mutex<Option<SecretActSalts>> = Mutex::new(None);

fn salts<T>(f: impl FnOnce(&mut SecretActSalts) -> T) -> T {
    let mut guard = SALTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    f(guard.get_or_insert_with(HashMap::new))
}

#[doc(hidden)]
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn prepare(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    act: &SecretAct<'_>,
    remote: Option<RemoteBinding>,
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
    let issued = issue(
        db,
        scope,
        signer,
        id.clone(),
        context,
        client_data_hash,
        remote,
    )
    .await;
    if issued.is_err() {
        salts(|salts| salts.remove(id.as_str()));
    }
    issued
}

pub(crate) async fn issue(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    client_data_hash: [u8; 32],
    remote: Option<RemoteBinding>,
) -> Result<IssuedChallenge, String> {
    issue_at(
        db,
        scope,
        signer,
        id,
        context,
        client_data_hash,
        remote,
        now_ms(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn issue_at(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    id: CeremonyId,
    context: CeremonyContext,
    client_data_hash: [u8; 32],
    remote: Option<RemoteBinding>,
    created_at_ms: i64,
) -> Result<IssuedChallenge, String> {
    let expires_at_ms = created_at_ms + CEREMONY_LIFETIME_MS;
    let signed_hash = ceremonies::signed_hash(scope, &id, &client_data_hash, remote.as_ref());
    let shown = remote.as_ref().and_then(|remote| {
        Some(Shown {
            installation_id: scope.installation_id().to_string(),
            enrollment_id: remote.enrollment_id.clone(),
            act_hash: client_data_hash,
            text: remote.text.clone()?,
        })
    });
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
                    client_data_hash: signed_hash,
                    allow_credentials: active.into_iter().map(|key| key.credential_id).collect(),
                    expires_at_ms,
                    remote: shown,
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
                    client_data_hash: signed_hash,
                    expires_at_ms,
                    remote: shown,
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
            remote,
            created_at_ms,
            expires_at_ms,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(challenge)
}

pub(crate) async fn active_mac_key(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    now: i64,
) -> cairn_db::storage::DbResult<Option<mac_keys::ProtectedMacKey>> {
    mac_keys::signers(db, scope, now).await?;
    mac_keys::active(db, scope).await
}

pub async fn prepare_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    signer: Signer,
    template: &AppearanceSnapshot,
    command: &str,
    encode: impl FnOnce(&CeremonyId, i64, i64) -> Result<cairn_common::operator_act::EncodedAct, String>,
) -> Result<(IssuedChallenge, String), String> {
    let presenter = presenter(template)?;
    let id = CeremonyId::mint();
    let now = now_ms();
    let encoded = encode(&id, now, now + CEREMONY_LIFETIME_MS)?;
    let remote = presenter.bind(&encoded.summary)?;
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
        remote,
        now,
    )
    .await?;
    Ok((challenge, encoded.summary))
}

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
pub const CUTOVER_RESERVATION_LIFETIME_SECONDS: i64 = 72 * 60 * 60;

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
    #[serde(default)]
    pub cutover: bool,
    #[serde(default)]
    pub ran_executor: bool,
    #[serde(skip)]
    pub minted_on: Option<String>,
}

const MAX_HOST_IDENTIFIER_BYTES: usize = 1024;

impl RemoteClientEnrollmentIntent {
    pub fn refuse_executor_host(&self, executors: &ExecutorHosts) -> Result<(), String> {
        // WHY: until the move, the reserving machine still hosts Cairn's own executor.
        if self.cutover {
            return Ok(());
        }
        admit(&self.host_facts()?, None, &Default::default(), executors)
            .map_err(|refusal| format!("{} cannot be enrolled: {refusal}", self.display_name))
    }

    pub(super) fn host_facts(&self) -> Result<HostFacts, String> {
        use cairn_core_base::account::executor_host::{host_identifier, host_key_fingerprint};
        if self.host_key_fingerprints.len() > MAX_HOST_FACTS
            || self.host_identifiers.len() > MAX_HOST_FACTS
            || self.host_identifiers.iter().map(String::len).sum::<usize>()
                > MAX_HOST_IDENTIFIER_BYTES
        {
            return Err("Too many remote GUI host facts".into());
        }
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
        if !facts.names_machine() {
            return Err("A remote GUI device needs its host details, including its machine id. Run `cairn gui enroll --request` on the device".into());
        }
        if self.key_backing == KeyBacking::PrivateFile && facts.host_key_fingerprints.is_empty() {
            return Err("A file-backed remote GUI key needs the probed host's keys".into());
        }
        Ok(facts)
    }
}

impl RemoteClientEnrollmentIntent {
    fn reserved_by(&self) -> Result<Option<&str>, String> {
        if !self.cutover {
            return Ok(None);
        }
        if self.key_fingerprint.is_none() || self.key_backing != KeyBacking::OsBacked {
            return Err("A cutover reservation needs the device's own OS-backed key".into());
        }
        self.minted_on.as_deref().map(Some).ok_or_else(|| {
            "This machine's id could not be read, so a cutover reservation cannot be bound to it"
                .into()
        })
    }

    fn grant_lifetime(&self) -> i64 {
        if self.cutover {
            CUTOVER_RESERVATION_LIFETIME_SECONDS
        } else {
            REMOTE_CLIENT_GRANT_LIFETIME_SECONDS
        }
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
            || self.grant_expires_at > issued / 1000 + self.grant_lifetime()
        {
            return Err("Invalid remote GUI enrollment intent".into());
        }
        let host = self.host_facts()?;
        let reserved_by_machine = self.reserved_by()?;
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
                reserved_by_machine,
                ran_executor: self.ran_executor,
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
                "{} {} (key SHA-256: {key}, {}, host keys: {}, host: {}{}, expires at Unix time {expiry})",
                if self.cutover {
                    "Reserve access for when Cairn moves off this machine: remote GUI device"
                } else {
                    "Enroll remote GUI device"
                },
                self.display_name,
                match self.key_backing {
                    KeyBacking::OsBacked => "OS-backed key required",
                    KeyBacking::PrivateFile => "private file key accepted",
                },
                host_keys.as_deref().unwrap_or("not readable"),
                host_identifiers.as_deref().unwrap_or_default(),
                if self.ran_executor {
                    ", ran a Cairn executor before"
                } else {
                    ""
                },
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
    replaces_reservations: bool,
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
    let reserved_by = intent
        .reserved_by()
        .map_err(Refusal::Refused)?
        .map(str::to_owned);
    let (host_keys, host_identifiers) = host.to_stored();
    let created = db
        .exclusive(move |conn| {
            let (scope, proof, context) = (scope.clone(), verified.proof.clone(), context.clone());
            let (hash, principal, runner, intent, approval) = (
                hash.clone(), principal.clone(), runner.clone(), intent.clone(), approval.clone(),
            );
            let (host_keys, host_identifiers) = (host_keys.clone(), host_identifiers.clone());
            let reserved_by = reserved_by.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                if intent.grant_expires_at <= now {
                    return Ok(false);
                }
                ceremonies::consume_operator_act_conn(conn, &scope, &proof, &context).await?;
                if replaces_reservations {
                    cairn_core_base::account::device_enrollment::remote_client::retire_reservations_conn(conn, &runner)
                        .await?;
                }
                conn.execute(
                    "INSERT INTO executor_enrollment_grants
                     (token_hash, device_kind, runner_device_id, expires_at, created_at,
                      enrolling_principal, remote_display_name, remote_key_fingerprint, remote_enrollment_approval,
                      remote_permitted_key_backing, remote_host_key_fingerprints, remote_host_identifiers,
                      remote_reserved_by_machine)
                     VALUES (?1, 'remote_client', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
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
                        host_identifiers,
                        reserved_by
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

pub(crate) async fn verify_operator_act(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    command: &str,
    presented: &PresentedProof,
    template: &AppearanceSnapshot,
    encode: impl FnOnce(&CeremonyId, i64, i64) -> Result<cairn_common::operator_act::EncodedAct, String>,
) -> Result<(VerifiedAct, CeremonyContext), Refusal> {
    presenter(template).map_err(Refusal::Refused)?;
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

#[derive(Debug, Clone)]
pub struct VerifiedAct {
    pub proof: KeyProof,
    pub principal: PrincipalRef,
    pub appearance: AppearanceSnapshot,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Presenter {
    Desktop,
    RemoteClient { enrollment_id: String },
}

impl Presenter {
    pub fn enrollment_id(&self) -> Option<&str> {
        match self {
            Self::Desktop => None,
            Self::RemoteClient { enrollment_id } => Some(enrollment_id),
        }
    }

    pub fn bind(&self, text: &str) -> Result<Option<RemoteBinding>, String> {
        let Self::RemoteClient { enrollment_id } = self else {
            return Ok(None);
        };
        remote_approval::check_text(text).map_err(|error| error.to_string())?;
        Ok(Some(RemoteBinding {
            enrollment_id: enrollment_id.clone(),
            text: Some(text.to_string()),
        }))
    }

    pub fn issued(&self, ceremony: &Ceremony) -> bool {
        ceremony
            .remote
            .as_ref()
            .map(|remote| remote.enrollment_id.as_str())
            == self.enrollment_id()
    }
}

pub fn presenter(template: &AppearanceSnapshot) -> Result<Presenter, String> {
    let evidence = template.evidence();
    let verification = &evidence.verification;
    if evidence.transport != AppearanceTransport::RemoteClient {
        desktop_template(template)?;
        return Ok(Presenter::Desktop);
    }
    match &evidence.address {
        Address::Device { enrollment_id }
            if template.delegation().is_empty()
                && template.terminal_represented().is_none()
                && verification.method() == VerificationMethod::EnrolledDeviceCredential
                && verification.status() == VerificationStatus::Verified
                && matches!(template.principal(), PrincipalRef::Machine { .. }) =>
        {
            Ok(Presenter::RemoteClient {
                enrollment_id: enrollment_id.clone(),
            })
        }
        _ => Err("A key approves only for the operator's own enrolled device".into()),
    }
}

fn desktop_template(template: &AppearanceSnapshot) -> Result<(), String> {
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

pub async fn verify(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    expected: &CeremonyContext,
    act: &SecretAct<'_>,
    template: &AppearanceSnapshot,
) -> Result<VerifiedAct, Refusal> {
    let refused = |why: &str| Refusal::Refused(why.to_string());
    presenter(template).map_err(Refusal::Refused)?;
    let id = CeremonyId::parse(presented.ceremony_id()).ok_or_else(|| refused(NOT_A_CEREMONY))?;
    // WHY: taken, not read: whatever follows, this ceremony is never verified again, so a
    // duplicate completion cannot reach the effect.
    let salt = salts(|salts| salts.remove(id.as_str()));
    let ceremony = open_ceremony(db, scope, &id, expected.purpose()).await?;
    // WHY: no salt means another completion of this tap took it, or the runner restarted. Ending
    // the ceremony here would let a duplicate submission spoil the completion that holds the salt.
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

pub(crate) async fn verify_issued(
    db: &LocalDb,
    scope: &SecurityKeyScope,
    presented: &PresentedProof,
    purpose: CeremonyPurpose,
    template: &AppearanceSnapshot,
) -> Result<VerifiedAct, Refusal> {
    presenter(template).map_err(Refusal::Refused)?;
    let id = CeremonyId::parse(presented.ceremony_id())
        .ok_or_else(|| Refusal::Refused(NOT_A_CEREMONY.into()))?;
    let ceremony = open_ceremony(db, scope, &id, purpose).await?;
    verify_ceremony(db, scope, id, &ceremony, presented, template).await
}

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
                ceremonies::SecretStoreAct::ConfigureBackup => SecretActPurpose::ConfigureBackup,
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
    if !presenter(template)
        .map_err(Refusal::Refused)?
        .issued(ceremony)
    {
        burn(db, scope, &id, Burn::Failed).await;
        return Err(refused(
            "This approval was issued to another device; nothing was done",
        ));
    }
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
        evidence.transport,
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
        &ceremony.signed_hash(),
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
        &ceremony.signed_hash(),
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
mod remote_client_intent_tests {
    use super::*;

    const MACHINE: &str = "0123456789abcdef0123456789abcdef";

    fn intent(keys: &[&str], identifiers: &[&str]) -> RemoteClientEnrollmentIntent {
        RemoteClientEnrollmentIntent {
            display_name: "Tablet".into(),
            key_fingerprint: None,
            grant_expires_at: now_ms() / 1000 + 300,
            key_backing: KeyBacking::OsBacked,
            host_key_fingerprints: keys.iter().map(|key| (*key).into()).collect(),
            host_identifiers: identifiers.iter().map(|id| (*id).into()).collect(),
            cutover: false,
            ran_executor: false,
            minted_on: None,
        }
    }

    fn summary(intent: &RemoteClientEnrollmentIntent) -> Result<String, String> {
        let scope = SecurityKeyScope::new(
            "install-1",
            cairn_common::requests::DESKTOP_OPERATOR_CREDENTIAL_REF,
        )
        .unwrap();
        let principal = PrincipalRef::Machine {
            device_id: "runner".into(),
        };
        let now = now_ms();
        intent
            .encode(&scope, &principal, &CeremonyId::mint(), now, now + 1000)
            .map(|encoded| encoded.summary)
    }

    #[test]
    fn an_enrollment_cannot_be_signed_without_bounded_host_facts() {
        let shown = summary(&intent(&["SHA256:abc"], &[MACHINE, "tablet.local"])).unwrap();
        for fact in ["SHA256:abc", MACHINE, "tablet.local"] {
            assert!(shown.contains(fact), "{shown}");
        }
        assert!(!shown.contains("executor"), "{shown}");
        let former = RemoteClientEnrollmentIntent {
            ran_executor: true,
            ..intent(&[], &[MACHINE])
        };
        let shown = summary(&former).unwrap();
        assert!(shown.contains("ran a Cairn executor before"), "{shown}");
        let many = vec!["tablet"; 17];
        let long = format!("{}.local", "a".repeat(1100));
        for (keys, identifiers) in [
            (vec![], vec![]),
            (vec!["SHA256:abc"], vec!["tablet.local"]),
            (vec![], vec![MACHINE, "tablet\nApproved"]),
            (vec!["SHA256:abc\u{202e}"], vec![MACHINE]),
            (vec![], many),
            (vec![], vec![MACHINE, long.as_str()]),
        ] {
            assert!(
                summary(&intent(&keys, &identifiers)).is_err(),
                "{identifiers:?}"
            );
        }
    }

    #[test]
    fn an_enrollment_for_an_executor_host_is_refused_before_it_is_signed() {
        let mut executors = ExecutorHosts::default();
        executors.host("executor lab").add_identifier(MACHINE);
        let refused = intent(&[], &[MACHINE])
            .refuse_executor_host(&executors)
            .unwrap_err();
        assert!(refused.contains("executor lab"), "{refused}");
        intent(&[], &[&"f".repeat(32)])
            .refuse_executor_host(&executors)
            .unwrap();
        let reservation = RemoteClientEnrollmentIntent {
            cutover: true,
            ..intent(&[], &[MACHINE])
        };
        reservation
            .refuse_executor_host(&executors)
            .expect("the reserving machine is the executor host until the move");
    }
}
