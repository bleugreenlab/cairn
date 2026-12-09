//! Validated identity references and immutable evidence of an actor's appearance.

pub mod display;

use cairn_uri::{parse_uri, CairnResource};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use thiserror::Error;

const MAX_TEXT_LEN: usize = 512;
const MAX_CREDENTIAL_REF_LEN: usize = 256;
pub const MAX_DELEGATION_HOPS: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IdentityValidationError {
    #[error("{field} must be nonblank")]
    Blank { field: &'static str },
    #[error("{field} exceeds its maximum length")]
    TooLong { field: &'static str },
    #[error("{field} contains non-printable metadata")]
    NonPrintable { field: &'static str },
    #[error("agent in {position:?} must carry a run id")]
    RunIdRequired { position: PrincipalPosition },
    #[error("node is not a canonical Cairn node URI")]
    InvalidNodeUri,
    #[error("timestamp {field} must be nonnegative")]
    NegativeTimestamp { field: &'static str },
    #[error("sequence must be nonnegative")]
    NegativeSequence,
    #[error("credential reference resembles credential material or an oracle label")]
    UnsafeCredentialRef,
    #[error("verification metadata is inconsistent with its method or status")]
    InvalidVerification,
    #[error("verification proof algorithms are inconsistent with its method or status")]
    InvalidProofAlgorithms,
    #[error("delegation exceeds {MAX_DELEGATION_HOPS} hops")]
    DelegationTooDeep,
    #[error("delegation chain is discontinuous")]
    DelegationDiscontinuous,
    #[error("delegation chain repeats a principal")]
    DelegationCycle,
    #[error("delegation terminal is missing or unexpected")]
    InvalidDelegationTerminal,
}
#[derive(Deserialize)]
struct DelegationHopWire {
    acting: PrincipalRef,
    represented: PrincipalRef,
    evidence: AppearanceEvidence,
    asserted_by: PrincipalRef,
    asserted_at: i64,
}
impl TryFrom<DelegationHopWire> for DelegationHop {
    type Error = IdentityValidationError;
    fn try_from(v: DelegationHopWire) -> Result<Self, Self::Error> {
        v.acting.validate_at(PrincipalPosition::DelegationActing)?;
        v.represented
            .validate_at(PrincipalPosition::DurableSubject)?;
        v.asserted_by
            .validate_at(PrincipalPosition::DelegationAsserting)?;
        if v.asserted_at < 0 {
            return Err(IdentityValidationError::NegativeTimestamp {
                field: "asserted_at",
            });
        }
        Ok(Self {
            acting: v.acting,
            represented: v.represented,
            evidence: v.evidence,
            asserted_by: v.asserted_by,
            asserted_at: v.asserted_at,
        })
    }
}
#[derive(Deserialize)]
struct AppearanceEvidenceWire {
    transport: AppearanceTransport,
    address: Address,
    verification: VerificationRecord,
    at: i64,
    sequence: Option<DurableSequence>,
}
impl TryFrom<AppearanceEvidenceWire> for AppearanceEvidence {
    type Error = IdentityValidationError;
    fn try_from(v: AppearanceEvidenceWire) -> Result<Self, Self::Error> {
        Self::new(v.transport, v.address, v.verification, v.at, v.sequence)
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum AddressWire {
    Channel {
        provider: String,
        conversation: String,
        sender: String,
        observed_alias: Option<String>,
    },
    Companion {
        service: String,
        installation_id: String,
        app_instance_id: String,
    },
    Desktop {
        device_id: String,
    },
    Resource {
        node: String,
    },
    Invoke {
        origin: Option<String>,
    },
    Ingress {
        source_id: String,
    },
    ServedApi {
        service: String,
    },
    None,
}
impl TryFrom<AddressWire> for Address {
    type Error = IdentityValidationError;
    fn try_from(value: AddressWire) -> Result<Self, Self::Error> {
        let address = match value {
            AddressWire::Channel {
                provider,
                conversation,
                sender,
                observed_alias,
            } => Self::Channel {
                provider,
                conversation,
                sender,
                observed_alias,
            },
            AddressWire::Companion {
                service,
                installation_id,
                app_instance_id,
            } => Self::Companion {
                service,
                installation_id,
                app_instance_id,
            },
            AddressWire::Desktop { device_id } => Self::Desktop { device_id },
            AddressWire::Resource { node } => Self::Resource { node },
            AddressWire::Invoke { origin } => Self::Invoke { origin },
            AddressWire::Ingress { source_id } => Self::Ingress { source_id },
            AddressWire::ServedApi { service } => Self::ServedApi { service },
            AddressWire::None => Self::None,
        };
        address.validate()?;
        Ok(address)
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum PrincipalRefWire {
    Human {
        issuer: String,
        subject: String,
        organization: Option<String>,
    },
    Agent {
        node: String,
        run_id: Option<String>,
    },
    Machine {
        device_id: String,
    },
    External {
        provider: String,
        namespace: String,
        id: String,
    },
}
impl TryFrom<PrincipalRefWire> for PrincipalRef {
    type Error = IdentityValidationError;
    fn try_from(value: PrincipalRefWire) -> Result<Self, Self::Error> {
        let principal = match value {
            PrincipalRefWire::Human {
                issuer,
                subject,
                organization,
            } => Self::Human {
                issuer,
                subject,
                organization,
            },
            PrincipalRefWire::Agent { node, run_id } => Self::Agent { node, run_id },
            PrincipalRefWire::Machine { device_id } => Self::Machine { device_id },
            PrincipalRefWire::External {
                provider,
                namespace,
                id,
            } => Self::External {
                provider,
                namespace,
                id,
            },
        };
        principal.validate_at(PrincipalPosition::DurableSubject)?;
        Ok(principal)
    }
}

fn metadata(value: &str, field: &'static str) -> Result<(), IdentityValidationError> {
    if value.trim().is_empty() {
        return Err(IdentityValidationError::Blank { field });
    }
    if value.len() > MAX_TEXT_LEN {
        return Err(IdentityValidationError::TooLong { field });
    }
    if !value.chars().all(|c| !c.is_control()) {
        return Err(IdentityValidationError::NonPrintable { field });
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrincipalPosition {
    DurableSubject,
    DecisionActor,
    AppearancePrincipal,
    DelegationActing,
    DelegationRepresented,
    DelegationTerminal,
    DelegationAsserting,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    deny_unknown_fields,
    try_from = "PrincipalRefWire"
)]
pub enum PrincipalRef {
    Human {
        issuer: String,
        subject: String,
        organization: Option<String>,
    },
    Agent {
        node: String,
        run_id: Option<String>,
    },
    Machine {
        device_id: String,
    },
    External {
        provider: String,
        namespace: String,
        id: String,
    },
}

fn is_canonical_agent_home(node: &str) -> bool {
    match parse_uri(node) {
        Some(
            CairnResource::Node { .. }
            | CairnResource::Task { .. }
            | CairnResource::ProjectService { .. },
        ) => true,
        // The thread itself (top-level or a child, whose segment the outer
        // parser leaves in `path`), one of its tasks, or a service it owns.
        Some(resource @ CairnResource::Thread { .. }) => {
            let Some((_, _, path)) = cairn_uri::thread_home_path(&resource) else {
                return false;
            };
            path.is_empty()
                || matches!(path.as_slice(), [task, name] if task == "task" && !name.is_empty())
                || matches!(path.as_slice(), [services, name] if services == "services" && !name.is_empty())
        }
        _ => false,
    }
}

impl PrincipalRef {
    pub fn validate_at(&self, position: PrincipalPosition) -> Result<(), IdentityValidationError> {
        match self {
            Self::Human {
                issuer,
                subject,
                organization,
            } => {
                metadata(issuer, "issuer")?;
                metadata(subject, "subject")?;
                if let Some(v) = organization {
                    metadata(v, "organization")?;
                }
            }
            Self::Agent { node, run_id } => {
                metadata(node, "node")?;
                if !is_canonical_agent_home(node) {
                    return Err(IdentityValidationError::InvalidNodeUri);
                }
                if let Some(v) = run_id {
                    metadata(v, "run_id")?;
                }
                if run_id.is_none()
                    && !matches!(
                        position,
                        PrincipalPosition::DurableSubject | PrincipalPosition::DelegationTerminal
                    )
                {
                    return Err(IdentityValidationError::RunIdRequired { position });
                }
            }
            Self::Machine { device_id } => metadata(device_id, "device_id")?,
            Self::External {
                provider,
                namespace,
                id,
            } => {
                metadata(provider, "provider")?;
                metadata(namespace, "namespace")?;
                metadata(id, "id")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppearanceTransport {
    ResourcePatch,
    ChannelReply,
    RemoteIntent,
    CompanionApp,
    NonOperatorInvoke,
    LocalInvoke,
    AuthenticatedOperator,
    AuthenticatedDesktop,
    /// An event an external system delivered through an ingress endpoint,
    /// authenticated by that endpoint's credential.
    Ingress,
    /// A request to an API Cairn serves to outside clients (the models API),
    /// authenticated by the calling client's own credential.
    ServedApi,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    deny_unknown_fields,
    try_from = "AddressWire"
)]
pub enum Address {
    Channel {
        provider: String,
        conversation: String,
        sender: String,
        observed_alias: Option<String>,
    },
    Companion {
        service: String,
        installation_id: String,
        app_instance_id: String,
    },
    Desktop {
        device_id: String,
    },
    Resource {
        node: String,
    },
    Invoke {
        origin: Option<String>,
    },
    /// The ingress endpoint (`src_…`) an event arrived through.
    Ingress {
        source_id: String,
    },
    /// The served API a request arrived through (`models`). The client is the
    /// appearance's principal, so it is not repeated here.
    ServedApi {
        service: String,
    },
    None,
}

impl Address {
    pub fn validate(&self) -> Result<(), IdentityValidationError> {
        match self {
            Self::Channel {
                provider,
                conversation,
                sender,
                observed_alias,
            } => {
                metadata(provider, "provider")?;
                metadata(conversation, "conversation")?;
                metadata(sender, "sender")?;
                if let Some(v) = observed_alias {
                    metadata(v, "observed_alias")?;
                }
            }
            Self::Companion {
                service,
                installation_id,
                app_instance_id,
            } => {
                metadata(service, "service")?;
                metadata(installation_id, "installation_id")?;
                metadata(app_instance_id, "app_instance_id")?;
            }
            Self::Desktop { device_id } => metadata(device_id, "device_id")?,
            Self::Resource { node } => {
                metadata(node, "node")?;
                if !is_canonical_agent_home(node) {
                    return Err(IdentityValidationError::InvalidNodeUri);
                }
            }
            Self::Invoke { origin } => {
                if let Some(v) = origin {
                    metadata(v, "origin")?;
                }
            }
            Self::Ingress { source_id } => metadata(source_id, "source_id")?,
            Self::ServedApi { service } => metadata(service, "service")?,
            Self::None => {}
        }
        Ok(())
    }
}

/// The only scheme a [`VerificationMethod::DeviceOwnerAuthentication`] record
/// names today.
pub const DEVICE_OWNER_AUTHENTICATION_ISSUER: &str = "macos_local_authentication";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationMethod {
    JwtOperator,
    DesktopCredential,
    SecureEnclaveUserPresence,
    ChannelAllowlist,
    NodeSession,
    /// A source's credential checked the delivery: a provider signature, an
    /// HMAC, or a bearer token. `issuer` names the scheme, `subject` the
    /// endpoint, and `credential_ref` where its secret is kept. What every
    /// scheme authenticates is the delivery boundary: the sender held the
    /// endpoint's credential when it submitted. A provider signature or an
    /// HMAC additionally binds the payload bytes; a bearer token does not.
    /// None of them vouches for the person behind the account.
    SourceCredential,
    /// A served-API client's own credential authenticated the request: the
    /// presented key matched the client record it was issued or imported for.
    /// `issuer` names the API (`cairn-api`), `subject` the immutable client id,
    /// and `credential_ref` the client record (`served-api-client:<id>`),
    /// never the key or its hash. Unlike [`Self::SourceCredential`], it
    /// authenticates the mapped client principal, not a delivery boundary.
    ApiClientCredential,
    /// The desktop ran macOS LocalAuthentication's device-owner policy (Touch
    /// ID or the Mac password; the API does not say which) for this one act,
    /// on a fresh context with no reuse window, before forwarding it with the
    /// desktop operator credential. `issuer` names the scheme and
    /// `credential_ref` the operator credential that carried it.
    ///
    /// It shows that someone who can unlock this Mac was present at that
    /// moment, not which person, and it is only as strong as the desktop
    /// process asserting it: no artifact exists that the runner can verify. It
    /// never stands in for [`Self::SecureEnclaveUserPresence`] or satisfies a
    /// provably-human gate.
    DeviceOwnerAuthentication,
}

impl VerificationMethod {
    /// Whether the ceremony signs a digest of the act it approves. A signed
    /// act is never rebound to facts other than the ones signed: an
    /// acceptance whose facts moved at all is asked again. Exhaustive, so a
    /// new method has no answer until one is written.
    pub const fn signs_act(self) -> bool {
        match self {
            VerificationMethod::SecureEnclaveUserPresence => true,
            VerificationMethod::JwtOperator
            | VerificationMethod::DesktopCredential
            | VerificationMethod::ChannelAllowlist
            | VerificationMethod::NodeSession
            | VerificationMethod::SourceCredential
            | VerificationMethod::ApiClientCredential
            | VerificationMethod::DeviceOwnerAuthentication => false,
        }
    }
}

/// The cryptography behind one proof a [`VerificationRecord`] rests on.
///
/// The method names the ceremony and this names the signature algorithm, so a
/// ceremony can move to a post-quantum or hybrid algorithm without becoming a
/// different method. A hybrid value means both halves were required and both
/// verified. Every value is spelled out on the wire, because serde's
/// `snake_case` would write `MlDsa65Ed25519` as `ml_dsa65_ed25519`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProofAlgorithm {
    #[serde(rename = "ed25519")]
    Ed25519,
    /// ECDSA on P-256 with SHA-256, including the Secure Enclave's
    /// digest-form signature over the SHA-256 of the canonical bytes.
    #[serde(rename = "p256_ecdsa_sha256")]
    P256EcdsaSha256,
    #[serde(rename = "ml_dsa_65")]
    MlDsa65,
    /// ML-DSA-65 and Ed25519, both required.
    #[serde(rename = "ml_dsa_65_ed25519")]
    MlDsa65Ed25519,
    /// ML-DSA-65 and P-256 ECDSA, both required.
    #[serde(rename = "ml_dsa_65_p256")]
    MlDsa65P256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStatus {
    Verified,
    None,
}

/// Descriptive evidence, deliberately not an ordered privilege scale.
///
/// ```compile_fail
/// use cairn_common::identity::VerificationStrength;
/// let weak = VerificationStrength::new("weak").unwrap();
/// let strong = VerificationStrength::new("strong").unwrap();
/// let _ = weak < strong;
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct VerificationStrength(String);

impl VerificationStrength {
    pub fn new(value: impl Into<String>) -> Result<Self, IdentityValidationError> {
        let value = value.into();
        metadata(&value, "strength")?;
        Ok(Self(value))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for VerificationStrength {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn new(value: impl Into<String>) -> Result<Self, IdentityValidationError> {
        let value = value.into();
        metadata(&value, "credential_ref")?;
        if value.len() > MAX_CREDENTIAL_REF_LEN {
            return Err(IdentityValidationError::TooLong {
                field: "credential_ref",
            });
        }
        let lower = value.to_ascii_lowercase();
        let secret_markers = [
            "bearer ",
            "token=",
            "token:",
            "secret=",
            "secret:",
            "password=",
            "password:",
            "private_key",
        ];
        let oracle_markers = ["fingerprint", "sha1:", "sha256:", "sha512:", "hash:"];
        let long_hex = value
            .split(['/', ':'])
            .filter(|segment| !is_record_id_segment(segment))
            .any(|segment| {
                segment
                    .split(|c: char| !c.is_ascii_hexdigit())
                    .any(|run| run.len() >= 32)
            });
        let jwt_shaped = value.split('.').count() == 3 && value.len() >= 32;
        if secret_markers.iter().any(|m| lower.contains(m))
            || oracle_markers.iter().any(|m| lower.contains(m))
            || long_hex
            || jwt_shaped
        {
            return Err(IdentityValidationError::UnsafeCredentialRef);
        }
        Ok(Self(value))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Whether one `/`- or `:`-delimited segment of a credential reference is a
/// Cairn record id: a type prefix of 2 to 8 lowercase ASCII letters, `_`, and
/// exactly 32 lowercase hex digits (`cae_33c0dabe7ef94071a321966b3819b3e5`).
///
/// Its hex is a random record key, not key or digest material. The type prefix
/// labels it as a reference to a row, and only a whole segment qualifies, so a
/// hex run embedded in other text (`key-cae_…`, `cae_….pem`) or any longer or
/// unlabeled run is still refused as possible secret or oracle material.
fn is_record_id_segment(segment: &str) -> bool {
    let Some((prefix, id)) = segment.split_once('_') else {
        return false;
    };
    (2..=8).contains(&prefix.len())
        && prefix.bytes().all(|b| b.is_ascii_lowercase())
        && id.len() == 32
        && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl<'de> Deserialize<'de> for CredentialRef {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "DurableSequenceWire")]
pub struct DurableSequence {
    seq_kind: String,
    seq: i64,
}

#[derive(Deserialize)]
struct DurableSequenceWire {
    seq_kind: String,
    seq: i64,
}
impl DurableSequence {
    pub fn new(seq_kind: impl Into<String>, seq: i64) -> Result<Self, IdentityValidationError> {
        let seq_kind = seq_kind.into();
        metadata(&seq_kind, "seq_kind")?;
        if seq < 0 {
            return Err(IdentityValidationError::NegativeSequence);
        }
        Ok(Self { seq_kind, seq })
    }
    pub fn seq_kind(&self) -> &str {
        &self.seq_kind
    }
    pub fn seq(&self) -> i64 {
        self.seq
    }
}
impl TryFrom<DurableSequenceWire> for DurableSequence {
    type Error = IdentityValidationError;
    fn try_from(v: DurableSequenceWire) -> Result<Self, Self::Error> {
        Self::new(v.seq_kind, v.seq)
    }
}

/// How one appearance was verified.
///
/// `algorithms` lists the cryptography each proof rests on, ordered from the
/// human-facing proof outward: `[token]` for [`VerificationMethod::JwtOperator`],
/// `[phone signature, service assertion]` for
/// [`VerificationMethod::SecureEnclaveUserPresence`]. Methods that are not
/// signature-backed carry none. Every record written now states its
/// algorithms; a record written before the field existed decodes with an empty
/// list, which means "classical, unrecorded" and never post-quantum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "VerificationRecordWire")]
pub struct VerificationRecord {
    method: VerificationMethod,
    status: VerificationStatus,
    issuer: Option<String>,
    subject: Option<String>,
    session: Option<String>,
    credential_ref: Option<CredentialRef>,
    strength: VerificationStrength,
    verified_at: i64,
    /// Omitted when empty, so a record with no signature behind it keeps the
    /// exact shape it had before the field existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    algorithms: Vec<ProofAlgorithm>,
}
#[derive(Deserialize)]
struct VerificationRecordWire {
    method: VerificationMethod,
    status: VerificationStatus,
    issuer: Option<String>,
    subject: Option<String>,
    session: Option<String>,
    credential_ref: Option<CredentialRef>,
    strength: VerificationStrength,
    verified_at: i64,
    #[serde(default)]
    algorithms: Vec<ProofAlgorithm>,
}

/// Whether a decoded record may be a legacy one: a signature-backed record
/// stored before `algorithms` existed, which keeps its empty list forever.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AlgorithmsRule {
    /// A record being written now must state what it verified.
    Written,
    /// A stored or received record may predate the field.
    Decoded,
}

/// How many proofs a verified record of `method` rests on, or `None` for a
/// method with no signature behind it.
fn signature_proof_count(method: VerificationMethod) -> Option<usize> {
    match method {
        VerificationMethod::JwtOperator => Some(1),
        VerificationMethod::SecureEnclaveUserPresence => Some(2),
        VerificationMethod::DesktopCredential
        | VerificationMethod::ChannelAllowlist
        | VerificationMethod::NodeSession
        | VerificationMethod::SourceCredential
        | VerificationMethod::ApiClientCredential
        | VerificationMethod::DeviceOwnerAuthentication => None,
    }
}

fn validate_algorithms(
    method: VerificationMethod,
    status: VerificationStatus,
    algorithms: &[ProofAlgorithm],
    rule: AlgorithmsRule,
) -> Result<(), IdentityValidationError> {
    let expected = match status {
        VerificationStatus::None => None,
        VerificationStatus::Verified => signature_proof_count(method),
    };
    let valid = match expected {
        None => algorithms.is_empty(),
        Some(count) => {
            algorithms.len() == count || (rule == AlgorithmsRule::Decoded && algorithms.is_empty())
        }
    };
    if valid {
        Ok(())
    } else {
        Err(IdentityValidationError::InvalidProofAlgorithms)
    }
}

impl VerificationRecord {
    /// A record being written now. A verified `JwtOperator` record names its
    /// one token algorithm and a verified `SecureEnclaveUserPresence` record its
    /// phone and service-assertion algorithms; every other record names none.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        method: VerificationMethod,
        status: VerificationStatus,
        issuer: Option<String>,
        subject: Option<String>,
        session: Option<String>,
        credential_ref: Option<CredentialRef>,
        strength: VerificationStrength,
        verified_at: i64,
        algorithms: Vec<ProofAlgorithm>,
    ) -> Result<Self, IdentityValidationError> {
        Self::validated(
            method,
            status,
            issuer,
            subject,
            session,
            credential_ref,
            strength,
            verified_at,
            algorithms,
            AlgorithmsRule::Written,
        )
    }

    /// This record with its proof algorithms stated, under the rule for a
    /// record being written now.
    pub fn with_algorithms(
        self,
        algorithms: Vec<ProofAlgorithm>,
    ) -> Result<Self, IdentityValidationError> {
        validate_algorithms(
            self.method,
            self.status,
            &algorithms,
            AlgorithmsRule::Written,
        )?;
        Ok(Self { algorithms, ..self })
    }

    #[allow(clippy::too_many_arguments)]
    fn validated(
        method: VerificationMethod,
        status: VerificationStatus,
        issuer: Option<String>,
        subject: Option<String>,
        session: Option<String>,
        credential_ref: Option<CredentialRef>,
        strength: VerificationStrength,
        verified_at: i64,
        algorithms: Vec<ProofAlgorithm>,
        rule: AlgorithmsRule,
    ) -> Result<Self, IdentityValidationError> {
        for (v, field) in [
            (&issuer, "issuer"),
            (&subject, "subject"),
            (&session, "session"),
        ] {
            if let Some(v) = v {
                metadata(v, field)?;
            }
        }
        if verified_at < 0 {
            return Err(IdentityValidationError::NegativeTimestamp {
                field: "verified_at",
            });
        }
        let has_no_evidence =
            issuer.is_none() && subject.is_none() && session.is_none() && credential_ref.is_none();
        let method_fields_valid = match status {
            VerificationStatus::None => has_no_evidence,
            VerificationStatus::Verified => match method {
                VerificationMethod::JwtOperator => {
                    issuer.is_some()
                        && subject.is_some()
                        && session.is_none()
                        && credential_ref.is_none()
                }
                VerificationMethod::DesktopCredential => {
                    issuer.is_none()
                        && subject.is_none()
                        && session.is_none()
                        && credential_ref.is_some()
                }
                VerificationMethod::SecureEnclaveUserPresence => {
                    issuer.is_some()
                        && subject.is_some()
                        && session.is_some()
                        && credential_ref.is_some()
                }
                VerificationMethod::ChannelAllowlist => has_no_evidence,
                VerificationMethod::NodeSession => {
                    issuer.is_none()
                        && subject.is_none()
                        && session.is_some()
                        && credential_ref.is_none()
                }
                VerificationMethod::SourceCredential | VerificationMethod::ApiClientCredential => {
                    issuer.is_some()
                        && subject.is_some()
                        && session.is_none()
                        && credential_ref.is_some()
                }
                VerificationMethod::DeviceOwnerAuthentication => {
                    issuer.as_deref() == Some(DEVICE_OWNER_AUTHENTICATION_ISSUER)
                        && subject.is_none()
                        && session.is_none()
                        && credential_ref.is_some()
                }
            },
        };
        if !method_fields_valid {
            return Err(IdentityValidationError::InvalidVerification);
        }
        validate_algorithms(method, status, &algorithms, rule)?;
        Ok(Self {
            method,
            status,
            issuer,
            subject,
            session,
            credential_ref,
            strength,
            verified_at,
            algorithms,
        })
    }
    pub fn method(&self) -> VerificationMethod {
        self.method
    }
    pub fn status(&self) -> VerificationStatus {
        self.status
    }
    pub fn issuer(&self) -> Option<&str> {
        self.issuer.as_deref()
    }
    pub fn subject(&self) -> Option<&str> {
        self.subject.as_deref()
    }
    pub fn session(&self) -> Option<&str> {
        self.session.as_deref()
    }
    pub fn credential_ref(&self) -> Option<&CredentialRef> {
        self.credential_ref.as_ref()
    }
    pub fn strength(&self) -> &VerificationStrength {
        &self.strength
    }
    pub fn verified_at(&self) -> i64 {
        self.verified_at
    }
    /// The proof algorithms, human-facing proof first. Empty on a record that
    /// predates the field, which trust code must read as classical.
    pub fn algorithms(&self) -> &[ProofAlgorithm] {
        &self.algorithms
    }
}
impl TryFrom<VerificationRecordWire> for VerificationRecord {
    type Error = IdentityValidationError;
    fn try_from(v: VerificationRecordWire) -> Result<Self, Self::Error> {
        Self::validated(
            v.method,
            v.status,
            v.issuer,
            v.subject,
            v.session,
            v.credential_ref,
            v.strength,
            v.verified_at,
            v.algorithms,
            AlgorithmsRule::Decoded,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "AppearanceEvidenceWire")]
pub struct AppearanceEvidence {
    pub transport: AppearanceTransport,
    pub address: Address,
    pub verification: VerificationRecord,
    pub at: i64,
    pub sequence: Option<DurableSequence>,
}
impl AppearanceEvidence {
    pub fn new(
        transport: AppearanceTransport,
        address: Address,
        verification: VerificationRecord,
        at: i64,
        sequence: Option<DurableSequence>,
    ) -> Result<Self, IdentityValidationError> {
        address.validate()?;
        if at < 0 {
            return Err(IdentityValidationError::NegativeTimestamp { field: "at" });
        }
        Ok(Self {
            transport,
            address,
            verification,
            at,
            sequence,
        })
    }
    pub fn validate(&self) -> Result<(), IdentityValidationError> {
        self.address.validate()?;
        if self.at < 0 {
            Err(IdentityValidationError::NegativeTimestamp { field: "at" })
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "DelegationHopWire")]
pub struct DelegationHop {
    pub acting: PrincipalRef,
    pub represented: PrincipalRef,
    pub evidence: AppearanceEvidence,
    pub asserted_by: PrincipalRef,
    pub asserted_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, try_from = "AppearanceSnapshotWire")]
pub struct AppearanceSnapshot {
    principal: PrincipalRef,
    #[serde(flatten)]
    evidence: AppearanceEvidence,
    delegation: Vec<DelegationHop>,
    terminal_represented: Option<PrincipalRef>,
}
#[derive(Deserialize)]
struct AppearanceSnapshotWire {
    principal: PrincipalRef,
    #[serde(flatten)]
    evidence: AppearanceEvidence,
    #[serde(default)]
    delegation: Vec<DelegationHop>,
    terminal_represented: Option<PrincipalRef>,
}

impl AppearanceSnapshot {
    pub fn new(
        principal: PrincipalRef,
        evidence: AppearanceEvidence,
        delegation: Vec<DelegationHop>,
        terminal_represented: Option<PrincipalRef>,
    ) -> Result<Self, IdentityValidationError> {
        let value = Self {
            principal,
            evidence,
            delegation,
            terminal_represented,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn principal(&self) -> &PrincipalRef {
        &self.principal
    }
    pub fn evidence(&self) -> &AppearanceEvidence {
        &self.evidence
    }
    pub fn delegation(&self) -> &[DelegationHop] {
        &self.delegation
    }
    pub fn terminal_represented(&self) -> Option<&PrincipalRef> {
        self.terminal_represented.as_ref()
    }
    pub fn validate(&self) -> Result<(), IdentityValidationError> {
        self.principal
            .validate_at(PrincipalPosition::AppearancePrincipal)?;
        self.evidence.validate()?;
        validate_delegation_chain(
            &self.principal,
            &self.delegation,
            self.terminal_represented.as_ref(),
        )
    }
}
impl TryFrom<AppearanceSnapshotWire> for AppearanceSnapshot {
    type Error = IdentityValidationError;
    fn try_from(v: AppearanceSnapshotWire) -> Result<Self, Self::Error> {
        Self::new(
            v.principal,
            v.evidence,
            v.delegation,
            v.terminal_represented,
        )
    }
}

pub fn validate_delegation_chain(
    principal: &PrincipalRef,
    hops: &[DelegationHop],
    terminal: Option<&PrincipalRef>,
) -> Result<(), IdentityValidationError> {
    if hops.len() > MAX_DELEGATION_HOPS {
        return Err(IdentityValidationError::DelegationTooDeep);
    }
    if hops.is_empty() {
        return if terminal.is_none() {
            Ok(())
        } else {
            Err(IdentityValidationError::InvalidDelegationTerminal)
        };
    }
    if hops.first().map(|h| &h.acting) != Some(principal)
        || terminal != hops.last().map(|h| &h.represented)
    {
        return Err(IdentityValidationError::InvalidDelegationTerminal);
    }
    let mut seen = HashSet::new();
    seen.insert(principal);
    for (index, hop) in hops.iter().enumerate() {
        hop.acting
            .validate_at(PrincipalPosition::DelegationActing)?;
        let represented_position = if index + 1 == hops.len() {
            PrincipalPosition::DelegationTerminal
        } else {
            PrincipalPosition::DelegationRepresented
        };
        hop.represented.validate_at(represented_position)?;
        hop.asserted_by
            .validate_at(PrincipalPosition::DelegationAsserting)?;
        hop.evidence.validate()?;
        if hop.asserted_at < 0 {
            return Err(IdentityValidationError::NegativeTimestamp {
                field: "asserted_at",
            });
        }
        if index > 0 && hops[index - 1].represented != hop.acting {
            return Err(IdentityValidationError::DelegationDiscontinuous);
        }
        if !seen.insert(&hop.represented) {
            return Err(IdentityValidationError::DelegationCycle);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn node(run: Option<&str>) -> PrincipalRef {
        PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: run.map(str::to_owned),
        }
    }
    fn human(id: &str) -> PrincipalRef {
        PrincipalRef::Human {
            issuer: "https://issuer.example".into(),
            subject: id.into(),
            organization: Some("org".into()),
        }
    }
    fn verification() -> VerificationRecord {
        VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some("session-1".into()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            10,
            Vec::new(),
        )
        .unwrap()
    }
    fn evidence() -> AppearanceEvidence {
        AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource {
                node: "cairn://p/demo/1/1/builder".into(),
            },
            verification(),
            11,
            Some(DurableSequence::new("event", 2).unwrap()),
        )
        .unwrap()
    }
    fn hop(acting: PrincipalRef, represented: PrincipalRef) -> DelegationHop {
        DelegationHop {
            acting,
            represented,
            evidence: evidence(),
            asserted_by: node(Some("assert-run")),
            asserted_at: 12,
        }
    }

    #[test]
    fn principal_variants_round_trip() {
        for value in [
            human("u"),
            node(Some("r")),
            PrincipalRef::Machine {
                device_id: "d".into(),
            },
            PrincipalRef::External {
                provider: "mail".into(),
                namespace: "tenant".into(),
                id: "x".into(),
            },
        ] {
            assert_eq!(
                serde_json::from_str::<PrincipalRef>(&serde_json::to_string(&value).unwrap())
                    .unwrap(),
                value
            );
        }
    }
    #[test]
    fn addresses_round_trip() {
        for value in [
            Address::Channel {
                provider: "imessage".into(),
                conversation: "c".into(),
                sender: "s".into(),
                observed_alias: Some("a".into()),
            },
            Address::Companion {
                service: "approvals.cairn.computer".into(),
                installation_id: "installation-1".into(),
                app_instance_id: "app-instance-1".into(),
            },
            Address::Desktop {
                device_id: "d".into(),
            },
            Address::Resource {
                node: "cairn://p/demo/1/1/builder".into(),
            },
            Address::Invoke {
                origin: Some("loopback".into()),
            },
            Address::Ingress {
                source_id: "src_0123456789abcdefghijkl".into(),
            },
            Address::ServedApi {
                service: "models".into(),
            },
            Address::None,
        ] {
            let decoded: Address =
                serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
            assert_eq!(decoded, value);
            decoded.validate().unwrap();
        }
    }

    /// A served-API client's appearance: the External principal, through the
    /// models API, verified by its own credential with an opaque record ref.
    #[test]
    fn a_served_api_client_appearance_validates_and_its_ref_never_holds_a_hash() {
        let verification = VerificationRecord::new(
            VerificationMethod::ApiClientCredential,
            VerificationStatus::Verified,
            Some("cairn-api".into()),
            Some("cli_0123456789abcdef".into()),
            None,
            Some(CredentialRef::new("served-api-client:cli_0123456789abcdef").unwrap()),
            VerificationStrength::new("client-key").unwrap(),
            10,
            Vec::new(),
        )
        .unwrap();
        let snapshot = AppearanceSnapshot::new(
            PrincipalRef::External {
                provider: "cairn-api".into(),
                namespace: "default".into(),
                id: "cli_0123456789abcdef".into(),
            },
            AppearanceEvidence::new(
                AppearanceTransport::ServedApi,
                Address::ServedApi {
                    service: "models".into(),
                },
                verification,
                11,
                None,
            )
            .unwrap(),
            Vec::new(),
            None,
        )
        .unwrap();
        let decoded: AppearanceSnapshot =
            serde_json::from_str(&serde_json::to_string(&snapshot).unwrap()).unwrap();
        assert_eq!(decoded, snapshot);
        // A session is not part of a client-key verification.
        assert!(VerificationRecord::new(
            VerificationMethod::ApiClientCredential,
            VerificationStatus::Verified,
            Some("cairn-api".into()),
            Some("cli_0123456789abcdef".into()),
            Some("session".into()),
            Some(CredentialRef::new("served-api-client:cli_0123456789abcdef").unwrap()),
            VerificationStrength::new("client-key").unwrap(),
            10,
            Vec::new(),
        )
        .is_err());
    }

    #[test]
    fn closed_enums_round_trip_and_reject_unknown_values() {
        assert_eq!(
            serde_json::to_string(&AppearanceTransport::CompanionApp).unwrap(),
            "\"companion_app\""
        );
        assert_eq!(
            serde_json::to_string(&VerificationMethod::SecureEnclaveUserPresence).unwrap(),
            "\"secure_enclave_user_presence\""
        );
        assert_eq!(
            serde_json::to_string(&AppearanceTransport::Ingress).unwrap(),
            "\"ingress\""
        );
        assert_eq!(
            serde_json::to_string(&AppearanceTransport::ServedApi).unwrap(),
            "\"served_api\""
        );
        assert_eq!(
            serde_json::to_string(&VerificationMethod::ApiClientCredential).unwrap(),
            "\"api_client_credential\""
        );
        assert_eq!(
            serde_json::to_string(&VerificationMethod::DeviceOwnerAuthentication).unwrap(),
            "\"device_owner_authentication\""
        );
    }

    #[test]
    fn none_status_is_independent_of_verification_method() {
        for method in [
            VerificationMethod::JwtOperator,
            VerificationMethod::DesktopCredential,
            VerificationMethod::SecureEnclaveUserPresence,
            VerificationMethod::ChannelAllowlist,
            VerificationMethod::NodeSession,
            VerificationMethod::DeviceOwnerAuthentication,
        ] {
            VerificationRecord::new(
                method,
                VerificationStatus::None,
                None,
                None,
                None,
                None,
                VerificationStrength::new("none").unwrap(),
                1,
                Vec::new(),
            )
            .unwrap();
        }
    }

    /// A device-owner record keeps the desktop operator credential it rode on
    /// and names the LocalAuthentication scheme; it claims no subject.
    #[test]
    fn a_device_owner_authentication_record_names_its_scheme_and_carrying_credential() {
        let record = |issuer: Option<&str>, subject: Option<&str>, credential: Option<&str>| {
            VerificationRecord::new(
                VerificationMethod::DeviceOwnerAuthentication,
                VerificationStatus::Verified,
                issuer.map(str::to_string),
                subject.map(str::to_string),
                None,
                credential.map(|value| CredentialRef::new(value).unwrap()),
                VerificationStrength::new("device_owner_authentication").unwrap(),
                10,
                Vec::new(),
            )
        };
        let valid = record(
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER),
            None,
            Some("desktop_operator_credential"),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<VerificationRecord>(&serde_json::to_string(&valid).unwrap())
                .unwrap(),
            valid
        );
        assert!(record(
            Some("windows_hello"),
            None,
            Some("desktop_operator_credential")
        )
        .is_err());
        assert!(record(None, None, Some("desktop_operator_credential")).is_err());
        assert!(record(
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER),
            Some("mitch"),
            Some("desktop_operator_credential")
        )
        .is_err());
        assert!(record(Some(DEVICE_OWNER_AUTHENTICATION_ISSUER), None, None).is_err());
    }

    #[test]
    fn sequence_validates_and_round_trips() {
        let v = DurableSequence::new("message", 0).unwrap();
        assert_eq!(
            serde_json::from_str::<DurableSequence>(&serde_json::to_string(&v).unwrap()).unwrap(),
            v
        );
        assert!(DurableSequence::new(" ", -1).is_err());
        assert!(
            serde_json::from_value::<DurableSequence>(json!({"seq_kind":"x","seq":-1})).is_err()
        );
    }
    #[test]
    fn positions_require_run_anchored_agents_except_durable_or_terminal() {
        let v = node(None);
        assert!(v.validate_at(PrincipalPosition::DurableSubject).is_ok());
        assert!(v.validate_at(PrincipalPosition::DelegationTerminal).is_ok());
        for p in [
            PrincipalPosition::DecisionActor,
            PrincipalPosition::AppearancePrincipal,
            PrincipalPosition::DelegationActing,
            PrincipalPosition::DelegationRepresented,
            PrincipalPosition::DelegationAsserting,
        ] {
            assert!(matches!(
                v.validate_at(p),
                Err(IdentityValidationError::RunIdRequired { .. })
            ));
        }
    }
    #[test]
    fn agent_home_uses_the_closed_canonical_resource_family() {
        for home in [
            "cairn://p/demo/1/1/builder",
            "cairn://p/demo/1/1/builder/task/explore",
            "cairn://p/demo/general",
            "cairn://p/demo/general/task/explore",
        ] {
            assert!(
                PrincipalRef::Agent {
                    node: home.into(),
                    run_id: Some("r".into()),
                }
                .validate_at(PrincipalPosition::AppearancePrincipal)
                .is_ok(),
                "{home}"
            );
            assert!(Address::Resource { node: home.into() }.validate().is_ok());
        }
        for not_home in [
            "cairn://p/demo/1/1/builder/chat",
            "cairn://p/demo/general/chat",
            "cairn://p/demo/1",
            "not-a-uri",
        ] {
            assert!(
                PrincipalRef::Agent {
                    node: not_home.into(),
                    run_id: Some("r".into()),
                }
                .validate_at(PrincipalPosition::AppearancePrincipal)
                .is_err(),
                "{not_home}"
            );
            assert!(Address::Resource {
                node: not_home.into()
            }
            .validate()
            .is_err());
        }
    }
    #[test]
    fn source_credential_needs_issuer_subject_and_a_safe_credential_ref() {
        let strength = || VerificationStrength::new("hmac_signature").unwrap();
        let verified = |credential_ref: Option<CredentialRef>, session: Option<String>| {
            VerificationRecord::new(
                VerificationMethod::SourceCredential,
                VerificationStatus::Verified,
                Some("cairn-hmac".into()),
                Some("src_hook".into()),
                session,
                credential_ref,
                strength(),
                1,
                Vec::new(),
            )
        };
        verified(
            Some(CredentialRef::new("ingress-endpoint:src_hook").unwrap()),
            None,
        )
        .unwrap();
        assert_eq!(
            verified(None, None).unwrap_err(),
            IdentityValidationError::InvalidVerification
        );
        assert_eq!(
            verified(
                Some(CredentialRef::new("ingress-endpoint:src_hook").unwrap()),
                Some("session".into())
            )
            .unwrap_err(),
            IdentityValidationError::InvalidVerification
        );
    }

    #[test]
    fn credential_refs_reject_secrets_and_oracles() {
        assert!(CredentialRef::new("desktop-key-slot-2").is_ok());
        for bad in [
            " ",
            "token=abc",
            "sha256:abcd",
            "0123456789abcdef0123456789abcdef",
        ] {
            assert!(CredentialRef::new(bad).is_err(), "{bad}");
        }
        assert!(serde_json::from_str::<CredentialRef>("\"token:abc\"").is_err());
    }

    #[test]
    fn credential_refs_admit_a_whole_segment_record_id_and_nothing_wider() {
        let hex = "33c0dabe7ef94071a321966b3819b3e5";
        for good in [
            format!("companion-enrollment/cae_{hex}"),
            format!("served-api-client:cli_{hex}"),
            format!("ab_{hex}"),
            format!("abcdefgh_{hex}"),
        ] {
            assert!(CredentialRef::new(&good).is_ok(), "{good}");
        }
        for bad in [
            format!("served-api-client:{}", "ab".repeat(32)),
            format!("cae_{hex}0"),
            format!("cae_{}", hex.to_ascii_uppercase()),
            format!("CAE_{hex}"),
            format!("c_{hex}"),
            format!("abcdefghi_{hex}"),
            format!("companion-enrollment/cae_{hex}/{}", "ab".repeat(16)),
        ] {
            assert_eq!(
                CredentialRef::new(&bad).unwrap_err(),
                IdentityValidationError::UnsafeCredentialRef,
                "{bad}"
            );
        }
    }
    #[test]
    fn verification_enforces_method_fields_and_deserialization() {
        let jwt = VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            Some("iss".into()),
            Some("sub".into()),
            None,
            None,
            VerificationStrength::new("mfa").unwrap(),
            1,
            vec![ProofAlgorithm::Ed25519],
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<VerificationRecord>(&serde_json::to_string(&jwt).unwrap())
                .unwrap(),
            jwt
        );
        assert!(VerificationRecord::new(
            VerificationMethod::JwtOperator,
            VerificationStatus::Verified,
            None,
            None,
            None,
            None,
            VerificationStrength::new("x").unwrap(),
            1,
            vec![ProofAlgorithm::Ed25519]
        )
        .is_err());
        assert!(serde_json::from_value::<VerificationRecord>(json!({"method":"desktop_credential","status":"verified","issuer":null,"subject":null,"session":null,"credential_ref":"token:abc","strength":"device","verified_at":1})).is_err());

        let user_presence = VerificationRecord::new(
            VerificationMethod::SecureEnclaveUserPresence,
            VerificationStatus::Verified,
            Some("approvals.cairn.computer".into()),
            Some("enrollment-1".into()),
            Some("ceremony-1".into()),
            Some(CredentialRef::new("approval-key-1").unwrap()),
            VerificationStrength::new("service-verified-phone-approval").unwrap(),
            1,
            vec![ProofAlgorithm::P256EcdsaSha256, ProofAlgorithm::Ed25519],
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<VerificationRecord>(
                &serde_json::to_string(&user_presence).unwrap()
            )
            .unwrap(),
            user_presence
        );
        for missing_field in ["issuer", "subject", "session", "credential_ref"] {
            let mut value = serde_json::to_value(&user_presence).unwrap();
            value[missing_field] = serde_json::Value::Null;
            assert!(
                serde_json::from_value::<VerificationRecord>(value).is_err(),
                "accepted companion verification without {missing_field}"
            );
        }
    }
    #[test]
    fn proof_algorithms_are_stated_when_written_and_empty_only_on_legacy_records() {
        let jwt = |algorithms: Vec<ProofAlgorithm>| {
            VerificationRecord::new(
                VerificationMethod::JwtOperator,
                VerificationStatus::Verified,
                Some("iss".into()),
                Some("sub".into()),
                None,
                None,
                VerificationStrength::new("signed_jwt").unwrap(),
                1,
                algorithms,
            )
        };
        let written = jwt(vec![ProofAlgorithm::MlDsa65Ed25519]).unwrap();
        let encoded = serde_json::to_value(&written).unwrap();
        assert_eq!(encoded["algorithms"], json!(["ml_dsa_65_ed25519"]));
        assert_eq!(
            serde_json::from_value::<VerificationRecord>(encoded).unwrap(),
            written
        );
        assert_eq!(
            jwt(Vec::new()).unwrap_err(),
            IdentityValidationError::InvalidProofAlgorithms
        );
        assert_eq!(
            jwt(vec![ProofAlgorithm::Ed25519, ProofAlgorithm::Ed25519]).unwrap_err(),
            IdentityValidationError::InvalidProofAlgorithms
        );

        // A record stored before the field existed decodes with no algorithms.
        let legacy: VerificationRecord = serde_json::from_value(json!({"method":"jwt_operator","status":"verified","issuer":"iss","subject":"sub","session":null,"credential_ref":null,"strength":"signed_jwt","verified_at":1})).unwrap();
        assert!(legacy.algorithms().is_empty());
        let legacy_phone: VerificationRecord = serde_json::from_value(json!({"method":"secure_enclave_user_presence","status":"verified","issuer":"iss","subject":"sub","session":"ceremony-1","credential_ref":"companion-enrollment/e-1","strength":"service-verified-phone-approval","verified_at":1})).unwrap();
        assert!(legacy_phone.algorithms().is_empty());
        // Stating it now is held to the rule for a written record.
        assert!(legacy_phone.clone().with_algorithms(Vec::new()).is_err());
        let stated = legacy_phone
            .with_algorithms(vec![
                ProofAlgorithm::P256EcdsaSha256,
                ProofAlgorithm::Ed25519,
            ])
            .unwrap();
        assert_eq!(
            serde_json::to_value(&stated).unwrap()["algorithms"],
            json!(["p256_ecdsa_sha256", "ed25519"])
        );

        // No signature stands behind these, so no algorithm may be claimed,
        // whether written or decoded, and an empty list is not serialized.
        let session = |algorithms: Vec<ProofAlgorithm>| {
            VerificationRecord::new(
                VerificationMethod::NodeSession,
                VerificationStatus::Verified,
                None,
                None,
                Some("session-1".into()),
                None,
                VerificationStrength::new("session-bound").unwrap(),
                1,
                algorithms,
            )
        };
        assert!(session(vec![ProofAlgorithm::Ed25519]).is_err());
        assert!(serde_json::to_value(session(Vec::new()).unwrap())
            .unwrap()
            .get("algorithms")
            .is_none());
        assert!(serde_json::from_value::<VerificationRecord>(json!({"method":"node_session","status":"verified","issuer":null,"subject":null,"session":"s","credential_ref":null,"strength":"x","verified_at":1,"algorithms":["ed25519"]})).is_err());
        assert!(serde_json::from_value::<VerificationRecord>(json!({"method":"jwt_operator","status":"none","issuer":null,"subject":null,"session":null,"credential_ref":null,"strength":"none","verified_at":1,"algorithms":["ed25519"]})).is_err());
        assert!(serde_json::from_value::<VerificationRecord>(json!({"method":"jwt_operator","status":"verified","issuer":"iss","subject":"sub","session":null,"credential_ref":null,"strength":"x","verified_at":1,"algorithms":["rsa"]})).is_err());

        for (value, wire) in [
            (ProofAlgorithm::Ed25519, "ed25519"),
            (ProofAlgorithm::P256EcdsaSha256, "p256_ecdsa_sha256"),
            (ProofAlgorithm::MlDsa65, "ml_dsa_65"),
            (ProofAlgorithm::MlDsa65Ed25519, "ml_dsa_65_ed25519"),
            (ProofAlgorithm::MlDsa65P256, "ml_dsa_65_p256"),
        ] {
            assert_eq!(serde_json::to_value(value).unwrap(), wire);
        }
    }

    #[test]
    fn complete_snapshot_round_trips_without_secret_material() {
        let actor = node(Some("r"));
        let terminal = node(None);
        let snapshot = AppearanceSnapshot::new(
            actor.clone(),
            evidence(),
            vec![hop(actor, terminal.clone())],
            Some(terminal),
        )
        .unwrap();
        let encoded = serde_json::to_string(&snapshot).unwrap();
        assert_eq!(
            serde_json::from_str::<AppearanceSnapshot>(&encoded).unwrap(),
            snapshot
        );
    }
    #[test]
    fn delegation_rejects_missing_mismatched_and_unexpected_terminals() {
        let actor = node(Some("r"));
        let terminal = human("terminal");
        let hops = vec![hop(actor.clone(), terminal.clone())];
        assert!(AppearanceSnapshot::new(actor.clone(), evidence(), hops.clone(), None).is_err());
        assert!(AppearanceSnapshot::new(actor, evidence(), hops, Some(human("other"))).is_err());
        assert!(
            AppearanceSnapshot::new(human("plain"), evidence(), vec![], Some(terminal)).is_err()
        );
    }
    #[test]
    fn delegation_rejects_discontinuity_cycles_and_five_hops() {
        let actor = node(Some("r"));
        let a = human("a");
        let b = human("b");
        let broken = vec![hop(actor.clone(), a.clone()), hop(b.clone(), human("end"))];
        assert!(matches!(
            AppearanceSnapshot::new(actor.clone(), evidence(), broken, Some(human("end"))),
            Err(IdentityValidationError::DelegationDiscontinuous)
        ));
        let cyclic = vec![hop(actor.clone(), a.clone()), hop(a.clone(), actor.clone())];
        assert!(matches!(
            AppearanceSnapshot::new(actor.clone(), evidence(), cyclic, Some(actor.clone())),
            Err(IdentityValidationError::DelegationCycle)
        ));
        let mut hops = Vec::new();
        let mut current = actor.clone();
        for i in 0..5 {
            let next = human(&format!("h{i}"));
            hops.push(hop(current, next.clone()));
            current = next;
        }
        assert!(matches!(
            AppearanceSnapshot::new(actor, evidence(), hops, Some(current)),
            Err(IdentityValidationError::DelegationTooDeep)
        ));
    }
    #[test]
    fn deserialization_revalidates_snapshot_and_timestamps() {
        let value = json!({"principal":{"kind":"agent","node":"cairn://p/demo/1/1/builder","run_id":null},"transport":"resource_patch","address":{"kind":"none"},"verification":{"method":"channel_allowlist","status":"verified","issuer":null,"subject":null,"session":null,"credential_ref":null,"strength":"allowlisted","verified_at":1},"at":1,"sequence":null,"delegation":[],"terminal_represented":null});
        assert!(serde_json::from_value::<AppearanceSnapshot>(value).is_err());
        assert!(AppearanceEvidence::new(
            AppearanceTransport::LocalInvoke,
            Address::None,
            verification(),
            -1,
            None
        )
        .is_err());
        assert!(
            serde_json::from_value::<PrincipalRef>(json!({"kind":"machine","device_id":" "}))
                .is_err()
        );
        assert!(
            serde_json::from_value::<Address>(json!({"kind":"resource","node":"not-a-uri"}))
                .is_err()
        );
        assert!(serde_json::from_value::<AppearanceEvidence>(json!({"transport":"local_invoke","address":{"kind":"none"},"verification":{"method":"channel_allowlist","status":"verified","issuer":null,"subject":null,"session":null,"credential_ref":null,"strength":"allowlisted","verified_at":1},"at":-1,"sequence":null})).is_err());
    }
}

#[cfg(test)]
mod service_home_tests {
    use super::*;

    /// A project service acts under its own home, accepted as a canonical
    /// agent home (identity thread ruling on cairn/5518); its status and log
    /// are resources, not homes.
    #[test]
    fn a_project_service_is_a_canonical_agent_home() {
        assert!(is_canonical_agent_home("cairn://p/cairn/services/echo"));
        assert!(!is_canonical_agent_home(
            "cairn://p/cairn/services/echo/log"
        ));
        assert!(!is_canonical_agent_home("cairn://p/cairn/services"));
        assert!(PrincipalRef::Agent {
            node: "cairn://p/cairn/services/echo".into(),
            run_id: Some("run-1".into()),
        }
        .validate_at(PrincipalPosition::AppearancePrincipal)
        .is_ok());
    }

    /// A thread-owned service is its own Agent home beneath its thread, the
    /// same ruling as for a project service.
    #[test]
    fn a_thread_owned_service_is_a_canonical_agent_home() {
        assert!(is_canonical_agent_home(
            "cairn://p/cairn/spanish/services/tutor"
        ));
        assert!(!is_canonical_agent_home(
            "cairn://p/cairn/spanish/services/tutor/status"
        ));
        assert!(!is_canonical_agent_home("cairn://p/cairn/spanish/services"));
        assert!(PrincipalRef::Agent {
            node: "cairn://p/cairn/spanish/services/tutor".into(),
            run_id: Some("run-1".into()),
        }
        .validate_at(PrincipalPosition::AppearancePrincipal)
        .is_ok());
    }

    /// A child thread (tenet 1510), its tasks and its services are agent homes
    /// as a top-level thread's are; nothing deeper is.
    #[test]
    fn a_child_thread_is_a_canonical_agent_home() {
        for home in [
            "cairn://p/cairn/execution/latency",
            "cairn://p/cairn/execution/latency/task/explore",
            "cairn://p/cairn/execution/latency/services/probe",
        ] {
            assert!(is_canonical_agent_home(home), "{home}");
        }
        for not_home in [
            "cairn://p/cairn/execution/latency/db",
            "cairn://p/cairn/execution/latency/grandchild",
        ] {
            assert!(!is_canonical_agent_home(not_home), "{not_home}");
        }
    }
}
