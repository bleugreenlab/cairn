pub mod display;

use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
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
    #[error("verification signed digest is malformed or inconsistent with its method or status")]
    InvalidSignedDigest,
    #[error("verification key backing is inconsistent with its method or status")]
    InvalidKeyBacking,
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
    Device {
        enrollment_id: String,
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
            AddressWire::Device { enrollment_id } => Self::Device { enrollment_id },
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

// WHY: equality and hashing read an agent's node as a home, so a principal stored under
// a thread's flat address equals the same thread now. The stored bytes never change.
#[derive(Debug, Clone, Serialize, Deserialize)]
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

pub fn is_service_principal(node: &str) -> bool {
    service_principal_ids(node).is_some()
}

pub fn service_principal_ids(node: &str) -> Option<(&str, &str)> {
    let (thread, service) = node
        .strip_prefix("cairn://service-principals/")?
        .split_once('/')?;
    [thread, service]
        .iter()
        .all(|id| uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == *id))
        .then_some((thread, service))
}

type PrincipalKey<'a> = (u8, Cow<'a, str>, Option<&'a str>, Option<&'a str>);

impl PartialEq for PrincipalRef {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for PrincipalRef {}

impl Hash for PrincipalRef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key().hash(state);
    }
}

impl PrincipalRef {
    fn key(&self) -> PrincipalKey<'_> {
        match self {
            Self::Human {
                issuer,
                subject,
                organization,
            } => (
                0,
                issuer.as_str().into(),
                Some(subject),
                organization.as_deref(),
            ),
            Self::Agent { node, run_id } => (
                1,
                cairn_uri::canonical_home(node).into(),
                run_id.as_deref(),
                None,
            ),
            Self::Machine { device_id } => (2, device_id.as_str().into(), None, None),
            Self::External {
                provider,
                namespace,
                id,
            } => (3, provider.as_str().into(), Some(namespace), Some(id)),
        }
    }

    // WHY: a lookup by serialized principal must also find rows written under the flat
    // spelling, whose bytes are provenance and stay as they were.
    pub fn stored_spellings(&self) -> serde_json::Result<[String; 2]> {
        let Self::Agent { node, run_id } = self else {
            let only = serde_json::to_string(self)?;
            return Ok([only.clone(), only]);
        };
        let [canonical, flat] = cairn_uri::home_spellings(node).map(|node| {
            serde_json::to_string(&Self::Agent {
                node,
                run_id: run_id.clone(),
            })
        });
        Ok([canonical?, flat?])
    }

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
                if !cairn_uri::is_agent_home(node) && !is_service_principal(node) {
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
    RemoteClient,
    Ingress,
    ServedApi,
    StandingServiceRelay,
    HostRoot,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    Device {
        enrollment_id: String,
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

type AddressKey<'a> = (
    u8,
    Cow<'a, str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
);

impl PartialEq for Address {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Address {}

impl Address {
    fn key(&self) -> AddressKey<'_> {
        match self {
            Self::Channel {
                provider,
                conversation,
                sender,
                observed_alias,
            } => (
                0,
                provider.as_str().into(),
                Some(conversation),
                Some(sender),
                observed_alias.as_deref(),
            ),
            Self::Companion {
                service,
                installation_id,
                app_instance_id,
            } => (
                1,
                service.as_str().into(),
                Some(installation_id),
                Some(app_instance_id),
                None,
            ),
            Self::Desktop { device_id } => (2, device_id.as_str().into(), None, None, None),
            Self::Device { enrollment_id } => (3, enrollment_id.as_str().into(), None, None, None),
            Self::Resource { node } => {
                (4, cairn_uri::canonical_home(node).into(), None, None, None)
            }
            Self::Invoke { origin } => (5, "".into(), origin.as_deref(), None, None),
            Self::Ingress { source_id } => (6, source_id.as_str().into(), None, None, None),
            Self::ServedApi { service } => (7, service.as_str().into(), None, None, None),
            Self::None => (8, "".into(), None, None, None),
        }
    }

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
            Self::Device { enrollment_id } => metadata(enrollment_id, "enrollment_id")?,
            Self::Resource { node } => {
                metadata(node, "node")?;
                if !cairn_uri::is_agent_home(node) {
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

pub const DEVICE_OWNER_AUTHENTICATION_ISSUER: &str = "macos_local_authentication";

pub const FIDO2_SECURITY_KEY_ISSUER: &str = "native_ctap2_security_key";

pub const SECURITY_KEY_USER_PRESENCE_STRENGTH: &str = "security_key_user_presence";

// WHY: The rest of the reference is the registry's record id, never the FIDO
// credential id: for a non-resident credential that id is the authenticator-wrapped
// private key.
pub const SECURITY_KEY_CREDENTIAL_REF_PREFIX: &str = "security-key:";

const SECURITY_KEY_RECORD_PREFIX: &str = "sk";

pub const MAC_KEY_ISSUER: &str = "macos_secure_enclave";

pub const MAC_KEY_STRENGTH: &str = "mac_secure_enclave_user_presence";

pub const MAC_KEY_CREDENTIAL_REF_PREFIX: &str = "mac-key:";

const MAC_KEY_RECORD_PREFIX: &str = "mk";

// WHY: root on the orchestrator's machine, read from the kernel. It has no verification level, so it
// satisfies no operator floor: it can recover access and approve nothing.
pub const HOST_ROOT_ISSUER: &str = "linux_peer_credentials";

pub const HOST_ROOT_SUBJECT: &str = "uid:0";

pub const REMOTE_CLIENT_ISSUER: &str = "cairn-remote-gui";

pub const DEVICE_HOLDER_PROOF_STRENGTH: &str = "device_holder_proof";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyBacking {
    #[default]
    OsBacked,
    PrivateFile,
}

impl KeyBacking {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OsBacked => "os_backed",
            Self::PrivateFile => "private_file",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "os_backed" => Some(Self::OsBacked),
            "private_file" => Some(Self::PrivateFile),
            _ => None,
        }
    }
}

// WHY: Evidence about the credential, never authority. `permitted` is what the
// operator's signed enrollment allowed; `asserted` is the device's own claim,
// which the runner cannot verify. Admission reads the enrollment rows in
// cairn-core-base's remote_client at redeem and rotation, never this record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyBackingEvidence {
    permitted: KeyBacking,
    asserted: KeyBacking,
}

impl KeyBackingEvidence {
    pub const fn new(permitted: KeyBacking, asserted: KeyBacking) -> Self {
        Self {
            permitted,
            asserted,
        }
    }
    pub const fn permitted(self) -> KeyBacking {
        self.permitted
    }
    pub const fn asserted(self) -> KeyBacking {
        self.asserted
    }

    fn from_packed_strength(strength: &str) -> Option<Self> {
        let rest = strength
            .strip_prefix(DEVICE_HOLDER_PROOF_STRENGTH)?
            .strip_prefix("; key_backing permitted=")?;
        let (permitted, asserted) = rest.split_once(" asserted=")?;
        Some(Self::new(
            KeyBacking::parse(permitted)?,
            KeyBacking::parse(asserted)?,
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationMethod {
    JwtOperator,
    DesktopCredential,
    EnrolledDeviceCredential,
    SecureEnclaveUserPresence,
    ChannelAllowlist,
    NodeSession,
    SourceCredential,
    ApiClientCredential,
    DeviceOwnerAuthentication,
    Fido2SecurityKeyUserPresence,
    MacSecureEnclaveUserPresence,
    HostRoot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationLevel {
    OperatorCredential,
    LocalUserVerification,
    ProvablyHuman,
}

impl VerificationLevel {
    pub fn satisfies(self, floor: Self) -> bool {
        self >= floor
    }
}

// WHY: The 5 seconds ahead tolerate a desktop clock that runs ahead of the runner's.
pub fn local_verification_is_fresh(verified_at_ms: i64, now_ms: i64) -> bool {
    let age_ms = now_ms.saturating_sub(verified_at_ms);
    verified_at_ms >= 0 && (-5_000..=60_000).contains(&age_ms)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserVerification {
    None,
    PresenceOnly,
    Verified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MethodProperties {
    pub per_act: bool,
    pub runner_verifies_signature: bool,
    pub independent_display: bool,
    pub user_verification: UserVerification,
    pub post_quantum: bool,
    pub binds_enrolled_human: bool,
}

impl VerificationMethod {
    pub fn properties(self) -> Option<MethodProperties> {
        let mut properties = MethodProperties {
            per_act: false,
            runner_verifies_signature: false,
            independent_display: false,
            user_verification: UserVerification::None,
            post_quantum: false,
            binds_enrolled_human: false,
        };
        match self {
            Self::JwtOperator | Self::DesktopCredential => {}
            Self::EnrolledDeviceCredential => properties.runner_verifies_signature = true,
            Self::DeviceOwnerAuthentication => {
                properties.per_act = true;
                properties.user_verification = UserVerification::Verified;
            }
            Self::Fido2SecurityKeyUserPresence => {
                properties.per_act = true;
                properties.runner_verifies_signature = true;
                properties.user_verification = UserVerification::PresenceOnly;
            }
            // WHY: independent_display stays false: the host draws the prompt's text,
            // and any process running as this user can raise the same prompt with
            // other text.
            Self::MacSecureEnclaveUserPresence => {
                properties.per_act = true;
                properties.runner_verifies_signature = true;
                properties.user_verification = UserVerification::Verified;
            }
            Self::SecureEnclaveUserPresence => {
                properties.per_act = true;
                properties.runner_verifies_signature = true;
                properties.independent_display = true;
                properties.user_verification = UserVerification::Verified;
                properties.binds_enrolled_human = true;
            }
            Self::ChannelAllowlist
            | Self::NodeSession
            | Self::SourceCredential
            | Self::ApiClientCredential
            | Self::HostRoot => return None,
        }
        Some(properties)
    }

    pub fn level(self) -> Option<VerificationLevel> {
        let properties = self.properties()?;
        Some(if !properties.per_act {
            VerificationLevel::OperatorCredential
        } else if properties.runner_verifies_signature
            && properties.independent_display
            && properties.user_verification == UserVerification::Verified
            && properties.binds_enrolled_human
        {
            VerificationLevel::ProvablyHuman
        } else {
            VerificationLevel::LocalUserVerification
        })
    }
}

// WHY: Every wire name is explicit because serde's snake_case would write
// MlDsa65Ed25519 as `ml_dsa65_ed25519`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProofAlgorithm {
    #[serde(rename = "ed25519")]
    Ed25519,
    #[serde(rename = "p256_ecdsa_sha256")]
    P256EcdsaSha256,
    #[serde(rename = "ml_dsa_65")]
    MlDsa65,
    #[serde(rename = "ml_dsa_65_ed25519")]
    MlDsa65Ed25519,
    #[serde(rename = "ml_dsa_65_p256")]
    MlDsa65P256,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStatus {
    Verified,
    None,
}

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
    pub fn is_security_key(&self) -> bool {
        self.names_record(
            SECURITY_KEY_CREDENTIAL_REF_PREFIX,
            SECURITY_KEY_RECORD_PREFIX,
        )
    }
    pub fn is_mac_key(&self) -> bool {
        self.names_record(MAC_KEY_CREDENTIAL_REF_PREFIX, MAC_KEY_RECORD_PREFIX)
    }
    fn names_record(&self, label: &str, record_prefix: &str) -> bool {
        self.0.strip_prefix(label).is_some_and(|id| {
            is_record_id_segment(id)
                && id.split_once('_').map(|(prefix, _)| prefix) == Some(record_prefix)
        })
    }
}

// WHY: This exempts a segment from the long-hex refusal, so only a whole labelled
// segment qualifies: its hex is a random row key, while any other long run may be
// secret or digest material.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretActPurpose {
    Slot,
    Issue,
    Reset,
    ConfigureBackup,
    Restore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "encoding", rename_all = "snake_case", deny_unknown_fields)]
pub enum SignedCoverage {
    OperatorAct {
        act_type: crate::operator_act::OperatorActType,
        version: u32,
    },
    MaterialProjection {
        version: u32,
    },
    SecretAct {
        purpose: SecretActPurpose,
        version: u32,
    },
}

impl SignedCoverage {
    pub fn version(&self) -> u32 {
        match *self {
            Self::MaterialProjection { version }
            | Self::SecretAct { version, .. }
            | Self::OperatorAct { version, .. } => version,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "SignedDigestWire", into = "SignedDigestWire")]
pub struct SignedDigest {
    coverage: SignedCoverage,
    digest_sha256: String,
}
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignedEncodingWire {
    OperatorAct,
    MaterialProjection,
    SecretAct,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedDigestWire {
    encoding: SignedEncodingWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    purpose: Option<SecretActPurpose>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    act_type: Option<crate::operator_act::OperatorActType>,
    version: u32,
    digest_sha256: String,
}
impl SignedDigest {
    pub fn new(
        coverage: SignedCoverage,
        digest: [u8; 32],
    ) -> Result<Self, IdentityValidationError> {
        Self::validated(coverage, hex::encode(digest))
    }
    fn validated(
        coverage: SignedCoverage,
        digest_sha256: String,
    ) -> Result<Self, IdentityValidationError> {
        if coverage.version() == 0
            || digest_sha256.len() != 64
            || !digest_sha256
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(IdentityValidationError::InvalidSignedDigest);
        }
        Ok(Self {
            coverage,
            digest_sha256,
        })
    }
    pub fn coverage(&self) -> &SignedCoverage {
        &self.coverage
    }
    pub fn digest_sha256(&self) -> &str {
        &self.digest_sha256
    }
}
impl TryFrom<SignedDigestWire> for SignedDigest {
    type Error = IdentityValidationError;
    fn try_from(v: SignedDigestWire) -> Result<Self, Self::Error> {
        let coverage = match (v.encoding, v.purpose, v.act_type) {
            (SignedEncodingWire::OperatorAct, None, Some(act_type)) => {
                SignedCoverage::OperatorAct {
                    act_type,
                    version: v.version,
                }
            }
            (SignedEncodingWire::MaterialProjection, None, None) => {
                SignedCoverage::MaterialProjection { version: v.version }
            }
            (SignedEncodingWire::SecretAct, Some(purpose), None) => SignedCoverage::SecretAct {
                purpose,
                version: v.version,
            },
            _ => return Err(IdentityValidationError::InvalidSignedDigest),
        };
        Self::validated(coverage, v.digest_sha256)
    }
}
impl From<SignedDigest> for SignedDigestWire {
    fn from(v: SignedDigest) -> Self {
        let (encoding, purpose, act_type) = match v.coverage {
            SignedCoverage::OperatorAct { act_type, .. } => {
                (SignedEncodingWire::OperatorAct, None, Some(act_type))
            }
            SignedCoverage::MaterialProjection { .. } => {
                (SignedEncodingWire::MaterialProjection, None, None)
            }
            SignedCoverage::SecretAct { purpose, .. } => {
                (SignedEncodingWire::SecretAct, Some(purpose), None)
            }
        };
        Self {
            encoding,
            purpose,
            act_type,
            version: v.coverage.version(),
            digest_sha256: v.digest_sha256,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignedAct<'a> {
    Unsigned,
    Covers(&'a SignedDigest),
    Unrecorded,
}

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    algorithms: Vec<ProofAlgorithm>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    signed: Option<SignedDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_backing: Option<KeyBackingEvidence>,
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
    #[serde(default)]
    signed: Option<SignedDigest>,
    #[serde(default)]
    key_backing: Option<KeyBackingEvidence>,
}

// WHY: Records stored before `algorithms` existed keep an empty list forever, so
// decoding admits one. Empty means classical, never post-quantum.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AlgorithmsRule {
    Written,
    Decoded,
}

fn signature_proof_count(method: VerificationMethod) -> Option<usize> {
    match method {
        VerificationMethod::JwtOperator | VerificationMethod::EnrolledDeviceCredential => Some(1),
        VerificationMethod::SecureEnclaveUserPresence => Some(2),
        VerificationMethod::Fido2SecurityKeyUserPresence => Some(1),
        VerificationMethod::MacSecureEnclaveUserPresence => Some(1),
        VerificationMethod::DesktopCredential
        | VerificationMethod::ChannelAllowlist
        | VerificationMethod::NodeSession
        | VerificationMethod::SourceCredential
        | VerificationMethod::ApiClientCredential
        | VerificationMethod::HostRoot
        | VerificationMethod::DeviceOwnerAuthentication => None,
    }
}

fn admits_algorithms(method: VerificationMethod, algorithms: &[ProofAlgorithm]) -> bool {
    match method {
        VerificationMethod::EnrolledDeviceCredential => algorithms
            .iter()
            .all(|a| *a == ProofAlgorithm::P256EcdsaSha256),
        VerificationMethod::Fido2SecurityKeyUserPresence => algorithms
            .iter()
            .all(|a| matches!(a, ProofAlgorithm::P256EcdsaSha256 | ProofAlgorithm::Ed25519)),
        VerificationMethod::MacSecureEnclaveUserPresence => {
            algorithms.iter().all(|a| *a == ProofAlgorithm::MlDsa65P256)
        }
        _ => true,
    }
}

// WHY: Every method added after `algorithms` existed must be listed here; an unlisted
// one may decode with no algorithms.
fn predates_algorithms(method: VerificationMethod) -> bool {
    !matches!(
        method,
        VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence
            | VerificationMethod::EnrolledDeviceCredential
    )
}

fn validate_signed(
    method: VerificationMethod,
    status: VerificationStatus,
    signed: Option<&SignedDigest>,
) -> Result<(), IdentityValidationError> {
    let valid = match (status, method) {
        (
            VerificationStatus::Verified,
            VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence,
        ) => signed.is_some(),
        (VerificationStatus::Verified, VerificationMethod::SecureEnclaveUserPresence) => signed
            .is_none_or(|signed| {
                matches!(signed.coverage(), SignedCoverage::MaterialProjection { .. })
            }),
        _ => signed.is_none(),
    };
    if valid {
        Ok(())
    } else {
        Err(IdentityValidationError::InvalidSignedDigest)
    }
}

fn validate_key_backing(
    method: VerificationMethod,
    status: VerificationStatus,
    key_backing: Option<&KeyBackingEvidence>,
    rule: AlgorithmsRule,
) -> Result<(), IdentityValidationError> {
    let valid = match (status, method) {
        (VerificationStatus::Verified, VerificationMethod::EnrolledDeviceCredential) => {
            key_backing.is_some() || rule == AlgorithmsRule::Decoded
        }
        _ => key_backing.is_none(),
    };
    if valid {
        Ok(())
    } else {
        Err(IdentityValidationError::InvalidKeyBacking)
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
            (algorithms.len() == count && admits_algorithms(method, algorithms))
                || (rule == AlgorithmsRule::Decoded
                    && algorithms.is_empty()
                    && predates_algorithms(method))
        }
    };
    if valid {
        Ok(())
    } else {
        Err(IdentityValidationError::InvalidProofAlgorithms)
    }
}

impl VerificationRecord {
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
            None,
            None,
            AlgorithmsRule::Written,
        )
    }

    pub fn enrolled_device_credential(
        enrollment_id: String,
        generation: String,
        credential_ref: CredentialRef,
        key_backing: KeyBackingEvidence,
        verified_at: i64,
    ) -> Result<Self, IdentityValidationError> {
        Self::validated(
            VerificationMethod::EnrolledDeviceCredential,
            VerificationStatus::Verified,
            Some(REMOTE_CLIENT_ISSUER.to_string()),
            Some(enrollment_id),
            Some(generation),
            Some(credential_ref),
            VerificationStrength::new(DEVICE_HOLDER_PROOF_STRENGTH)?,
            verified_at,
            vec![ProofAlgorithm::P256EcdsaSha256],
            None,
            Some(key_backing),
            AlgorithmsRule::Written,
        )
    }

    pub fn host_root(verified_at: i64) -> Result<Self, IdentityValidationError> {
        Self::new(
            VerificationMethod::HostRoot,
            VerificationStatus::Verified,
            Some(HOST_ROOT_ISSUER.to_string()),
            Some(HOST_ROOT_SUBJECT.to_string()),
            None,
            None,
            VerificationStrength::new("kernel_reported_uid")?,
            verified_at,
            Vec::new(),
        )
    }

    pub fn security_key_user_presence(
        session: String,
        credential_ref: CredentialRef,
        algorithm: ProofAlgorithm,
        signed: SignedDigest,
        verified_at: i64,
    ) -> Result<Self, IdentityValidationError> {
        Self::validated(
            VerificationMethod::Fido2SecurityKeyUserPresence,
            VerificationStatus::Verified,
            Some(FIDO2_SECURITY_KEY_ISSUER.to_string()),
            None,
            Some(session),
            Some(credential_ref),
            VerificationStrength::new(SECURITY_KEY_USER_PRESENCE_STRENGTH)?,
            verified_at,
            vec![algorithm],
            Some(signed),
            None,
            AlgorithmsRule::Written,
        )
    }

    pub fn mac_key_user_presence(
        session: String,
        credential_ref: CredentialRef,
        signed: SignedDigest,
        verified_at: i64,
    ) -> Result<Self, IdentityValidationError> {
        Self::validated(
            VerificationMethod::MacSecureEnclaveUserPresence,
            VerificationStatus::Verified,
            Some(MAC_KEY_ISSUER.to_string()),
            None,
            Some(session),
            Some(credential_ref),
            VerificationStrength::new(MAC_KEY_STRENGTH)?,
            verified_at,
            vec![ProofAlgorithm::MlDsa65P256],
            Some(signed),
            None,
            AlgorithmsRule::Written,
        )
    }

    pub fn with_signed(self, signed: SignedDigest) -> Result<Self, IdentityValidationError> {
        validate_signed(self.method, self.status, Some(&signed))?;
        Ok(Self {
            signed: Some(signed),
            ..self
        })
    }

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
        signed: Option<SignedDigest>,
        key_backing: Option<KeyBackingEvidence>,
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
                VerificationMethod::EnrolledDeviceCredential => {
                    issuer.as_deref() == Some(REMOTE_CLIENT_ISSUER)
                        && subject.is_some()
                        && session.is_some()
                        && credential_ref.is_some()
                }
                VerificationMethod::SourceCredential | VerificationMethod::ApiClientCredential => {
                    issuer.is_some()
                        && subject.is_some()
                        && session.is_none()
                        && credential_ref.is_some()
                }
                VerificationMethod::HostRoot => {
                    issuer.as_deref() == Some(HOST_ROOT_ISSUER)
                        && subject.as_deref() == Some(HOST_ROOT_SUBJECT)
                        && session.is_none()
                        && credential_ref.is_none()
                }
                VerificationMethod::DeviceOwnerAuthentication => {
                    issuer.as_deref() == Some(DEVICE_OWNER_AUTHENTICATION_ISSUER)
                        && subject.is_none()
                        && session.is_none()
                        && credential_ref.is_some()
                }
                VerificationMethod::Fido2SecurityKeyUserPresence => {
                    issuer.as_deref() == Some(FIDO2_SECURITY_KEY_ISSUER)
                        && subject.is_none()
                        && session.is_some()
                        && credential_ref
                            .as_ref()
                            .is_some_and(CredentialRef::is_security_key)
                        && strength.as_str() == SECURITY_KEY_USER_PRESENCE_STRENGTH
                }
                VerificationMethod::MacSecureEnclaveUserPresence => {
                    issuer.as_deref() == Some(MAC_KEY_ISSUER)
                        && subject.is_none()
                        && session.is_some()
                        && credential_ref
                            .as_ref()
                            .is_some_and(CredentialRef::is_mac_key)
                        && strength.as_str() == MAC_KEY_STRENGTH
                }
            },
        };
        if !method_fields_valid {
            return Err(IdentityValidationError::InvalidVerification);
        }
        validate_algorithms(method, status, &algorithms, rule)?;
        validate_signed(method, status, signed.as_ref())?;
        validate_key_backing(method, status, key_backing.as_ref(), rule)?;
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
            signed,
            key_backing,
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
    pub fn algorithms(&self) -> &[ProofAlgorithm] {
        &self.algorithms
    }
    pub fn method_properties(&self) -> Option<MethodProperties> {
        if self.status != VerificationStatus::Verified {
            return None;
        }
        let mut properties = self.method.properties()?;
        properties.post_quantum = !self.algorithms.is_empty()
            && self.algorithms.iter().all(|algorithm| {
                matches!(
                    algorithm,
                    ProofAlgorithm::MlDsa65
                        | ProofAlgorithm::MlDsa65Ed25519
                        | ProofAlgorithm::MlDsa65P256
                )
            });
        Some(properties)
    }

    pub fn signed(&self) -> Option<&SignedDigest> {
        self.signed.as_ref()
    }
    pub fn key_backing(&self) -> Option<KeyBackingEvidence> {
        self.key_backing
    }
    pub fn signed_act(&self) -> SignedAct<'_> {
        match self.method {
            VerificationMethod::SecureEnclaveUserPresence
            | VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence => match &self.signed {
                Some(signed) => SignedAct::Covers(signed),
                None => SignedAct::Unrecorded,
            },
            VerificationMethod::JwtOperator
            | VerificationMethod::DesktopCredential
            | VerificationMethod::EnrolledDeviceCredential
            | VerificationMethod::ChannelAllowlist
            | VerificationMethod::NodeSession
            | VerificationMethod::SourceCredential
            | VerificationMethod::ApiClientCredential
            | VerificationMethod::HostRoot
            | VerificationMethod::DeviceOwnerAuthentication => SignedAct::Unsigned,
        }
    }
}
impl TryFrom<VerificationRecordWire> for VerificationRecord {
    type Error = IdentityValidationError;
    fn try_from(v: VerificationRecordWire) -> Result<Self, Self::Error> {
        let packed = (v.key_backing.is_none()
            && v.status == VerificationStatus::Verified
            && v.method == VerificationMethod::EnrolledDeviceCredential)
            .then(|| KeyBackingEvidence::from_packed_strength(v.strength.as_str()))
            .flatten();
        let (strength, key_backing) = match packed {
            Some(backing) => (
                VerificationStrength::new(DEVICE_HOLDER_PROOF_STRENGTH)?,
                Some(backing),
            ),
            None => (v.strength, v.key_backing),
        };
        Self::validated(
            v.method,
            v.status,
            v.issuer,
            v.subject,
            v.session,
            v.credential_ref,
            strength,
            v.verified_at,
            v.algorithms,
            v.signed,
            key_backing,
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
    pub fn carries_operator_verification(&self) -> bool {
        let evidence = &self.evidence;
        match evidence.transport {
            AppearanceTransport::AuthenticatedDesktop => true,
            AppearanceTransport::RemoteClient => {
                matches!(evidence.address, Address::Device { .. })
                    && evidence.verification.status() == VerificationStatus::Verified
                    && (self.acts_as_desktop()
                        || evidence
                            .verification
                            .method()
                            .properties()
                            .is_some_and(|method| {
                                method.per_act && method.runner_verifies_signature
                            }))
            }
            _ => false,
        }
    }

    pub fn acts_as_desktop(&self) -> bool {
        let evidence = &self.evidence;
        match evidence.transport {
            AppearanceTransport::AuthenticatedDesktop => true,
            AppearanceTransport::RemoteClient => {
                matches!(evidence.address, Address::Device { .. })
                    && evidence.verification.status() == VerificationStatus::Verified
                    && evidence.verification.method()
                        == VerificationMethod::EnrolledDeviceCredential
                    && evidence
                        .verification
                        .key_backing()
                        .is_some_and(|backing| backing.permitted() == KeyBacking::OsBacked)
            }
            _ => false,
        }
    }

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
mod host_root_tests {
    use super::*;

    #[test]
    fn host_root_satisfies_no_floor_and_is_never_operator_verification() {
        let principal = PrincipalRef::Machine {
            device_id: "box".into(),
        };
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::HostRoot,
            Address::None,
            VerificationRecord::host_root(1).unwrap(),
            1,
            None,
        )
        .unwrap();
        let appearance = AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap();
        assert_eq!(VerificationMethod::HostRoot.level(), None);
        assert!(!appearance.carries_operator_verification());
        let stored = serde_json::to_string(&appearance).unwrap();
        assert_eq!(
            serde_json::from_str::<AppearanceSnapshot>(&stored).unwrap(),
            appearance
        );
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::{AppearanceSnapshot, PrincipalRef};

    pub fn remote_appearance(principal: PrincipalRef) -> AppearanceSnapshot {
        use super::{
            Address, AppearanceEvidence, AppearanceTransport, CredentialRef, KeyBacking,
            KeyBackingEvidence, VerificationRecord,
        };

        let verification = VerificationRecord::enrolled_device_credential(
            "test-enrollment".into(),
            "2".into(),
            CredentialRef::new("remote-client:test-enrollment").unwrap(),
            KeyBackingEvidence::new(KeyBacking::OsBacked, KeyBacking::OsBacked),
            10,
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::RemoteClient,
            Address::Device {
                enrollment_id: "test-enrollment".into(),
            },
            verification,
            10,
            None,
        )
        .unwrap();
        AppearanceSnapshot::new(principal, evidence, Vec::new(), None).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const _VERIFICATION_STRENGTH_IS_UNORDERED: fn() = || {
        trait AmbiguousIfPartialOrd<Marker> {
            fn check() {}
        }
        impl<T> AmbiguousIfPartialOrd<()> for T {}
        impl<T: PartialOrd> AmbiguousIfPartialOrd<u8> for T {}
        let _ = <VerificationStrength as AmbiguousIfPartialOrd<_>>::check;
    };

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
    fn a_principal_stored_under_the_flat_spelling_is_the_same_principal() {
        let at = |node: &str| PrincipalRef::Agent {
            node: node.into(),
            run_id: Some("r".into()),
        };
        let flat = at("cairn://p/cairn/general");
        let marked = at("cairn://p/cairn/t/general");
        assert_eq!(flat, marked);
        assert_eq!(HashSet::from([flat.clone(), marked.clone()]).len(), 1);
        assert_ne!(marked, at("cairn://p/cairn/t/general/latency"));
        assert_ne!(
            at("cairn://service-principals/a/b"),
            at("cairn://service-principals/a/c")
        );

        let stored = r#"{"kind":"agent","node":"cairn://p/cairn/general","run_id":"r"}"#;
        let read: PrincipalRef = serde_json::from_str(stored).unwrap();
        assert_eq!(serde_json::to_string(&read).unwrap(), stored);
        assert_eq!(
            marked.stored_spellings().unwrap(),
            [serde_json::to_string(&marked).unwrap(), stored.to_string()]
        );
        assert_eq!(
            Address::Resource {
                node: "cairn://p/cairn/general".into()
            },
            Address::Resource {
                node: "cairn://p/cairn/t/general".into()
            }
        );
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
    fn verification_method_ranks_and_floor_order() {
        use VerificationLevel::*;
        use VerificationMethod::*;

        for (method, expected) in [
            (JwtOperator, Some(OperatorCredential)),
            (DesktopCredential, Some(OperatorCredential)),
            (EnrolledDeviceCredential, Some(OperatorCredential)),
            (DeviceOwnerAuthentication, Some(LocalUserVerification)),
            (Fido2SecurityKeyUserPresence, Some(LocalUserVerification)),
            (MacSecureEnclaveUserPresence, Some(LocalUserVerification)),
            (SecureEnclaveUserPresence, Some(ProvablyHuman)),
            (ChannelAllowlist, None),
            (NodeSession, None),
            (SourceCredential, None),
            (ApiClientCredential, None),
        ] {
            assert_eq!(method.level(), expected, "{method:?}");
        }
        let enrolled_device = EnrolledDeviceCredential.properties().unwrap();
        assert!(enrolled_device.runner_verifies_signature);
        assert!(!enrolled_device.binds_enrolled_human);
        assert_eq!(enrolled_device.user_verification, UserVerification::None);
        let levels = [OperatorCredential, LocalUserVerification, ProvablyHuman];
        for (rank, level) in levels.into_iter().enumerate() {
            for (minimum, floor) in levels.into_iter().enumerate() {
                assert_eq!(level.satisfies(floor), rank >= minimum);
            }
        }
    }

    #[test]
    fn local_verification_freshness_bounds() {
        let now = 100_000;
        assert!(local_verification_is_fresh(now - 60_000, now));
        assert!(!local_verification_is_fresh(now - 60_001, now));
        assert!(local_verification_is_fresh(now + 5_000, now));
        assert!(!local_verification_is_fresh(now + 5_001, now));
        assert!(!local_verification_is_fresh(-1, 0));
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
        assert_eq!(
            serde_json::to_string(&VerificationMethod::MacSecureEnclaveUserPresence).unwrap(),
            "\"mac_secure_enclave_user_presence\""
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
            VerificationMethod::Fido2SecurityKeyUserPresence,
            VerificationMethod::MacSecureEnclaveUserPresence,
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

    const SECURITY_KEY_REF: &str = "security-key:sk_33c0dabe7ef94071a321966b3819b3e5";

    fn signed_projection() -> SignedDigest {
        SignedDigest::new(SignedCoverage::MaterialProjection { version: 1 }, [7; 32]).unwrap()
    }

    fn signed_secret(purpose: SecretActPurpose) -> SignedDigest {
        SignedDigest::new(
            SignedCoverage::SecretAct {
                purpose,
                version: 1,
            },
            [7; 32],
        )
        .unwrap()
    }

    fn security_key(algorithm: ProofAlgorithm) -> VerificationRecord {
        VerificationRecord::security_key_user_presence(
            "ceremony-1".into(),
            CredentialRef::new(SECURITY_KEY_REF).unwrap(),
            algorithm,
            signed_projection(),
            10,
        )
        .unwrap()
    }

    #[test]
    fn a_security_key_record_round_trips_and_refuses_every_malformed_field() {
        let record = security_key(ProofAlgorithm::P256EcdsaSha256);
        let wire = serde_json::to_value(&record).unwrap();
        assert_eq!(wire["method"], "fido2_security_key_user_presence");
        assert_eq!(wire["issuer"], FIDO2_SECURITY_KEY_ISSUER);
        assert_eq!(wire["strength"], SECURITY_KEY_USER_PRESENCE_STRENGTH);
        assert_eq!(
            wire["signed"],
            json!({"encoding": "material_projection", "version": 1, "digest_sha256": "07".repeat(32)})
        );
        assert_eq!(
            serde_json::from_value::<VerificationRecord>(wire.clone()).unwrap(),
            record
        );
        assert_eq!(record.signed_act(), SignedAct::Covers(&signed_projection()));
        let eddsa = security_key(ProofAlgorithm::Ed25519);
        assert_eq!(eddsa.algorithms(), [ProofAlgorithm::Ed25519]);
        for (purpose, wire_purpose) in [
            (SecretActPurpose::Slot, "slot"),
            (SecretActPurpose::Issue, "issue"),
            (SecretActPurpose::Reset, "reset"),
            (SecretActPurpose::ConfigureBackup, "configure_backup"),
            (SecretActPurpose::Restore, "restore"),
        ] {
            let secret = VerificationRecord::security_key_user_presence(
                "ceremony-2".into(),
                CredentialRef::new(SECURITY_KEY_REF).unwrap(),
                ProofAlgorithm::Ed25519,
                signed_secret(purpose),
                10,
            )
            .unwrap();
            let encoded = serde_json::to_value(&secret).unwrap();
            assert_eq!(
                encoded["signed"],
                json!({"encoding": "secret_act", "purpose": wire_purpose, "version": 1, "digest_sha256": "07".repeat(32)})
            );
            assert_eq!(
                serde_json::from_value::<VerificationRecord>(encoded).unwrap(),
                secret
            );
        }

        let digest = "07".repeat(32);
        for (label, field, value) in [
            (
                "wrong issuer",
                "issuer",
                json!(DEVICE_OWNER_AUTHENTICATION_ISSUER),
            ),
            ("subject", "subject", json!("mitch")),
            ("no session", "session", json!(null)),
            ("no credential", "credential_ref", json!(null)),
            (
                "raw credential id",
                "credential_ref",
                json!("security-key:mN3kq0Zp-7wX_bYv2LrT9sQeUa4HcJgDf6iOlK1nBzRy"),
            ),
            (
                "bare registry id",
                "credential_ref",
                json!("sk_33c0dabe7ef94071a321966b3819b3e5"),
            ),
            (
                "another record kind",
                "credential_ref",
                json!("security-key:cae_33c0dabe7ef94071a321966b3819b3e5"),
            ),
            (
                "other strength",
                "strength",
                json!("device_owner_authentication"),
            ),
            ("no algorithm", "algorithms", json!([])),
            (
                "two algorithms",
                "algorithms",
                json!(["p256_ecdsa_sha256", "ed25519"]),
            ),
            ("post-quantum algorithm", "algorithms", json!(["ml_dsa_65"])),
            ("no coverage", "signed", json!(null)),
            (
                "version 0",
                "signed",
                json!({"encoding": "material_projection", "version": 0, "digest_sha256": digest}),
            ),
            (
                "no encoding",
                "signed",
                json!({"version": 1, "digest_sha256": digest}),
            ),
            (
                "unknown encoding",
                "signed",
                json!({"encoding": "act_digest", "version": 1, "digest_sha256": digest}),
            ),
            (
                "secret act without purpose",
                "signed",
                json!({"encoding": "secret_act", "version": 1, "digest_sha256": digest}),
            ),
            (
                "material projection with purpose",
                "signed",
                json!({"encoding": "material_projection", "purpose": "slot", "version": 1, "digest_sha256": digest}),
            ),
            (
                "unknown purpose",
                "signed",
                json!({"encoding": "secret_act", "purpose": "export", "version": 1, "digest_sha256": digest}),
            ),
            (
                "short digest",
                "signed",
                json!({"encoding": "material_projection", "version": 1, "digest_sha256": "07".repeat(31)}),
            ),
            (
                "uppercase digest",
                "signed",
                json!({"encoding": "material_projection", "version": 1, "digest_sha256": "AB".repeat(32)}),
            ),
            (
                "coverage carrying bytes",
                "signed",
                json!({"encoding": "material_projection", "version": 1, "digest_sha256": digest, "bytes": "x"}),
            ),
        ] {
            let mut malformed = wire.clone();
            malformed[field] = value;
            assert!(
                serde_json::from_value::<VerificationRecord>(malformed).is_err(),
                "accepted a security-key record with {label}"
            );
        }
        for missing in ["algorithms", "signed"] {
            let mut value = wire.clone();
            value.as_object_mut().unwrap().remove(missing);
            assert!(
                serde_json::from_value::<VerificationRecord>(value).is_err(),
                "a security-key record without {missing} decoded"
            );
        }
        assert_eq!(
            VerificationRecord::new(
                VerificationMethod::Fido2SecurityKeyUserPresence,
                VerificationStatus::Verified,
                Some(FIDO2_SECURITY_KEY_ISSUER.into()),
                None,
                Some("ceremony-1".into()),
                Some(CredentialRef::new(SECURITY_KEY_REF).unwrap()),
                VerificationStrength::new(SECURITY_KEY_USER_PRESENCE_STRENGTH).unwrap(),
                10,
                vec![ProofAlgorithm::P256EcdsaSha256],
            )
            .unwrap_err(),
            IdentityValidationError::InvalidSignedDigest
        );
    }

    const MAC_KEY_REF: &str = "mac-key:mk_33c0dabe7ef94071a321966b3819b3e5";

    #[test]
    fn a_mac_key_record_round_trips_and_refuses_every_malformed_field() {
        let record = VerificationRecord::mac_key_user_presence(
            "skc_1".into(),
            CredentialRef::new(MAC_KEY_REF).unwrap(),
            signed_projection(),
            10,
        )
        .unwrap();
        let wire = serde_json::to_value(&record).unwrap();
        assert_eq!(wire["method"], "mac_secure_enclave_user_presence");
        assert_eq!(wire["issuer"], MAC_KEY_ISSUER);
        assert_eq!(wire["strength"], MAC_KEY_STRENGTH);
        assert_eq!(wire["algorithms"], json!(["ml_dsa_65_p256"]));
        assert_eq!(
            serde_json::from_value::<VerificationRecord>(wire.clone()).unwrap(),
            record
        );
        assert_eq!(record.signed_act(), SignedAct::Covers(&signed_projection()));
        let properties = record.method_properties().unwrap();
        assert!(properties.runner_verifies_signature && properties.post_quantum);
        assert!(!properties.independent_display && !properties.binds_enrolled_human);
        assert_eq!(
            record.method().level(),
            Some(VerificationLevel::LocalUserVerification)
        );
        for (label, field, value) in [
            (
                "security-key issuer",
                "issuer",
                json!(FIDO2_SECURITY_KEY_ISSUER),
            ),
            ("subject", "subject", json!("mitch")),
            ("no session", "session", json!(null)),
            ("no credential", "credential_ref", json!(null)),
            (
                "security-key record",
                "credential_ref",
                json!(SECURITY_KEY_REF),
            ),
            (
                "another record kind",
                "credential_ref",
                json!("mac-key:sk_33c0dabe7ef94071a321966b3819b3e5"),
            ),
            (
                "other strength",
                "strength",
                json!(SECURITY_KEY_USER_PRESENCE_STRENGTH),
            ),
            ("no algorithm", "algorithms", json!([])),
            ("P-256 only", "algorithms", json!(["p256_ecdsa_sha256"])),
            ("ML-DSA only", "algorithms", json!(["ml_dsa_65"])),
            (
                "two algorithms",
                "algorithms",
                json!(["ml_dsa_65_p256", "ml_dsa_65_p256"]),
            ),
            ("no coverage", "signed", json!(null)),
        ] {
            let mut malformed = wire.clone();
            malformed[field] = value;
            assert!(
                serde_json::from_value::<VerificationRecord>(malformed).is_err(),
                "accepted a Mac key record with {label}"
            );
        }
        for missing in ["algorithms", "signed"] {
            let mut value = wire.clone();
            value.as_object_mut().unwrap().remove(missing);
            assert!(
                serde_json::from_value::<VerificationRecord>(value).is_err(),
                "a Mac key record without {missing} decoded"
            );
        }
        let mac = CredentialRef::new(MAC_KEY_REF).unwrap();
        assert!(mac.is_mac_key() && !mac.is_security_key());
        assert!(!CredentialRef::new(SECURITY_KEY_REF).unwrap().is_mac_key());
    }

    #[test]
    fn a_security_key_ref_is_the_registry_record_never_the_credential_id() {
        assert!(CredentialRef::new(SECURITY_KEY_REF)
            .unwrap()
            .is_security_key());
        for raw in [
            "ab".repeat(48),
            format!("security-key:{}", "ab".repeat(16)),
            format!("security-key:sk_{}", "AB".repeat(16)),
        ] {
            assert_eq!(
                CredentialRef::new(&raw).unwrap_err(),
                IdentityValidationError::UnsafeCredentialRef,
                "{raw}"
            );
        }
        for not_a_key in [
            "desktop_operator_credential",
            "security-key:mN3kq0Zp-7wX_bYv2LrT9sQeUa4HcJgDf6iOlK1nBzRy",
            "security-key:cae_33c0dabe7ef94071a321966b3819b3e5",
            "security-key/sk_33c0dabe7ef94071a321966b3819b3e5",
            "sk_33c0dabe7ef94071a321966b3819b3e5",
        ] {
            assert!(
                !CredentialRef::new(not_a_key).unwrap().is_security_key(),
                "{not_a_key}"
            );
        }
    }

    #[test]
    fn only_a_verified_signing_record_may_name_what_it_signed() {
        let device_owner = VerificationRecord::new(
            VerificationMethod::DeviceOwnerAuthentication,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("device_owner_authentication").unwrap(),
            10,
            Vec::new(),
        )
        .unwrap();
        assert_eq!(device_owner.signed_act(), SignedAct::Unsigned);
        let unverified = VerificationRecord::new(
            VerificationMethod::Fido2SecurityKeyUserPresence,
            VerificationStatus::None,
            None,
            None,
            None,
            None,
            VerificationStrength::new("none").unwrap(),
            10,
            Vec::new(),
        )
        .unwrap();
        assert_eq!(unverified.signed_act(), SignedAct::Unrecorded);
        for record in [device_owner, verification(), unverified] {
            for signed in [signed_projection(), signed_secret(SecretActPurpose::Slot)] {
                assert_eq!(
                    record.clone().with_signed(signed.clone()).unwrap_err(),
                    IdentityValidationError::InvalidSignedDigest
                );
                let mut wire = serde_json::to_value(&record).unwrap();
                wire["signed"] = serde_json::to_value(signed).unwrap();
                assert!(serde_json::from_value::<VerificationRecord>(wire).is_err());
            }
        }

        let phone: VerificationRecord = serde_json::from_value(json!({"method":"secure_enclave_user_presence","status":"verified","issuer":"iss","subject":"sub","session":"ceremony-1","credential_ref":"companion-enrollment/e-1","strength":"service-verified-phone-approval","verified_at":1})).unwrap();
        assert_eq!(phone.signed_act(), SignedAct::Unrecorded);
        assert_eq!(
            phone
                .clone()
                .with_signed(signed_secret(SecretActPurpose::Restore))
                .unwrap_err(),
            IdentityValidationError::InvalidSignedDigest
        );
        let projected = phone.with_signed(signed_projection()).unwrap();
        assert_eq!(
            projected.signed_act(),
            SignedAct::Covers(&signed_projection())
        );
        assert_eq!(
            serde_json::from_value::<VerificationRecord>(serde_json::to_value(&projected).unwrap())
                .unwrap(),
            projected
        );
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
            "cairn://p/demo/t/general",
            "cairn://p/demo/t/general/task/explore",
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
            "cairn://p/demo/t/general/chat",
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

        let legacy: VerificationRecord = serde_json::from_value(json!({"method":"jwt_operator","status":"verified","issuer":"iss","subject":"sub","session":null,"credential_ref":null,"strength":"signed_jwt","verified_at":1})).unwrap();
        assert!(legacy.algorithms().is_empty());
        let legacy_phone: VerificationRecord = serde_json::from_value(json!({"method":"secure_enclave_user_presence","status":"verified","issuer":"iss","subject":"sub","session":"ceremony-1","credential_ref":"companion-enrollment/e-1","strength":"service-verified-phone-approval","verified_at":1})).unwrap();
        assert!(legacy_phone.algorithms().is_empty());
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
mod key_backing_tests {
    use super::*;
    use serde_json::json;

    fn record(backing: KeyBackingEvidence) -> VerificationRecord {
        VerificationRecord::enrolled_device_credential(
            "remote-1".into(),
            "7".into(),
            CredentialRef::new("remote-client:remote-1").unwrap(),
            backing,
            10,
        )
        .unwrap()
    }

    #[test]
    fn both_backings_round_trip_as_typed_evidence_beside_a_plain_strength() {
        use KeyBacking::{OsBacked, PrivateFile};
        for (permitted, asserted) in [
            (OsBacked, OsBacked),
            (PrivateFile, PrivateFile),
            (PrivateFile, OsBacked),
        ] {
            let written = record(KeyBackingEvidence::new(permitted, asserted));
            let value = serde_json::to_value(&written).unwrap();
            assert_eq!(value["strength"], DEVICE_HOLDER_PROOF_STRENGTH);
            assert_eq!(
                value["key_backing"],
                json!({"permitted": permitted.as_str(), "asserted": asserted.as_str()})
            );
            let decoded: VerificationRecord = serde_json::from_value(value).unwrap();
            assert_eq!(decoded, written);
            assert_eq!(decoded.key_backing().unwrap().permitted(), permitted);
            assert_eq!(decoded.key_backing().unwrap().asserted(), asserted);
        }
    }

    #[test]
    fn a_written_enrolled_device_record_must_state_its_backing_and_no_other_may() {
        let enrolled = |strength: &str| {
            VerificationRecord::new(
                VerificationMethod::EnrolledDeviceCredential,
                VerificationStatus::Verified,
                Some(REMOTE_CLIENT_ISSUER.into()),
                Some("remote-1".into()),
                Some("7".into()),
                Some(CredentialRef::new("remote-client:remote-1").unwrap()),
                VerificationStrength::new(strength).unwrap(),
                10,
                vec![ProofAlgorithm::P256EcdsaSha256],
            )
        };
        assert_eq!(
            enrolled(DEVICE_HOLDER_PROOF_STRENGTH).unwrap_err(),
            IdentityValidationError::InvalidKeyBacking
        );
        let mut other = serde_json::to_value(
            VerificationRecord::new(
                VerificationMethod::NodeSession,
                VerificationStatus::Verified,
                None,
                None,
                Some("s".into()),
                None,
                VerificationStrength::new("node_session").unwrap(),
                1,
                Vec::new(),
            )
            .unwrap(),
        )
        .unwrap();
        other["key_backing"] = json!({"permitted": "os_backed", "asserted": "os_backed"});
        assert!(serde_json::from_value::<VerificationRecord>(other).is_err());
    }

    #[test]
    fn a_stored_packed_strength_decodes_to_typed_backing_and_round_trips() {
        let mut stored = serde_json::to_value(record(KeyBackingEvidence::new(
            KeyBacking::OsBacked,
            KeyBacking::OsBacked,
        )))
        .unwrap();
        stored.as_object_mut().unwrap().remove("key_backing");
        stored["strength"] =
            json!("device_holder_proof; key_backing permitted=private_file asserted=os_backed");
        let decoded: VerificationRecord = serde_json::from_value(stored).unwrap();
        assert_eq!(decoded.strength().as_str(), DEVICE_HOLDER_PROOF_STRENGTH);
        assert_eq!(
            decoded.key_backing(),
            Some(KeyBackingEvidence::new(
                KeyBacking::PrivateFile,
                KeyBacking::OsBacked
            ))
        );
        let again: VerificationRecord =
            serde_json::from_str(&serde_json::to_string(&decoded).unwrap()).unwrap();
        assert_eq!(again, decoded);
    }

    #[test]
    fn a_stored_enrolled_device_record_without_backing_still_decodes() {
        let mut stored = serde_json::to_value(record(KeyBackingEvidence::new(
            KeyBacking::OsBacked,
            KeyBacking::OsBacked,
        )))
        .unwrap();
        stored.as_object_mut().unwrap().remove("key_backing");
        let decoded: VerificationRecord = serde_json::from_value(stored).unwrap();
        assert_eq!(decoded.key_backing(), None);
        assert_eq!(decoded.strength().as_str(), DEVICE_HOLDER_PROOF_STRENGTH);
    }
}

#[cfg(test)]
mod service_home_tests {
    use super::*;

    #[test]
    fn a_project_service_is_a_canonical_agent_home() {
        assert!(cairn_uri::is_agent_home("cairn://p/cairn/services/echo"));
        assert!(!cairn_uri::is_agent_home(
            "cairn://p/cairn/services/echo/log"
        ));
        assert!(!cairn_uri::is_agent_home("cairn://p/cairn/services"));
        assert!(PrincipalRef::Agent {
            node: "cairn://p/cairn/services/echo".into(),
            run_id: Some("run-1".into()),
        }
        .validate_at(PrincipalPosition::AppearancePrincipal)
        .is_ok());
    }

    #[test]
    fn a_thread_owned_service_is_a_canonical_agent_home() {
        assert!(cairn_uri::is_agent_home(
            "cairn://p/cairn/t/spanish/services/tutor"
        ));
        assert!(!cairn_uri::is_agent_home(
            "cairn://p/cairn/t/spanish/services/tutor/status"
        ));
        assert!(!cairn_uri::is_agent_home(
            "cairn://p/cairn/t/spanish/services"
        ));
        assert!(PrincipalRef::Agent {
            node: "cairn://p/cairn/t/spanish/services/tutor".into(),
            run_id: Some("run-1".into()),
        }
        .validate_at(PrincipalPosition::AppearancePrincipal)
        .is_ok());
    }

    #[test]
    fn a_child_thread_is_a_canonical_agent_home() {
        for home in [
            "cairn://p/cairn/t/execution/latency",
            "cairn://p/cairn/t/execution/latency/task/explore",
            "cairn://p/cairn/t/execution/latency/services/probe",
        ] {
            assert!(cairn_uri::is_agent_home(home), "{home}");
        }
        for not_home in [
            "cairn://p/cairn/t/execution/latency/db",
            "cairn://p/cairn/t/execution/latency/grandchild",
        ] {
            assert!(!cairn_uri::is_agent_home(not_home), "{not_home}");
        }
    }
}
