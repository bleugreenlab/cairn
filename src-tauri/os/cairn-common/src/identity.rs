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

fn is_canonical_agent_home(node: &str) -> bool {
    let Some(resource) = parse_uri(node) else {
        return false;
    };
    // The thread itself (top-level or a child), one of its tasks, or a
    // service it owns.
    if let Some((_, _, path)) = cairn_uri::thread_home_path(&resource) {
        return path.is_empty()
            || matches!(path.as_slice(), [task, name] if task == "task" && !name.is_empty())
            || matches!(path.as_slice(), [services, name] if services == "services" && !name.is_empty());
    }
    matches!(
        resource,
        CairnResource::Node { .. }
            | CairnResource::Task { .. }
            | CairnResource::ProjectService { .. }
    )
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
                if !is_canonical_agent_home(node) && !is_service_principal(node) {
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
    /// An event an external system delivered through an ingress endpoint,
    /// authenticated by that endpoint's credential.
    Ingress,
    /// A request to an API Cairn serves to outside clients (the models API),
    /// authenticated by the calling client's own credential.
    ServedApi,
    StandingServiceRelay,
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
    Device {
        enrollment_id: String,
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
            Self::Device { enrollment_id } => metadata(enrollment_id, "enrollment_id")?,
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

/// The only scheme a [`VerificationMethod::Fido2SecurityKeyUserPresence`]
/// record names: a CTAP2 assertion obtained natively over USB HID.
pub const FIDO2_SECURITY_KEY_ISSUER: &str = "native_ctap2_security_key";

/// The descriptive strength of a security-key record. Not a rank.
pub const SECURITY_KEY_USER_PRESENCE_STRENGTH: &str = "security_key_user_presence";

/// What every security-key credential reference starts with. The rest is the
/// enrolment registry's record id, `sk_` and 32 lowercase hex digits, never
/// the FIDO credential id: for a non-resident credential that id is the
/// authenticator-wrapped private key.
pub const SECURITY_KEY_CREDENTIAL_REF_PREFIX: &str = "security-key:";

const SECURITY_KEY_RECORD_PREFIX: &str = "sk";

/// The only scheme a [`VerificationMethod::MacSecureEnclaveUserPresence`]
/// record names: a P-256 and ML-DSA-65 key pair the desktop generated in this
/// Mac's Secure Enclave and enrolled with the runner.
pub const MAC_KEY_ISSUER: &str = "macos_secure_enclave";

/// The descriptive strength of a Mac key record. Not a rank.
pub const MAC_KEY_STRENGTH: &str = "mac_secure_enclave_user_presence";

/// What every Mac key credential reference starts with. The rest is the
/// enrolment registry's record id, `mk_` and 32 lowercase hex digits.
pub const MAC_KEY_CREDENTIAL_REF_PREFIX: &str = "mac-key:";

const MAC_KEY_RECORD_PREFIX: &str = "mk";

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
    /// The desktop asked an enrolled USB security key, natively over CTAP2,
    /// to sign one runner-issued challenge with user presence, and the runner
    /// verified the assertion. `issuer` names the scheme
    /// ([`FIDO2_SECURITY_KEY_ISSUER`]), `session` the single-use ceremony,
    /// `credential_ref` the enrolment registry record
    /// (`security-key:sk_<32 hex>`, never the FIDO credential id), and
    /// `signed` the named, versioned act encoding the signature covers and its
    /// digest ([`SignedDigest`]). `subject` is absent: the key is evidence on the desktop
    /// operator's appearance, never a principal, and no key-derived person is
    /// produced.
    ///
    /// The runner writes `Verified` only after it has checked that the
    /// client-data hash is the SHA-256 of the act encoding it issued (the
    /// material projection for an operator request, the typed,
    /// domain-separated, salted secret-act encoding for a secret act), carrying
    /// its one-time challenge id and nothing the webview supplied; that the authenticator data's rpIdHash is the hash
    /// of Cairn's fixed relying-party id (native CTAP enforces no origin, so
    /// this is all the rp id proves); that the user-presence flag is set; that
    /// the signature verifies against the enrolled public key with the
    /// enrolled algorithm; and that a nonzero signature counter is above the
    /// stored one (zero means the key keeps no counter, and the single-use
    /// challenge is the replay defence). User verification is recorded but not
    /// required.
    ///
    /// It shows that someone touched an enrolled key for the act encoding the
    /// runner issued. It does not show who, that they read the act, that the
    /// card was displayed faithfully (it is rendered on a Mac an agent may be
    /// driving), or that the key is genuine hardware: enrolment captures
    /// attestation without verifying it. Exactly one algorithm stands behind
    /// it, `P256EcdsaSha256` or `Ed25519`, and CTAP offers no post-quantum
    /// one. It never stands in for [`Self::SecureEnclaveUserPresence`] or
    /// satisfies a provably-human gate.
    Fido2SecurityKeyUserPresence,
    /// The desktop signed one runner-issued challenge with this Mac's enrolled
    /// key pair, P-256 and ML-DSA-65 under one macOS `.userPresence` prompt,
    /// and the runner verified both signatures. `issuer` names the scheme
    /// ([`MAC_KEY_ISSUER`]), `session` the single-use ceremony,
    /// `credential_ref` the enrolment registry record (`mac-key:mk_<32 hex>`),
    /// `algorithms` exactly `[ml_dsa_65_p256]`, and `signed` the act encoding
    /// covered and its digest. `subject` is absent: the key is evidence on the
    /// installation's appearance, never a principal.
    ///
    /// What the runner observed: possession of the enrolled key pair and a
    /// fresh signature by both halves over the act encoding it issued. What it
    /// did not observe: that the private keys live in the Secure Enclave and
    /// that `.userPresence` gates them. macOS offers no attestation of Enclave
    /// origin, so those are the enrolment contract, accepted on trust on first
    /// use when the desktop enrolled the key.
    ///
    /// The prompt's reason text is drawn by the host, and any process running
    /// as this user can load the key blob and raise the same prompt with any
    /// text, so the display is not independent. `.userPresence` does not say
    /// whether Touch ID or the password answered, and the record does not
    /// either. It never stands in for [`Self::SecureEnclaveUserPresence`] or
    /// satisfies a provably-human gate.
    MacSecureEnclaveUserPresence,
}

/// The minimum verification an operator act requires, in increasing order.
/// A verification level describes evidence, not the principal's identity.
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

/// Per-act desktop evidence is good for 60 seconds, with 5 seconds of
/// tolerated clock disagreement when the desktop is ahead of the runner.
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
    /// | Method | Per act | Runner checks act signature | Independent display | User check | Enrolled Human |
    /// | --- | --- | --- | --- | --- | --- |
    /// | JWT or desktop credential | no | no | no | none | no |
    /// | Device-owner authentication | yes | no | no | verified | no |
    /// | FIDO2 security key | yes | yes | no | presence | no |
    /// | Enrolled Mac Secure Enclave key | yes | yes | no | verified | no |
    /// | Enrolled phone | yes | yes | yes | verified | yes |
    ///
    /// Device-owner authentication is trusted because the credential carries it.
    ///
    /// The Mac key's signature is runner-verified but its prompt is drawn by
    /// the host, so it stays local verification. A Sigpad signature
    /// with an independent display could reach the top rung if it also
    /// verifies the user and binds an enrolled Human. Post-quantum strength
    /// depends on the recorded proof algorithms and does not affect rank.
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
            | Self::ApiClientCredential => return None,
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
    /// Whether this names a security-key enrolment record, exactly
    /// `security-key:sk_<32 lowercase hex>`.
    pub fn is_security_key(&self) -> bool {
        self.names_record(
            SECURITY_KEY_CREDENTIAL_REF_PREFIX,
            SECURITY_KEY_RECORD_PREFIX,
        )
    }
    /// Whether this names a Mac key enrolment record, exactly
    /// `mac-key:mk_<32 lowercase hex>`.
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

/// Which secret act a secret-act encoding names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretActPurpose {
    /// Storing a value into a secret slot.
    Slot,
    /// Issuing a secret-store recovery code.
    Issue,
    /// Resetting the secret store.
    Reset,
    /// Restoring the secret store from a backup.
    Restore,
}

/// The named, versioned act encoding a signature covers. Each encoding has its
/// own version space, so a reader learns what was signed from the name, never
/// from a version number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "encoding", rename_all = "snake_case", deny_unknown_fields)]
pub enum SignedCoverage {
    /// A native operator act's canonical signer envelope.
    OperatorAct {
        act_type: crate::operator_act::OperatorActType,
        version: u32,
    },
    /// An operator request's material projection (`requests::materiality`).
    MaterialProjection { version: u32 },
    /// A secret act's typed, domain-separated, salted encoding.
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

/// What a signature covered: the named act encoding and the SHA-256 of its
/// bytes, in lowercase hex. The bytes include a single-use challenge id, so
/// the digest commits to no fact that could be guessed back from it alone.
/// On the wire it is flat and tagged by `encoding`, for example
/// `{"encoding":"secret_act","purpose":"restore","version":1,"digest_sha256":"…"}`.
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
    /// The one constructor. A version of 0 is refused in every encoding.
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

/// What a verified signature binds an acceptance to, read from its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignedAct<'a> {
    /// The method signs nothing about the act, so the acceptance binds to
    /// current facts under the materiality ruling.
    Unsigned,
    /// The signature covers this named act encoding and digest. An operator
    /// request carries to current facts only when the coverage is its
    /// material projection and they project to the same digest.
    Covers(&'a SignedDigest),
    /// A signing method whose record names nothing it covered: a phone
    /// approval written before coverage was recorded. Nothing shows what it
    /// signed, so any difference is asked again.
    Unrecorded,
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
    /// What the signature covers, beside the algorithm that signed it.
    /// Required on a verified security-key record, optional on a phone
    /// approval, and absent everywhere else. Omitted when absent.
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
        VerificationMethod::JwtOperator | VerificationMethod::EnrolledDeviceCredential => Some(1),
        VerificationMethod::SecureEnclaveUserPresence => Some(2),
        VerificationMethod::Fido2SecurityKeyUserPresence => Some(1),
        VerificationMethod::MacSecureEnclaveUserPresence => Some(1),
        VerificationMethod::DesktopCredential
        | VerificationMethod::ChannelAllowlist
        | VerificationMethod::NodeSession
        | VerificationMethod::SourceCredential
        | VerificationMethod::ApiClientCredential
        | VerificationMethod::DeviceOwnerAuthentication => None,
    }
}

/// Whether `method` can sign with these algorithms. A security key signs with
/// what CTAP offers: ES256 or EdDSA, matching its enrolled key. A Mac key is
/// hybrid only: both halves were required and both verified.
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

/// Whether records of `method` were stored before `algorithms` existed, and so
/// may decode with none. A method added after it never may.
fn predates_algorithms(method: VerificationMethod) -> bool {
    !matches!(
        method,
        VerificationMethod::Fido2SecurityKeyUserPresence
            | VerificationMethod::MacSecureEnclaveUserPresence
            | VerificationMethod::EnrolledDeviceCredential
    )
}

/// A signed digest belongs only on a verified record of a method that signs
/// one: required for a security key or a Mac key, which sign every encoding, and optional
/// for a phone approval, which may predate it and signs only material
/// projections.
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
    /// A record being written now. A verified `JwtOperator` record names its
    /// one token algorithm and a verified `SecureEnclaveUserPresence` record its
    /// phone and service-assertion algorithms; every other record names none.
    /// It names no signed digest, so a security-key record, which must, is
    /// written through [`Self::security_key_user_presence`].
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

    /// A verified security-key record, written by the runner after it has
    /// verified the assertion: `session` is the single-use ceremony,
    /// `credential_ref` the enrolment record, `algorithm` the enrolled key's,
    /// and `signed` what the signature covered.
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

    /// A verified Mac key record, written by the runner after it has verified
    /// both signatures: `session` is the single-use ceremony, `credential_ref`
    /// the enrolment record and `signed` what the signatures covered.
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

    /// This record with the material projection its signature covered, for a
    /// phone approval that signs one.
    pub fn with_signed(self, signed: SignedDigest) -> Result<Self, IdentityValidationError> {
        validate_signed(self.method, self.status, Some(&signed))?;
        Ok(Self {
            signed: Some(signed),
            ..self
        })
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
    /// The proof algorithms, human-facing proof first. Empty on a record that
    /// predates the field, which trust code must read as classical.
    pub fn algorithms(&self) -> &[ProofAlgorithm] {
        &self.algorithms
    }
    /// Properties of this verified appearance. The method provides the
    /// ceremony properties; the recorded algorithms establish its strength.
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

    /// What the signature covers, when the record names it.
    pub fn signed(&self) -> Option<&SignedDigest> {
        self.signed.as_ref()
    }
    pub fn key_backing(&self) -> Option<KeyBackingEvidence> {
        self.key_backing
    }
    /// What the signature behind this record binds the acceptance to.
    /// Exhaustive over methods, so a new method has no answer until one is
    /// written. A signing method answers by its method, whatever its status,
    /// so a record that names no coverage is never mistaken for an unsigned one.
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

    /// A security-key record names the CTAP2 scheme, its ceremony, its registry
    /// record, one ES256 or EdDSA algorithm and the projection it signed, and
    /// no subject; every malformed variant of its wire form is refused.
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
        // A key also signs secret acts, each named with its purpose.
        for (purpose, wire_purpose) in [
            (SecretActPurpose::Slot, "slot"),
            (SecretActPurpose::Issue, "issue"),
            (SecretActPurpose::Reset, "reset"),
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
        // The generic constructor names no coverage, so it cannot write one.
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

    /// A Mac key record names its scheme, ceremony, registry record, the one
    /// hybrid algorithm and what it signed; it is runner-verified local
    /// verification and never post-quantum-less or provably human.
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

    /// The registry form is admitted by the shared `CredentialRef` rule as a
    /// record id; a raw credential id never is a security-key reference.
    #[test]
    fn a_security_key_ref_is_the_registry_record_never_the_credential_id() {
        assert!(CredentialRef::new(SECURITY_KEY_REF)
            .unwrap()
            .is_security_key());
        // A credential id rendered as hex is refused outright, labelled or not.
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

    /// Only a signing method's verified record names what it signed. Every
    /// other record, or a record that verified nothing, cannot claim one.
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
        // A signing method with nothing to show is never read as unsigned.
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

        // A phone approval written before coverage was recorded names none and
        // never carries; one that names its material projection round-trips
        // with it. A phone never signs a secret act.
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
