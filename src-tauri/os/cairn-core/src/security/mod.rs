pub mod broker;
pub mod crossing;
pub mod export_scrub;
pub mod lease;
pub mod local_verification;
pub mod mac_key_enrollment;
pub mod mac_key_notices;
pub mod mcp_oauth;
pub mod operator_recovery;
pub mod remediation;
pub mod secret_store;
pub mod secret_store_backup;
pub mod secret_store_escrow;
pub mod secret_store_handoff;
pub(crate) mod secret_store_migration;
pub mod security_key_acts;
pub mod security_key_enrollment;
pub mod security_keys;

pub use cairn_common::security::{registry, secret, stream};

pub use broker::{BrokeredMcpConfig, CredentialSource, Declared};
pub use cairn_common::security::{REDACTED, REDACTION_MARKER_BYTES};
pub use crossing::{
    CheckedInvocation, Crossing, DeliveredGrant, DeliverySlot, DetectionReport, ModelInvocation,
    ObservedSafe, RejectedInvocation, Sanitize, UndeliverableGrant, GRANT_DELIVERY_SLOT,
};

pub use cairn_common::security::sanitize::{RedactionPolicy, SanitizeMode, Sanitizer};
pub use lease::{
    leases, CredentialLease, LeaseBook, LeaseDenied, LeaseId, LeaseRecord, LeaseTerms, Presented,
};
pub use registry::{
    Detection, Detections, RegistrationRefused, RegistrySnapshot, SecretGuard, SecretMetadata,
    SecretRegistry,
};
pub use remediation::{Disclosure, Response as DisclosureResponse, SinkKind};
pub use secret::{BrokeredSecret, MatchRule, SecretCategory, SecretId, SecretMaterial};
pub use stream::StreamingScrubber;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Unenforced,
    SinkGuarded,
}

pub const COVERAGE: Coverage = Coverage::SinkGuarded;
