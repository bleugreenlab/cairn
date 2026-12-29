// WHY: In cairn-common rather than cairn-core because the runner and the remote executor both
// scrub, and both ends agree on what scrubbed means only by sharing this code. The registry is
// process-local by design: shipping the live credential set anywhere is the disclosure it prevents.

pub mod registry;
pub mod secret;
pub mod shown;
pub mod stderr_tail;
pub mod stream;

pub use registry::{
    registry, Detection, Detections, RegistrationRefused, RegistrySnapshot, SecretGuard,
    SecretMetadata, SecretRegistry,
};
pub use secret::{BrokeredSecret, MatchRule, SecretCategory, SecretId, SecretMaterial};
pub use stderr_tail::StderrTail;
pub use stream::StreamingScrubber;

// WHY: One marker for every rule: it must not encode which secret matched, because it appears in
// output the model and the user both read.
pub const REDACTED: &str = "[REDACTED]";

pub const REDACTION_MARKER_BYTES: &[u8] = REDACTED.as_bytes();

mod audience;
pub mod crossing;
pub use audience::LeaseAudience;
pub mod sanitize;
pub use crossing::{
    Crossing, DeliveredGrant, DeliverySlot, ObservedSafe, Sanitize, UndeliverableGrant,
    GRANT_DELIVERY_SLOT,
};
pub use sanitize::Sanitizer;
