pub mod act;
pub mod announce;
pub mod approval;
mod approval_keys;
mod clock;
pub mod contract;
pub mod erase;
pub mod image;
mod label;
mod pairing;
pub mod seed;
mod tls;
pub mod wire;

pub use approval_keys::{approval_keys_digest, ApprovalKeysRefused};
pub use label::box_label;

pub use pairing::{
    pair, resume, BoxPairing, Offer, Paired, ResumePin, StickToken, RESUME_IDLE, SETUP_ID_BYTES,
};
pub use tls::{Fingerprint, Identity, HANDSHAKE_TIMEOUT};

#[derive(Debug, thiserror::Error)]
pub enum PairingError {
    #[error("The setup deadline elapsed")]
    Timeout,
    #[error("The pairing protocol was not accepted")]
    Protocol,
    #[error("The other side refused to pair")]
    Refused,
    #[error("The box is busy")]
    Busy,
    #[error("Could not generate a setup secret")]
    Random,
    #[error("The pairing connection failed")]
    Io(#[from] std::io::Error),
    #[error("Could not configure setup TLS")]
    Tls(#[from] rustls::Error),
}
