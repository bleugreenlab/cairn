pub mod approval;
pub mod erase;
pub mod image;
mod label;
mod pairing;
mod session;
mod tls;

pub use label::box_label;

pub use pairing::{
    pair, resume, BoxPairing, Paired, PairingMode, PairingSecret, ResumePin, StickToken,
};
pub use session::{
    BootCodes, ConsoleCode, SessionError, StickAttempts, TypedAttempts, DEFAULT_CODE_LENGTH,
};
pub use tls::{Fingerprint, Identity, HANDSHAKE_TIMEOUT};

#[derive(Debug, thiserror::Error)]
pub enum PairingError {
    #[error("The setup deadline elapsed")]
    Timeout,
    #[error("The pairing protocol was not accepted")]
    Protocol,
    #[error("Pairing authentication failed")]
    Authentication,
    #[error("The box is busy")]
    Busy,
    #[error("The box closed without confirming: the code or token was wrong, or the box paired and its last reply was lost")]
    Unconfirmed,
    #[error("The box has already paired; if no paired connection exists, restart the box and pair again")]
    AlreadyPaired,
    #[error("Could not generate a setup secret")]
    Random,
    #[error("The pairing connection failed")]
    Io(#[from] std::io::Error),
    #[error("Could not configure setup TLS")]
    Tls(#[from] rustls::Error),
    #[error(transparent)]
    Session(#[from] SessionError),
}
