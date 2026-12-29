use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("this device is no longer enrolled with the runner")]
    Revoked,
    #[error("this device's enrollment expired; enroll it again")]
    Expired,
    #[error("this device was enrolled without host details; enroll it again")]
    MissingHostFacts,
    #[error("this device is on a machine that runs Cairn executor work, so it cannot be a remote GUI device")]
    ExecutorHost,
    #[error("this enrollment code was approved for a different machine")]
    WrongMachine,
    #[error("this enrollment is reserved until Cairn has moved to another machine")]
    Reserved,
    #[error("{0}")]
    Offline(Offline),
    #[error("the runner answered HTTP {0}")]
    Http(u16),
    #[error(
        "the TLS session is not the one the runner challenged; the connection is being relayed"
    )]
    ChannelBinding,
    #[error("the device key no longer matches its enrollment; re-provision this device")]
    DeviceKeyChanged,
    #[error("{0}")]
    Protocol(String),
    #[error("the GUI bundle needs a newer client: {0}")]
    IncompatibleBundle(String),
    #[error("the GUI bundle is not intact: {0}")]
    Bundle(String),
    #[error(transparent)]
    Key(crate::key::KeyError),
    #[error("device files: {0}")]
    Io(#[from] io::Error),
}

impl From<crate::key::KeyError> for Error {
    fn from(error: crate::key::KeyError) -> Self {
        match error {
            crate::key::KeyError::PublicKeyMismatch => Self::DeviceKeyChanged,
            other => Self::Key(other),
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub struct Offline {
    pub reason: String,
    pub refused_pin: Option<String>,
    pub expected_pin: String,
}

impl std::fmt::Display for Offline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.refused_pin {
            Some(presented) => write!(
                f,
                "the runner presented certificate {presented}, but {} is pinned",
                self.expected_pin
            ),
            None => write!(f, "the runner is unreachable: {}", self.reason),
        }
    }
}
