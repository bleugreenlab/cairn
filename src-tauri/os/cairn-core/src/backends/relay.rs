use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_models::interface::relay::RelayDoor;

pub struct RelayRequest<'a> {
    pub model: &'a str,
    pub door: RelayDoor,
    pub requester: &'a str,
    pub wait: RelayWait<'a>,
}

pub struct RelayWait<'a> {
    pub budget: Duration,
    pub cancel: Arc<AtomicBool>,
    pub waiting: &'a mut (dyn FnMut(&str) + Send),
}

impl RelayWait<'_> {
    pub fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayRefusal {
    Unavailable(String),
    WaitExpired(String),
    Cancelled(String),
}

impl RelayRefusal {
    pub fn message(&self) -> &str {
        match self {
            Self::Unavailable(message) | Self::WaitExpired(message) | Self::Cancelled(message) => {
                message
            }
        }
    }

    #[doc(hidden)]
    pub fn of_wait(error: String, wait: &RelayWait<'_>, started: Instant) -> Self {
        if wait.cancelled() {
            Self::Cancelled(error)
        } else if started.elapsed() >= wait.budget {
            Self::WaitExpired(error)
        } else {
            Self::Unavailable(error)
        }
    }
}

impl std::fmt::Display for RelayRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}
