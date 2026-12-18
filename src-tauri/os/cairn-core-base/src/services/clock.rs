use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(test, feature = "test-utils"))]
use mockall::automock;

#[cfg_attr(any(test, feature = "test-utils"), automock)]
pub trait Clock: Send + Sync {
    fn now(&self) -> i64;

    fn now_u64(&self) -> u64;
}

pub struct RealClock;

impl Clock for RealClock {
    fn now(&self) -> i64 {
        chrono::Utc::now().timestamp()
    }

    fn now_u64(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }
}
