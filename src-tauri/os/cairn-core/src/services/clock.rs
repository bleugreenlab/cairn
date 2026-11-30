//! Clock service for time-related operations.
//!
//! Abstracts time to enable deterministic testing.

use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(test, feature = "test-utils"))]
use mockall::automock;

/// Trait for getting current time.
///
/// This abstraction allows tests to inject a fixed time,
/// making time-dependent logic deterministic.
#[cfg_attr(any(test, feature = "test-utils"), automock)]
pub trait Clock: Send + Sync {
    /// Get the current Unix timestamp in seconds.
    fn now(&self) -> i64;

    /// Get the current Unix timestamp in seconds as u64.
    fn now_u64(&self) -> u64;
}

/// Production clock implementation using system time.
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
