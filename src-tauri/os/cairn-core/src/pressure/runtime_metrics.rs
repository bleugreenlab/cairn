//! Stable tokio runtime metrics.
//!
//! Only metrics that compile WITHOUT the `tokio_unstable` cfg (which a shipped
//! build cannot set) are collected. On the workspace's pinned tokio (1.49) that
//! is exactly: `num_workers`, `num_alive_tasks`, `global_queue_depth`, and the
//! per-worker `worker_total_busy_duration` (gated on 64-bit atomics via
//! `cfg_64bit_metrics!`, NOT on `tokio_unstable`). Verified against the pinned
//! source: `spawned_tasks_count`, `worker_mean_poll_time`, and
//! `io_driver_ready_count` are all behind `feature! { #![all(tokio_unstable,
//! ...)] }` in 1.49, so they are deliberately omitted here.

use tokio::runtime::RuntimeMetrics;

/// A point-in-time read of the stable tokio runtime metrics.
#[derive(Debug, Clone, Copy)]
pub struct RuntimeSnapshot {
    pub(crate) num_workers: usize,
    pub num_alive_tasks: usize,
    pub global_queue_depth: usize,
    /// Sum of every worker's cumulative busy duration, in nanoseconds. `None`
    /// on targets without 64-bit atomics, where the underlying metric does not
    /// exist (every Cairn target has them, so this is `Some` in practice).
    pub(crate) total_worker_busy_nanos: Option<u128>,
}

impl RuntimeSnapshot {
    /// Read the stable metrics from a runtime's [`RuntimeMetrics`] handle.
    pub fn read(metrics: &RuntimeMetrics) -> Self {
        let num_workers = metrics.num_workers();
        Self {
            num_workers,
            num_alive_tasks: metrics.num_alive_tasks(),
            global_queue_depth: metrics.global_queue_depth(),
            total_worker_busy_nanos: total_worker_busy_nanos(metrics, num_workers),
        }
    }

    /// Mean busy ratio across workers between two snapshots: busy-time delta /
    /// (wall elapsed x workers). ~1.0 means every worker was fully busy the
    /// whole interval. `None` when either snapshot lacks the busy metric or the
    /// denominator is zero.
    pub fn busy_ratio_since(&self, prev: &RuntimeSnapshot, elapsed_nanos: u128) -> Option<f64> {
        let now = self.total_worker_busy_nanos?;
        let then = prev.total_worker_busy_nanos?;
        let workers = self.num_workers.max(1) as u128;
        let denom = elapsed_nanos.checked_mul(workers)?;
        if denom == 0 {
            return None;
        }
        Some(now.saturating_sub(then) as f64 / denom as f64)
    }
}

#[cfg(target_has_atomic = "64")]
fn total_worker_busy_nanos(metrics: &RuntimeMetrics, num_workers: usize) -> Option<u128> {
    let mut total = 0u128;
    for worker in 0..num_workers {
        total += metrics.worker_total_busy_duration(worker).as_nanos();
    }
    Some(total)
}

#[cfg(not(target_has_atomic = "64"))]
fn total_worker_busy_nanos(_metrics: &RuntimeMetrics, _num_workers: usize) -> Option<u128> {
    None
}
