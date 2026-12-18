// WHY: Shipped builds cannot set `tokio_unstable`; collect only metrics available on stable Tokio.

use tokio::runtime::RuntimeMetrics;

#[derive(Debug, Clone, Copy)]
pub struct RuntimeSnapshot {
    pub(crate) num_workers: usize,
    pub num_alive_tasks: usize,
    pub global_queue_depth: usize,
    pub(crate) total_worker_busy_nanos: Option<u128>,
}

impl RuntimeSnapshot {
    pub fn read(metrics: &RuntimeMetrics) -> Self {
        let num_workers = metrics.num_workers();
        Self {
            num_workers,
            num_alive_tasks: metrics.num_alive_tasks(),
            global_queue_depth: metrics.global_queue_depth(),
            total_worker_busy_nanos: total_worker_busy_nanos(metrics, num_workers),
        }
    }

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
