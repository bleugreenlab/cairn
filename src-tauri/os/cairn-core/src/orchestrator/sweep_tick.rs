use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use tracing::Instrument;

pub struct SweepTick {
    span: tracing::Span,
    parts: Mutex<Vec<(&'static str, Duration)>>,
}

impl SweepTick {
    pub fn start() -> Arc<Self> {
        Arc::new(Self {
            span: tracing::info_span!(
                target: "profiler",
                "process_sweep",
                sweeps = tracing::field::Empty,
                slowest = tracing::field::Empty,
                slowest_ms = tracing::field::Empty,
            ),
            parts: Mutex::default(),
        })
    }

    pub async fn time<F: Future>(&self, name: &'static str, sweep: F) -> F::Output {
        let started = Instant::now();
        let output = sweep.instrument(self.span.clone()).await;
        self.add(name, started.elapsed());
        output
    }

    pub fn run<T>(&self, name: &'static str, sweep: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let output = self.span.in_scope(sweep);
        self.add(name, started.elapsed());
        output
    }

    pub async fn blocking(
        self: &Arc<Self>,
        sweeps: impl FnOnce(&Self) + Send + 'static,
    ) -> Result<(), tokio::task::JoinError> {
        let tick = self.clone();
        let queued = Instant::now();
        tokio::task::spawn_blocking(move || {
            tick.add("blocking_pool_wait", queued.elapsed());
            sweeps(&tick);
        })
        .await
    }

    fn add(&self, name: &'static str, elapsed: Duration) {
        let mut parts = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        match parts.iter_mut().find(|(seen, _)| *seen == name) {
            Some((_, total)) => *total += elapsed,
            None => parts.push((name, elapsed)),
        }
    }
}

impl Drop for SweepTick {
    fn drop(&mut self) {
        let parts = self.parts.get_mut().unwrap_or_else(PoisonError::into_inner);
        let Some((slowest, elapsed)) = parts.iter().max_by_key(|(_, elapsed)| *elapsed) else {
            return;
        };
        let sweeps = parts
            .iter()
            .map(|(name, elapsed)| format!("{name}={:.1}", elapsed.as_secs_f64() * 1000.0))
            .collect::<Vec<_>>()
            .join(",");
        self.span.record("sweeps", sweeps.as_str());
        self.span.record("slowest", *slowest);
        self.span.record(
            "slowest_ms",
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        );
    }
}
