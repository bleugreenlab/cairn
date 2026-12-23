use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use tracing::Instrument;

pub(super) struct SweepTick {
    span: tracing::Span,
    parts: Mutex<Vec<(&'static str, Duration)>>,
}

impl SweepTick {
    pub(super) fn start() -> Arc<Self> {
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

    pub(super) async fn time<F: Future>(&self, name: &'static str, sweep: F) -> F::Output {
        let started = Instant::now();
        let output = sweep.instrument(self.span.clone()).await;
        self.add(name, started.elapsed());
        output
    }

    pub(super) fn run<T>(&self, name: &'static str, sweep: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let output = self.span.in_scope(sweep);
        self.add(name, started.elapsed());
        output
    }

    pub(super) async fn blocking(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn each_sub_sweeps_time_lands_under_its_own_name() {
        let capture = cairn_common::logging::ProfilerCapture::install();
        let tick = SweepTick::start();
        for _ in 0..2 {
            tick.time("slow_async", tokio::time::sleep(Duration::from_millis(250)))
                .await;
        }
        tick.time("quick_async", tokio::time::sleep(Duration::from_millis(5)))
            .await;
        tick.blocking(|tick| tick.run("blocking", || ()))
            .await
            .unwrap();
        drop(tick);

        let spans = capture.span_meta("process_sweep");
        assert_eq!(spans.len(), 1, "{spans:?}");
        assert_eq!(
            spans[0]["sweeps"],
            "slow_async=500.0,quick_async=5.0,blocking_pool_wait=0.0,blocking=0.0"
        );
        assert_eq!(spans[0]["slowest"], "slow_async");
        assert_eq!(spans[0]["slowest_ms"], 500);
    }
}
