use super::CancelCause;
use crate::runtime::FleetRuntime;
use crate::RequestIdentity;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::collections::HashMap;
use std::sync::Arc;

pub struct PlacementStop {
    stopped: tokio::sync::watch::Sender<bool>,
    cause: std::sync::OnceLock<CancelCause>,
}

impl Default for PlacementStop {
    fn default() -> Self {
        let (stopped, _) = tokio::sync::watch::channel(false);
        Self {
            stopped,
            cause: std::sync::OnceLock::new(),
        }
    }
}

impl PlacementStop {
    pub fn stop_because(&self, cause: CancelCause) {
        let _ = self.cause.set(cause);
        self.stop();
    }

    pub fn cause(&self) -> CancelCause {
        self.cause.get().cloned().unwrap_or(CancelCause::Unrecorded)
    }

    pub fn stop(&self) {
        self.stopped.send_replace(true);
    }

    pub fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    pub fn stopped(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut observed = self.stopped.subscribe();
            let _ = observed.wait_for(|stopped| *stopped).await;
        })
    }

    pub async fn until<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.stopped() => None,
            result = work => Some(result),
        }
    }
}

pub struct RunnerStop {
    pub stopped_at: tokio::sync::watch::Sender<Option<u64>>,
}

impl Default for RunnerStop {
    fn default() -> Self {
        let (stopped_at, _) = tokio::sync::watch::channel(None);
        Self { stopped_at }
    }
}

impl RunnerStop {
    pub fn begin(&self, at_unix_ms: u64) {
        self.stopped_at.send_if_modified(|stopped_at| {
            if stopped_at.is_some() {
                return false;
            }
            *stopped_at = Some(at_unix_ms);
            true
        });
    }

    pub fn at(&self) -> Option<u64> {
        *self.stopped_at.borrow()
    }

    pub async fn stopped(&self) -> u64 {
        let mut observed = self.stopped_at.subscribe();
        let stopped_at = observed
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|at| *at);
        match stopped_at {
            Some(at) => at,
            None => std::future::pending().await,
        }
    }
}

// WHY: One lock covers both maps, so a stop keeping a batch and an owner withdrawing an
// unrecorded hold cannot interleave.
#[derive(Default)]
pub struct RunBatchHolds {
    pub counts: HashMap<String, usize>,
    pub left_running: HashMap<String, (String, String, u64)>,
}

// WHY: The next runner adopts the batch's result through its durable row. Take the hold
// before writing that row, so no stop can land between a committed row and its hold.
pub struct RunBatchHold<H> {
    fleet: Arc<FleetRuntime<H>>,
    request_id: String,
    released: bool,
}

impl<H> RunBatchHold<H> {
    pub fn withdraw_unrecorded(mut self) {
        self.released = true;
        let kept = {
            let mut holds = self.fleet.run_batch_holds.lock().unwrap();
            release_count(&mut holds.counts, &self.request_id);
            if holds.counts.contains_key(&self.request_id) {
                None
            } else {
                holds.left_running.remove(&self.request_id)
            }
        };
        if let Some((attempt_id, executor_id, generation)) = kept {
            log::info!(
                "cancelling request {} on {}: the stop left it running, but its durable row was never written",
                self.request_id,
                self.fleet.executor_name_for_text(&executor_id)
            );
            let _ = self.fleet.send_to(
                &executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id: self.request_id.clone(),
                    attempt_id,
                },
            );
        }
    }
}

fn release_count(counts: &mut HashMap<String, usize>, request_id: &str) {
    if let Some(count) = counts.get_mut(request_id) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            counts.remove(request_id);
        }
    }
}

impl<H> Drop for RunBatchHold<H> {
    fn drop(&mut self) {
        if self.released || self.fleet.runner_stop.at().is_some() {
            return;
        }
        release_count(
            &mut self.fleet.run_batch_holds.lock().unwrap().counts,
            &self.request_id,
        );
    }
}

impl<H> FleetRuntime<H> {
    pub fn hold_run_batch(self: &Arc<Self>, request_id: &str) -> RunBatchHold<H> {
        *self
            .run_batch_holds
            .lock()
            .unwrap()
            .counts
            .entry(request_id.to_owned())
            .or_default() += 1;
        RunBatchHold {
            fleet: self.clone(),
            request_id: request_id.to_owned(),
            released: false,
        }
    }

    // WHY: The colocated executor shuts down with this runner, so no later runner can
    // adopt a batch there.
    pub fn run_batch_shutdown(
        &self,
        identity: &RequestIdentity,
        executor_id: &str,
        generation: u64,
    ) -> bool {
        if executor_id == COLOCATED_EXECUTOR_ID {
            return false;
        }
        {
            let mut holds = self.run_batch_holds.lock().unwrap();
            if !holds.counts.contains_key(&identity.0) {
                return false;
            }
            holds.left_running.insert(
                identity.0.clone(),
                (identity.1.clone(), executor_id.to_owned(), generation),
            );
        }
        log::info!(
            "left request {} running on {} for the next runner: a durable run-batch row claims it",
            identity.0,
            self.executor_name_for_text(executor_id)
        );
        true
    }

    pub fn left_running_at_stop(&self, request_id: &str) -> bool {
        self.run_batch_holds
            .lock()
            .unwrap()
            .left_running
            .contains_key(request_id)
    }
}

pub fn describe_runner_stop(stopped_at_unix_ms: u64) -> String {
    cairn_platform::clock::stamp_millis_with_seconds(stopped_at_unix_ms as i64)
        .unwrap_or_else(|| format!("unix ms {stopped_at_unix_ms}"))
}
