//! The live line of a running MCP-tool item: how long it has run, and the
//! latest progress its server reported (`notifications/progress`).
//!
//! It travels the run's existing live-tail channel, a `run-output` event on
//! the item's own stream, marked `stream: "progress"`. A progress event is a
//! snapshot that replaces the last one rather than a chunk that appends, and it
//! is re-sent on a heartbeat, so a transcript opened mid-call is current within
//! one beat. The item's batch control keeps the same latest line for the
//! batch's page (`cairn:~/batches/<id>`).
//!
//! Progress is display only: nothing here reaches the item's outcome, its
//! bound, or its error flag.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cairn_core::internal::callback::run_context::RunContext;
use cairn_core::internal::gateway::{McpProgress, McpProgressSink};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::EventEmitter;

use super::types::{RunCompletePayload, RunOutputPayload};

/// The `stream` a progress snapshot travels on, beside `stdout` and `stderr`.
const PROGRESS_STREAM: &str = "progress";

/// How often the live line is re-sent while nothing new arrives.
const HEARTBEAT: Duration = Duration::from_secs(10);

/// One running MCP-tool item's live line, published from its start until it
/// is dropped, when its stream is marked complete.
pub(super) struct McpProgressRelay(Arc<Relay>);

struct Relay {
    emitter: Arc<dyn EventEmitter>,
    /// `None` without a run context: there is no transcript to show it on.
    run_id: Option<String>,
    stream_id: String,
    /// The batch request and this item's index in it, for the batch's page.
    batch: Option<(String, usize)>,
    started_ms: i64,
    latest: Mutex<Option<String>>,
}

impl Relay {
    fn publish(&self) {
        let Some(run_id) = &self.run_id else {
            return;
        };
        let line = self
            .latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let _ = self.emitter.emit(
            "run-output",
            serde_json::to_value(RunOutputPayload {
                run_id: run_id.clone(),
                tool_use_id: self.stream_id.clone(),
                chunk: line.unwrap_or_default(),
                stream: PROGRESS_STREAM.to_string(),
                started_ms: Some(self.started_ms),
            })
            .unwrap_or_default(),
        );
    }

    fn report(&self, progress: McpProgress) {
        let Some(line) = progress.line() else {
            return;
        };
        *self.latest.lock().unwrap_or_else(|p| p.into_inner()) = Some(line.clone());
        if let Some((request_id, index)) = &self.batch {
            super::detached::note_item_progress(request_id, *index, line);
        }
        self.publish();
    }
}

impl McpProgressRelay {
    /// The relay for the item streaming as `stream_id`, starting now.
    pub(super) fn new(
        orch: &Orchestrator,
        run_context: Option<&RunContext>,
        stream_id: &str,
        batch_request_id: Option<&str>,
    ) -> Self {
        Self(Arc::new(Relay {
            emitter: orch.services.emitter.clone(),
            run_id: run_context.map(|context| context.run_id.clone()),
            stream_id: stream_id.to_string(),
            batch: batch_request_id
                .zip(super::checks::run_item_index(stream_id))
                .map(|(request_id, index)| (request_id.to_string(), index)),
            started_ms: chrono::Utc::now().timestamp_millis(),
            latest: Mutex::new(None),
        }))
    }

    /// The sink a gateway call hands each progress report to.
    pub(super) fn sink(&self) -> McpProgressSink {
        let relay = self.0.clone();
        Arc::new(move |progress| relay.report(progress))
    }

    /// Run `call`, publishing the live line at once and on every heartbeat
    /// until it ends. The line carries when the item started, so a server that
    /// reports nothing still shows how long it has run.
    pub(super) async fn alongside<F: Future>(&self, call: F) -> F::Output {
        tokio::pin!(call);
        let mut heartbeat = tokio::time::interval(HEARTBEAT);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                output = &mut call => return output,
                _ = heartbeat.tick() => self.0.publish(),
            }
        }
    }
}

impl Drop for McpProgressRelay {
    fn drop(&mut self) {
        let Some(run_id) = &self.0.run_id else {
            return;
        };
        let _ = self.0.emitter.emit(
            "run-complete",
            serde_json::to_value(RunCompletePayload {
                run_id: run_id.clone(),
                tool_use_id: self.0.stream_id.clone(),
                exit_code: None,
                timed_out: false,
            })
            .unwrap_or_default(),
        );
    }
}
