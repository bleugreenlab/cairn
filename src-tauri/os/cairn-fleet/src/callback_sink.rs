use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CrossingRerun, RunnerCallback, RunnerCallbackResult, SandboxDenial,
};
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::handoff::HandoffClosed;
use cairn_core_base::run_context::RunContext;
use futures_util::future::BoxFuture;
use std::collections::HashMap;
use std::sync::Arc;

pub struct SandboxCallback<'a> {
    pub stream_id: Option<&'a str>,
    pub command: &'a str,
    pub denial: &'a SandboxDenial,
    pub reported_denial: Option<&'a str>,
    pub rerun: Option<&'a CrossingRerun>,
    pub request: Option<&'a CallbackRequest>,
    pub run_context: Option<&'a RunContext>,
    pub run_batch_request_id: Option<&'a str>,
    pub executor_id: Option<&'a str>,
    pub live_checkout: bool,
    pub closed: tokio::sync::watch::Receiver<Option<HandoffClosed>>,
}

pub trait CallbackSink: Send + Sync {
    fn verify_service_relay(
        &self,
        token: &str,
        executor_id: &str,
    ) -> Result<VerifiedServiceRun, String>;

    fn output_progress(
        &self,
        owner: &cairn_uri::OutputOwner,
        generation: &str,
        committed_offset: u64,
    );

    fn process_output(&self, run_id: &str, stream_id: &str, payload: &str);
    fn item_started(&self, request_id: &str, index: usize);
    fn item_finished(&self, request_id: &str, index: usize, succeeded: bool);
    fn cache_checkpoint<'a>(
        &'a self,
        job_id: &'a str,
        command: &'a str,
        exit_code: Option<i32>,
    ) -> BoxFuture<'a, ()>;

    fn sandbox_denied<'a>(
        &'a self,
        context: SandboxCallback<'a>,
    ) -> BoxFuture<'a, RunnerCallbackResult>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceIncarnation {
    pub project_id: String,
    pub owner_key: String,
    pub service: String,
    pub generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedServiceRun {
    pub run_id: String,
    pub incarnation: ServiceIncarnation,
    pub standing: bool,
}

#[derive(Clone)]
pub struct RunnerCallbackContext {
    pub request: Option<cairn_common::protocol::CallbackRequest>,
    pub run_context: Option<cairn_core_base::run_context::RunContext>,
    pub check_status_board: Option<Arc<dyn crate::CheckProgress>>,
    pub run_batch_request_id: Option<String>,
    pub live_checkout: bool,
    pub executor_binding: Option<RunnerContextExecutorBinding>,
    pub output: crate::output_guard::SharedRelayedOutput,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunnerContextExecutorBinding {
    pub executor_id: String,
    pub link: BatchLink,
    pub request_id: String,
    pub attempt_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchLink {
    Bound(u64),
    Detached { generation: u64, at_unix_ms: u64 },
}

impl BatchLink {
    pub fn generation(self) -> u64 {
        match self {
            Self::Bound(generation) | Self::Detached { generation, .. } => generation,
        }
    }
}

pub fn check_index_from_stream_id(stream_id: &str) -> Option<usize> {
    stream_id
        .rsplit_once(":check-")
        .and_then(|(_, index)| index.parse().ok())
}

pub async fn dispatch_batch_callback(
    orch: &dyn CallbackSink,
    context: RunnerCallbackContext,
    closed: tokio::sync::watch::Receiver<Option<HandoffClosed>>,
    callback: RunnerCallback,
) -> RunnerCallbackResult {
    match callback {
        RunnerCallback::ProcessItemStarted { stream_id, .. } => {
            if let Some(board) = context.check_status_board {
                if let Some(index) = check_index_from_stream_id(&stream_id) {
                    board.transition(index, "running", None);
                }
            } else if let Some(request_id) = context.run_batch_request_id.as_deref() {
                if let Some(index) = cairn_common::run_contract::run_item_index(&stream_id) {
                    orch.item_started(request_id, index);
                }
            }
            RunnerCallbackResult::Completed
        }
        RunnerCallback::ProcessItemCompleted {
            stream_id,
            succeeded,
            exit_code,
            timed_out,
            duration_ms,
            ..
        } => {
            // WHY: Storage enforcement and cleanup can still replace the batch outcome.
            if let Some(board) = context.check_status_board {
                if let Some(index) = check_index_from_stream_id(&stream_id) {
                    let exit = match exit_code {
                        Some(code) => format!("exit {code}"),
                        None if timed_out => "timed out".into(),
                        None => "no exit code".into(),
                    };
                    board.transition(
                        index,
                        "finished",
                        Some(format!(
                            "finished in {} ({exit}); awaiting recording",
                            cairn_core_base::duration::human_duration(duration_ms)
                        )),
                    );
                }
            } else if let Some(request_id) = context.run_batch_request_id.as_deref() {
                if let Some(index) = cairn_common::run_contract::run_item_index(&stream_id) {
                    orch.item_finished(request_id, index, succeeded);
                }
            }
            RunnerCallbackResult::Completed
        }
        RunnerCallback::SandboxDenied {
            stream_id,
            command,
            denial,
            reported_denial,
            rerun,
            ..
        } => {
            let result = CallbackSink::sandbox_denied(
                orch,
                SandboxCallback {
                    stream_id: stream_id.as_deref(),
                    command: &command,
                    denial: &denial,
                    reported_denial: reported_denial.as_deref(),
                    rerun: rerun.as_ref(),
                    request: context.request.as_ref(),
                    run_context: context.run_context.as_ref(),
                    run_batch_request_id: context.run_batch_request_id.as_deref(),
                    executor_id: context
                        .executor_binding
                        .as_ref()
                        .map(|binding| binding.executor_id.as_str()),
                    live_checkout: context.live_checkout,
                    closed,
                },
            )
            .await;
            if matches!(result, RunnerCallbackResult::Allowed) {
                if let Some(stream_id) = stream_id.as_deref() {
                    let capture = context.output.lock().unwrap().capture.clone();
                    if let Some(capture) = capture {
                        capture.lock().await.expect_rerun(stream_id);
                    }
                }
            }
            result
        }
        RunnerCallback::CacheCheckpoint {
            command, exit_code, ..
        } => {
            if let Some(run_context) = context.run_context {
                orch.cache_checkpoint(&run_context.job_id, &command, exit_code)
                    .await;
            }
            RunnerCallbackResult::Completed
        }
        RunnerCallback::ProcessEvent { .. } => unreachable!("handled above"),
    }
}

const CLOSED_RUNNER_CONTEXT_MEMORY: usize = 4_096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContextEnding {
    Settled,
    Cancelled,
    NotReannounced { executor: String, generation: u64 },
    Ended,
}

#[derive(Default)]
pub struct ClosedRunnerContexts {
    order: std::collections::VecDeque<[u8; 32]>,
    // WHY: The raw capability must not outlive its scrub registration.
    endings: HashMap<[u8; 32], (ContextEnding, u64)>,
}

impl ClosedRunnerContexts {
    pub fn key(runner_context_id: &str) -> [u8; 32] {
        use sha2::Digest as _;
        sha2::Sha256::digest(runner_context_id.as_bytes()).into()
    }

    pub fn record(&mut self, runner_context_id: &str, ending: ContextEnding, at_unix_ms: u64) {
        let key = Self::key(runner_context_id);
        if self.endings.insert(key, (ending, at_unix_ms)).is_some() {
            return;
        }
        self.order.push_back(key);
        while self.order.len() > CLOSED_RUNNER_CONTEXT_MEMORY {
            if let Some(oldest) = self.order.pop_front() {
                self.endings.remove(&oldest);
            }
        }
    }

    fn ending(&self, runner_context_id: &str) -> Option<&(ContextEnding, u64)> {
        self.endings.get(&Self::key(runner_context_id))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn keys(&self) -> impl Iterator<Item = &[u8; 32]> {
        self.endings.keys()
    }
}

fn rfc3339(unix_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(unix_ms as i64).map_or_else(
        || format!("{unix_ms} ms"),
        |at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    )
}

impl ClosedRunnerContexts {
    pub fn describe(&self, runner_context_id: &str) -> String {
        match self.ending(runner_context_id) {
            Some((ContextEnding::Settled, at)) => format!(
                "the batch that held this relay settled at {}",
                rfc3339(*at)
            ),
            Some((ContextEnding::Cancelled, at)) => format!(
                "the batch that held this relay was cancelled at {}",
                rfc3339(*at)
            ),
            Some((
                ContextEnding::NotReannounced {
                    executor,
                    generation,
                },
                at,
            )) => format!(
                "relay revoked: executor {executor} reattached at {} (link {generation}) without announcing this batch",
                rfc3339(*at)
            ),
            Some((ContextEnding::Ended, at)) => format!(
                "the batch that held this relay ended at {} without settling",
                rfc3339(*at)
            ),
            None => format!(
                "unknown runner callback context: not issued by this runner process, or ended before the last {CLOSED_RUNNER_CONTEXT_MEMORY} closures it remembers"
            ),
        }
    }
}

pub fn authorize_mcp_relay(
    contexts: &std::sync::Mutex<HashMap<String, RunnerContextEntry>>,
    executor_id: &str,
    generation: u64,
    runner_context_id: &str,
    request: &mut CallbackRequest,
    describe_unheld: impl FnOnce() -> String,
) -> Result<(), String> {
    if request.thread_id.is_some() {
        return Err("relayed MCP requests cannot select a thread identity".into());
    }
    let contexts = contexts.lock().unwrap();
    let Some(context) = contexts.get(runner_context_id).map(|entry| &entry.context) else {
        drop(contexts);
        return Err(describe_unheld());
    };
    let binding = context.executor_binding.as_ref().ok_or_else(|| {
        "runner callback context is not bound to an active process batch".to_string()
    })?;
    if binding.executor_id != executor_id {
        return Err("runner callback context belongs to a different executor session".into());
    }
    match binding.link {
        BatchLink::Bound(bound) if bound == generation => {}
        BatchLink::Bound(_) => {
            return Err("runner callback context belongs to a different executor session".into())
        }
        BatchLink::Detached { at_unix_ms, .. } => {
            return Err(format!(
                "relay detached by a link loss at {}; the executor has not reattached",
                rfc3339(at_unix_ms)
            ))
        }
    }
    let expected_run_id = context
        .request
        .as_ref()
        .and_then(|request| request.run_id.as_deref())
        .or_else(|| {
            context
                .run_context
                .as_ref()
                .map(|context| context.run_id.as_str())
        });
    let Some(run_id) = expected_run_id.filter(|run_id| request.run_id.as_deref() == Some(*run_id))
    else {
        return Err("relayed MCP request run identity does not match its process batch".into());
    };
    cairn_core_base::callback_binding::bind_request_to_run(request, run_id)
}

pub struct RunnerContextEntry {
    pub context: RunnerCallbackContext,
    pub closed: tokio::sync::watch::Sender<Option<HandoffClosed>>,
    _capability: Option<cairn_common::security::SecretGuard<'static>>,
}

impl Drop for RunnerContextEntry {
    fn drop(&mut self) {
        self.close(HandoffClosed::ContextDropped);
    }
}

impl RunnerContextEntry {
    pub fn close(&self, cause: HandoffClosed) {
        self.closed.send_if_modified(|closed| {
            if closed.is_some() {
                return false;
            }
            *closed = Some(cause);
            true
        });
    }

    pub fn detach(&mut self, at_unix_ms: u64) {
        let Some(binding) = self.context.executor_binding.as_mut() else {
            return;
        };
        binding.link = BatchLink::Detached {
            generation: binding.link.generation(),
            at_unix_ms,
        };
        self.close(HandoffClosed::ExecutorLinkDropped);
        self.closed = tokio::sync::watch::channel(None).0;
    }

    pub fn new(runner_context_id: &str, batch_label: &str, context: RunnerCallbackContext) -> Self {
        use cairn_common::security::{registry, SecretCategory, SecretId, SecretMaterial};

        // WHY: A duplicate registry id replaces the registered forms, and capability bytes cannot enter registry metadata.
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let id = SecretId::new(format!("batch-capability:{batch_label}:{sequence}"));
        let capability = match registry().register(
            id.clone(),
            SecretCategory::BatchCapability,
            "per-batch executor relay capability",
            SecretMaterial::from_string(runner_context_id.to_string()),
        ) {
            Ok(guard) => Some(guard),
            Err(error) => {
                log::warn!(
                    "per-batch relay capability {id} was not registered for scrubbing: {error}"
                );
                None
            }
        };
        Self {
            context,
            closed: tokio::sync::watch::channel(None).0,
            _capability: capability,
        }
    }
}

pub fn lock_through_poison<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn authorize_mcp_relay(
        &self,
        executor_id: &str,
        generation: u64,
        runner_context_id: &str,
        request: &mut CallbackRequest,
    ) -> Result<(), String> {
        authorize_mcp_relay(
            &self.runner_contexts,
            executor_id,
            generation,
            runner_context_id,
            request,
            || self.describe_unheld_context(runner_context_id),
        )
    }

    pub fn describe_unheld_context(&self, runner_context_id: &str) -> String {
        let ledger = lock_through_poison(&self.closed_runner_contexts);
        ledger.describe(runner_context_id)
    }

    fn record_context_endings(&self, runner_context_ids: &[String], ending: &ContextEnding) {
        if runner_context_ids.is_empty() {
            return;
        }
        let at = unix_time_ms();
        let mut ledger = lock_through_poison(&self.closed_runner_contexts);
        for id in runner_context_ids {
            ledger.record(id, ending.clone(), at);
        }
    }

    pub fn end_runner_context(&self, runner_context_id: &str) {
        let removed = lock_through_poison(&self.runner_contexts).remove(runner_context_id);
        if removed.is_some() {
            self.record_context_endings(&[runner_context_id.to_string()], &ContextEnding::Ended);
        }
    }

    pub fn executor_context_batch(
        &self,
        executor_id: &str,
        generation: u64,
        runner_context_id: &str,
    ) -> Option<String> {
        let contexts = self.runner_contexts.lock().unwrap();
        let entry = contexts.get(runner_context_id)?;
        if entry.closed.borrow().is_some() {
            return None;
        }
        let binding = entry.context.executor_binding.as_ref()?;
        if binding.executor_id != executor_id || binding.link != BatchLink::Bound(generation) {
            return None;
        }
        Some(binding.request_id.clone())
    }

    pub fn executor_context_run(
        &self,
        executor_id: &str,
        generation: u64,
        runner_context_id: &str,
    ) -> Option<String> {
        let contexts = self.runner_contexts.lock().unwrap();
        let context = &contexts.get(runner_context_id)?.context;
        let binding = context.executor_binding.as_ref()?;
        if binding.executor_id != executor_id || binding.link != BatchLink::Bound(generation) {
            return None;
        }
        context
            .request
            .as_ref()
            .and_then(|request| request.run_id.clone())
            .or_else(|| context.run_context.as_ref().map(|run| run.run_id.clone()))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn holds_runner_context(&self, runner_context_id: &str) -> bool {
        self.runner_contexts
            .lock()
            .unwrap()
            .contains_key(runner_context_id)
    }

    pub fn settle_runner_contexts_for_request(
        &self,
        request_id: &str,
        attempt_id: &str,
    ) -> Vec<String> {
        self.revoke_runner_contexts_for_request(request_id, attempt_id, HandoffClosed::BatchSettled)
    }

    pub fn cancel_runner_contexts_for_request(
        &self,
        request_id: &str,
        attempt_id: &str,
    ) -> Vec<String> {
        self.revoke_runner_contexts_for_request(
            request_id,
            attempt_id,
            HandoffClosed::BatchCancelled,
        )
    }

    pub fn revoke_runner_contexts_for_request(
        &self,
        request_id: &str,
        attempt_id: &str,
        cause: HandoffClosed,
    ) -> Vec<String> {
        let mut revoked = Vec::new();
        self.runner_contexts.lock().unwrap().retain(|id, entry| {
            let matches = entry
                .context
                .executor_binding
                .as_ref()
                .is_some_and(|binding| {
                    binding.request_id == request_id && binding.attempt_id == attempt_id
                });
            if matches {
                entry.close(cause);
                revoked.push(id.clone());
            }
            !matches
        });
        let ending = match cause {
            HandoffClosed::BatchCancelled => ContextEnding::Cancelled,
            HandoffClosed::BatchSettled => ContextEnding::Settled,
            _ => ContextEnding::Ended,
        };
        self.record_context_endings(&revoked, &ending);
        revoked
    }

    pub fn settle_runner_context(&self, id: &str) {
        let removed = self.runner_contexts.lock().unwrap().remove(id);
        if let Some(entry) = removed {
            entry.close(HandoffClosed::BatchSettled);
            self.record_context_endings(&[id.to_string()], &ContextEnding::Settled);
        }
    }

    pub fn resident_relays(
        &self,
    ) -> std::sync::MutexGuard<'_, crate::resident_relay::ResidentRelays> {
        lock_through_poison(&self.resident_relays)
    }

    pub fn relay_link_closed(&self, executor_id: &str, generation: u64) {
        let at = unix_time_ms();
        for entry in self.runner_contexts.lock().unwrap().values_mut() {
            let bound_here = entry
                .context
                .executor_binding
                .as_ref()
                .is_some_and(|binding| {
                    binding.executor_id == executor_id
                        && binding.link == BatchLink::Bound(generation)
                });
            if bound_here {
                entry.detach(at);
            }
        }
        self.resident_relays().detach(executor_id, generation);
        // WHY: A dead link cannot send the exits that would drain its resident scrubbers.
        self.resident_output
            .lock()
            .unwrap()
            .forget_executor(executor_id);
    }

    pub fn reattach_relays(
        &self,
        executor_id: &str,
        generation: u64,
        relays: &[cairn_common::executor_protocol::RelayIdentity],
    ) {
        use cairn_common::executor_protocol::RelayIdentity;
        let current = self
            .connections
            .lock()
            .get(executor_id)
            .map(|connection| connection.generation);
        if current.is_some_and(|current| current != generation) {
            log::warn!(
                "ignored a relay announcement from superseded link {generation} of executor {executor_id}; its current link is {}",
                current.unwrap_or_default()
            );
            return;
        }
        self.resident_relays()
            .reattach(executor_id, generation, relays);
        let announced: HashMap<&str, (&str, &str)> = relays
            .iter()
            .filter_map(|relay| match relay {
                RelayIdentity::Batch {
                    runner_context_id,
                    request_id,
                    attempt_id,
                } => Some((
                    runner_context_id.as_str(),
                    (request_id.as_str(), attempt_id.as_str()),
                )),
                RelayIdentity::Resident { .. } => None,
            })
            .collect();
        let mut revoked = Vec::new();
        self.runner_contexts.lock().unwrap().retain(|id, entry| {
            let Some(binding) = entry.context.executor_binding.as_mut() else {
                return true;
            };
            if binding.executor_id != executor_id || binding.link.generation() > generation {
                return true;
            }
            let same_attempt =
                announced
                    .get(id.as_str())
                    .is_some_and(|(request_id, attempt_id)| {
                        binding.request_id == *request_id && binding.attempt_id == *attempt_id
                    });
            if same_attempt {
                binding.link = BatchLink::Bound(generation);
                return true;
            }
            if binding.link == BatchLink::Bound(generation) {
                return true;
            }
            entry.close(HandoffClosed::ExecutorDidNotReannounce);
            revoked.push(id.clone());
            false
        });
        if revoked.is_empty() {
            return;
        }
        let executor = self
            .executor_public_name(executor_id)
            .unwrap_or_else(|| executor_id.to_string());
        log::warn!(
            "executor {executor} reattached on link {generation} without announcing {} running batch relay(s); revoked",
            revoked.len()
        );
        self.record_context_endings(
            &revoked,
            &ContextEnding::NotReannounced {
                executor,
                generation,
            },
        );
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn closed_runner_context_keys(&self) -> Vec<[u8; 32]> {
        lock_through_poison(&self.closed_runner_contexts)
            .keys()
            .copied()
            .collect()
    }
}

use crate::host::FleetHost;

impl<H> crate::runtime::FleetRuntime<H> {
    // WHY: Sending output through the task lane would deadlock a run waiting for its result on that lane.
    fn handle_process_output(
        &self,
        orch: &dyn CallbackSink,
        context_id: &str,
        stream_id: &str,
        payload: String,
    ) -> RunnerCallbackResult {
        let Some(context) = self
            .runner_contexts
            .lock()
            .unwrap()
            .get(context_id)
            .map(|entry| entry.context.clone())
        else {
            log::debug!(
                "dropping process output for stream {stream_id}: {}",
                self.describe_unheld_context(context_id)
            );
            return RunnerCallbackResult::Completed;
        };
        let payload = context
            .output
            .lock()
            .unwrap()
            .settle_text(stream_id, &payload);
        self.publish_batch_output(
            orch,
            context.run_context.as_ref(),
            context.check_status_board.as_deref(),
            stream_id,
            &payload,
        );
        RunnerCallbackResult::Completed
    }

    pub async fn handle_link_process_output(
        &self,
        orch: &dyn FleetHost,
        executor_id: &str,
        generation: u64,
        callback: RunnerCallback,
    ) -> RunnerCallbackResult {
        let RunnerCallback::ProcessEvent {
            runner_context_id,
            stream_id,
            payload,
            frame,
        } = callback
        else {
            return RunnerCallbackResult::Completed;
        };
        let context = self
            .runner_contexts
            .lock()
            .unwrap()
            .get(&runner_context_id)
            .map(|entry| entry.context.clone());
        if let Some(context) = context {
            let capture = context.output.lock().unwrap().capture.clone();
            if let Some(capture) = capture {
                let mut capture = capture.lock().await;
                let attempt = self
                    .runner_contexts
                    .lock()
                    .unwrap()
                    .get(&runner_context_id)
                    .and_then(|entry| entry.context.executor_binding.as_ref())
                    .filter(|binding| {
                        binding.executor_id == executor_id
                            && binding.request_id == capture.request_id
                            && binding.link == BatchLink::Bound(generation)
                    })
                    .map(|binding| binding.attempt_id.clone());
                let Some(attempt) = attempt else {
                    return RunnerCallbackResult::Completed;
                };
                if !capture.granted {
                    return RunnerCallbackResult::Completed;
                }
                if capture
                    .receive(orch, &attempt, &stream_id, &payload, frame.as_ref())
                    .await
                {
                    return RunnerCallbackResult::Completed;
                }
            }
        }
        if !payload.is_empty() {
            return self.handle_process_output(orch, &runner_context_id, &stream_id, payload);
        }
        RunnerCallbackResult::Completed
    }

    fn publish_batch_output(
        &self,
        orch: &dyn CallbackSink,
        run_context: Option<&cairn_core_base::run_context::RunContext>,
        check_status_board: Option<&dyn crate::CheckProgress>,
        stream_id: &str,
        payload: &str,
    ) {
        self.note_operator_output(stream_id, payload);
        if !payload.is_empty() {
            if let Some(board) = check_status_board {
                board.note_output(payload);
            }
        }
        if let Some(run_context) = run_context {
            if let Some(board) = check_status_board {
                if let Some(index) = stream_id
                    .rsplit(":check-")
                    .next()
                    .and_then(|value| value.parse().ok())
                {
                    board.transition(index, "running", None);
                }
            }
            if !payload.is_empty() {
                orch.process_output(&run_context.run_id, stream_id, payload);
            }
        }
    }

    pub async fn handle_runner_callback(
        &self,
        orch: &dyn CallbackSink,
        callback: RunnerCallback,
    ) -> RunnerCallbackResult {
        if let RunnerCallback::ProcessEvent {
            runner_context_id,
            stream_id,
            payload,
            ..
        } = callback
        {
            return self.handle_process_output(orch, &runner_context_id, &stream_id, payload);
        }
        let context_id = match &callback {
            RunnerCallback::SandboxDenied {
                runner_context_id, ..
            }
            | RunnerCallback::CacheCheckpoint {
                runner_context_id, ..
            }
            | RunnerCallback::ProcessItemStarted {
                runner_context_id, ..
            }
            | RunnerCallback::ProcessItemCompleted {
                runner_context_id, ..
            } => runner_context_id,
            RunnerCallback::ProcessEvent { .. } => unreachable!("handled above"),
        };
        // WHY: Subscribe under the lookup lock so closure cannot race past the receiver.
        let Some((context, closed)) = self
            .runner_contexts
            .lock()
            .unwrap()
            .get(context_id)
            .map(|entry| (entry.context.clone(), entry.closed.subscribe()))
        else {
            return RunnerCallbackResult::Failed {
                diagnostic: self.describe_unheld_context(context_id),
            };
        };
        dispatch_batch_callback(orch, context, closed, callback).await
    }
}

#[cfg(test)]
mod relay_binding_tests {
    use super::*;
    use crate::enrollment::ExecutorHello;
    use crate::testing::{
        announced, authorize, fleet_entry, insert_bound_relay_context, relay_request,
    };
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    fn attach_colocated(pool: &std::sync::Arc<crate::runtime::FleetRuntime<()>>) -> u64 {
        let (_, link) = fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]);
        pool.attach_advertised_executor_observed(
            ExecutorHello::simulated(Arc::unwrap_or_clone(link.advertisement)),
            link.sender,
            true,
            |_| {},
            |_| {},
        )
        .unwrap()
    }

    #[test]
    fn mcp_relay_authorization_binds_context_executor_generation_and_run() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        insert_bound_relay_context(&pool);

        let mut request = relay_request(Some("run-1"));
        pool.authorize_mcp_relay("executor-1", 7, "context", &mut request)
            .unwrap();
        assert_eq!(
            request.origin,
            Some(cairn_common::protocol::DispatchOrigin::RunCredential)
        );
        for (executor, generation, context, run_id) in [
            ("executor-2", 7, "context", Some("run-1")),
            ("executor-1", 8, "context", Some("run-1")),
            ("executor-1", 7, "unknown", Some("run-1")),
            ("executor-1", 7, "context", Some("run-2")),
            ("executor-1", 7, "context", None),
        ] {
            let mut request = relay_request(run_id);
            assert!(pool
                .authorize_mcp_relay(executor, generation, context, &mut request)
                .is_err());
            assert_eq!(request.origin, None);
        }

        let mut foreign_thread = relay_request(Some("run-1"));
        foreign_thread.thread_id = Some("thread-owned-by-another-run".into());
        assert!(pool
            .authorize_mcp_relay("executor-1", 7, "context", &mut foreign_thread)
            .unwrap_err()
            .contains("thread identity"));
    }

    #[test]
    fn an_overlapping_redial_rebinds_a_batch_still_bound_to_the_old_link() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        insert_bound_relay_context(&pool);
        pool.reattach_relays(
            "executor-1",
            8,
            &[announced("context", "request-1", "attempt-1")],
        );
        pool.relay_link_closed("executor-1", 7);
        assert!(authorize(&pool, 8).is_ok());
    }

    #[test]
    fn a_late_announcement_from_a_superseded_link_neither_rebinds_nor_revokes() {
        let pool = std::sync::Arc::new(crate::runtime::FleetRuntime::<()>::default());
        let old = attach_colocated(&pool);
        let authorize_at = |generation| {
            pool.authorize_mcp_relay(
                COLOCATED_EXECUTOR_ID,
                generation,
                "context",
                &mut relay_request(Some("run-1")),
            )
        };
        insert_bound_relay_context(&pool);
        {
            let mut contexts = pool.runner_contexts.lock().unwrap();
            let binding = contexts
                .get_mut("context")
                .unwrap()
                .context
                .executor_binding
                .as_mut()
                .unwrap();
            binding.executor_id = COLOCATED_EXECUTOR_ID.into();
            binding.link = BatchLink::Bound(old);
        }
        let new = attach_colocated(&pool);
        assert!(new > old);
        let batch = announced("context", "request-1", "attempt-1");
        pool.reattach_relays(COLOCATED_EXECUTOR_ID, new, std::slice::from_ref(&batch));
        assert!(authorize_at(new).is_ok());

        pool.reattach_relays(COLOCATED_EXECUTOR_ID, old, std::slice::from_ref(&batch));
        assert!(authorize_at(new).is_ok(), "a stale naming does not rebind");
        pool.reattach_relays(COLOCATED_EXECUTOR_ID, old, &[]);
        assert!(
            pool.holds_runner_context("context"),
            "a stale omission does not revoke"
        );
        assert!(authorize_at(new).is_ok());
    }

    #[test]
    fn a_batch_binding_never_moves_to_an_older_link() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        insert_bound_relay_context(&pool);
        pool.reattach_relays(
            "executor-1",
            9,
            &[announced("context", "request-1", "attempt-1")],
        );
        pool.relay_link_closed("executor-1", 9);
        pool.reattach_relays(
            "executor-1",
            8,
            &[announced("context", "request-1", "attempt-1")],
        );
        pool.reattach_relays("executor-1", 8, &[]);
        assert!(pool.holds_runner_context("context"));
        assert!(authorize(&pool, 8)
            .unwrap_err()
            .starts_with("relay detached"));
        pool.reattach_relays(
            "executor-1",
            10,
            &[announced("context", "request-1", "attempt-1")],
        );
        assert!(authorize(&pool, 10).is_ok());
    }

    #[test]
    fn a_batch_relay_not_reannounced_for_its_attempt_is_revoked_by_name() {
        for (executor, announcement) in [
            ("executor-1", announced("context", "request-2", "attempt-1")),
            ("executor-1", announced("context", "request-1", "attempt-2")),
            ("executor-1", announced("other", "request-1", "attempt-1")),
            ("executor-2", announced("context", "request-1", "attempt-1")),
        ] {
            let pool = crate::runtime::FleetRuntime::<()>::default();
            insert_bound_relay_context(&pool);
            pool.relay_link_closed("executor-1", 7);
            pool.reattach_relays(executor, 8, std::slice::from_ref(&announcement));
            if executor == "executor-2" {
                assert!(
                    pool.holds_runner_context("context"),
                    "another executor's reattach says nothing about this batch"
                );
                pool.reattach_relays("executor-1", 8, &[]);
            }
            assert!(!pool.holds_runner_context("context"), "{announcement:?}");
            let refused = authorize(&pool, 8).unwrap_err();
            assert!(
                refused.starts_with("relay revoked: executor executor-1 reattached at ")
                    && refused.ends_with(" (link 8) without announcing this batch"),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_batch_bound_to_the_reattaching_link_is_kept_unannounced() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        insert_bound_relay_context(&pool);
        pool.runner_contexts
            .lock()
            .unwrap()
            .get_mut("context")
            .unwrap()
            .context
            .executor_binding
            .as_mut()
            .unwrap()
            .link = BatchLink::Bound(8);
        pool.reattach_relays("executor-1", 8, &[]);
        assert!(authorize(&pool, 8).is_ok());
    }

    #[test]
    fn the_closed_context_ledger_keys_by_digest_only() {
        let pool = crate::runtime::FleetRuntime::<()>::default();
        insert_bound_relay_context(&pool);
        pool.cancel_runner_contexts_for_request("request-1", "attempt-1");
        let keys = pool.closed_runner_context_keys();
        assert_eq!(keys, [ClosedRunnerContexts::key("context")]);
        assert!(keys.iter().all(|key| {
            !key.windows("context".len())
                .any(|window| window == b"context")
        }));
        assert!(authorize(&pool, 7)
            .unwrap_err()
            .starts_with("the batch that held this relay was cancelled at "));
        assert!(pool
            .authorize_mcp_relay(
                "executor-1",
                7,
                "never-issued",
                &mut relay_request(Some("run-1"))
            )
            .unwrap_err()
            .starts_with("unknown runner callback context: not issued by this runner process"));
    }
}
