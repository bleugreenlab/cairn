use super::{
    boot::{detached, ensure_serving, ServiceRestartHost},
    declaration::Transport,
    host::ServiceHost,
    log::LogKind,
    protocol::{
        CallAuthority, Line, LineAssembler, RunnerFrame, ServiceError, ServiceFrame,
        ViolationWindow, MAX_LINE_BYTES, MAX_PARAMS_BYTES, PROTOCOL_VERSION,
    },
    state::{Cell, InFlight, Incarnation, Phase, ServiceSupervisor},
    types::{CallBatch, CallError, CallOutcome, CallRecord, CallRequest, HostEvent, ServiceState},
    ServiceOwner,
};
use cairn_common::security::LeaseAudience;
use serde_json::{json, Value};
use std::{
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, watch};

/// Added to a retiring incarnation's call timeout before it is stopped.
const DRAIN_GRACE: Duration = Duration::from_secs(5);
/// Drain an incarnation: let its in-flight calls finish, then stop it.
pub async fn retire(incarnation: Arc<Incarnation>) {
    incarnation.retiring.store(true, Ordering::Release);
    if incarnation.phase() == Phase::Exited {
        return;
    }
    // Only the service protocol has a drain to ask for; anything else is
    // stopped, as a resident always was.
    if incarnation.transport != Transport::Ndjson {
        incarnation.input.kill().await;
        return;
    }
    let _ = incarnation.send(&RunnerFrame::Drain).await;
    let grace = Duration::from_secs(incarnation.declaration.limits.call_timeout_seconds as u64)
        + DRAIN_GRACE;
    let settled = async {
        loop {
            if incarnation.phase() == Phase::Exited {
                return;
            }
            if incarnation.pending_len() == 0 && incarnation.drained.load(Ordering::Acquire) {
                return;
            }
            tokio::select! {
                () = incarnation.drained_notify.notified() => {}
                () = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
        }
    };
    let _ = tokio::time::timeout(grace, settled).await;
    if incarnation.phase() != Phase::Exited {
        incarnation.input.kill().await;
    }
}

pub fn handle_frame(incarnation: &Incarnation, line: &[u8]) -> Result<(), String> {
    match ServiceFrame::decode(line)? {
        ServiceFrame::Ready { .. } => {
            let _ = incarnation.phase.send(Phase::Ready);
        }
        ServiceFrame::Result {
            id,
            ok,
            value,
            error,
        } => {
            let Some(reply) = incarnation.pending.lock().unwrap().remove(&id) else {
                // A late answer to a call the runner already gave up on.
                return Ok(());
            };
            let outcome = if ok {
                Ok(value.unwrap_or(Value::Null))
            } else {
                let error = error.unwrap_or(ServiceError {
                    message: "the service failed the call".into(),
                    code: None,
                });
                Err(CallError::new(
                    error.code.as_deref().unwrap_or("service_error"),
                    error.message,
                ))
            };
            let _ = reply.send(outcome);
        }
        ServiceFrame::Drained => {
            incarnation.drained.store(true, Ordering::Release);
            incarnation.drained_notify.notify_waiters();
        }
    }
    Ok(())
}

/// A place in the incarnation's concurrency gate, or `busy` when its queue is
/// full. The permit belongs to the incarnation that will run the call.
pub async fn admit(
    service: &str,
    incarnation: &Arc<Incarnation>,
) -> Result<tokio::sync::OwnedSemaphorePermit, CallError> {
    let limits = incarnation.declaration.limits;
    if let Ok(permit) = incarnation.gate.clone().try_acquire_owned() {
        return Ok(permit);
    }
    if incarnation.waiting.load(Ordering::Acquire) >= limits.queue_depth() as usize {
        return Err(CallError::new(
            "busy",
            format!(
                "service `{}` has {} calls in flight and {} waiting",
                service,
                limits.concurrency,
                limits.queue_depth()
            ),
        ));
    }
    incarnation.waiting.fetch_add(1, Ordering::AcqRel);
    let permit = incarnation.gate.clone().acquire_owned().await;
    incarnation.waiting.fetch_sub(1, Ordering::AcqRel);
    permit.map_err(|_| CallError::new("service_unavailable", "the service closed"))
}

pub async fn send_call(
    incarnation: &Arc<Incarnation>,
    request: &CallRequest,
    run_id: &str,
    deadline: Instant,
    present: impl FnOnce() -> Result<String, String>,
) -> Result<Value, CallError> {
    let timeout = deadline.saturating_duration_since(Instant::now());
    if timeout.is_zero() {
        return Err(CallError::new(
            "deadline",
            "the call's deadline passed before it was sent",
        ));
    }
    // Presented as the frame that carries it is built, once per frame sent.
    let token = present().map_err(|error| CallError::new("service_unavailable", error))?;
    let id = format!("c-{}", uuid::Uuid::new_v4().simple());
    let (reply, answer) = oneshot::channel();
    incarnation
        .pending
        .lock()
        .unwrap()
        .insert(id.clone(), reply);
    let frame = RunnerFrame::Call {
        id: id.clone(),
        method: request.method.clone(),
        params: request.params.clone(),
        caller: Box::new(request.caller.clone()),
        authority: Some(CallAuthority {
            run_id: run_id.to_owned(),
            token,
        }),
        deadline_ms: (chrono::Utc::now().timestamp_millis() + timeout.as_millis() as i64).max(0)
            as u64,
    };
    let result = match incarnation.send(&frame).await {
        Err(error) => {
            incarnation.pending.lock().unwrap().remove(&id);
            Err(CallError::new(
                "service_unavailable",
                format!("could not reach the service: {error}"),
            ))
        }
        Ok(()) => match tokio::time::timeout(timeout, answer).await {
            Ok(Ok(outcome)) => settle_answer(outcome, deadline, Instant::now()),
            Ok(Err(_)) => Err(CallError::new(
                "service_crashed",
                "the service went away while the call was in flight",
            )),
            Err(_) => {
                incarnation.pending.lock().unwrap().remove(&id);
                let _ = incarnation
                    .send(&RunnerFrame::Cancel { id: id.clone() })
                    .await;
                Err(CallError::new(
                    "deadline",
                    format!("the call did not finish within {}s", timeout.as_secs()),
                ))
            }
        },
    };
    result
}

/// A service's answer, judged against the deadline it was given. An answer
/// taken after the deadline means the call overran it: the runtime's timer
/// fired late (a starved orchestrator does), so what the service said is not
/// the call's outcome, only its detail. It fails with `deadline`, as it would
/// have had the timer been on time.
pub fn settle_answer(
    outcome: Result<Value, CallError>,
    deadline: Instant,
    now: Instant,
) -> Result<Value, CallError> {
    let overrun = now.saturating_duration_since(deadline);
    if overrun.is_zero() {
        return outcome;
    }
    let answered = match &outcome {
        Ok(_) => "answered ok".to_string(),
        Err(error) => format!("failed `{}`: {}", error.code, error.message),
    };
    Err(CallError::new(
        "deadline",
        format!(
            "the call overran its deadline by {} ms before its answer was taken (the \
             runtime's timer fired late); the service {answered}",
            overrun.as_millis()
        ),
    ))
}

#[async_trait::async_trait]
pub trait IdleStopHost: Send + Sync {
    async fn log_idle_stop(&self, cell: &Cell, generation: u64, idle: Duration);
    fn service_host(&self) -> Arc<dyn ServiceHost>;
}

/// Stop generation `generation` once it has had no call in flight for
/// `idle`. Not a sticky stop: the next call or scheduled tick starts the
/// service again. Ends without stopping anything once the generation is no
/// longer the one serving.
pub async fn idle_watch(host: impl IdleStopHost, cell: Arc<Cell>, generation: u64, idle: Duration) {
    loop {
        let quiet_for = cell.last_activity.lock().unwrap().elapsed();
        if quiet_for < idle {
            tokio::time::sleep(idle - quiet_for).await;
            continue;
        }
        if cell.in_flight.load(Ordering::SeqCst) > 0 {
            // The call's end resets the clock.
            tokio::time::sleep(idle).await;
            continue;
        }
        let _ops = cell.ops.lock().await;
        let taken = {
            let mut state = cell.state.lock().unwrap();
            let ours = state
                .current
                .as_ref()
                .is_some_and(|current| current.generation == generation && current.serving());
            if !ours {
                return;
            }
            let busy = cell.in_flight.load(Ordering::SeqCst) > 0
                || cell.last_activity.lock().unwrap().elapsed() < idle;
            if busy {
                None
            } else {
                state.status = ServiceState::Stopped;
                state.current.take()
            }
        };
        let Some(current) = taken else {
            continue;
        };
        host.log_idle_stop(&cell, generation, idle).await;
        retire(current).await;
        host.service_host()
            .release(&cell.project_id, &cell.owner, &cell.service)
            .await;
        return;
    }
}

/// How long a new incarnation has to answer `hello` with `ready`.
pub const READY_TIMEOUT: Duration = Duration::from_secs(20);

/// Send `hello` and wait for `ready`, within [`READY_TIMEOUT`].
pub async fn greet(
    cell: &Cell,
    source_hash: &str,
    incarnation: &Incarnation,
    phase_rx: &mut watch::Receiver<Phase>,
) -> Result<(), String> {
    let hello = RunnerFrame::Hello {
        protocol: PROTOCOL_VERSION,
        project: cell.project_key.clone(),
        service: cell.service.clone(),
        source: source_hash.to_owned(),
    };
    let ready = async {
        incarnation
            .send(&hello)
            .await
            .map_err(|error| format!("could not greet the service: {error}"))?;
        loop {
            match *phase_rx.borrow_and_update() {
                Phase::Ready => return Ok(()),
                Phase::Exited => return Err("the service exited before it was ready".to_string()),
                Phase::Booting => {}
            }
            if phase_rx.changed().await.is_err() {
                return Err("the service's event stream closed".to_string());
            }
        }
    };
    match tokio::time::timeout(READY_TIMEOUT, ready).await {
        Ok(outcome) => outcome,
        Err(_) => Err(format!(
            "the service did not answer `hello` within {}s",
            READY_TIMEOUT.as_secs()
        )),
    }
}

#[async_trait::async_trait]
pub trait IncarnationEventHost: Send + Sync {
    async fn log_service_event(
        &self,
        cell: &Cell,
        generation: u64,
        kind: LogKind,
        text: &str,
        meta: Value,
    );
    async fn incarnation_machine_lost(
        &self,
        cell: &Arc<Cell>,
        incarnation: &Incarnation,
        executor_id: &str,
    );
    async fn incarnation_exited(
        &self,
        cell: &Arc<Cell>,
        incarnation: &Arc<Incarnation>,
        code: Option<i32>,
        detail: &str,
        executor_lost: bool,
    );
}

/// One incarnation's output, until it exits.
pub async fn read_events(
    host: impl IncarnationEventHost,
    cell: Arc<Cell>,
    incarnation: Arc<Incarnation>,
    mut events: mpsc::UnboundedReceiver<HostEvent>,
) {
    let mut stdout = LineAssembler::new(MAX_LINE_BYTES);
    let mut stderr = LineAssembler::new(super::log::TEXT_MAX_BYTES);
    let mut violations = ViolationWindow::default();
    let generation = incarnation.generation;
    let (code, detail, executor_lost) = loop {
        let Some(event) = events.recv().await else {
            break (None, "its event stream closed".to_string(), false);
        };
        match event {
            HostEvent::Stdout(bytes) if incarnation.transport == Transport::McpStdio => {
                if let Some(sink) = incarnation.stdout_sink.lock().unwrap().as_ref() {
                    let _ = sink.send(bytes);
                }
            }
            HostEvent::Stdout(_) if incarnation.transport == Transport::None => {}
            HostEvent::Stdout(bytes) => {
                for line in stdout.push(&bytes) {
                    let problem = match line {
                        Line::Complete(line) if line.iter().all(u8::is_ascii_whitespace) => None,
                        Line::Complete(line) => handle_frame(&incarnation, &line).err(),
                        Line::Oversized { total, .. } => Some(format!(
                            "discarded a {total}-byte stdout line over the {MAX_LINE_BYTES}-byte limit"
                        )),
                    };
                    if let Some(problem) = problem {
                        let kill = violations.record(Instant::now());
                        let text = if kill {
                            format!(
                                "protocol violation: {problem}; three in ten seconds, stopping generation {generation}"
                            )
                        } else {
                            format!("protocol violation: {problem}")
                        };
                        host.log_service_event(
                            &cell,
                            generation,
                            LogKind::Lifecycle,
                            &text,
                            json!({"event": "violation"}),
                        )
                        .await;
                        if kill {
                            incarnation.input.kill().await;
                        }
                    }
                }
            }
            HostEvent::Stderr(bytes) => {
                for line in stderr.push(&bytes) {
                    stderr_row(&host, &cell, generation, line).await;
                }
            }
            HostEvent::MachineLost { executor_id } => {
                host.incarnation_machine_lost(&cell, &incarnation, &executor_id)
                    .await;
            }
            HostEvent::Exited {
                code,
                detail,
                executor_lost,
            } => break (code, detail, executor_lost),
        }
    };
    if let Some(line) = stderr.finish() {
        stderr_row(&host, &cell, generation, line).await;
    }
    host.incarnation_exited(&cell, &incarnation, code, &detail, executor_lost)
        .await;
}

async fn stderr_row(host: &impl IncarnationEventHost, cell: &Cell, generation: u64, line: Line) {
    let text = match line {
        Line::Complete(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Line::Oversized { prefix, .. } => String::from_utf8_lossy(&prefix).into_owned(),
    };
    if text.trim().is_empty() {
        return;
    }
    host.log_service_event(cell, generation, LogKind::Stderr, &text, json!({}))
        .await;
}

/// What a call touched, for its logs.
#[derive(Debug, Default)]
pub struct CallTouched {
    pub writes: Vec<String>,
    pub batches: Vec<CallBatch>,
}

/// When a call was admitted, and when a generation was serving it: the
/// boundary between placement wait and the time the deadline bounds.
#[derive(Clone, Copy)]
struct CallSpan {
    started: Instant,
    serving: Instant,
}

pub struct CallDelegation<C> {
    pub run_id: String,
    pub credential: C,
    pub audience: LeaseAudience,
}

#[async_trait::async_trait]
pub trait ServiceCallHost: ServiceRestartHost {
    type Credential: Send + Sync;
    async fn delegate_service_call(
        &self,
        cell: &Arc<Cell>,
        request: &CallRequest,
        generation: u64,
        timeout: Duration,
        audience: &LeaseAudience,
    ) -> Result<CallDelegation<Self::Credential>, CallError>;
    fn rebind_service_credential(
        &self,
        cell: &Cell,
        run_id: &str,
        remaining: Duration,
        audience: &LeaseAudience,
    ) -> Result<Self::Credential, CallError>;
    fn present_service_credential(
        &self,
        credential: &Self::Credential,
        audience: &LeaseAudience,
    ) -> Result<String, String>;
    async fn finish_delegated_call(
        &self,
        cell: &Cell,
        run_id: &str,
    ) -> (Option<String>, CallTouched);
    fn forced_first_pick(&self, _cell: &Cell) -> Option<Arc<Incarnation>> {
        None
    }
}

async fn pick_incarnation(
    host: &impl ServiceCallHost,
    cell: &Arc<Cell>,
    actor: &str,
    attempt: usize,
) -> Result<Arc<Incarnation>, CallError> {
    if attempt == 0 {
        if let Some(forced) = host.forced_first_pick(cell) {
            return Ok(forced);
        }
    }
    ensure_serving(host, cell, actor).await
}

pub async fn call_detached(host: &impl ServiceCallHost, request: CallRequest) -> CallOutcome {
    let task_host = host.clone();
    let outcome = detached(async move {
        Ok::<_, CallError>(call_attached(&task_host, task_host.service_supervisor(), request).await)
    })
    .await;
    match outcome {
        Ok((result, touched)) => CallOutcome {
            result,
            writes: touched.writes,
            batches: touched.batches,
        },
        Err(error) => CallOutcome {
            result: Err(error),
            writes: Vec::new(),
            batches: Vec::new(),
        },
    }
}

async fn call_attached(
    host: &impl ServiceCallHost,
    supervisor: &ServiceSupervisor,
    request: CallRequest,
) -> (Result<Value, CallError>, CallTouched) {
    match call_body(host, supervisor, request).await {
        Ok(done) => done,
        Err(error) => (Err(error), CallTouched::default()),
    }
}

async fn call_body(
    host: &impl ServiceCallHost,
    supervisor: &ServiceSupervisor,
    request: CallRequest,
) -> Result<(Result<Value, CallError>, CallTouched), CallError> {
    let params_bytes = serde_json::to_vec(&request.params)
        .map(|bytes| bytes.len())
        .unwrap_or(0);
    if params_bytes > MAX_PARAMS_BYTES {
        return Err(CallError::new(
            "params_too_large",
            format!("params are {params_bytes} bytes; a call may carry at most {MAX_PARAMS_BYTES}"),
        ));
    }
    if matches!(request.owner, ServiceOwner::Pack { .. }) {
        return Err(CallError::new(
            "not_callable",
            super::MACHINE_SERVICE_REFUSAL,
        ));
    }
    let cell = supervisor.cell(
        &request.project_id,
        &request.project_key,
        &request.owner,
        &request.service,
    );
    // Who may call is the owner's to decide, and it is decided before the
    // service is started for the call.
    if let Err(refusal) =
        super::runs::admit_caller(&request.owner, &request.project_key, &request.caller)
    {
        let generation = cell.state.lock().unwrap().generation;
        host.log_service_event(
            &cell,
            generation,
            LogKind::Lifecycle,
            &format!(
                "refused `{}` from {} {}: {refusal}",
                request.method,
                request.caller.kind.as_str(),
                request.caller.acting_for
            ),
            json!({"event": "refused", "code": "not_owner"}),
        )
        .await;
        return Err(CallError::new("not_owner", refusal));
    }
    let _in_flight = InFlight::enter(&cell);
    let actor = request.caller.acting_for.clone();
    let started = Instant::now();

    let first = ensure_serving(host, &cell, &actor).await?;
    let limits = first.declaration.limits;
    let max = Duration::from_secs(limits.call_timeout_seconds as u64);
    let timeout = request.timeout.map_or(max, |timeout| timeout.min(max));
    let serving = Instant::now();
    let deadline = serving + timeout;

    // Everything slow about a call happens before an incarnation is chosen, so
    // nothing stands between choosing the serving one and sending to it. The
    // delegation is minted for the first incarnation's audience; a retry that
    // lands on one whose lease was re-placed is minted a bearer for its own.
    let mut delegation = match host
        .delegate_service_call(
            &cell,
            &request,
            first.generation,
            timeout,
            &first.callback_audience,
        )
        .await
    {
        Ok(delegation) => delegation,
        Err(error) => {
            let result = Err(error);
            let touched = CallTouched::default();
            let span = CallSpan { started, serving };
            record_call(host, &cell, &first, &request, &result, &touched, span).await;
            return Ok((result, touched));
        }
    };

    let mut served_by = first;
    let mut result = Err(CallError::new(
        "service_unavailable",
        "no generation of the service could take the call",
    ));
    for attempt in 0..2 {
        let incarnation = match pick_incarnation(host, &cell, &actor, attempt).await {
            Ok(incarnation) => incarnation,
            Err(error) => {
                result = Err(error);
                break;
            }
        };
        served_by = incarnation.clone();
        // A recovered lease moves the service to another machine, whose relay
        // refuses a bearer bound to the old one. The call's run is the same;
        // only where its credential may be presented changes, and every bearer
        // of the run dies with it at `end_run`.
        if incarnation.callback_audience != delegation.audience {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match host.rebind_service_credential(
                &cell,
                &delegation.run_id,
                remaining,
                &incarnation.callback_audience,
            ) {
                Ok(bearer) => {
                    delegation.credential = bearer;
                    delegation.audience = incarnation.callback_audience.clone();
                }
                Err(error) => {
                    result = Err(CallError::new("service_unavailable", error.message));
                    break;
                }
            }
        }
        let permit = match admit(&cell.service, &incarnation).await {
            Ok(permit) => permit,
            Err(error) => {
                result = Err(error);
                break;
            }
        };
        let outcome = send_call(&incarnation, &request, &delegation.run_id, deadline, || {
            host.present_service_credential(&delegation.credential, &delegation.audience)
        })
        .await;
        drop(permit);
        // A generation that was being retired when the call reached it never
        // ran it: it refused (`draining`), was gone before the frame landed
        // (`service_unavailable`), or exited having drained without it
        // (`service_crashed`). Once, the call goes to the generation now
        // serving. A call a generation accepted is never sent twice.
        let retired_without_running = incarnation.retiring.load(Ordering::Acquire)
            && matches!(&outcome, Err(error) if matches!(
                error.code.as_str(),
                "draining" | "service_unavailable" | "service_crashed"
            ));
        result = outcome;
        if attempt > 0 || !retired_without_running {
            break;
        }
    }
    let (prompt, touched) = host.finish_delegated_call(&cell, &delegation.run_id).await;
    if let Some(prompt) = prompt {
        result = Err(CallError::new("prompt_refused", prompt));
    }
    let span = CallSpan { started, serving };
    record_call(host, &cell, &served_by, &request, &result, &touched, span).await;
    Ok((result, touched))
}

const RECENT_CALLS: usize = 10;

async fn record_call(
    host: &impl ServiceCallHost,
    cell: &Cell,
    incarnation: &Incarnation,
    request: &CallRequest,
    result: &Result<Value, CallError>,
    touched: &CallTouched,
    span: CallSpan,
) {
    let waited_ms = span.serving.duration_since(span.started).as_millis() as u64;
    let ran_ms = span.serving.elapsed().as_millis() as u64;
    let (outcome, code) = match result {
        Ok(_) => ("ok", None),
        Err(error) => ("error", Some(error.code.clone())),
    };
    let record = CallRecord {
        at_ms: chrono::Utc::now().timestamp_millis(),
        method: request.method.clone(),
        caller_kind: request.caller.kind.as_str().to_string(),
        acting_for: request.caller.acting_for.clone(),
        outcome: code.clone().unwrap_or_else(|| outcome.to_string()),
        waited_ms,
        ran_ms,
    };
    {
        let mut state = cell.state.lock().unwrap();
        state.recent.push_back(record);
        while state.recent.len() > RECENT_CALLS {
            state.recent.pop_front();
        }
    }
    let text = format!(
        "{} from {} {} → {}{}: waited {waited_ms} ms to be served, ran {ran_ms} ms",
        request.method,
        request.caller.kind.as_str(),
        request.caller.acting_for,
        outcome,
        code.as_deref()
            .map(|code| format!(" ({code})"))
            .unwrap_or_default()
    );
    host.log_service_event(
        cell,
        incarnation.generation,
        LogKind::Call,
        &text,
        json!({
            "method": request.method,
            "callerKind": request.caller.kind.as_str(),
            "actingFor": request.caller.acting_for,
            "outcome": outcome,
            "code": code,
            "waitedMs": waited_ms,
            "ranMs": ran_ms,
            "writes": touched.writes,
            "batches": touched
                .batches
                .iter()
                .map(|batch| json!({"request": batch.request, "run": batch.run, "refusal": batch.refusal}))
                .collect::<Vec<_>>(),
        }),
    )
    .await;
}
