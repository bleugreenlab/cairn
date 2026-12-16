//! Shared tool dispatch for first-party MCP callback hosts.
//!
//! Two of the four typed secret crossings live here (CAIRN-3822). Inbound,
//! [`cairn_core::internal::security::CheckedInvocation`] stands between a parsed request and
//! every handler, so a model-originated call carrying a registered credential is
//! refused before it can produce a side effect. Outbound, every result leaves as
//! an [`cairn_core::internal::security::ObservedSafe`], so no return branch — success, handler
//! error, refusal, reminder — can skip sanitization.

use cairn_core::internal::callback::delivery::Delivery;
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::callback::reminders::FinalDelivery;
use cairn_core::internal::security::{CheckedInvocation, Crossing, ObservedSafe};
use cairn_platform::stack::off_frame;

mod answer_deadline;
mod js;
pub use answer_deadline::{answer_deadline, race_answer, DeadlineAnswer, Raced};

/// The least of a write's report kept beside its reminders: its failure line,
/// the head of the report, and the `continue:` to the rest.
const WRITE_STRUCTURE_BYTES: usize = 2048;

/// The text a transport edge renders from `content` for `tool`, before
/// reminders: a read or run envelope's text and images, a write's report led
/// by its failure line, anything else as it is.
fn result_text(tool: &str, content: &str) -> (String, Vec<cairn_common::read::ImageBlock>) {
    if matches!(tool, "run" | "read_batch") {
        if let Ok(cell) = serde_json::from_str::<cairn_common::js_call::CellEnvelope>(content) {
            return (cell.text, cell.images);
        }
    }
    match tool {
        "read_batch" => {
            if let Ok(envelope) =
                serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(content)
            {
                return (envelope.text, envelope.images);
            }
        }
        "run" => {
            if let Ok(envelope) =
                serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(content)
            {
                return envelope.presented();
            }
        }
        tool if cairn_core::internal::callback::types::is_change_tool_name(tool) => {
            return (
                cairn_common::delivery::change_result_text(content).text,
                Vec::new(),
            );
        }
        _ => {}
    }
    (content.to_string(), Vec::new())
}

/// The structure a call's result keeps when no composer claimed its reminders:
/// a write's report can be cut to [`WRITE_STRUCTURE_BYTES`], anything else is
/// already composed and keeps all of itself.
fn final_structure_bytes(tool: &str, content: &str) -> usize {
    let (text, images) = result_text(tool, content);
    let bytes = cairn_common::delivery::delivered_text_bytes(&text, &images);
    if cairn_core::internal::callback::types::is_change_tool_name(tool) {
        bytes.min(WRITE_STRUCTURE_BYTES)
    } else {
        bytes
    }
}

/// `output` with its final text, measured after sanitization as the transport
/// edge renders it, held to `limit`. Reminders are never cut: the content
/// yields. A write's report keeps what fits and continues at its recorded
/// transcript event. A run batch can arrive here past the limit through the
/// notes it adds after composing, and is elided tail-biased, its images kept.
/// A read cannot: it composes under exactly what its reminders leave, and the
/// final crossing's exact scrub never lengthens text (a registered secret is
/// longer than its replacement), so a read is never sliced here, where a cut
/// would drop its frames and `continue:` footers.
async fn hold_to_limit(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    limit: usize,
    output: ObservedSafe<DispatchOutput>,
) -> ObservedSafe<DispatchOutput> {
    let (text, images) = result_text(&request.tool, &output.content);
    let bytes = cairn_common::delivery::final_text_bytes(&text, &images, &output.reminders);
    if bytes <= limit {
        return output;
    }
    let framing = cairn_common::delivery::reminder_framing_bytes(&output.reminders);
    let mut inner = output.into_inner();
    // Each image split may cost one joining newline.
    let room = limit.saturating_sub(framing).saturating_sub(images.len());
    inner.content = if cairn_core::internal::callback::types::is_change_tool_name(&request.tool) {
        crate::handlers::write::fit_report_to_delivery(orch, request, inner.content, room).await
    } else if request.tool == "read_batch" && request.payload.get("js").is_none() {
        log::error!(
            "a composed read's final text was {bytes} bytes against its {limit}-byte limit"
        );
        inner.content
    } else {
        log::warn!(
            "final text of a `{}` result was {bytes} bytes against a {limit}-byte limit after composition; eliding it",
            request.tool
        );
        elide_result_text(&request.tool, inner.content, room)
    };
    ObservedSafe::observe(inner, Crossing::FinalResponse)
}

/// `content`'s rendered text elided tail-biased to `budget`, inside its
/// envelope when it has one so its images and structured fields survive.
fn elide_result_text(tool: &str, content: String, budget: usize) -> String {
    fn elide(
        text: String,
        images: Vec<cairn_common::read::ImageBlock>,
        budget: usize,
    ) -> (String, Vec<cairn_common::read::ImageBlock>) {
        let mut anchored = cairn_common::read::AnchoredText::new(text, images);
        anchored.elide_tail_biased(budget);
        anchored.into_parts()
    }
    if matches!(tool, "run" | "read_batch") {
        if let Ok(mut cell) = serde_json::from_str::<cairn_common::js_call::CellEnvelope>(&content)
        {
            (cell.text, cell.images) = elide(cell.text, cell.images, budget);
            return serde_json::to_string(&cell).unwrap_or(cell.text);
        }
    }
    if tool == "run" {
        if let Ok(mut envelope) =
            serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(&content)
        {
            (envelope.text, envelope.images) = elide(envelope.text, envelope.images, budget);
            return serde_json::to_string(&envelope).unwrap_or(envelope.text);
        }
    }
    cairn_common::read::elide_tail_biased(&content, budget)
}

/// Hand a finished call's result to its transport, or, when the transport gave
/// up first, report it late. Called by the task that served the call, at
/// response handoff (after formatting), so a drop during formatting still
/// leaves the result with an owner. Only a write reports late: its effect may
/// have outlived its answer. Another tool's late result is simply dropped, as
/// before.
pub async fn finish_delivery(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    delivery: &Delivery,
    output: &ObservedSafe<DispatchOutput>,
) {
    if delivery.claim_inline() {
        return;
    }
    if cairn_core::internal::callback::types::is_change_tool_name(&request.tool) {
        crate::handlers::write::outcome::finish_late(orch, request, delivery, &output.content)
            .await;
    }
}

/// `process_info` response when the windowless runner has no desktop connected.
/// This must never fall back to the runner's own pid: callers use the value to
/// target the native GUI, and the daemon cannot own that window.
pub const NO_ATTACHED_UI_PID: &str = "No desktop UI is attached";

/// Record authenticated runner ingress, not the later start of the handler.
pub fn observe_callback_arrival(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) {
    if !request.is_model_facing() || request.relayed_job_process().is_some() {
        return;
    }
    let resolved = resolve_pooled_thread_request(orch, request);
    if request.thread_id.is_some() && resolved.is_none() {
        return;
    }
    let request = resolved.as_ref().unwrap_or(request);
    let tool = match request.tool.as_str() {
        "read" | "read_batch" => "read",
        "write" => "write",
        "run" => "run",
        _ => return,
    };
    if let Some(run_id) = request.run_id.as_deref() {
        orch.process_state
            .record_callback_arrival(run_id, tool, request.tool_use_id.as_deref());
        if let Some(id) = request.tool_use_id.as_deref().filter(|id| !id.is_empty()) {
            let (run_id, id) = (run_id.to_owned(), id.to_owned());
            let arrived_at = chrono::Utc::now().timestamp();
            let dbs = orch.db.clone();
            cairn_common::task::spawn(async move {
                if let Ok(db) =
                    cairn_core::internal::execution::routing::owning_db_for_run(&dbs, &run_id).await
                {
                    if let Err(error) =
                        cairn_core::internal::orchestrator::lifecycle::record_late_callback(
                            &db, &run_id, tool, &id, arrived_at,
                        )
                        .await
                    {
                        log::warn!("Late callback telemetry for {run_id}: {error}");
                    }
                }
            });
        }
    }
}

/// Dispatch a tool call to the appropriate cairn-core handler.
///
/// On the way out, queued user follow-ups, child side-channel notices, and this
/// busy agent's rousing attention pushes (direct messages now ride the push
/// queue — CAIRN-1900) plus the dirty-worktree notice are collected into
/// [`DispatchOutput::reminders`] for the calling run. This is the Codex-side
/// delivery path (Codex has no Claude-CLI hook surface) and a redundant
/// belt-and-suspenders path for Claude. Push delivery is stamped atomically with
/// its carrying event, so neither boundary double-delivers. Delivery applies
/// only to a model-facing call (see [`MODEL_FACING_ORIGIN`]); a program's call
/// under the same run claims nothing.
///
/// [`MODEL_FACING_ORIGIN`]: cairn_common::protocol::MODEL_FACING_ORIGIN
pub async fn dispatch_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    // A task-local scope holds its child by value; keep the served call out
    // of both this poll frame and the scope's frame in unoptimized builds.
    let future = off_frame(|| serve_tool(orch, request));
    let output = if cairn_core::internal::callback::types::is_change_tool_name(&request.tool) {
        cairn_core::internal::callback::write_replay::scope_delivery(future).await
    } else {
        future.await
    };
    if output.refusal.is_none() || !request.is_model_facing() {
        return output;
    }
    // A refusal answers before any handler ran and claims no reminders: its
    // sentence is the whole result, held to the limit like any other.
    let limit = cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
        orch,
        request.run_id.as_deref(),
    );
    if output.content.len() <= limit {
        return output;
    }
    let mut inner = output.into_inner();
    inner.content = cairn_common::read::elide_tail_biased(&inner.content, limit);
    ObservedSafe::observe(inner, Crossing::FinalResponse)
}

/// Admit a resolved request before any handler or delivery slot runs.
async fn admit_resolved_invocation<'a>(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &'a cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<
    CheckedInvocation<'a, cairn_core::internal::callback::types::McpCallbackRequest>,
    DispatchOutput,
> {
    // Ownership fence (CAIRN-3287). Fenced AFTER pooled resolution so a pooled
    // Codex call is judged on the run it actually belongs to, and BEFORE any
    // handler runs so a refusal costs no side effects.
    if let Some(refusal) = refuse_disowned_run(orch, request).await {
        return Err(refusal);
    }

    // Canonical fence (CAIRN-4665). Every file write, artifact publication, PR
    // open, check trigger, and terminal launch is a tool call, and every tool
    // call passes through here — so this one check is the whole of "a superseded
    // execution cannot produce effects".
    //
    // A SEPARATE refusal rather than another arm of `disowned_reason`: the
    // run-ownership fence deliberately requires two independent signals to avoid
    // false positives, whereas the durable lifecycle column IS the authority and
    // one signal is correct.
    if let Some(refusal) = refuse_superseded_execution(orch, request).await {
        return Err(refusal);
    }

    // A project service's runs carry a fixed scope: its own home outside a
    // call, the service-and-caller intersection inside one. Asked here, before
    // any handler, for the same reason as the fences above.
    if let Some(refusal) =
        cairn_core::internal::project_services::authority::refuse(orch, request).await
    {
        return Err(DispatchOutput::refused(
            refusal,
            cairn_common::protocol::RefusalClass::OutOfScope,
        ));
    }

    // An inference profile generation's agent is held to its own work by the
    // same reasoning: judged on the pool-resolved run, from this host's own
    // records of that run and its generation, before any handler.
    if let Some(refusal) =
        cairn_core::internal::orchestrator::inference_generate::scope::refuse(orch, request).await
    {
        return Err(DispatchOutput::refused(
            refusal,
            cairn_common::protocol::RefusalClass::OutOfScope,
        ));
    }

    // Inbound crossing (CAIRN-3822). Placed after ownership fencing, which costs
    // no side effects either, and before continuation restoration and every handler. Every authenticated dispatch
    // entry reaches handlers through this one function, and the functions below
    // it take only `CheckedInvocation`, so there is no second door.
    let checked = match CheckedInvocation::from_model(request) {
        Ok(checked) => checked,
        Err(rejected) => {
            return Err(DispatchOutput::refused(
                rejected.refusal(),
                cairn_common::protocol::RefusalClass::InvalidRequest,
            ));
        }
    };

    // A run-less write whose receipt could not fit its client is refused
    // before any effect (no transcript could hold the rest).
    let runless_limit = cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
        orch,
        request.run_id.as_deref(),
    );
    if let Some(refusal) = crate::handlers::write::runless_preflight(request, runless_limit) {
        return Err(DispatchOutput::refused(
            refusal,
            cairn_common::protocol::RefusalClass::InvalidRequest,
        ));
    }
    Ok(checked)
}

/// [`dispatch_tool`] up to its final crossing: every fence, the handler, and
/// the reminders, with a handler's result held to its client's limit.
async fn serve_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    // An enrolled outside agent is judged first, before anything reads a run
    // or a thread it may have claimed: a refusal here costs no side effects
    // and answers both endpoints alike.
    if let Some(refusal) =
        cairn_core::internal::callback::api_client::refuse_call(orch, request).await
    {
        return ObservedSafe::observe(
            DispatchOutput::refused(refusal, cairn_common::protocol::RefusalClass::OutOfScope),
            Crossing::FinalResponse,
        );
    }

    // Pooled Codex call (CAIRN-2549): one app-server hosts N call threads sharing
    // ONE `cairn-cmd` MCP subprocess, so the process-global `CAIRN_RUN_ID`
    // cannot attribute a tool call to the right run. Codex injects the
    // originating thread as `_meta.threadId`, which `cairn-cmd` forwards as
    // `thread_id`. Resolve it back to the owning run before any handler reads
    // `run_id`, so persistence and logical project operations use the correct
    // authenticated coordinate. Absent `thread_id` (every non-pooled caller)
    // leaves the request untouched.
    let resolved = resolve_pooled_thread_request(orch, request);
    let request = resolved.as_ref().unwrap_or(request);

    // A job's terminal or REPL speaks for its job, and its relay set no run:
    // the job's own rows decide which run it is dispatched as. Resolved before
    // anything reads the run, the fences included, so each fence judges the
    // run the call will act as. A relayed call carries no thread (its relay
    // cleared it), so pooled resolution above never applies to one.
    let job_resolved = match resolve_job_process_request(orch, request).await {
        Ok(resolved) => resolved,
        Err(refusal) => return ObservedSafe::observe(refusal, Crossing::FinalResponse),
    };
    let request = job_resolved.as_ref().unwrap_or(request);

    // The provider is waiting on this call whether or not its own event stream
    // announced one (a Codex functions.exec cell does not), so the run's
    // supervisor hears from the host itself, on the pool-resolved run, until
    // this function returns or its future is dropped. A job's terminal or REPL
    // is not the provider: its call is no tool call of whichever turn is live.
    let _serving = request
        .run_id
        .as_deref()
        .filter(|_| request.relayed_job_process().is_none())
        .and_then(|run_id| {
            orch.process_state
                .host_calls
                .serve(run_id, request.tool_use_id.as_deref())
        });

    let checked = match admit_resolved_invocation(orch, request).await {
        Ok(checked) => checked,
        Err(refusal) => return ObservedSafe::observe(refusal, Crossing::FinalResponse),
    };

    let js_profile = match request.tool.as_str() {
        "read_batch" => Some(crate::js_cell::Profile::ReadOnly),
        "run" => Some(crate::js_cell::Profile::Full),
        _ => None,
    };
    let js = match js_profile {
        Some(profile) => match cairn_common::js_call::source(&request.payload) {
            Ok(source) => source.map(|source| (profile, source)),
            Err(error) => {
                return ObservedSafe::observe(
                    DispatchOutput::refused(
                        error.into(),
                        cairn_common::protocol::RefusalClass::InvalidRequest,
                    ),
                    Crossing::FinalResponse,
                );
            }
        },
        None => None,
    };
    let execute = async {
        match js {
            Some((profile, source)) => {
                off_frame(|| js::execute_js_cell(orch, &checked, profile, source)).await
            }
            None => execute_tool(orch, &checked).await,
        }
    };

    // Only a model-facing call is handed reminders, and only its final text is
    // held to a client's declared limit. A program's call under the same run
    // claims nothing and earns no nudge; what it reads is parsed by code.
    let final_delivery = request.is_model_facing().then(|| {
        std::sync::Arc::new(FinalDelivery::new(
            cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                orch,
                request.run_id.as_deref(),
            ),
            request.clone(),
        ))
    });
    let (content, reminders) = match &final_delivery {
        Some(slot) => {
            let content = slot.scope(execute).await;
            slot.claim(orch, final_structure_bytes(&request.tool, &content))
                .await;
            (content, slot.take_reminders().await)
        }
        None => (execute.await, Vec::new()),
    };

    // Final-response crossing. One construction point for every branch above, so
    // a new return path cannot forget it: the signature will not allow a bare
    // `DispatchOutput` out of this function.
    let output = ObservedSafe::observe(
        DispatchOutput {
            content,
            reminders,
            refusal: None,
        },
        Crossing::FinalResponse,
    );
    for report in output.reports(request.run_id.as_deref(), Some(&request.tool)) {
        report.log();
    }
    let output = match &final_delivery {
        Some(slot) => hold_to_limit(orch, request, slot.limit(), output).await,
        None => output,
    };
    if js.is_none() && request.tool == "read_batch" && request.is_model_facing() {
        if let (Some(run_id), Some(tool_use_id), Ok(envelope)) = (
            request.run_id.as_deref(),
            request.tool_use_id.as_deref(),
            serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&output.content),
        ) {
            let sections: Vec<_> = envelope
                .segments
                .into_iter()
                .map(|segment| cairn_common::read::ReadSectionFormat {
                    uri: segment.uri,
                    body_format: segment.body_format,
                    frame_lines: segment.frame_lines,
                })
                .collect();
            if !sections.is_empty() {
                orch.process_state
                    .remember_read_sections(run_id, tool_use_id, sections);
            }
        }
    }
    output
}

/// Override a pooled Codex call's `run_id` from its `thread_id` (CAIRN-2549).
///
/// Returns an owned request with `run_id` set to the pool-resolved run when the
/// request carries a `thread_id` that maps to a live pooled call; returns `None`
/// otherwise (the caller keeps the borrowed request unchanged). Fail-loud by
/// design: a `thread_id` that resolves REPLACES any stale env `run_id`; a
/// `thread_id` with no mapping is left as-is so the run lookup errors visibly
/// rather than silently attributing to the pool-spawner's run.
fn resolve_pooled_thread_request(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Option<cairn_core::internal::callback::types::McpCallbackRequest> {
    let thread_id = request.thread_id.as_deref()?;
    let binding = orch.codex_pool().binding_for_thread(thread_id)?;
    let mut resolved = request.clone();
    resolved.run_id = Some(binding.run_id);
    Some(resolved)
}

/// Resolve a job's terminal or REPL call to the run it is dispatched as.
///
/// The relay verified which process called and that it was started for
/// `job_id`, and set no run. The job's own rows decide: its live run, the head
/// turn's first and then one this host holds a process for; between turns,
/// when it has none, the head turn's run; failing that, its newest run. So a
/// terminal that outlives the turn that created it keeps acting as its job,
/// as the current turn while one runs and as the last one between turns.
///
/// A run the request claims (the terminal's `CAIRN_RUN_ID`, the run current
/// when it was started) must be one of the job's own, so a terminal never
/// speaks for another job. A superseded execution's terminal therefore
/// resolves only within its own job, whose run the canonical fence refuses.
///
/// Refused once the job has ended or has no run at all; a record that cannot
/// be read refuses only this call, as retryable. `Ok(None)` for any request
/// that is not a job process's.
async fn resolve_job_process_request(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<Option<cairn_core::internal::callback::types::McpCallbackRequest>, DispatchOutput> {
    use cairn_common::protocol::RefusalClass;
    let Some(process) = request.relayed_job_process() else {
        return Ok(None);
    };
    let job_id = process.job_id.as_str();
    let claimed = request.run_id.as_deref().filter(|run| !run.is_empty());
    let runs = match read_job_runs(orch, job_id, claimed).await {
        Ok(runs) => runs,
        Err(unreadable) => return Err(unreadable.refuse("job_process", request, job_id)),
    };
    let Some(runs) = runs else {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job no longer exists",
            request.tool
        );
        return Err(DispatchOutput::refused(
            job_ended_refusal(None),
            RefusalClass::JobEnded,
        ));
    };
    if let Some(status) = runs.ended() {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job has ended ({status})",
            request.tool
        );
        return Err(DispatchOutput::refused(
            job_ended_refusal(Some(status)),
            RefusalClass::JobEnded,
        ));
    }
    if let Some(claimed) = claimed.filter(|_| !runs.claimed_in_job) {
        log::warn!(
            "job_process: refused tool={} job={job_id} — it claims run {claimed}, which is not the job's",
            request.tool
        );
        return Err(DispatchOutput::refused(
            format!(
                "This call came from a terminal or REPL, which speaks for its own job, and it \
                 claims run {claimed}, which is not one of that job's runs. Nothing this call \
                 asked for was done. Leave CAIRN_RUN_ID as the terminal was started with, or \
                 unset it."
            ),
            RefusalClass::OutOfScope,
        ));
    }
    let Some(run_id) = runs.dispatch_run(|run| orch.process_state.has_process(run) == Some(true))
    else {
        log::warn!(
            "job_process: refused tool={} job={job_id} — the job has no run",
            request.tool
        );
        return Err(DispatchOutput::refused(
            "This call came from a terminal or REPL whose job has never run, so there is no \
             run for it to act as. Nothing this call asked for was done. Make the call from \
             an agent turn."
                .to_string(),
            RefusalClass::RunNotServed,
        ));
    };
    let mut resolved = request.clone();
    resolved.run_id = Some(run_id);
    Ok(Some(resolved))
}

/// The rows that decide which run a job's terminal or REPL acts as.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct JobRuns {
    status: Option<String>,
    /// `starting` or `live` runs, newest first.
    live: Vec<String>,
    /// The run of the job's head turn (`jobs.current_turn_id`).
    head: Option<String>,
    /// The job's newest run, whatever its status.
    newest: Option<String>,
    /// Whether the run the request claimed, if any, is one of the job's.
    claimed_in_job: bool,
}

impl JobRuns {
    /// The job's status, when it is terminal. An absent or unparseable status
    /// says nothing about the job and does not refuse; the fences that follow
    /// still judge the run.
    fn ended(&self) -> Option<cairn_core::models::JobStatus> {
        self.status
            .as_deref()
            .and_then(|status| status.parse::<cairn_core::models::JobStatus>().ok())
            .filter(cairn_core::models::JobStatus::is_terminal)
    }

    /// The run to dispatch as, preferring what is serving the job now: the
    /// head turn's run when it is live or has a process here, then a live run
    /// with a process here, then any live run; between turns the head turn's
    /// run, then the newest.
    fn dispatch_run(&self, has_process: impl Fn(&str) -> bool) -> Option<String> {
        if let Some(head) = &self.head {
            if self.live.contains(head) || has_process(head) {
                return Some(head.clone());
            }
        }
        self.live
            .iter()
            .find(|run| has_process(run))
            .or(self.live.first())
            .or(self.head.as_ref())
            .or(self.newest.as_ref())
            .cloned()
    }
}

/// Read [`JobRuns`] from the job's routed database: `Ok(None)` when that
/// database answered and holds no row for the job.
async fn read_job_runs(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    job_id: &str,
    claimed: Option<&str>,
) -> Result<Option<JobRuns>, UnreadableRunRecord> {
    use cairn_core::internal::storage::RowExt;
    let db = cairn_core::internal::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(UnreadableRunRecord::new)?;
    let job_id = job_id.to_string();
    let claimed = claimed.map(str::to_string);
    db.read(|conn| {
        let job_id = job_id.clone();
        let claimed = claimed.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status, current_turn_id FROM jobs WHERE id = ?1 LIMIT 1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let status = row.opt_text(0)?;
            let head_turn = row.opt_text(1)?;
            drop(rows);
            let mut runs = JobRuns {
                status,
                ..JobRuns::default()
            };
            if let Some(turn) = head_turn {
                let mut rows = conn
                    .query(
                        "SELECT run_id FROM turns WHERE id = ?1 LIMIT 1",
                        cairn_db::turso::params![turn.as_str()],
                    )
                    .await?;
                if let Some(row) = rows.next().await? {
                    runs.head = row.opt_text(0)?;
                }
            }
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 AND status IN ('starting', 'live')
                     ORDER BY created_at DESC",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            while let Some(row) = rows.next().await? {
                runs.live.push(row.text(0)?);
            }
            drop(rows);
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                runs.newest = Some(row.text(0)?);
            }
            drop(rows);
            if let Some(claimed) = claimed {
                let mut rows = conn
                    .query(
                        "SELECT 1 FROM runs WHERE id = ?1 AND job_id = ?2 LIMIT 1",
                        cairn_db::turso::params![claimed.as_str(), job_id.as_str()],
                    )
                    .await?;
                runs.claimed_in_job = rows.next().await?.is_some();
            }
            Ok(Some(runs))
        })
    })
    .await
    .map_err(UnreadableRunRecord::new)
}

/// What a job's terminal or REPL reads once its job has ended, or when the job
/// no longer exists (`None`).
fn job_ended_refusal(status: Option<cairn_core::models::JobStatus>) -> String {
    match status {
        Some(status) => format!(
            "This call came from a terminal or REPL whose job has ended ({status}), so it no \
             longer speaks for anyone in Cairn. Nothing this call asked for was done. If the \
             job is resumed, this terminal's calls are served again; until then, make the \
             call from a live agent turn."
        ),
        None => "This call came from a terminal or REPL whose job no longer exists, so it no \
                 longer speaks for anyone in Cairn. Nothing this call asked for was done. Stop \
                 the terminal."
            .to_string(),
    }
}

/// Refuse a tool call whose run this runner process does not own, before any
/// handler can produce a side effect (CAIRN-3287).
///
/// An agent process outlives the runner that spawned it: the child handle's drop
/// does not signal the OS process, so a runner that exits leaves its agents
/// reparented and running. Their tool calls keep arriving here with a bearer
/// token that is machine-global and stable across restarts, and the successor
/// runner used to serve them — for 38 minutes in the specimen incident, changing
/// files the whole time. Nothing recorded any of it, because transcript
/// ingestion is an in-process reader thread over the agent's stdout that died
/// with its runner. Serving such a call is therefore strictly worse than
/// refusing it: the work happens and leaves no record that it happened.
///
/// The run's row is read first, on every call, because its absence is decisive
/// on its own. Run rows are deleted only when their issue or thread is erased
/// (`jobs::cleanup::delete_owned_jobs`), and every launch path commits the row
/// before the process can call, so a routed database that answers with no row
/// means the run was erased or its id is stale or forged: [`Disowned::Erased`].
/// A process this runner spawned is no exception — its job can be erased while
/// it runs, and then nothing records what it does.
///
/// A row that is present disowns its run only on two independent signals, both
/// required, so a false positive (which would block every tool call of a
/// genuinely live agent) needs both to be wrong at once:
///
/// 1. The run has no handle in this runner's process registry. That registry is
///    in-memory and starts empty at boot, so a run it holds was spawned here by
///    definition — and every serving run reaches the registry at spawn.
/// 2. The run's own row disowns it — see [`disowned_reason`].
///
/// A routing failure or a read error is not absence: it refuses only the call it
/// hit, as an [`UnreadableRunRecord`], and the next call reads again. A request
/// with no run id (the CLI, the operator) is not fenced.
///
/// A job's terminal or REPL ([`resolve_job_process_request`]) is exempt from
/// [`Disowned::Finalized`] alone. It outlives turns by design, so between turns
/// it acts as its job's finished head run, and that is no zombie: its relay
/// context exists only in this runner's memory, only while its process lives,
/// and only for the holder, process, generation and capability it was started
/// with. That is a stronger proof that this runner serves the caller than
/// signal 1 above, and the incident this fence was built for (a process from a
/// predecessor runner) cannot present one. [`Disowned::PredatesBoot`] and
/// [`Disowned::Erased`] still refuse it, as does the canonical fence after this.
async fn refuse_disowned_run(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Option<DispatchOutput> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;

    let reason = match read_run_ownership(orch, run_id).await {
        Ok(None) => Disowned::Erased,
        Ok(Some(ownership)) => {
            if orch
                .process_state
                .processes
                .lock()
                .is_ok_and(|processes| processes.contains_key(run_id))
            {
                return None;
            }
            let relayed_job_process = request.relayed_job_process().is_some();
            disowned_reason(&ownership, orch.boot_at)
                .filter(|reason| !(relayed_job_process && *reason == Disowned::Finalized))?
        }
        Err(unreadable) => return Some(unreadable.refuse("run_ownership_fence", request, run_id)),
    };

    // An operator seeing this line is seeing a zombie run — the signal that was
    // entirely absent from the incident's logs.
    log::warn!(
        "run_ownership_fence: refused tool={} run={run_id} reason={reason:?} boot_at={}",
        request.tool,
        orch.boot_at
    );
    let content = if request.relayed_job_process().is_some() {
        reason.relayed_refusal()
    } else {
        reason.refusal()
    };
    Some(DispatchOutput::refused(
        content,
        cairn_common::protocol::RefusalClass::RunNotServed,
    ))
}

/// A fence could not read the run's record for this call: the id did not route
/// (a closed team replica, an unparseable id) or the database read failed.
///
/// Deliberately not a [`Disowned`] reason. Nothing is known about the run, so
/// only this call is refused, as retryable, and nothing is latched: the next
/// call reads again and is served if the record is there.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UnreadableRunRecord {
    error: String,
}

impl UnreadableRunRecord {
    fn new(error: impl std::fmt::Display) -> Self {
        Self {
            error: error.to_string(),
        }
    }

    /// What the agent reads instead of a tool result. Phrased as the opposite of
    /// the disowned refusals: transient, nothing done, retry.
    fn refusal(&self) -> String {
        format!(
            "This tool call was not served: Cairn could not read this run's record just now \
             ({}), so it could not confirm the run is still recorded. Nothing this call asked \
             for was done. This is transient and says nothing about the run itself. Retry the \
             call; if it keeps failing, report the error above.",
            self.error
        )
    }

    fn refuse(
        &self,
        fence: &str,
        request: &cairn_core::internal::callback::types::McpCallbackRequest,
        run_id: &str,
    ) -> DispatchOutput {
        log::warn!(
            "{fence}: refused tool={} run={run_id} reason=unreadable_record (retryable) error={}",
            request.tool,
            self.error
        );
        DispatchOutput::refused(
            self.refusal(),
            cairn_common::protocol::RefusalClass::Transient,
        )
    }
}

/// The run's ownership columns from its routed database: `Ok(None)` when that
/// database answered and holds no row for it.
///
/// Routed the way every other run-scoped read routes it: a team replica's run
/// resolves against that replica, never the private database.
async fn read_run_ownership(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<Option<RunOwnership>, UnreadableRunRecord> {
    let db = cairn_core::internal::execution::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)?;
    load_run_ownership(&db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)
}

/// Refuse a tool call from a run whose execution no longer owns its issue's
/// attempt (CAIRN-4665).
///
/// On cairn/4658 a superseded execution's builder ran five more turns against
/// the same files its successor was editing, and every one of those edits
/// arrived as an ordinary tool call. This is the seam that refuses them.
///
/// Proceeds only where there is genuinely nothing to judge: a request with no
/// run id, or a run with no job or no execution (thread runs, chat runs). A run
/// with no row at all never reaches here; [`refuse_disowned_run`] refused it. A
/// run whose lineage says superseded, or whose admission generation no longer
/// matches its execution's, is refused, and a lineage that cannot be read
/// refuses this call as an [`UnreadableRunRecord`].
async fn refuse_superseded_execution(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Option<DispatchOutput> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;
    let fence =
        match cairn_core::internal::execution::routing::routing_db_for_id(&orch.db, run_id).await {
            Ok(db) => cairn_core::internal::execution::canonical::fence_for_run(&db, run_id)
                .await
                .map_err(UnreadableRunRecord::new),
            Err(error) => Err(UnreadableRunRecord::new(error)),
        };
    let fence = match fence {
        Ok(fence) => fence,
        Err(unreadable) => return Some(unreadable.refuse("canonical_fence", request, run_id)),
    };
    let refusal = fence.refusal()?;
    log::warn!(
        "canonical_fence: refused tool={} run={run_id} — its execution was superseded",
        request.tool
    );
    Some(DispatchOutput::refused(
        refusal,
        cairn_common::protocol::RefusalClass::Superseded,
    ))
}

/// The `runs` columns that decide whether this runner owns a run.
#[derive(Debug, Clone)]
struct RunOwnership {
    started_at: Option<i64>,
    created_at: i64,
    status: Option<String>,
}

/// Why a run is not this runner process's to serve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Disowned {
    /// Spawned before this runner booted, so its owner was a predecessor process
    /// — which took the transcript reader with it when it exited.
    PredatesBoot,
    /// Already finalized: whatever is still calling tools for it has outlived
    /// the bookkeeping that would record what it does.
    Finalized,
    /// Its routed database holds no row for it: the issue or thread that owned
    /// it was erased, or the id is stale or forged.
    Erased,
}

impl Disowned {
    /// What the agent reads instead of a tool result.
    ///
    /// [`DispatchOutput`] has no error channel by design, so a refusal is
    /// content. Phrased to make a model stop rather than retry: it names the
    /// terminal fact (nothing is recording this run), rules out retrying, and
    /// names what would work instead. Modelled on the closed-session refusal in
    /// `execution::jobs::lifecycle`.
    fn refusal(self) -> String {
        let cause = match self {
            Disowned::PredatesBoot => {
                "The Cairn runner process that started this session has exited"
            }
            Disowned::Finalized => "This run has already been finalized",
            // No successor execution to point at: the issue itself may be gone.
            Disowned::Erased => {
                return "This run is no longer served. Its record no longer exists: the issue \
                        or thread it belonged to was erased, or this run id is not one Cairn \
                        issued. Nothing records this session, so anything this call did would \
                        happen with no record that it happened. Stop here. Retrying will not \
                        help and no further tool call for this run will be served."
                    .to_string()
            }
        };
        format!(
            "This run is no longer served. {cause}, so nothing is recording this session's \
             transcript: any file this call changed would be changed with no record that it \
             happened. Stop here. Retrying will not help and no further tool call for this run \
             will be served. The work carries forward in a new execution on the issue, which \
             starts a fresh session whose transcript is intact."
        )
    }

    /// What a job's terminal or REPL reads instead. Its run was resolved from
    /// its job, so the remedy is the job's next turn, not a new execution, and
    /// the same terminal is served again once that turn runs.
    fn relayed_refusal(self) -> String {
        let cause = match self {
            Disowned::PredatesBoot => {
                "its job last ran under an earlier Cairn runner process, so nothing records \
                 that run now"
            }
            Disowned::Finalized => "its job's run has ended",
            Disowned::Erased => "its job's run record no longer exists",
        };
        format!(
            "This call came from a terminal or REPL, and {cause}. Nothing this call asked for \
             was done. Make the call from your current turn; this terminal's calls are served \
             again while its job runs a turn under this runner."
        )
    }
}

/// Whether a run's own row disowns it, given the host's boot time.
///
/// The pre-boot test is [`cairn_core::internal::runs::ownership::predates_host_boot`], the single
/// definition of that boundary — startup reconciliation selects its candidates
/// with the same predicate, so the fence and the sweep cannot disagree about which
/// runs a predecessor left behind.
fn disowned_reason(ownership: &RunOwnership, boot_at: i64) -> Option<Disowned> {
    if cairn_core::internal::runs::ownership::predates_host_boot(
        ownership.started_at,
        ownership.created_at,
        boot_at,
    ) {
        return Some(Disowned::PredatesBoot);
    }
    // Defense in depth for the window before startup reconciliation has swept —
    // it took 15s in the specimen incident while the callback was already being
    // served. Every path that marks a run terminal either kills its process
    // first (`lifecycle::kill_session_with_reason`, `finalize_run` on exit) or is
    // reconciling a run whose process is already unregistered, so an agent
    // process still calling tools for a terminal run is an anomaly by
    // construction. A job's terminal or REPL is not an agent process: it
    // outlives turns by design, and `refuse_disowned_run` exempts it from this
    // arm alone. An absent or unparseable status is not terminal, and fails
    // open.
    ownership
        .status
        .as_deref()
        .and_then(|status| status.parse::<cairn_core::models::RunStatus>().ok())
        .filter(|status| status.is_terminal())
        .map(|_| Disowned::Finalized)
}

/// Read one run's ownership columns. `Ok(None)` when the row is absent.
async fn load_run_ownership(
    db: &cairn_core::internal::storage::LocalDb,
    run_id: &str,
) -> cairn_core::internal::storage::DbResult<Option<RunOwnership>> {
    use cairn_core::internal::storage::RowExt;
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT started_at, created_at, status FROM runs WHERE id = ?1 LIMIT 1",
                    cairn_db::turso::params![run_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(Some(RunOwnership {
                started_at: row.opt_i64(0)?,
                created_at: row.i64(1)?,
                status: row.opt_text(2)?,
            }))
        })
    })
    .await
}

/// Dispatch a tool call to the appropriate cairn-core handler.
///
/// Takes a [`CheckedInvocation`] rather than a request: this is the function that
/// hands input to handlers, and the parameter type is what makes "was this input
/// checked?" a compile-time question.
async fn execute_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    checked: &CheckedInvocation<'_, cairn_core::internal::callback::types::McpCallbackRequest>,
) -> String {
    let request = checked.request();
    match request.tool.as_str() {
        // File and resource mutation tool
        // Type-erased, not just boxed: the transport requires the whole
        // tool-dispatch future to be `Send`, and proving that walks every
        // concrete future nested inside it. Every resource-write arm nests
        // beneath `handle_write`, so its concrete type is the deepest; on
        // Windows (deeper `mio` types) it overflowed the trait solver's
        // recursion limit. A `dyn Future + Send` here proves the write subtree
        // once, from this shallower root.
        // An enrolled outside agent's write is judged item by item; each item
        // it may make is then served alone by the ordinary write.
        "write" if request.api_client().is_some() => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                Box::pin(crate::handlers::write::serve_client_write(orch, request));
            write.await
        }
        "write" => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                off_frame(|| crate::handlers::write::handle_write(orch, request));
            write.await
        }
        "read" => off_frame(|| crate::handlers::read::handle_read_file(orch, request)).await,
        "read_batch" => off_frame(|| crate::handlers::read::handle_read_batch(orch, request)).await,

        // Host process introspection for `cairn://dev/pid`, which relays this to
        // a dev instance so an external tool (e.g. Axon accessibility) can target
        // the instance's window. Since the runner-daemon split the callback is
        // served by the windowless `cairn-runner`, so return the desktop UI pid
        // it registered over `/ws` when a window is attached. A runner pid is
        // never a valid substitute because the daemon owns no native window.
        "process_info" => orch
            .attached_ui_pid()
            .map(|pid| pid.to_string())
            .unwrap_or_else(|| NO_ATTACHED_UI_PID.to_string()),

        "run" => off_frame(|| crate::handlers::run::handle_run(orch, request)).await,

        // Externally-driven attention long-poll (no polling)
        "watch" => off_frame(|| crate::handlers::watch::handle_watch(orch, request)).await,

        // Web + local-PDF reads (routed from `read` to the active web-fetch
        // provider and PDF service)
        "read_web" => off_frame(|| crate::handlers::web::handle_read_web(orch, request)).await,

        // Resource tools
        "read_resource" => {
            off_frame(|| crate::handlers::resources::handle_read_resource(orch, request)).await
        }
        "read_issue_resource" => {
            off_frame(|| {
                crate::handlers::issue_resources::handle_read_issue_resource(orch, request)
            })
            .await
        }

        _ => format!("Unknown tool: {}", request.tool),
    }
}

/// Hash an affordance block for session-scoped collapse.
pub(crate) fn hash_content(content: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    content.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod placed_image_redaction_tests {
    use super::*;
    use cairn_common::read::{AnchoredText, ImageBlock, OrderedBlock, RunBatchEnvelope};
    use cairn_common::security::registry::SecretRegistry;
    use cairn_common::security::{SecretCategory, SecretId, SecretMaterial};
    use cairn_core::internal::security::Sanitize;

    const SECRET: &str = "dispatch-test-Qa9Zm2Xp7Lr4Wd3Ty8Uv5";

    fn registry() -> SecretRegistry {
        let registry = SecretRegistry::new();
        registry
            .register(
                SecretId::new("test:dispatch"),
                SecretCategory::CallbackCredential,
                "test",
                SecretMaterial::from_string(SECRET.to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        registry
    }

    /// A batch whose first item echoes a credential and whose second item is
    /// an MCP tool's `[image, text]`, cited in place, crosses the final
    /// response with its image still immediately after its citation.
    #[test]
    fn an_echoed_credential_before_a_placed_image_does_not_move_it() {
        let registry = registry();
        let before = format!(
            "=== printenv | grep TOKEN ===\nTOKEN={SECRET}\n=== cairn://mcp/axon/look ===\n![image](cairn://p/p/1/images/1)\n"
        );
        let text = format!("{before}its description\n=== echo after ===\nafter");
        let envelope = RunBatchEnvelope {
            text,
            images: vec![ImageBlock::inline("image/png", "b64").placed_at(before.len())],
            invalid_input: false,
            data: None,
            over_ceiling: None,
            items: Vec::new(),
            batch: None,
            handle: None,
        };
        let mut output = DispatchOutput {
            content: serde_json::to_string(&envelope).unwrap(),
            reminders: Vec::new(),
            refusal: None,
        };
        let mut sanitizer =
            cairn_core::internal::security::Sanitizer::with_snapshot(registry.snapshot(), None);
        output.sanitize_observed(&mut sanitizer);
        assert!(sanitizer.detections().has_exact());
        assert!(!output.content.contains(SECRET));

        let envelope: RunBatchEnvelope = serde_json::from_str(&output.content).unwrap();
        let delivered = AnchoredText::new(envelope.text.clone(), envelope.images);
        let blocks = delivered.blocks();
        let image = blocks
            .iter()
            .position(|block| matches!(block, OrderedBlock::Image(_)))
            .unwrap();
        let OrderedBlock::Text(cited) = blocks[image - 1] else {
            panic!("text before the image");
        };
        assert!(
            cited.ends_with("![image](cairn://p/p/1/images/1)"),
            "{cited}"
        );
        assert!(
            matches!(blocks[image + 1], OrderedBlock::Text(text) if text.starts_with("its description"))
        );
        let joined = blocks
            .iter()
            .filter_map(|block| match block {
                OrderedBlock::Text(text) => Some(*text),
                OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(joined, envelope.text);
    }

    /// An envelope with no placed images, or anything that is not an
    /// envelope, is sanitized as plain text, exactly as before.
    #[test]
    fn content_without_placed_images_is_sanitized_as_text() {
        let registry = registry();
        for content in [
            format!("plain {SECRET}"),
            serde_json::to_string(&RunBatchEnvelope {
                text: format!("AX tree {SECRET}"),
                images: vec![ImageBlock::inline("image/png", "b64")],
                invalid_input: false,
                data: None,
                over_ceiling: None,
                items: Vec::new(),
                batch: None,
                handle: None,
            })
            .unwrap(),
        ] {
            let mut expected = content.clone();
            cairn_core::internal::security::Sanitizer::with_snapshot(registry.snapshot(), None)
                .text_in_place(&mut expected);
            let mut output = DispatchOutput {
                content,
                reminders: Vec::new(),
                refusal: None,
            };
            output.sanitize_observed(
                &mut cairn_core::internal::security::Sanitizer::with_snapshot(
                    registry.snapshot(),
                    None,
                ),
            );
            assert_eq!(output.content, expected);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::callback::reminders::testing::{
        orch_with_tracked_turn, terminal_read_request,
    };

    #[test]
    fn cell_delivery_elides_text_without_losing_images_or_failure_status() {
        use cairn_common::{js_call::CellEnvelope, read::ImageBlock};

        let body = format!("first\n{}\nlast", "middle\n".repeat(512));
        let mut before = ImageBlock::inline("image/png", "first-image");
        before.at = Some(0);
        let mut after = ImageBlock::inline("image/png", "last-image");
        after.at = Some(body.len());
        let raw = serde_json::to_string(&CellEnvelope {
            js_failed: true,
            text: body,
            images: vec![before, after],
        })
        .unwrap();

        for tool in ["read_batch", "run"] {
            let trimmed = elide_result_text(tool, raw.clone(), 256);
            let cell: CellEnvelope = serde_json::from_str(&trimmed).unwrap();
            assert!(cell.js_failed);
            assert!(cell.text.len() <= 256);
            assert!(cell.text.ends_with("last"));
            assert_eq!(cell.images.len(), 2);
            assert_eq!(cell.images[0].at, Some(0));
            assert_eq!(cell.images[1].at, None);
            assert_eq!(cell.images[1].data, "last-image");
        }
    }

    #[test]
    fn disowned_reason_fails_open_on_an_unreadable_status() {
        // An absent or unrecognized status says nothing about liveness, and the
        // fence must never refuse on a guess.
        for status in [None, Some("running".to_string()), Some(String::new())] {
            assert_eq!(
                disowned_reason(
                    &RunOwnership {
                        started_at: Some(250),
                        created_at: 250,
                        status,
                    },
                    200
                ),
                None
            );
        }
    }

    #[derive(Default)]
    struct RecordingWitness {
        events: std::sync::Mutex<Vec<String>>,
    }

    impl cairn_session::agent_process::host_calls::HostCallWitness for RecordingWitness {
        fn call_started(&self, call_id: &str) -> Option<String> {
            self.events.lock().unwrap().push(format!("start {call_id}"));
            Some("turn-1".into())
        }
        fn call_answered(&self, call_id: &str, scope: &str) {
            self.events
                .lock()
                .unwrap()
                .push(format!("answer {call_id} in {scope}"));
        }
    }

    /// A call the gateway serves is reported to the run's witness when it
    /// starts and again when it answers, though no provider item announced it.
    #[tokio::test]
    async fn a_served_call_is_witnessed_from_start_to_answer() {
        let orch = orch_with_tracked_turn("run-1", "turn-1").await;
        let witness = std::sync::Arc::new(RecordingWitness::default());
        let other = std::sync::Arc::new(RecordingWitness::default());
        orch.process_state
            .host_calls
            .register("run-1", std::sync::Arc::downgrade(&witness) as _);
        orch.process_state
            .host_calls
            .register("run-2", std::sync::Arc::downgrade(&other) as _);
        let mut request = terminal_read_request("run-1", serde_json::json!(["cairn:~/todos"]));
        request.tool_use_id = Some("exec-9".into());

        let _ = dispatch_tool(&orch, &request).await;

        let events = witness.events.lock().unwrap().clone();
        assert_eq!(events.len(), 2, "{events:?}");
        let call_id = events[0].strip_prefix("start ").expect("started first");
        assert!(call_id.starts_with("exec-9#"), "{call_id}");
        assert_eq!(events[1], format!("answer {call_id} in turn-1"));
        assert!(other.events.lock().unwrap().is_empty());
    }
}

/// A job's terminal or REPL acts as its job (cairn/6113): the live run, or
/// between turns the head run, and never past the job's end, its execution's
/// supersession, or another job's run.
#[cfg(test)]
mod job_process_tests {
    use super::*;
    use cairn_common::protocol::{DispatchOrigin, RefusalClass, RelayedJobProcess, RelayedProcess};
    use cairn_core::internal::callback::types::McpCallbackRequest;

    const BOOT: i64 = 100;

    /// One issue whose execution `e2` superseded `e1`. Job `j` (on `e2`) is
    /// between turns: both its runs exited, its head turn on `r-2`. Job `j-old`
    /// (on `e1`) is the superseded execution's builder, its run `r-old`.
    async fn world() -> cairn_core::internal::orchestrator::Orchestrator {
        use cairn_core::internal::db::DbState;
        use cairn_core::internal::orchestrator::Orchestrator;
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::SearchIndex;
        use std::sync::Arc;

        let db = cairn_core::internal::storage::migrated_test_db("dispatch_job_process.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle) VALUES('e1','r','i','p','running',1,1,'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle) VALUES('e2','r','i','p','running',2,2,'canonical');
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at) VALUES('j','p','i','e2','blocked','s',1,1);
             INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, created_at, updated_at) VALUES('j-old','p','i','e1','blocked','s-old',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s','j','claude','open',1,1,1);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-1','p','i','j','exited',200,200,200);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-2','p','i','j','exited',300,300,300);
             INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-old','p','i','j-old','exited',250,250,250);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES('t','s','r-2','j',2,'yielded','initial',300,300);
             UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';",
        )
        .await
        .unwrap();
        let dir = tempfile::tempdir().unwrap().keep();
        let index = Arc::new(SearchIndex::open_or_create(dir.join("idx.db")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), index));
        Orchestrator::builder(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .boot_at(BOOT)
        .build()
    }

    /// A read from `job`'s terminal, as its relay hands it on: the job-process
    /// origin, and the run its environment claims, if any.
    fn relayed(job: &str, claimed: Option<&str>) -> McpCallbackRequest {
        let mut payload = serde_json::json!({ "paths": ["cairn:~/todos"] });
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        McpCallbackRequest {
            cwd: "/tmp".into(),
            run_id: claimed.map(str::to_string),
            tool: "read_batch".into(),
            payload,
            origin: Some(DispatchOrigin::RelayedJobProcess(RelayedJobProcess {
                job_id: job.into(),
                process: RelayedProcess {
                    relay_id: cairn_common::wire_vocabulary::ResidentRelayId("relay".into()),
                    process_key: "shell".into(),
                },
            })),
            ..Default::default()
        }
    }

    async fn dispatch(
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> DispatchOutput {
        dispatch_tool(orch, request).await.into_inner()
    }

    async fn resolved_run(
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        request: &McpCallbackRequest,
    ) -> Option<String> {
        resolve_job_process_request(orch, request)
            .await
            .unwrap_or_else(|refusal| panic!("refused: {}", refusal.content))
            .expect("a job process's request is resolved")
            .run_id
    }

    #[test]
    fn the_dispatch_run_prefers_what_serves_the_job_now() {
        let runs = |live: &[&str], head: Option<&str>, newest: Option<&str>| JobRuns {
            live: live.iter().map(|run| run.to_string()).collect(),
            head: head.map(str::to_string),
            newest: newest.map(str::to_string),
            ..JobRuns::default()
        };
        let none = |_: &str| false;
        let only = |held: &'static str| move |run: &str| run == held;
        assert_eq!(
            runs(&["a", "h"], Some("h"), Some("a")).dispatch_run(none),
            Some("h".into()),
            "the head turn's run while it is live"
        );
        assert_eq!(
            runs(&[], Some("h"), Some("n")).dispatch_run(only("h")),
            Some("h".into()),
            "the head turn's run while this host holds its process"
        );
        assert_eq!(
            runs(&["a", "b"], Some("h"), Some("a")).dispatch_run(only("b")),
            Some("b".into()),
            "a live run with a process here before another"
        );
        assert_eq!(
            runs(&["a", "b"], Some("h"), Some("a")).dispatch_run(none),
            Some("a".into()),
            "the newest live run before the head between turns"
        );
        assert_eq!(
            runs(&[], Some("h"), Some("n")).dispatch_run(none),
            Some("h".into()),
            "between turns, the head turn's run"
        );
        assert_eq!(
            runs(&[], None, Some("n")).dispatch_run(none),
            Some("n".into()),
            "with no head turn, the newest run"
        );
        assert_eq!(runs(&[], None, None).dispatch_run(none), None);
    }

    /// The cairn/5944 case: a terminal whose creating turn has ended files a
    /// check between turns. It acts as the head run, which has exited, and
    /// is served; an agent process claiming that same run is still fenced.
    #[tokio::test]
    async fn between_turns_a_job_process_acts_as_the_head_run_past_the_finalized_fence() {
        let orch = world().await;
        for claimed in [None, Some("r-1"), Some("r-2")] {
            let request = relayed("j", claimed);
            assert_eq!(resolved_run(&orch, &request).await.as_deref(), Some("r-2"));
            let output = dispatch(&orch, &request).await;
            assert_eq!(output.refusal, None, "{claimed:?}: {}", output.content);
        }

        let mut agent = relayed("j", Some("r-2"));
        agent.origin = None;
        let output = dispatch(&orch, &agent).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }

    /// While a turn runs, the terminal acts as that turn's run.
    #[tokio::test]
    async fn during_a_turn_a_job_process_acts_as_the_live_run() {
        let orch = world().await;
        orch.db
            .local
            .execute_script(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, started_at, created_at, updated_at) VALUES('r-3','p','i','j','live',400,400,400);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at) VALUES('t3','s','r-3','j',3,'running','initial',400,400);
                 UPDATE jobs SET current_turn_id = 't3', status = 'running' WHERE id = 'j';",
            )
            .await
            .unwrap();
        let request = relayed("j", Some("r-1"));
        assert_eq!(resolved_run(&orch, &request).await.as_deref(), Some("r-3"));
        assert_eq!(dispatch(&orch, &request).await.refusal, None);
    }

    /// Once the job has ended its terminal speaks for no one, and is told so.
    #[tokio::test]
    async fn a_job_process_of_an_ended_job_is_refused_before_any_handler() {
        let orch = world().await;
        for status in ["complete", "failed", "cancelled"] {
            orch.db
                .local
                .execute(
                    "UPDATE jobs SET status = ?1 WHERE id = 'j'",
                    cairn_db::turso::params![status],
                )
                .await
                .unwrap();
            let output = dispatch(&orch, &relayed("j", None)).await;
            assert_eq!(output.refusal, Some(RefusalClass::JobEnded), "{status}");
        }
        let output = dispatch(&orch, &relayed("j-erased", None)).await;
        assert_eq!(output.refusal, Some(RefusalClass::JobEnded));
    }

    /// A superseded execution's terminal resolves only within its own job,
    /// whose run the canonical fence refuses, and cannot reach its successor
    /// by claiming the successor's run.
    #[tokio::test]
    async fn a_superseded_executions_terminal_cannot_act_for_its_successor() {
        let orch = world().await;
        let own = dispatch(&orch, &relayed("j-old", None)).await;
        assert_eq!(
            own.refusal,
            Some(RefusalClass::Superseded),
            "{}",
            own.content
        );

        let successor = dispatch(&orch, &relayed("j-old", Some("r-2"))).await;
        assert_eq!(successor.refusal, Some(RefusalClass::OutOfScope));
    }

    /// The exemption belongs to the relay's marking alone. A body naming the
    /// origin, as an agent's HTTP callback could send it, is decoded without
    /// one and fenced as the agent call it is.
    #[tokio::test]
    async fn a_forged_job_process_origin_buys_no_exemption() {
        let orch = world().await;
        let forged: McpCallbackRequest = serde_json::from_value(serde_json::json!({
            "cwd": "/tmp",
            "run_id": "r-2",
            "tool": "read_batch",
            "payload": {"paths": ["cairn:~/todos"]},
            "origin": {"RelayedJobProcess": {"job_id": "j",
                "process": {"relay_id": "relay", "process_key": "shell"}}},
        }))
        .unwrap();
        assert_eq!(forged.origin, None);
        let output = dispatch(&orch, &forged).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }

    /// A predecessor runner's last turn is still fenced for the terminal, and
    /// the terminal is told how its calls come back.
    #[tokio::test]
    async fn a_job_process_whose_head_run_predates_boot_is_told_to_call_from_its_turn() {
        let orch = world().await;
        orch.db
            .local
            .execute_script("UPDATE runs SET started_at = 50, created_at = 50 WHERE id = 'r-2';")
            .await
            .unwrap();
        let output = dispatch(&orch, &relayed("j", None)).await;
        assert_eq!(output.refusal, Some(RefusalClass::RunNotServed));
    }
}

/// The dispatcher answers a generating issue's out-of-scope call with the
/// generation scope's own refusal, before any handler runs.
#[cfg(test)]
mod generation_scope_tests {
    use cairn_core::internal::orchestrator::inference_generate::scope::{self, testing::*};
    use serde_json::{json, Value};

    /// The real dispatcher asks the scope after its fences and before any
    /// handler, and answers with the scope's own refusal.
    #[tokio::test]
    async fn the_dispatcher_refuses_a_scoped_call_before_any_handler() {
        let orch = scoped_orchestrator().await;

        for (run, payload) in [
            ("r-agent", file_edit()),
            ("r-resumed", file_edit()),
            ("r-second", draft()),
            (
                "r-agent",
                json!({"commands": [{"command": "touch /tmp/scope-escape"}]}),
            ),
        ] {
            let tool = if payload.get("commands").is_some() {
                "run"
            } else {
                "write"
            };
            let call = request(run, tool, payload);
            let expected = scope::refuse(&orch, &call).await.expect("scoped");
            let output = super::dispatch_tool(&orch, &call).await.into_inner();
            assert_eq!(output.content, expected, "{run} {tool}");
        }
        // An unrelated issue's run is not answered by the scope.
        let builder = request("r-builder", "write", file_edit());
        assert!(scope::refuse(&orch, &builder).await.is_none());
    }

    /// A pooled Codex call names no run of its own: its server's `cairn-cmd`
    /// carries the pool sentinel, and the call is attributed by its thread.
    /// The scope judges the run that thread is bound to, whatever run the
    /// request claimed, both as the pool's credential binds it and as the
    /// dispatcher resolves it.
    #[tokio::test]
    async fn a_pooled_call_is_scoped_by_the_run_its_thread_is_bound_to() {
        use cairn_core::internal::callback::run_bearer::{
            bind_request_to_pool_thread, POOLED_CODEX_RUN_SENTINEL,
        };

        let orch = scoped_orchestrator().await;
        let (server, _stream, _requests) =
            cairn_core::internal::backends::codex::pool::testing::recording_server(
                orch.codex_pool(),
            );
        use cairn_core::internal::backends::codex::pool::testing::attach_call;
        let _agent = attach_call(&server, "thread-agent", "r-agent", None);
        let _second = attach_call(&server, "thread-second", "r-second", None);
        let _builder = attach_call(&server, "thread-builder", "r-builder", None);
        let pooled = |thread: &str, run: &str, tool: &str, payload: Value| {
            let mut call = request(run, tool, payload);
            call.thread_id = Some(thread.into());
            call
        };
        let bound = |thread: &str, tool: &str, payload: Value| {
            let mut call = pooled(thread, POOLED_CODEX_RUN_SENTINEL, tool, payload);
            bind_request_to_pool_thread(
                orch.codex_pool(),
                &orch.run_bearers,
                &mut call,
                server.id(),
            )
            .unwrap();
            call
        };

        // The pool's credential attributes each thread to its own run, and
        // the scope answers for that run: the bound session may draft, its
        // sibling on the issue may not, and neither may edit files.
        let agent_draft = bound("thread-agent", "write", draft());
        assert_eq!(agent_draft.run_id.as_deref(), Some("r-agent"));
        assert!(scope::refuse(&orch, &agent_draft).await.is_none());
        for (thread, run, payload) in [
            ("thread-agent", "r-agent", file_edit()),
            ("thread-second", "r-second", draft()),
        ] {
            let call = bound(thread, "write", payload.clone());
            assert_eq!(call.run_id.as_deref(), Some(run));
            let expected = scope::refuse(&orch, &request(run, "write", payload))
                .await
                .expect("scoped");
            let output = super::dispatch_tool(&orch, &call).await.into_inner();
            assert_eq!(output.content, expected, "{thread}");
        }
        // An unrelated issue's thread is not the scope's to answer.
        let builder = bound("thread-builder", "write", file_edit());
        assert_eq!(builder.run_id.as_deref(), Some("r-builder"));
        assert!(scope::refuse(&orch, &builder).await.is_none());

        // A generation's thread cannot claim another run past the pool's
        // credential.
        let mut claimed = pooled("thread-agent", "r-builder", "write", file_edit());
        let refusal = bind_request_to_pool_thread(
            orch.codex_pool(),
            &orch.run_bearers,
            &mut claimed,
            server.id(),
        )
        .unwrap_err();
        assert!(refusal.contains("belongs to run r-agent"), "{refusal}");

        // Nor past the dispatcher, which attributes a resolvable thread to its
        // own run before any fence: a stale unscoped `run_id` beside the
        // generation's thread is refused as the generation's run.
        let stale = pooled("thread-agent", "r-builder", "write", file_edit());
        let expected = scope::refuse(&orch, &request("r-agent", "write", file_edit()))
            .await
            .expect("scoped");
        let output = super::dispatch_tool(&orch, &stale).await.into_inner();
        assert_eq!(output.content, expected);
    }

    /// A process on another machine reaches the runner through its executor's
    /// relay, and the relay context the runner opened for it says which run it
    /// speaks for. A call relayed for a generation's run is held to that run's
    /// scope exactly as a local one is.
    #[tokio::test]
    async fn a_relayed_remote_call_is_scoped_by_the_run_its_relay_speaks_for() {
        use cairn_common::executor_protocol::{RelayAuthorization, ResidencyHolder};
        use cairn_common::wire_vocabulary::ResidentRelayId;
        use cairn_core::internal::fleet::resident_relay::{
            authorize_resident_relay, RegisteredAuthority, ResidentRelayCall,
        };

        let orch = scoped_orchestrator().await;
        // A relay opened on machine-b's link 7 for one process of `run`'s job,
        // whose start was answered at generation 4.
        let open = |run: &str, job: &str| {
            let holder = ResidencyHolder::Job { job_id: job.into() };
            let mut relays = orch.fleet.resident_relays();
            let minted = relays.register(
                "machine-b",
                &holder,
                "shell",
                RegisteredAuthority::Run {
                    run_id: Some(run.into()),
                },
            );
            let relay_id = minted.grant.relay_id;
            relays.bind(&relay_id, "machine-b", 7).unwrap();
            relays.learn_generation(&relay_id, 4);
            (
                relay_id,
                holder,
                RelayAuthorization(format!("Bearer {}", minted.capability.unwrap())),
            )
        };
        let agent = open("r-agent", "j-agent");
        let second = open("r-second", "j-second");
        let builder = open("r-builder", "j-builder");
        let relayed = |relay: &(ResidentRelayId, ResidencyHolder, RelayAuthorization),
                       claimed: Option<&str>,
                       payload: Value| {
            let mut call = request("", "write", payload);
            call.run_id = claimed.map(str::to_string);
            authorize_resident_relay(
                &orch,
                "machine-b",
                7,
                &ResidentRelayCall {
                    relay_id: &relay.0,
                    holder: &relay.1,
                    process_key: "shell",
                    process_generation: 4,
                    authorization: &relay.2,
                },
                &mut call,
            )
            .map(|()| call)
        };

        let agent_draft = relayed(&agent, None, draft()).unwrap();
        assert_eq!(agent_draft.run_id.as_deref(), Some("r-agent"));
        assert!(scope::refuse(&orch, &agent_draft).await.is_none());
        for (relay, run, payload) in [
            (&agent, "r-agent", file_edit()),
            (&second, "r-second", draft()),
        ] {
            let call = relayed(relay, None, payload.clone()).unwrap();
            assert_eq!(call.run_id.as_deref(), Some(run));
            let expected = scope::refuse(&orch, &request(run, "write", payload))
                .await
                .expect("scoped");
            let output = super::dispatch_tool(&orch, &call).await.into_inner();
            assert_eq!(output.content, expected, "{run}");
        }
        let unrelated = relayed(&builder, None, file_edit()).unwrap();
        assert_eq!(unrelated.run_id.as_deref(), Some("r-builder"));
        assert!(scope::refuse(&orch, &unrelated).await.is_none());

        // The generation's relay credential cannot speak for another run.
        let refusal = relayed(&agent, Some("r-builder"), file_edit()).unwrap_err();
        assert!(refusal.contains("speaks for run r-agent"), "{refusal}");
    }
}

/// A resident process's call reaches the dispatcher through its relay and is
/// served as the job it speaks for (cairn/6113).
#[cfg(test)]
mod resident_callback_tests {
    use cairn_common::executor_protocol::ResidencyHolder;
    use cairn_core::internal::callback::dispatch_types::DispatchOutput;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::fleet::residency::resident_authority;
    use cairn_core::internal::fleet::residency::resident_callback_testing::*;
    use cairn_core::internal::orchestrator::Orchestrator;

    async fn dispatched(orch: &Orchestrator, request: &McpCallbackRequest) -> DispatchOutput {
        super::dispatch_tool(orch, request).await.into_inner()
    }

    /// cairn/6113 review: a thread session's terminal lives in the live
    /// checkout under a `ProjectTerminals` holder, yet speaks for its job.
    /// Through the real door, relay authorization and dispatch, its call
    /// between turns is marked as the job's and served past the finalized
    /// fence. The control is the old mechanism in the same composition: a
    /// capability bound to the finalized run that created the terminal is
    /// refused as a run no longer served. A project terminal stays run-less.
    #[tokio::test]
    async fn a_branchless_jobs_terminal_speaks_for_its_job_between_turns() {
        let orch = orchestrator().await;
        attach(&orch, "local", true);
        seed_jobs(&orch).await;
        let holder = ResidencyHolder::ProjectTerminals {
            project_id: "thread-job".into(),
        };

        let thread_terminal = relayed_call(
            &orch,
            &holder,
            "shell",
            resident_authority(Some("thread-job"), Some("r-1")),
            Some("r-1"),
        )
        .unwrap();
        assert_eq!(
            thread_terminal
                .relayed_job_process()
                .map(|process| process.job_id.as_str()),
            Some("thread-job")
        );
        let output = dispatched(&orch, &thread_terminal).await;
        assert_eq!(output.refusal, None, "{}", output.content);

        let run_bound = relayed_call(
            &orch,
            &holder,
            "old-shell",
            cairn_core::internal::fleet::resident_relay::RegisteredAuthority::Run {
                run_id: Some("r-1".into()),
            },
            Some("r-1"),
        )
        .unwrap();
        assert!(run_bound.relayed_job_process().is_none());
        let output = dispatched(&orch, &run_bound).await;
        assert_eq!(
            output.refusal,
            Some(cairn_common::protocol::RefusalClass::RunNotServed),
            "{}",
            output.content
        );

        let project_terminal = relayed_call(
            &orch,
            &holder,
            "project-shell",
            resident_authority(None, None),
            None,
        )
        .unwrap();
        assert!(project_terminal.relayed_job_process().is_none());
        assert!(project_terminal.relayed_run_less_process().is_some());
    }

    /// cairn/6113 review: a REPL the UI opens or resumes has no caller run,
    /// yet speaks for its job. Through the real door, relay authorization and
    /// dispatch, its call is served as the job's last run; a job that has
    /// never run has no run to act as and is refused as such.
    #[tokio::test]
    async fn a_ui_opened_repl_with_no_caller_run_speaks_for_its_job() {
        let orch = orchestrator().await;
        attach(&orch, "local", true);
        seed_jobs(&orch).await;

        let holder = ResidencyHolder::Job {
            job_id: "node-job".into(),
        };
        let ui_repl = relayed_call(
            &orch,
            &holder,
            "repl:ui",
            resident_authority(Some("node-job"), None),
            None,
        )
        .unwrap();
        assert_eq!(
            ui_repl
                .relayed_job_process()
                .map(|process| process.job_id.as_str()),
            Some("node-job")
        );
        assert!(ui_repl.relayed_run_less_process().is_none());
        let output = dispatched(&orch, &ui_repl).await;
        assert_eq!(output.refusal, None, "{}", output.content);

        let holder = ResidencyHolder::Job {
            job_id: "fresh-job".into(),
        };
        let never_run = relayed_call(
            &orch,
            &holder,
            "repl:ui",
            resident_authority(Some("fresh-job"), None),
            None,
        )
        .unwrap();
        let output = dispatched(&orch, &never_run).await;
        assert_eq!(
            output.refusal,
            Some(cairn_common::protocol::RefusalClass::RunNotServed),
            "{}",
            output.content
        );
    }
}
