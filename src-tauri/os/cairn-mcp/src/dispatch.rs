use cairn_core::internal::callback::calls;
use cairn_core::internal::callback::delivery::Delivery;
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::callback::final_delivery::FinalDelivery;
use cairn_core::internal::callback::pictures::drop_images_beyond_the_relay;
use cairn_core::internal::security::{CheckedInvocation, Crossing, ObservedSafe};
use cairn_platform::stack::off_frame;

mod answer_deadline;
mod js;
mod js_ask;
pub(crate) mod replay;
pub use answer_deadline::{answer_deadline, race_answer, DeadlineAnswer, Raced};

const WRITE_STRUCTURE_BYTES: usize = 2048;

fn result_text(tool: &str, content: &str) -> (String, Vec<cairn_common::read::ImageBlock>) {
    if matches!(tool, "run" | "read_batch") {
        if let Ok(cell) = serde_json::from_str::<cairn_common::js_call::CellEnvelope>(content) {
            return (cell.text, cell.images);
        }
    }
    match tool {
        "read_batch" | "search" => {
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
        tool if cairn_common::call_shape::is_change_tool_name(tool) => {
            return (
                cairn_common::delivery::change_result_text(content).text,
                Vec::new(),
            );
        }
        _ => {}
    }
    (content.to_string(), Vec::new())
}

fn final_structure_bytes(tool: &str, content: &str) -> usize {
    let (text, images) = result_text(tool, content);
    let bytes = cairn_common::delivery::delivered_text_bytes(&text, &images);
    if cairn_common::call_shape::is_change_tool_name(tool) {
        bytes.min(WRITE_STRUCTURE_BYTES)
    } else {
        bytes
    }
}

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
    let room = limit.saturating_sub(framing).saturating_sub(images.len());
    inner.content = if cairn_common::call_shape::is_change_tool_name(&request.tool) {
        crate::handlers::write::fit_report_to_delivery(orch, request, inner.content, room).await
    } else if matches!(request.tool.as_str(), "read_batch" | "search")
        && request.payload.get("js").is_none()
    {
        // WHY: a cut would drop a read's frames and `continue:` footers, and the final
        // scrub never lengthens text, so a read over the limit is logged, never cut.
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

pub async fn finish_delivery(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    delivery: &Delivery,
    output: &ObservedSafe<DispatchOutput>,
) {
    if delivery.claim_inline() {
        return;
    }
    // WHY: only a write's effect can outlive its answer, so only a late write is reported.
    if cairn_common::call_shape::is_change_tool_name(&request.tool) {
        crate::handlers::write::outcome::finish_late(orch, request, delivery, &output.content)
            .await;
    }
}

pub const NO_ATTACHED_UI_PID: &str = "No desktop UI is attached";

pub fn observe_callback_arrival(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) {
    if !request.is_model_facing() || request.relayed_job_process().is_some() {
        return;
    }
    let tool = match request.tool.as_str() {
        "read" | "read_batch" => "read",
        "search" => "search",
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
                if let Ok(db) = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id).await {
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

pub async fn dispatch_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    let future = off_frame(|| serve_tool(orch, request));
    let output = if cairn_common::call_shape::is_change_tool_name(&request.tool) {
        cairn_core::internal::callback::write_replay::scope_delivery(future).await
    } else {
        future.await
    };
    if output.refusal.is_none() || !request.is_model_facing() {
        return output;
    }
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

async fn admit_resolved_invocation<'a>(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &'a cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<
    CheckedInvocation<'a, cairn_core::internal::callback::types::McpCallbackRequest>,
    DispatchOutput,
> {
    admit_run(orch, request).await?;
    admit_call(orch, request).await
}

async fn admit_run(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<(), DispatchOutput> {
    if let Err(refusal) = orch.quiesce.refuse() {
        return Err(DispatchOutput::refused(
            refusal.to_owned(),
            cairn_common::protocol::RefusalClass::Transient,
        ));
    }
    if let Some(refusal) = refuse_disowned_run(orch, request).await {
        return Err(refusal);
    }

    // WHY: apart from `disowned_reason`, whose fence needs two signals against false
    // positives; the execution lifecycle column is authoritative on its own.
    match refuse_superseded_execution(orch, request).await {
        Some(refusal) => Err(refusal),
        None => Ok(()),
    }
}

async fn admit_call<'a>(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &'a cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<
    CheckedInvocation<'a, cairn_core::internal::callback::types::McpCallbackRequest>,
    DispatchOutput,
> {
    // WHY: first, because a call refused by any later check is recorded with its payload.
    let checked = match CheckedInvocation::from_model(request) {
        Ok(checked) => checked,
        Err(rejected) => {
            return Err(DispatchOutput::refused(
                rejected.refusal(),
                cairn_common::protocol::RefusalClass::InvalidRequest,
            ));
        }
    };

    if let Some(refusal) =
        cairn_core::internal::execution::jobs::rollover::refuse_tool_call(request)
    {
        return Err(DispatchOutput::refused(
            refusal.to_string(),
            cairn_common::protocol::RefusalClass::OutOfScope,
        ));
    }

    if let Some(refusal) =
        cairn_core::internal::project_services::authority::refuse(orch, request).await
    {
        return Err(DispatchOutput::refused(
            refusal,
            cairn_common::protocol::RefusalClass::OutOfScope,
        ));
    }

    if let Some(refusal) =
        cairn_core::internal::orchestrator::inference_generate::scope::refuse(orch, request).await
    {
        return Err(DispatchOutput::refused(
            refusal,
            cairn_common::protocol::RefusalClass::OutOfScope,
        ));
    }

    // WHY: a run-less write has no transcript to hold an overflowing receipt, so it is
    // refused before any effect.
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

const CALL_LINE_BYTES: usize = 48;

fn with_call_line(tool: &str, content: String, line: &str) -> String {
    use cairn_common::js_call::CellEnvelope;
    use cairn_common::read::{ReadBatchEnvelope, RunBatchEnvelope};
    macro_rules! into_text {
        ($envelope:ty) => {
            if let Ok(mut envelope) = serde_json::from_str::<$envelope>(&content) {
                envelope.text = format!("{}\n\n{line}", envelope.text);
                return serde_json::to_string(&envelope).unwrap_or(content);
            }
        };
    }
    match tool {
        "read" | "read_batch" => {
            into_text!(CellEnvelope);
            into_text!(ReadBatchEnvelope);
        }
        "search" => into_text!(ReadBatchEnvelope),
        "run" => {
            into_text!(CellEnvelope);
            into_text!(RunBatchEnvelope);
        }
        _ => {}
    }
    format!("{content}\n\n{line}")
}

fn is_suspended_run(tool: &str, content: &str) -> bool {
    tool == "run"
        && serde_json::from_str::<cairn_common::read::RunBatchEnvelope>(content)
            .is_ok_and(|envelope| crate::handlers::run::is_suspension_marker(&envelope.text))
}

async fn refused_call(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
    source: Option<&str>,
    mut refusal: DispatchOutput,
) -> ObservedSafe<DispatchOutput> {
    use cairn_db::storage::tool_calls::CallStatus;
    // WHY: an invalid request here is one that carried a credential, which is never stored.
    let payload = (refusal.refusal != Some(cairn_common::protocol::RefusalClass::InvalidRequest))
        .then(|| request.payload.clone());
    if let Some(call) = calls::open(orch, request, payload, source).await {
        call.settle((CallStatus::Refused, Vec::new())).await;
        refusal.content = with_call_line("", refusal.content, &call_line(&call, &[]));
    }
    ObservedSafe::observe(refusal, Crossing::FinalResponse)
}

fn call_line(
    call: &calls::RecordedCall,
    adjustments: &[cairn_common::adjustment::Adjustment],
) -> String {
    cairn_common::adjustment::with_summary(format!("Call {}.", call.address()), adjustments)
}

fn benchmark_model_origin(origin: Option<&cairn_common::protocol::DispatchOrigin>) -> bool {
    use cairn_common::protocol::DispatchOrigin;
    matches!(
        origin,
        Some(DispatchOrigin::InProcessModel | DispatchOrigin::VerifiedRunLineage)
    )
}

fn benchmark_model_request(
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> bool {
    benchmark_model_origin(request.origin.as_ref()) && request.is_model_facing()
}

async fn benchmark_outputs(
    db: &cairn_core_base::storage::LocalDb,
    run: &cairn_core_base::run_context::RunContext,
) -> Result<crate::benchmark_containment::Outputs, ()> {
    use cairn_core_base::jobs::queries::home_uri_for_job;
    use cairn_core_base::storage::RowExt;

    if run.issue_number.is_none() || run.exec_seq.is_none() {
        return Err(());
    }
    let mut scope = crate::benchmark_containment::Outputs {
        home: home_uri_for_job(db, &run.job_id)
            .await
            .map_err(|_| ())?
            .ok_or(())?,
        ..Default::default()
    };
    match run.agent_config_id.as_deref() {
        Some("agent") => {
            let reviews = db.query_all(
                "SELECT child.id FROM jobs child JOIN jobs owner ON child.parent_job_id = owner.id
                 WHERE owner.id = ?1 AND owner.parent_job_id IS NULL
                   AND child.agent_config_id = 'review'
                   AND child.execution_id = owner.execution_id AND child.project_id = owner.project_id",
                (run.job_id.clone(),),
                |row| row.text(0),
            ).await.map_err(|_| ())?;
            scope.builder = db
                .query_opt(
                    "SELECT 1 FROM jobs WHERE id = ?1 AND parent_job_id IS NULL",
                    (run.job_id.clone(),),
                    |_| Ok(()),
                )
                .await
                .map_err(|_| ())?
                .is_some();
            for id in reviews {
                scope
                    .reviews
                    .push(home_uri_for_job(db, &id).await.map_err(|_| ())?.ok_or(())?);
            }
        }
        Some("review") => {
            let parent = db.query_text(
                "SELECT owner.id FROM jobs child JOIN jobs owner ON child.parent_job_id = owner.id
                 WHERE child.id = ?1 AND owner.agent_config_id = 'agent' AND owner.parent_job_id IS NULL
                   AND child.execution_id = owner.execution_id AND child.project_id = owner.project_id",
                (run.job_id.clone(),),
            ).await.map_err(|_| ())?;
            if let Some(id) = parent {
                scope.parent = home_uri_for_job(db, &id).await.map_err(|_| ())?;
                scope.reviewer = scope.parent.is_some();
            }
        }
        _ => {}
    }
    Ok(scope)
}

async fn benchmark_projection(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Result<Option<String>, ()> {
    use crate::benchmark_containment::{self as policy, Mode};
    use cairn_core::internal::authorization::fence::{resolve_run_fence, RunFenceResolution};
    use cairn_core_base::run_context::{lookup_run_routed, project_path};
    match policy::configured() {
        Mode::Default => return Ok(None),
        Mode::Closed => return Err(()),
        Mode::Project => {}
    }
    if matches!(
        request.origin,
        Some(cairn_common::protocol::DispatchOrigin::DesktopOperator)
    ) {
        if request.run_id.is_some() {
            return Err(());
        }
        for target in policy::operator_read_paths(&request.tool, &request.payload).ok_or(())? {
            if let Some(project) =
                policy::operator_read_project(target.as_str().ok_or(())?).ok_or(())?
            {
                let path = crate::handlers::skills_resources::project_path_by_key(orch, &project)
                    .await
                    .map_err(|_| ())?;
                let root = policy::configured_root(path.to_str().ok_or(())?).ok_or(())?;
                if root != path || !policy::store_allowed(&orch.config_dir, &root) {
                    return Err(());
                }
            }
        }
        return Ok(None);
    }
    if !benchmark_model_request(request) {
        return Err(());
    }
    let (run, db) = lookup_run_routed(&orch.db, request).await.map_err(|_| ())?;
    if !policy::matches_job_scratch(
        &request.cwd,
        &cairn_core::scratch::job_scratch_dir(&run.job_id),
    ) {
        return Err(());
    }
    let project = project_path(&db, &run.project_id)
        .await
        .map_err(|_| ())?
        .ok_or(())?;
    let root = policy::configured_root(&project).ok_or(())?;
    if root.as_os_str() != std::ffi::OsStr::new(&project)
        || !policy::store_allowed(&orch.config_dir, &root)
        || (request.tool == "run" && policy::executor_id().is_none())
        || !matches!(
            resolve_run_fence(orch, request).await,
            RunFenceResolution::Resolved(id, cairn_core::models::Fence::Deny) if id == run.run_id
        )
    {
        return Err(());
    }
    if !policy::allows(&root, &request.tool, &request.payload) {
        if !matches!(request.tool.as_str(), "read" | "read_batch" | "write") {
            return Err(());
        }
        let outputs = benchmark_outputs(&db, &run).await?;
        if !policy::allows_with_outputs(&root, &request.tool, &request.payload, Some(&outputs)) {
            return Err(());
        }
    }
    // WHY: shell placement owns its checkout; only direct file tools use the logical projection.
    Ok((request.tool != "run").then_some(project))
}

fn in_call_shape(
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> (
    Option<cairn_core::internal::callback::types::McpCallbackRequest>,
    Vec<cairn_common::call_shape::Note>,
) {
    match cairn_common::call_shape::reshaped(&request.tool, &request.payload) {
        Some((payload, notes)) => {
            let request = cairn_core::internal::callback::types::McpCallbackRequest {
                payload,
                ..request.clone()
            };
            (Some(request), notes)
        }
        None => (None, Vec::new()),
    }
}

fn noted_read(content: String, notes: &[cairn_common::call_shape::Note]) -> String {
    if notes.is_empty() {
        return content;
    }
    let Ok(mut envelope) = serde_json::from_str::<cairn_common::read::ReadBatchEnvelope>(&content)
    else {
        return content;
    };
    let notes: Vec<_> = notes.iter().map(|(_, note)| note.clone()).collect();
    envelope.text = cairn_common::adjustment::with_summary(envelope.text, &notes);
    serde_json::to_string(&envelope).unwrap_or(content)
}

async fn serve_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> ObservedSafe<DispatchOutput> {
    // WHY: ahead of every gate, so each one judges the call that will run.
    let (in_shape, mut shape_notes) = in_call_shape(request);
    let request = in_shape.as_ref().unwrap_or(request);
    let project = match benchmark_projection(orch, request).await {
        Ok(project) => project,
        Err(()) => {
            return ObservedSafe::observe(
                DispatchOutput::refused(
                    crate::benchmark_containment::REFUSAL.to_string(),
                    cairn_common::protocol::RefusalClass::OutOfScope,
                ),
                Crossing::FinalResponse,
            );
        }
    };
    let projected = benchmark_model_origin(request.origin.as_ref()).then(|| {
        let mut projected = request.clone();
        if let Some(cwd) = project {
            projected.cwd = cwd;
        }
        // WHY: Containment consumes model provenance; downstream tools get only run authority.
        projected.origin = Some(cairn_common::protocol::DispatchOrigin::RunCredential);
        projected
    });
    let request = projected.as_ref().unwrap_or(request);
    if let Some(refusal) =
        cairn_core::internal::callback::api_client::refuse_call(orch, request).await
    {
        return ObservedSafe::observe(
            DispatchOutput::refused(refusal, cairn_common::protocol::RefusalClass::OutOfScope),
            Crossing::FinalResponse,
        );
    }

    let job_resolved = match resolve_job_process_request(orch, request).await {
        Ok(resolved) => resolved,
        Err(refusal) => return ObservedSafe::observe(refusal, Crossing::FinalResponse),
    };
    let request = job_resolved.as_ref().unwrap_or(request);

    let _serving = request
        .run_id
        .as_deref()
        .filter(|_| request.relayed_job_process().is_none())
        .and_then(|run_id| {
            orch.process_state
                .host_calls
                .serve(run_id, request.tool_use_id.as_deref())
        });

    let _in_flight = orch.quiesce.admit();
    if let Err(refusal) = admit_run(orch, request).await {
        return ObservedSafe::observe(refusal, Crossing::FinalResponse);
    }
    let replay = match off_frame(|| replay::expand(orch, request)).await {
        Ok(replay) => replay,
        Err(refusal) => {
            return ObservedSafe::observe(
                DispatchOutput::refused(
                    refusal,
                    cairn_common::protocol::RefusalClass::InvalidRequest,
                ),
                Crossing::FinalResponse,
            )
        }
    };
    let (expanded, mut replayed) = match replay {
        Some(replay) => {
            let mut expanded = request.clone();
            expanded.payload = replay.payload;
            if expanded.tool == "read" {
                expanded.tool = "read_batch".into();
            }
            // WHY: an edit can complete a string the pass above had to leave alone, and the
            // gates below must judge what it holds.
            shape_notes.extend(cairn_common::call_shape::normalize(
                &expanded.tool,
                &mut expanded.payload,
            ));
            (Some(expanded), Some(replay.context))
        }
        None => (None, None),
    };
    let source = replayed
        .as_ref()
        .map(|replayed| replayed.canonical_source.clone());
    let request = expanded.as_ref().unwrap_or(request);
    let checked = match admit_call(orch, request).await {
        Ok(checked) => checked,
        Err(refusal) => return refused_call(orch, request, source.as_deref(), refusal).await,
    };
    if request.tool == cairn_common::protocol::REDEEM_TRANSFER_TICKET_TOOL {
        return crate::handlers::bucket_transfer::redeem(orch, request).await;
    }

    let call = calls::open(
        orch,
        request,
        Some(request.payload.clone()),
        source.as_deref(),
    )
    .await;
    // WHY: a call's page finds a write's outcome by the ids the request carried, so its number names
    // the outcome only when the request carried one.
    if request.tool == "write" && request.tool_use_id.is_some() {
        if let (Some(call), Some(delivery)) = (
            &call,
            cairn_core::internal::callback::delivery::current_delivery(),
        ) {
            delivery.note_call(call.number);
        }
    }
    let js_profile = match request.tool.as_str() {
        "read_batch" => Some(cairn_js_cell::Profile::ReadOnly),
        "run" => Some(cairn_js_cell::Profile::Full),
        _ => None,
    };
    let js = match js_profile {
        Some(profile) => match cairn_common::js_call::source(&request.payload) {
            Ok(source) => source.map(|source| (profile, source)),
            Err(error) => {
                let mut refusal = DispatchOutput::refused(
                    error.into(),
                    cairn_common::protocol::RefusalClass::InvalidRequest,
                );
                if let Some(call) = &call {
                    let refused = cairn_db::storage::tool_calls::CallStatus::Refused;
                    call.settle((refused, Vec::new())).await;
                    refusal.content = with_call_line("", refusal.content, &call_line(call, &[]));
                }
                return ObservedSafe::observe(refusal, Crossing::FinalResponse);
            }
        },
        None => None,
    };
    let notes = replayed
        .as_mut()
        .filter(|_| request.tool != "run" || js.is_some())
        .map(|replayed| std::mem::take(&mut replayed.adjustments))
        .unwrap_or_default();
    let line = call.as_ref().map(|call| call_line(call, &notes));
    let handler_replay = replayed.filter(|_| js.is_none());
    let noted_bytes: usize = shape_notes
        .iter()
        .map(|(_, note)| note.to_string().len() + 1)
        .sum();
    let fits_images_here = js.is_some() || request.tool == "run";
    let execute = async {
        match js {
            Some((profile, source)) => {
                let cell = off_frame(|| js::execute_js_cell(orch, &checked, profile, source));
                (cell.await, None)
            }
            None => execute_tool(orch, &checked, shape_notes).await,
        }
    };
    let execute = calls::scope(call.clone(), replay::scope(handler_replay, execute));

    let final_delivery = request.is_model_facing().then(|| {
        std::sync::Arc::new(
            FinalDelivery::new(
                cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                    orch,
                    request.run_id.as_deref(),
                ),
                request.clone(),
            )
            .reserving(
                line.as_ref()
                    .map_or(0, |line| line.len().max(CALL_LINE_BYTES) + 2)
                    + noted_bytes,
            ),
        )
    });
    let ((content, refusal), (reminders, reminder_images)) = match &final_delivery {
        Some(slot) => {
            let mut answer = slot.scope(execute).await;
            if fits_images_here {
                let text_bytes = slot
                    .limit()
                    .saturating_sub(line.as_ref().map_or(0, |line| line.len() + 2));
                let fitted = crate::image_delivery::fit_result(orch, request, answer.0, text_bytes);
                answer.0 = slot.scope(fitted).await;
            }
            slot.claim(orch, final_structure_bytes(&request.tool, &answer.0), false)
                .await;
            let (mut reminders, mut images) = slot.take_reminders().await;
            drop_images_beyond_the_relay(&answer.0, &mut reminders, &mut images);
            (answer, (reminders, images))
        }
        None => (execute.await, (Vec::new(), Vec::new())),
    };
    let suspended_write = request.tool == "write" && calls::is_suspended_write(&content);
    let suspended = suspended_write || is_suspended_run(&request.tool, &content);
    match &call {
        Some(call) if suspended_write => call.note_items(&content).await,
        Some(call) if !suspended => call.settle_answer(&content).await,
        _ => {}
    }

    let output = ObservedSafe::observe(
        DispatchOutput {
            content,
            reminders,
            reminder_images,
            refusal,
        },
        Crossing::FinalResponse,
    );
    for report in output.reports(request.run_id.as_deref(), Some(&request.tool)) {
        report.log();
    }
    let output = match &final_delivery {
        Some(slot) => {
            let limit = slot
                .limit()
                .saturating_sub(line.as_ref().map_or(0, |line| line.len() + 2));
            hold_to_limit(orch, request, limit, output).await
        }
        None => output,
    };
    let output = match line.filter(|_| !suspended) {
        Some(line) => {
            let mut inner = output.into_inner();
            inner.content = with_call_line(&request.tool, inner.content, &line);
            ObservedSafe::observe(inner, Crossing::FinalResponse)
        }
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct JobRuns {
    status: Option<String>,
    live: Vec<String>,
    head: Option<String>,
    newest: Option<String>,
    claimed_in_job: bool,
}

impl JobRuns {
    fn ended(&self) -> Option<cairn_core::models::JobStatus> {
        self.status
            .as_deref()
            .and_then(|status| status.parse::<cairn_core::models::JobStatus>().ok())
            .filter(cairn_core::models::JobStatus::is_terminal)
    }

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

async fn read_job_runs(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    job_id: &str,
    claimed: Option<&str>,
) -> Result<Option<JobRuns>, UnreadableRunRecord> {
    use cairn_core_base::storage::RowExt;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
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

async fn read_run_ownership(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<Option<RunOwnership>, UnreadableRunRecord> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)?;
    load_run_ownership(&db, run_id)
        .await
        .map_err(UnreadableRunRecord::new)
}

async fn refuse_superseded_execution(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request: &cairn_core::internal::callback::types::McpCallbackRequest,
) -> Option<DispatchOutput> {
    let run_id = request
        .run_id
        .as_deref()
        .filter(|run_id| !run_id.is_empty())?;
    let fence = match cairn_core_base::routing::routing_db_for_id(&orch.db, run_id).await {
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

#[derive(Debug, Clone)]
struct RunOwnership {
    started_at: Option<i64>,
    created_at: i64,
    status: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Disowned {
    PredatesBoot,
    Finalized,
    Erased,
}

impl Disowned {
    fn refusal(self) -> String {
        let cause = match self {
            Disowned::PredatesBoot => {
                "The Cairn runner process that started this session has exited"
            }
            Disowned::Finalized => "This run has already been finalized",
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

fn disowned_reason(ownership: &RunOwnership, boot_at: i64) -> Option<Disowned> {
    // WHY: startup reconciliation selects with the same predicate, so the fence and the
    // sweep agree on which runs a predecessor left behind.
    if cairn_core::internal::runs::ownership::predates_host_boot(
        ownership.started_at,
        ownership.created_at,
        boot_at,
    ) {
        return Some(Disowned::PredatesBoot);
    }
    // WHY: covers the window before startup reconciliation sweeps terminal runs; an
    // agent process still calling for one is anomalous.
    ownership
        .status
        .as_deref()
        .and_then(|status| status.parse::<cairn_core::models::RunStatus>().ok())
        .filter(|status| status.is_terminal())
        .map(|_| Disowned::Finalized)
}

async fn load_run_ownership(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
) -> cairn_core_base::storage::DbResult<Option<RunOwnership>> {
    use cairn_core_base::storage::RowExt;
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

async fn execute_tool(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    checked: &CheckedInvocation<'_, cairn_core::internal::callback::types::McpCallbackRequest>,
    notes: Vec<cairn_common::call_shape::Note>,
) -> (String, Option<cairn_common::protocol::RefusalClass>) {
    let request = checked.request();
    let content = match request.tool.as_str() {
        // WHY: type-erased so the write subtree's `Send` proof happens once; its concrete
        // type overflowed the trait solver's recursion limit on Windows.
        "write" if request.api_client().is_some() => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                Box::pin(crate::handlers::write::serve_client_write(orch, request));
            crate::handlers::write::attach_adjustments(write.await, &notes)
        }
        "write" => {
            let write: std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send + '_>> =
                off_frame(|| crate::handlers::write::handle_write(orch, request));
            crate::handlers::write::attach_adjustments(write.await, &notes)
        }
        "read" => off_frame(|| crate::handlers::read::handle_read_file(orch, request)).await,
        // WHY: a read refuses in bare text, which no carrier can tell from a result.
        "read_batch" => {
            use crate::handlers::read::{batch::answer_read_batch, read_budget_for};
            let budget = read_budget_for(orch, request);
            let answer = off_frame(|| answer_read_batch(orch, request, budget)).await;
            return (noted_read(answer.content, &notes), answer.refusal);
        }

        "search" => noted_read(
            off_frame(|| crate::handlers::search_verb::handle_search(orch, request)).await,
            &notes,
        ),

        "process_info" => orch
            .attached_ui_pid()
            .map(|pid| pid.to_string())
            .unwrap_or_else(|| NO_ATTACHED_UI_PID.to_string()),

        "run" => off_frame(|| crate::handlers::run::handle_shaped_run(orch, request, notes)).await,

        "watch" => off_frame(|| crate::handlers::watch::handle_watch(orch, request)).await,

        "read_web" => off_frame(|| crate::handlers::web::handle_read_web(orch, request)).await,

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
    };
    (content, None)
}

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
            timeout_summary: None,
        };
        let mut output = DispatchOutput {
            content: serde_json::to_string(&envelope).unwrap(),
            reminder_images: Vec::new(),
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
                timeout_summary: None,
            })
            .unwrap(),
        ] {
            let mut expected = content.clone();
            cairn_core::internal::security::Sanitizer::with_snapshot(registry.snapshot(), None)
                .text_in_place(&mut expected);
            let mut output = DispatchOutput {
                content,
                reminder_images: Vec::new(),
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
    fn benchmark_dispatch_requires_verified_model_provenance() {
        use cairn_common::protocol::{
            CallbackRequest, DispatchOrigin, CALLBACK_ORIGIN_KEY, MODEL_FACING_ORIGIN,
        };
        let mut request = terminal_read_request("run-1", serde_json::json!(["file:README.md"]));
        request.payload[CALLBACK_ORIGIN_KEY] = serde_json::json!(MODEL_FACING_ORIGIN);
        request.origin = None;
        assert!(!benchmark_model_request(&request));
        request.origin = Some(DispatchOrigin::UnverifiedLocal);
        assert!(!benchmark_model_request(&request));
        request.origin = Some(DispatchOrigin::RunCredential);
        assert!(!benchmark_model_request(&request));
        request.origin = Some(DispatchOrigin::VerifiedRunLineage);
        assert!(benchmark_model_request(&request));
        let rebound: CallbackRequest =
            serde_json::from_value(serde_json::to_value(&request).unwrap()).unwrap();
        assert!(!benchmark_model_request(&rebound));
        request.payload = serde_json::json!({});
        assert!(!benchmark_model_request(&request));
    }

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

#[cfg(test)]
mod job_process_tests {
    use super::*;
    use cairn_common::protocol::{DispatchOrigin, RefusalClass, RelayedJobProcess, RelayedProcess};
    use cairn_core::internal::callback::types::McpCallbackRequest;

    const BOOT: i64 = 100;

    async fn world() -> cairn_core::internal::orchestrator::Orchestrator {
        use cairn_core::internal::orchestrator::Orchestrator;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;

        let db = cairn_core_base::storage::migrated_test_db("dispatch_job_process.db").await;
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

#[cfg(test)]
mod generation_scope_tests {
    use cairn_core::internal::orchestrator::inference_generate::scope::{self, testing::*};
    use serde_json::{json, Value};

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
        let builder = request("r-builder", "write", file_edit());
        assert!(scope::refuse(&orch, &builder).await.is_none());
    }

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
        let builder = bound("thread-builder", "write", file_edit());
        assert_eq!(builder.run_id.as_deref(), Some("r-builder"));
        assert!(scope::refuse(&orch, &builder).await.is_none());

        let mut claimed = pooled("thread-agent", "r-builder", "write", file_edit());
        let refusal = bind_request_to_pool_thread(
            orch.codex_pool(),
            &orch.run_bearers,
            &mut claimed,
            server.id(),
        )
        .unwrap_err();
        assert!(refusal.contains("belongs to run r-agent"), "{refusal}");

        let mut unpooled = pooled("thread-agent", "", "read_batch", serde_json::json!({}));
        cairn_core_base::callback_binding::hold_to_machine_credential(&mut unpooled).unwrap();
        assert_eq!(unpooled.thread_id, None);
        assert_eq!(unpooled.run_id, None);
    }

    #[tokio::test]
    async fn a_relayed_remote_call_is_scoped_by_the_run_its_relay_speaks_for() {
        use cairn_common::executor_protocol::{RelayAuthorization, ResidencyHolder};
        use cairn_common::wire_vocabulary::ResidentRelayId;
        use cairn_fleet::resident_relay::{
            authorize_resident_relay, RegisteredAuthority, ResidentRelayCall,
        };

        let orch = scoped_orchestrator().await;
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
                &mut orch.fleet.resident_relays(),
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

        let refusal = relayed(&agent, Some("r-builder"), file_edit()).unwrap_err();
        assert!(refusal.contains("speaks for run r-agent"), "{refusal}");
    }
}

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
            cairn_fleet::resident_relay::RegisteredAuthority::Run {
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
