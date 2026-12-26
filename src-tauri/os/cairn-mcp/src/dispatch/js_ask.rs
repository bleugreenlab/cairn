use std::collections::HashMap;
use std::sync::Mutex;

use cairn_core::internal::orchestrator::complete::{CompleteOutcome, CompleteUsage};
use cairn_core::internal::orchestrator::model_selection::SubModelChoice;
use cairn_core::responses::{
    interruption, BoundCap, Interrupter, Interruption, InvocationBound, InvocationInterrupt,
};
use cairn_js_cell::ask::{
    answer, parse, AskOutcome, AskPlan, AskUsage, AskViews, FileMount, ResolvedView, View,
    ViewBytes, VIEW_TARGET_BYTES,
};
use cairn_js_cell::djs_embed::Data;
use cairn_models::interface::{ModelScope, Models, OfferQuery};
use cairn_models::types::catalog::VerbKind;
use serde_json::json;

use super::js::{admit_js_child, js_child_request, js_data, js_safe_text};

const NEEDS_RUN: &str = "cairn.ask needs an agent run";

type ChoiceKey = (Option<String>, Option<String>);

pub(super) struct AskCell {
    cell: cairn_js_cell::ask::AskCell,
    choices: Mutex<HashMap<ChoiceKey, SubModelChoice>>,
    interrupter: Interrupter,
    interrupt: InvocationInterrupt,
}

impl AskCell {
    pub(super) fn new() -> Self {
        let (interrupter, interrupt) = interruption();
        Self {
            cell: Default::default(),
            choices: Mutex::default(),
            interrupter,
            interrupt,
        }
    }

    pub(super) fn end(&self) {
        self.interrupter
            .interrupt(Interruption::Cancelled("the JavaScript cell ended".into()));
    }

    fn choice(
        &self,
        orch: &cairn_core::internal::orchestrator::Orchestrator,
        project_id: &str,
        job_id: &str,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> Result<SubModelChoice, String> {
        let key = (model.map(str::to_owned), effort.map(str::to_owned));
        let mut choices = self
            .choices
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(choice) = choices.get(&key) {
            return Ok(choice.clone());
        }
        let choice = orch
            .select_sub_model(project_id, job_id, model, effort)
            .map_err(js_safe_text)?;
        choices.insert(key, choice.clone());
        Ok(choice)
    }
}

fn ask_usage(usage: &CompleteUsage) -> AskUsage {
    AskUsage {
        input_tokens: usage.input_tokens,
        output_tokens: usage.output_tokens,
        cached_input_tokens: usage.cached_input_tokens,
        reasoning_tokens: usage.reasoning_tokens,
    }
}

fn ask_outcome(outcome: CompleteOutcome) -> AskOutcome {
    if let Some(stats) = &outcome.segment_stats {
        tracing::debug!(
            checked_hits = stats.checked_hits,
            server_hits = stats.server_hits,
            built = stats.built,
            "cairn.ask segment mounting"
        );
    }
    AskOutcome {
        usage: ask_usage(&outcome.usage),
        rejected_usage: outcome.rejected_usage.as_ref().map(ask_usage),
        model: format!("{}/{}", outcome.provider, outcome.model),
        text: outcome.text,
        structured: outcome.structured,
        trace: outcome.history,
    }
}

async fn read_view(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    parent: &cairn_core::internal::callback::types::McpCallbackRequest,
    uri: &str,
    mount: bool,
) -> Result<(ResolvedView, usize), String> {
    use crate::handlers::read::program::{compose_program_read_view, ProgramReadLimits};
    if !(uri.starts_with("cairn:") || uri.starts_with("file:")) || uri.len() > 8192 {
        return Err(format!(
            "cairn.ask view {uri} must be a cairn: or file: URI of at most 8192 bytes."
        ));
    }
    let child = js_child_request(parent, "read_batch", json!({"paths": [uri]}))?;
    let checked = admit_js_child(orch, &child).await?;
    let (record, raw) = compose_program_read_view(
        orch,
        checked.request(),
        uri.to_string(),
        ProgramReadLimits {
            max_targets: 1,
            target_bytes: VIEW_TARGET_BYTES,
            total_bytes: VIEW_TARGET_BYTES,
        },
        mount && uri.starts_with("file:"),
    )
    .await
    .map_err(|error| js_safe_text(error.to_string()))?;
    let record = record.ok_or_else(|| format!("cairn.ask could not read view {uri}."))?;
    if let Some(error) = record.error {
        return Err(js_safe_text(format!(
            "cairn.ask could not read view {uri}: {}",
            error.message
        )));
    }
    let inline = js_safe_text(record.body.unwrap_or_default());
    let inline_bytes = uri.len() + inline.len();
    if let Some((path, content)) = raw {
        let path = js_safe_text(path);
        let content = js_safe_text(content);
        let label = js_safe_text(uri.to_string());
        let bytes = (label.len() + content.len()).max(inline_bytes);
        return Ok((
            ResolvedView::File {
                label,
                path,
                content,
            },
            bytes,
        ));
    }
    Ok((ResolvedView::Inline(uri.to_string(), inline), inline_bytes))
}

fn cell_bound(deadline: tokio::time::Instant) -> InvocationBound {
    InvocationBound {
        limit: deadline.saturating_duration_since(tokio::time::Instant::now()),
        cap: Some(BoundCap {
            name: "JavaScript cell deadline",
            requested: None,
            why: "every cairn.ask shares its cell's 90-second deadline",
        }),
    }
}

pub(super) async fn ask(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    parent: &cairn_core::internal::callback::types::McpCallbackRequest,
    cell: &AskCell,
    args: Vec<Data>,
    deadline: tokio::time::Instant,
) -> Result<cairn_js_cell::BindingResult, String> {
    let request = parse(args)?;
    let checked = admit_js_child(orch, parent).await?;
    let run =
        match cairn_core_base::run_context::lookup_run_routed(&orch.db, checked.request()).await {
            Ok((run, _)) if !run.job_id.is_empty() => run,
            _ => return Err(format!("{NEEDS_RUN}.")),
        };
    let choice = cell.choice(
        orch,
        &run.project_id,
        &run.job_id,
        request.model.as_deref(),
        request.effort.as_deref(),
    )?;
    let mount = request
        .views
        .iter()
        .any(|view| matches!(view, View::Uri(uri) if uri.starts_with("file:")))
        .then(|| {
            let catalog = orch
                .catalog(&ModelScope {
                    project_id: Some(run.project_id.clone()),
                })
                .ok()?;
            let offer = catalog
                .offer_for(OfferQuery {
                    requested: Some(&choice.model_ref),
                    ..OfferQuery::new(VerbKind::Complete)
                })
                .ok()?;
            FileMount::negotiate(offer.completion_segments()?)
        })
        .flatten();
    let mut views = Vec::with_capacity(request.views.len());
    let mut total = ViewBytes::default();
    for view in request.views {
        let (view, view_bytes) = match view {
            View::Text { label, content } => {
                let content = js_safe_text(content);
                let bytes = label.len() + content.len();
                (ResolvedView::Inline(label, content), bytes)
            }
            View::Uri(uri) => read_view(orch, parent, &uri, mount.is_some()).await?,
        };
        total.charge(view_bytes)?;
        views.push(view);
    }
    let label = Some(format!(
        "cairn.ask · {}",
        run.job_name.as_deref().unwrap_or("agent")
    ));
    let project_id = Some(run.project_id.clone());
    let caller = if cairn_core::internal::execution::jobs::is_workflow_agent_config(
        run.agent_config_id.as_deref(),
    ) {
        cairn_core::responses::ResponseCaller::Workflow {
            label,
            run_id: run.run_id.clone(),
            project_id,
            project_path: None,
        }
    } else {
        cairn_core::responses::ResponseCaller::Agent {
            label,
            run_id: run.run_id.clone(),
            project_id,
            project_path: None,
        }
    };
    let plan = AskPlan {
        model_ref: choice.model_ref,
        views: AskViews::new(views, mount),
        prompt: request.prompt,
        schema: request.schema,
        options: serde_json::to_value(&choice.options).map_err(|error| error.to_string())?,
    };
    let interrupt = cell.interrupt.clone();
    let value = answer(&cell.cell, plan, |args| async move {
        orch.complete_named(
            Some(&run.project_id),
            caller,
            args,
            &cell_bound(deadline),
            Some(&interrupt),
        )
        .await
        .map(ask_outcome)
        .map_err(js_safe_text)
    })
    .await;
    Ok(cairn_js_cell::BindingResult::Data(js_data(value)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_js_cell::{execute, BindingResult, Profile};
    use std::sync::Arc;

    #[tokio::test]
    async fn exit_interrupts_an_ask_in_flight() {
        let ask = AskCell::new();
        let interrupted = Arc::new(Mutex::new(None));
        let result = execute(
            r#"
            const slow = cairn.ask("slow");
            await cairn.ask("fast");
            exit();
            "#,
            Profile::ReadOnly,
            |_, args, _| {
                let mut interrupt = ask.interrupt.clone();
                let interrupted = Arc::clone(&interrupted);
                async move {
                    if args[0].as_str() == Some("slow") {
                        let why = interrupt.wait().await;
                        *interrupted.lock().unwrap() = Some(why);
                        return Err("response cancelled".to_string());
                    }
                    Ok(BindingResult::Data(Data::from("a")))
                }
            },
            || ask.end(),
        )
        .await;
        assert!(!result.js_failed, "{}", result.text);
        assert_eq!(
            *interrupted.lock().unwrap(),
            Some(Interruption::Cancelled("the JavaScript cell ended".into()))
        );
    }
}
