//! `cairn://inference/runs` and one run: the operator's runs of a model on a
//! pool, each with its stage read from the rows it links. Markdown, or the
//! same views as data with `?format=json`.

use std::fmt::Write as _;

use cairn_common::query::QueryParam;

use cairn_core::internal::orchestrator::inference_run::{self as run, RunStage, RunView};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;

fn reject(uri: &str, params: &[QueryParam]) -> Option<String> {
    let unknown = params.iter().find(|p| p.key != "format")?;
    Some(format!(
        "Unsupported query parameter '{}' for {uri}; it reads format.",
        unknown.key
    ))
}

fn json(uri: &str, params: &[QueryParam]) -> Result<bool, String> {
    match find_query_value(params, "format") {
        None => Ok(false),
        Some("json") => Ok(true),
        Some(other) => Err(format!(
            "Unknown format='{other}' for {uri}; expected json."
        )),
    }
}

fn data<T: serde::Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string_pretty(value).map_err(|error| error.to_string())
}

/// A stage in a few words.
pub(crate) fn stage_said(stage: &RunStage) -> String {
    match stage {
        RunStage::Choosing => "choosing".into(),
        RunStage::Question => "question: its agent asked the operator something".into(),
        RunStage::Confirm { .. } => {
            "confirm: the trial passed, and its profile waits for the operator to confirm it".into()
        }
        RunStage::Downloading { bytes, total } => match (bytes, total) {
            (Some(bytes), Some(total)) => format!("downloading {bytes} of {total} bytes"),
            (Some(bytes), None) => format!("downloading {bytes} bytes so far (total unknown)"),
            _ => "downloading (progress unknown)".into(),
        },
        RunStage::Loading => "loading".into(),
        RunStage::Checking => "checking: its verification checks health and benchmarks it".into(),
        RunStage::Ready => "ready".into(),
        RunStage::Cancelled => "cancelled".into(),
        RunStage::Failed {
            reason,
            engine_error,
            retrying,
        } => {
            let mut said = format!("failed: {reason}");
            if let Some(error) = engine_error {
                said.push_str(&format!(" (engine: {error})"));
            }
            if let Some(retrying) = retrying {
                said.push_str(&format!(
                    "; its generation is trying again{}",
                    retrying
                        .engine
                        .as_deref()
                        .map(|engine| format!(" with {engine}"))
                        .unwrap_or_default(),
                ));
            }
            said
        }
    }
}

fn section(out: &mut String, view: &RunView) {
    let _ = writeln!(
        out,
        "## Run {} — {} on {}\n\n- stage: {}",
        view.id,
        view.model,
        view.pool,
        stage_said(&view.stage)
    );
    if let Some(detail) = &view.detail {
        let _ = writeln!(out, "- waiting on: {detail}");
    }
    let _ = writeln!(out, "- requested by: {}", view.requested_by);
    let links = &view.links;
    for (name, link) in [
        ("generation", &links.generation),
        ("issue", &links.issue),
        ("agent", &links.agent),
        ("question", &links.question),
        ("profile to confirm", &links.confirm),
        ("verification", &links.verification),
        ("profile", &links.profile),
        ("deployment", &links.deployment),
    ] {
        if let Some(link) = link {
            let _ = writeln!(out, "- {name}: {link}");
        }
    }
    if let Some(request) = links.request {
        let _ = writeln!(out, "- request: #{request} (cairn://inference/requests)");
    }
    out.push('\n');
}

/// `cairn://inference/runs`.
pub(crate) async fn render_runs(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<String, String> {
    const URI: &str = "cairn://inference/runs";
    if let Some(error) = reject(URI, params) {
        return Err(error);
    }
    let as_data = match json(URI, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let views = match run::views(orch).await {
        Ok(views) => views,
        Err(error) => return Err(format!("the runs could not be read: {error}")),
    };
    if as_data {
        return data(&views);
    }
    let mut out = String::from(
        "# Inference runs\n\nEach is a run of a model on a pool: an ordinary load when a verified profile fits, else a profile generation whose verified draft stays loaded. Append {model, pool} to start one.\n\n",
    );
    if views.is_empty() {
        out.push_str("None yet.\n");
    }
    for view in &views {
        section(&mut out, view);
    }
    Ok(out)
}

/// `cairn://inference/runs/<id>`.
pub(crate) async fn render_run(
    orch: &Orchestrator,
    id: i64,
    params: &[QueryParam],
) -> Result<String, String> {
    let uri = format!("cairn://inference/runs/{id}");
    if let Some(error) = reject(&uri, params) {
        return Err(error);
    }
    let as_data = match json(&uri, params) {
        Ok(as_data) => as_data,
        Err(error) => return Err(error),
    };
    let row = match run::get_run(&orch.db.local, id).await {
        Ok(Some(row)) => row,
        Ok(None) => {
            return Err(format!(
                "there is no run {id}; cairn://inference/runs lists them"
            ))
        }
        Err(error) => return Err(error),
    };
    let view = match run::view(orch, row).await {
        Ok(view) => view,
        Err(error) => return Err(format!("run {id} could not be read: {error}")),
    };
    if as_data {
        return data(&view);
    }
    let mut out = String::from("# Inference run\n\n");
    section(&mut out, &view);
    Ok(out)
}
