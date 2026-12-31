use super::{read_node_rows, read_task_rows};

use crate::common::{
    get_direct_artifact_for_job, get_named_artifact_for_job, list_named_artifacts_for_job,
};

use cairn_common::query::QueryParam;
use cairn_core::artifacts::contract::{
    resolve_artifact_contract, AddressedArtifact, ResolvedArtifactContract,
};
use cairn_core::authorization::normalize::join_and;
use cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read;
use cairn_core_base::storage::{LocalDb, TrackedConnection};
use cairn_uri::{build_node_artifact_uri_named, build_task_artifact_uri_named};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArtifactFormat {
    Markdown,
    Json,
}

pub(crate) fn parse_artifact_format(
    params: &[QueryParam],
    allow_diff: bool,
) -> Result<(ArtifactFormat, bool), String> {
    let unexpected: Vec<&str> = params
        .iter()
        .filter(|param| param.key != "format" && !(allow_diff && param.key == "diff"))
        .map(|param| param.key.as_str())
        .collect();
    if !unexpected.is_empty() {
        return Err(format!(
            "Query parameters are not supported on artifact resources: {}",
            unexpected.join(", ")
        ));
    }

    let format = match params.iter().rev().find(|param| param.key == "format") {
        None => ArtifactFormat::Markdown,
        Some(param) if param.value == "json" => ArtifactFormat::Json,
        Some(param) => {
            return Err(format!(
                "Unsupported artifact format '{}'; expected json",
                param.value
            ))
        }
    };
    let diff = params.iter().rev().find(|param| param.key == "diff");
    if let Some(param) = diff {
        if param.value != "full" {
            return Err(format!(
                "Unsupported artifact diff '{}'; expected full",
                param.value
            ));
        }
        if format == ArtifactFormat::Json {
            return Err(
                "format=json cannot be combined with diff=full; diff is Markdown-only".to_string(),
            );
        }
    }
    Ok((format, diff.is_some()))
}

pub(crate) fn render_artifact_markdown(data: &str) -> String {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(data) else {
        return data.to_string();
    };

    if map.len() == 1 {
        if let Some(text) = map.values().next().and_then(|value| value.as_str()) {
            return text.to_string();
        }
    }

    if !map.values().any(|value| value.is_string()) {
        return data.to_string();
    }

    let title_heading = map.get("title").and_then(|value| value.as_str());
    let body_key = if map
        .get("content")
        .and_then(|value| value.as_str())
        .is_some()
    {
        Some("content")
    } else if map.get("body").and_then(|value| value.as_str()).is_some() {
        Some("body")
    } else {
        None
    };

    let mut out = String::new();
    if let Some(title) = title_heading {
        out.push_str(&format!("# {title}\n\n"));
    }
    for (key, value) in &map {
        if (key.as_str() == "title" && title_heading.is_some()) || Some(key.as_str()) == body_key {
            continue;
        }
        let rendered = match value.as_str() {
            Some(text) => text.to_string(),
            None => render_json_md(value, 0),
        };
        out.push_str(&format!("## {key}\n\n{rendered}\n\n"));
    }
    if let Some(key) = body_key {
        if let Some(value) = map.get(key).and_then(|value| value.as_str()) {
            out.push_str(value);
        }
    }
    out.trim_end_matches('\n').to_string()
}

const MAX_JSON_MD_DEPTH: usize = 8;

fn render_json_md(value: &serde_json::Value, depth: usize) -> String {
    use serde_json::Value;
    match value {
        Value::String(text) => text.clone(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::Null => "null".to_string(),
        Value::Array(items) => {
            if items.is_empty() {
                return "_(none)_".to_string();
            }
            if depth >= MAX_JSON_MD_DEPTH {
                return fenced_json(value);
            }
            items
                .iter()
                .map(|item| bullet(&render_json_md(item, depth + 1)))
                .collect::<Vec<_>>()
                .join("\n")
        }
        Value::Object(fields) => {
            if fields.is_empty() {
                return "_(none)_".to_string();
            }
            if depth >= MAX_JSON_MD_DEPTH {
                return fenced_json(value);
            }
            let mut lines = Vec::new();
            for (key, field) in fields {
                if field.is_string() || field.is_number() || field.is_boolean() || field.is_null() {
                    lines.push(format!("**{key}**: {}", render_json_md(field, depth + 1)));
                } else {
                    lines.push(format!("**{key}**:"));
                    for line in render_json_md(field, depth + 1).lines() {
                        lines.push(format!("  {line}"));
                    }
                }
            }
            lines.join("\n")
        }
    }
}

fn bullet(rendered: &str) -> String {
    let mut out = String::new();
    for (index, line) in rendered.lines().enumerate() {
        if index == 0 {
            out.push_str(&format!("- {line}"));
        } else {
            out.push_str(&format!("\n  {line}"));
        }
    }
    out
}

fn fenced_json(value: &serde_json::Value) -> String {
    let pretty = serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string());
    format!("```json\n{pretty}\n```")
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn artifact_affordance_spec(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
    task_name: Option<&str>,
    artifact_name: Option<&str>,
    current: &cairn_uri::CairnResource,
) -> Option<cairn_common::read::AffordanceSpec> {
    let db = orch.db.for_project(project_key).await;
    let job_id = resolve_node_or_task_job_id_for_read(
        &db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
    )
    .await
    .ok()?;
    let contract = resolve_artifact_contract(orch, &job_id, task_name, artifact_name).await;
    let borrowed_from = match contract.addressed {
        AddressedArtifact::Undeclared => contract.terminal_name.as_deref(),
        _ => None,
    };
    let schema = contract.validation_schema.as_ref()?;
    let schema_value =
        cairn_core::output_schemas::resolve_output_schema(orch.schema_dir.as_deref(), schema)
            .ok()?;
    crate::common::artifact_affordance_spec_with_schema(
        current.kind(),
        artifact_name,
        borrowed_from,
        &schema_value,
        Some(current),
    )
}

async fn written_artifact_names(conn: &TrackedConnection, job_id: &str) -> Vec<String> {
    list_named_artifacts_for_job(conn, job_id)
        .await
        .iter()
        .filter_map(|artifact| artifact.schema_name().map(str::to_owned))
        .collect()
}

fn absent_artifact_line(
    address: &str,
    owner: &str,
    addressed: Option<&str>,
    contract: &ResolvedArtifactContract,
    written: &[String],
) -> String {
    let output = contract.terminal_name.as_deref();
    let name = addressed.unwrap_or("artifact");
    let mut line = match (contract.addressed, addressed) {
        (AddressedArtifact::Terminal | AddressedArtifact::NamedOutput, Some(_)) => format!(
            "`{name}` has not been written yet at `{address}`; it is this {owner}'s declared output artifact."
        ),
        (AddressedArtifact::Terminal | AddressedArtifact::NamedOutput, None) => match output {
            Some(output) => format!(
                "Nothing has been written at `{address}` yet; this {owner}'s declared output artifact is `{output}`."
            ),
            None => format!("Nothing has been written at `{address}` yet."),
        },
        (AddressedArtifact::ContextSelf, _) => format!(
            "`{name}` has not been written yet at `{address}`; it is a context document this {owner} declares."
        ),
        (AddressedArtifact::Undeclared, _) => format!(
            "Nothing is stored at `{address}`: `{name}` is not an artifact this {owner} declares or has written."
        ),
    };
    if contract.addressed == AddressedArtifact::Undeclared
        || contract.declared_output_names.len() > 1
    {
        let declared: Vec<String> = contract
            .declared_output_names
            .iter()
            .map(|name| format!("`{name}` (output)"))
            .chain(
                contract
                    .context_self_names
                    .iter()
                    .map(|doc| format!("`{doc}` (context document)")),
            )
            .collect();
        if !declared.is_empty() {
            line.push_str(&format!(" It declares {}.", join_and(&declared)));
        }
        if !written.is_empty() {
            let written: Vec<String> = written.iter().map(|name| format!("`{name}`")).collect();
            line.push_str(&format!(" It has written {}.", join_and(&written)));
        }
    }
    line
}

pub(super) async fn review_state(
    db: &LocalDb,
    job_id: &str,
    chain: Option<&str>,
) -> Option<cairn_core::internal::execution::approvals::ReviewState> {
    let (owned_job, chain) = (job_id.to_string(), chain.map(str::to_string));
    db.read(move |conn| {
        let (job_id, chain) = (owned_job.clone(), chain.clone());
        Box::pin(async move {
            cairn_core::internal::execution::approvals::review_state_conn(
                conn,
                &job_id,
                chain.as_deref(),
            )
            .await
        })
    })
    .await
    .unwrap_or_else(|error| {
        log::warn!("review state for job {job_id} could not be read: {error}");
        None
    })
}

pub(super) fn with_review_line(body: &str, line: &str) -> String {
    match body.split_once('\n') {
        Some((title, rest)) if title.starts_with("# ") => format!("{title}\n\n{line}\n{rest}"),
        None if body.starts_with("# ") => format!("{body}\n\n{line}"),
        _ => format!("{line}\n\n{body}"),
    }
}

fn render_gated_artifact_actions(
    body: &str,
    artifact_uri: &str,
    project_key: &str,
    number: i32,
    exec_seq: i32,
    node_name: &str,
) -> String {
    let messages_uri = format!(
        "cairn://p/{}/{}/{}/{}/messages",
        project_key, number, exec_seq, node_name
    );
    let facts =
        cairn_core::internal::execution::gates::ask_conditions::deferrable_facts().join(", ");
    format!(
        "{body}\n\n## actions\n- [confirm]({artifact_uri}): patch with confirmed:true to approve the version you last read (a terminal artifact's confirmation advances the DAG; a resume gate's resumes its producer, which waits on you), or add version:N to name it; if the artifact has moved on, nothing is confirmed and the reply shows what changed. e.g. write({{changes:[{{target:\"{artifact_uri}\",mode:\"patch\",payload:{{confirmed:true}}}}]}})\n- [defer]({artifact_uri}): patch with defer:{{until:[...]}} to set it aside until a cause comes true, in the `after:` gate vocabulary ({facts}); you are woken once when every clause holds or one can never hold, and deferring again replaces the last deferral. e.g. write({{changes:[{{target:\"{artifact_uri}\",mode:\"patch\",payload:{{defer:{{until:[{{fact:\"issue_resolution\",issue:\"cairn://p/PROJECT/N\",resolution:\"merged\"}}]}}}}}}]}})\n- [continue]({messages_uri}): append a message to the producing node; it resumes with your feedback and revises (its new version waits on you again). e.g. write({{changes:[{{target:\"{messages_uri}\",mode:\"append\",payload:{{content:\"...\"}}}}]}})"
    )
}

pub(crate) struct ArtifactCoordinates<'a> {
    pub project_key: &'a str,
    pub number: i32,
    pub exec_seq: i32,
    pub node_name: &'a str,
}

fn with_armed_merge_json(
    body: &str,
    status: &cairn_pr::armed_merge::ArmedMergeStatus,
) -> Result<String, String> {
    let mut fields: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(body).map_err(|error| format!("Invalid PR artifact JSON: {error}"))?;
    fields.insert(
        "armed_merge".into(),
        serde_json::to_value(status).map_err(|error| error.to_string())?,
    );
    serde_json::to_string(&fields).map_err(|error| error.to_string())
}

pub(crate) async fn read_node_artifact(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    coordinates: ArtifactCoordinates<'_>,
    artifact_name: Option<&str>,
    format: ArtifactFormat,
    diff_full: bool,
    reader: Option<&str>,
) -> Result<String, String> {
    let ArtifactCoordinates {
        project_key,
        number,
        exec_seq,
        node_name,
    } = coordinates;
    let routed_db = orch.db.for_project(project_key).await;
    let db = &*routed_db;
    let wanted = artifact_name.map(str::to_owned);
    let read = read_node_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        move |conn, job| {
            Box::pin(async move {
                let artifact = match wanted {
                    Some(name) => get_named_artifact_for_job(conn, &job.id, &name).await,
                    None => get_direct_artifact_for_job(conn, &job.id).await,
                };
                let written = match artifact {
                    Some(_) => Vec::new(),
                    None => written_artifact_names(conn, &job.id).await,
                };
                (artifact, written)
            })
        },
    );
    let (job, (artifact, written)) = match read.await {
        Ok(read) => read,
        Err(error) => return Err(error),
    };
    if format != ArtifactFormat::Json
        && matches!(
            cairn_uri::NodeAddress::new(number, exec_seq, node_name),
            cairn_uri::NodeAddress::Thread { .. }
        )
    {
        let refusal = cairn_core::threads::thread_artifact_refusal(artifact_name);
        return Ok(match &artifact {
            Some(a) => format!(
                "{refusal}\n\n## History: the last version stored here (read-only)\n\n{}",
                render_artifact_markdown(&a.data)
            ),
            None => refusal,
        });
    }
    let seen = !cairn_core::internal::callback::delivery::answered_elsewhere();
    if let (Some(run_id), Some(shown), true) = (reader, artifact.as_ref(), seen) {
        if let Err(error) = cairn_core::internal::execution::artifact_reads::record_read(
            orch,
            run_id,
            &job.id,
            shown.output_name.as_deref(),
            shown.version,
        )
        .await
        {
            log::debug!("artifact read not recorded for run {run_id}: {error}");
        }
    }
    let body = match &artifact {
        Some(a) if format == ArtifactFormat::Json => a.data.clone(),
        Some(a) => render_artifact_markdown(&a.data),
        None => {
            let contract = resolve_artifact_contract(orch, &job.id, None, artifact_name).await;
            absent_artifact_line(
                &build_node_artifact_uri_named(
                    project_key,
                    number,
                    exec_seq,
                    node_name,
                    artifact_name,
                ),
                "node",
                artifact_name,
                &contract,
                &written,
            )
        }
    };

    let resolved_name = artifact
        .as_ref()
        .and_then(|a| a.schema_name())
        .or(artifact_name);
    let armed_merge = if resolved_name == Some("create-pr") {
        match cairn_core_base::merge_requests::context::try_resolve_mr_context_for_job(db, &job.id)
            .await
        {
            Ok(Some(pr)) => cairn_pr::armed_merge::read_status(orch, db, &pr.mr_id).await,
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        }
    } else {
        Ok(None)
    };
    if format == ArtifactFormat::Json {
        return match armed_merge? {
            Some(status) if artifact.is_some() => with_armed_merge_json(&body, &status),
            _ => Ok(body),
        };
    }
    let artifact_uri =
        build_node_artifact_uri_named(project_key, number, exec_seq, node_name, resolved_name);

    let review = match artifact.as_ref() {
        Some(shown) => review_state(db, &job.id, shown.schema_name()).await,
        None => None,
    };
    let mut output = match &review {
        Some(state) if state.is_pending() => render_gated_artifact_actions(
            &with_review_line(&body, &state.line()),
            &artifact_uri,
            project_key,
            number,
            exec_seq,
            node_name,
        ),
        Some(state) => with_review_line(&body, &state.line()),
        None => body,
    };
    match armed_merge {
        Ok(Some(status)) => output = with_review_line(&output, &status.to_string()),
        Err(error) => {
            output = with_review_line(&output, &format!("Merge readiness unavailable: {error}"));
        }
        Ok(None) => {}
    }
    if let Some(plan) = artifact.as_ref().filter(|_| resolved_name == Some("plan")) {
        let overlaps =
            crate::active_overlap::lookup(orch, db, project_key, number, &job.id, Some(&plan.data))
                .await;
        if !overlaps.is_empty() {
            output.push('\n');
            output.push_str(&crate::active_overlap::render(&overlaps));
        }
    }
    if resolved_name == Some("create-pr") {
        if let Some(line) = cairn_pr::actions::forge_wait::prose_hold_line(orch, &job.id).await {
            output = with_review_line(&output, &line);
        }
    }

    if resolved_name.is_none() || resolved_name == Some("create-pr") {
        let artifact_data = artifact
            .as_ref()
            .and_then(|artifact| serde_json::from_str::<serde_json::Value>(&artifact.data).ok());
        let artifact_body = artifact_data
            .as_ref()
            .and_then(|data| data.get("body"))
            .and_then(serde_json::Value::as_str);
        if let Some(section) = cairn_pr::actions::render_live_pr_section(
            orch,
            &job.id,
            &artifact_uri,
            diff_full,
            artifact_body,
        )
        .await
        {
            output.push_str("\n\n");
            output.push_str(&section);
        }
    }

    Ok(output)
}

pub(crate) async fn read_task_artifact(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    coordinates: ArtifactCoordinates<'_>,
    task_name: &str,
    artifact_name: Option<&str>,
    format: ArtifactFormat,
) -> Result<String, String> {
    let ArtifactCoordinates {
        project_key,
        number,
        exec_seq,
        node_name,
    } = coordinates;
    let wanted = artifact_name.map(str::to_owned);
    let read = read_task_rows(
        db,
        project_key,
        number,
        exec_seq,
        node_name,
        task_name,
        move |conn, _parent_job, task_job| {
            Box::pin(async move {
                let artifact = match wanted {
                    Some(name) => get_named_artifact_for_job(conn, &task_job.id, &name).await,
                    None => get_direct_artifact_for_job(conn, &task_job.id).await,
                };
                let written = match artifact {
                    Some(_) => Vec::new(),
                    None => written_artifact_names(conn, &task_job.id).await,
                };
                (artifact, written)
            })
        },
    );
    let (task_job, artifact, written) = match read.await {
        Ok((_, task_job, (artifact, written))) => (task_job, artifact, written),
        Err(error) => return Err(error),
    };
    Ok(match artifact {
        Some(artifact) if format == ArtifactFormat::Json => artifact.data,
        Some(artifact) => render_artifact_markdown(&artifact.data),
        None => {
            let contract =
                resolve_artifact_contract(orch, &task_job.id, Some(task_name), artifact_name).await;
            absent_artifact_line(
                &build_task_artifact_uri_named(
                    project_key,
                    number,
                    exec_seq,
                    node_name,
                    task_name,
                    artifact_name,
                ),
                "task",
                artifact_name,
                &contract,
                &written,
            )
        }
    })
}
