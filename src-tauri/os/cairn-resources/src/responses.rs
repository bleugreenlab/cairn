use cairn_config::library::LibraryRoots;
use cairn_core::config::{responses as cfg, ConfigResult};
use cairn_core::internal::mcp::{
    handlers::skills_resources::{current_run_project, project_path_by_key},
    types::McpCallbackRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_uri::*;
use std::{collections::BTreeMap, path::PathBuf};
async fn history_scope(o: &Orchestrator, project: Option<&str>) -> Result<String, String> {
    let Some(project) = project else {
        return Ok("workspace".into());
    };
    let id =
        o.db.local
            .query_text(
                "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
                (project.to_string(),),
            )
            .await
            .map_err(|error| format!("Failed to resolve response history project: {error}"))?
            .ok_or_else(|| format!("Project not found: {project}"))?;
    Ok(format!("project:{id}"))
}
async fn scope(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    p: Option<&str>,
) -> Result<(Option<String>, Option<PathBuf>), String> {
    if let Some(k) = p {
        Ok((
            Some(cairn_uri::canonical_project(k)),
            Some(project_path_by_key(o, k).await?),
        ))
    } else {
        Ok(match current_run_project(o, r).await {
            Some((k, p)) => (Some(k), p),
            None => (None, None),
        })
    }
}
pub(crate) async fn collection(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    p: Option<&str>,
) -> Result<String, String> {
    let (k, path) = match scope(o, r, p).await {
        Ok(x) => x,
        Err(e) => return Err(e),
    };
    let list = match cfg::list_responses(&LibraryRoots::at(&o.config_dir, path.as_deref())) {
        Ok(x) => x,
        Err(e) => return Err(e),
    };
    let mut map = BTreeMap::new();
    let mut bad = vec![];
    for x in list {
        match x {
            ConfigResult::Ok(v) => {
                map.entry(v.id.clone()).or_insert(v);
            }
            ConfigResult::Err { path, error } => bad.push((path, error)),
        }
    }
    let mut out = format!(
        "# Responses — {} context\n\n{} response(s)\n\n",
        k.as_deref().unwrap_or("workspace"),
        map.len()
    );
    for x in map.values() {
        let scope_key = history_scope(
            o,
            if x.is_project_scoped() {
                k.as_deref()
            } else {
                None
            },
        )
        .await
        .unwrap_or_else(|_| "workspace".into());
        let n = cairn_db::storage::count_response_invocations(&o.db.local, &scope_key, &x.id)
            .await
            .unwrap_or(0);
        let u = if x.is_project_scoped() {
            k.as_deref()
                .map(|k| build_project_response_uri(k, &x.id))
                .unwrap_or_else(|| build_response_uri(&x.id))
        } else {
            build_response_uri(&x.id)
        };
        let shape = x
            .definition
            .named_model()
            .map(|named| {
                format!(
                    "{:?}",
                    cairn_core::internal::backends::backend_for_name(Some(&named.backend))
                        .completion_shape()
                )
            })
            .unwrap_or_else(|| "selected at invocation".into());
        let selection = allotment_text(x.definition.models.as_deref());
        out.push_str(&format!(
            "- [{}]({}) [{}] — {} · {} · {} · {} recent invocation(s)\n",
            x.id,
            u,
            if x.is_project_scoped() {
                "project"
            } else {
                "workspace"
            },
            x.definition.description,
            selection,
            shape,
            n
        ));
    }
    for (p, e) in bad {
        out.push_str(&format!("- invalid {} — {}\n", p.display(), e));
    }
    Ok(out)
}
/// A response's allotment as one line.
fn allotment_text(models: Option<&[cairn_config::allotment::AllotmentEntry]>) -> String {
    match models {
        Some(models) => format!(
            "[{}]",
            models
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        None => "the workspace default".to_string(),
    }
}

pub(crate) async fn member(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    id: &str,
    p: Option<&str>,
) -> Result<String, String> {
    let (k, path) = match scope(o, r, p).await {
        Ok(x) => x,
        Err(e) => return Err(e),
    };
    let x = match cfg::get_response(&LibraryRoots::at(&o.config_dir, path.as_deref()), id) {
        Ok(Some(x)) if p.is_none() || x.is_project_scoped() => x,
        Ok(_) => return Err(format!("Response not found: {id}")),
        Err(e) => return Err(e),
    };
    let d = &x.definition;
    let h = if x.is_project_scoped() {
        k.as_deref()
            .map(|k| build_project_response_history_uri(k, id))
            .unwrap_or_else(|| build_response_history_uri(id))
    } else {
        build_response_history_uri(id)
    };
    let variables = if d.variables.is_empty() {
        "none".to_string()
    } else {
        d.variables
            .iter()
            .map(|v| {
                format!(
                    "`{}`{}",
                    v.name,
                    if v.required { " (required)" } else { "" }
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let output = serde_json::to_string(&d.output).unwrap_or_else(|_| "text".into());
    let selection = format!("models: {}", allotment_text(d.models.as_deref()));
    let mut out=format!("# Response {} — {}\n\n{}\n\n- {}\n- timeout: {}s\n- variables: {}\n- output: `{}`\n- few-shot examples: {}\n- history: [{}]({})\n\n## prompt\n\n{}\n\n## recent history\n\n",id,d.name,d.description,selection,d.timeout.as_secs(),variables,output,d.examples.len(),h,h,d.template);
    let scope_key = history_scope(
        o,
        if x.is_project_scoped() {
            k.as_deref()
        } else {
            None
        },
    )
    .await
    .unwrap_or_else(|_| "workspace".into());
    match cairn_db::storage::list_response_invocations(&o.db.local, &scope_key, id, 5).await {
        Ok(v) if v.is_empty() => out.push_str("No invocations recorded.\n"),
        Ok(v) => {
            for q in v {
                out.push_str(&format!(
                    "- [#{}]({}/{}) · {} · {}ms\n",
                    q.seq,
                    h,
                    q.seq,
                    q.status,
                    q.latency_ms.unwrap_or(0)
                ))
            }
        }
        Err(e) => out.push_str(&e.to_string()),
    };
    Ok(out)
}
pub(crate) async fn history(
    o: &Orchestrator,
    id: &str,
    project: Option<&str>,
) -> Result<String, String> {
    let scope_key = match history_scope(o, project).await {
        Ok(value) => value,
        Err(error) => return Err(error),
    };
    match cairn_db::storage::list_response_invocations(&o.db.local, &scope_key, id, 200).await {
        Ok(v) => {
            let mut s = format!("# Response history — {}\n\n", id);
            for q in v {
                let entry_uri = project
                    .map(|project| build_project_response_history_entry_uri(project, id, q.seq))
                    .unwrap_or_else(|| build_response_history_entry_uri(id, q.seq));
                s.push_str(&format!(
                    "- [#{}]({}) · {} · {}",
                    q.seq, entry_uri, q.status, q.created_at
                ));
                if let Some(error) = q.error.as_deref().and_then(|e| e.lines().next()) {
                    s.push_str(&format!(" · {error}"));
                }
                s.push('\n');
            }
            Ok(s)
        }
        Err(e) => Err(e.to_string()),
    }
}
pub(crate) async fn entry(
    o: &Orchestrator,
    id: &str,
    seq: i64,
    project: Option<&str>,
) -> Result<String, String> {
    let scope_key = match history_scope(o, project).await {
        Ok(value) => value,
        Err(error) => return Err(error),
    };
    match cairn_db::storage::get_response_invocation(&o.db.local, &scope_key, id, seq).await {
        Ok(Some(q)) => {
            let mut out = format!(
                "# Response history entry #{} — {}\n\n- status: {}\n- caller: {}\n- model: {}\n- backend: {}\n- latency: {}ms\n",
                q.seq,
                q.response_id,
                q.status,
                q.caller_label
                    .as_deref()
                    .map(|label| format!("{} ({label})", q.caller_kind))
                    .unwrap_or(q.caller_kind),
                q.model.unwrap_or_else(|| "unknown".into()),
                q.backend.unwrap_or_else(|| "unknown".into()),
                q.latency_ms.unwrap_or(0),
            );
            if let Some(error) = &q.error {
                out.push_str(&format!("\n## error\n\n{error}\n"));
            }
            out.push_str(&format!(
                "\n## rendered prompt\n\n{}\n\n## output\n\n{}\n",
                q.rendered_prompt,
                q.output_text.unwrap_or_default()
            ));
            Ok(out)
        }
        Ok(None) => Err(format!("Response history entry not found: {id}/{seq}")),
        Err(e) => Err(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::db::DbState;
    use cairn_core::internal::services::testing::TestServicesBuilder;
    use cairn_core::internal::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    #[tokio::test]
    async fn a_failed_invocation_shows_its_error_in_history() {
        let temp = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(temp.join("history.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(temp.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            temp.join("config"),
            std::sync::Arc::new(crate::ResourcesHost),
        )
        .build();
        let error = "response backend is unavailable: connect one in Settings → Providers";
        let record = cairn_db::storage::insert_response_invocation(
            &orch.db.local,
            cairn_db::storage::NewResponseInvocation {
                response_id: "builtin:workflow-condition".into(),
                scope_key: "workspace".into(),
                project_id: None,
                caller_kind: "workflow".into(),
                caller_label: Some("condition 'db?' in execution e1".into()),
                caller_run_id: None,
                rendered_prompt: "Answer:".into(),
                args_json: None,
                status: "failed".into(),
                output_text: None,
                error: Some(error.into()),
                model: Some("haiku".into()),
                backend: Some("claude".into()),
                latency_ms: None,
                input_tokens: None,
                output_tokens: None,
                cost: None,
                created_at: 1,
                account_id: None,
            },
        )
        .await
        .unwrap();

        let rendered = entry(&orch, "builtin:workflow-condition", record.seq, None)
            .await
            .unwrap();
        assert!(
            rendered.contains(&format!("## error\n\n{error}")),
            "{rendered}"
        );
        let listed = history(&orch, "builtin:workflow-condition", None)
            .await
            .unwrap();
        assert!(
            listed.contains(&format!("· failed · 1 · {error}")),
            "{listed}"
        );
    }
}
