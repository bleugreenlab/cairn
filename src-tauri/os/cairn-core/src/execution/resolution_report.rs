use cairn_core_base::storage::{RowExt, TrackedConnection};
use cairn_db::turso::params;

pub(crate) fn end_line(recipe: &crate::models::RecipeSnapshot) -> String {
    use crate::models::{RecipeNodeType, CONTEXT_OUT_HANDLE};
    let mut ends: Vec<String> = Vec::new();
    for node in &recipe.nodes {
        let end = match node.node_type {
            RecipeNodeType::Pr => Some("publishes a PR".to_string()),
            RecipeNodeType::Artifact => node
                .artifact_config
                .as_ref()
                .filter(|_| {
                    !recipe
                        .edges
                        .iter()
                        .any(|edge| edge.source_node_id == node.id)
                })
                .filter(|_| {
                    recipe.edges.iter().any(|edge| {
                        edge.target_node_id == node.id && edge.source_handle == CONTEXT_OUT_HANDLE
                    })
                })
                .map(|config| format!("ends in the {} artifact", config.name)),
            _ => None,
        };
        if let Some(end) = end.filter(|end| !ends.contains(end)) {
            ends.push(end);
        }
    }
    let report = ends.iter().any(|end| end == "ends in the report artifact");
    let ends = if ends.is_empty() {
        "ends with no PR and no artifact handoff".to_string()
    } else {
        ends.join(" or ")
    };
    if report {
        format!("{ends} · for a different handoff, send deliver:{{artifact, schema}}")
    } else {
        format!(
            "{ends} · for a result with no PR, send deliver:\"report\"; for another handoff, \
             deliver:{{artifact, schema}}"
        )
    }
}

pub async fn resolution_block(conn: &TrackedConnection, execution_id: &str) -> String {
    let line = match named_recipe_line(conn, execution_id).await {
        Some(line) => Some(line),
        None => settings_line(conn, execution_id).await,
    };
    let line = match line {
        Some(line) => Some(match filed_shape(conn, execution_id).await {
            Some(shape) => format!("{line}\n{shape}"),
            None => line,
        }),
        None => None,
    };
    let mut edits = Vec::new();
    if let Ok(mut rows) = conn
        .query(
            "SELECT agent_id, changed, actor, before, after FROM execution_agent_edits
              WHERE execution_id = ?1 ORDER BY created_at, rowid",
            params![execution_id],
        )
        .await
    {
        while let Ok(Some(row)) = rows.next().await {
            let (Ok(agent), Ok(changed), Ok(before), Ok(after)) =
                (row.text(0), row.text(1), row.text(3), row.text(4))
            else {
                continue;
            };
            let changed: Vec<String> = serde_json::from_str(&changed).unwrap_or_default();
            let actor = row
                .opt_text(2)
                .ok()
                .flatten()
                .unwrap_or_else(|| "cli".into());
            edits.push(format!(
                "- {agent} edited ({}) by {actor}: {before} → {after}",
                changed.join(", ")
            ));
        }
    }
    if line.is_none() && edits.is_empty() {
        return String::new();
    }
    let mut block = String::from("\n## resolution\n");
    if let Some(line) = line {
        block.push_str(&line);
        block.push('\n');
    }
    if !edits.is_empty() {
        block.push_str("agent edits:\n");
        block.push_str(&edits.join("\n"));
        block.push('\n');
    }
    block
}

async fn settings_line(conn: &TrackedConnection, execution_id: &str) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT e.resolved, e.filing_principal_kind, p.key, t.name, parent.name,
                    i.number, filed.seq, j.uri_segment
               FROM executions e
               LEFT JOIN threads t ON e.filing_principal_kind = 'thread'
                                  AND t.id = e.filing_principal_id
               LEFT JOIN threads parent ON parent.id = t.parent_thread_id
               LEFT JOIN jobs j ON e.filing_principal_kind = 'node'
                               AND j.id = e.filing_principal_id
               LEFT JOIN executions filed ON filed.id = j.execution_id
               LEFT JOIN issues i ON i.id = j.issue_id
               LEFT JOIN projects p ON p.id = COALESCE(t.project_id, j.project_id)
              WHERE e.id = ?1",
            params![execution_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let resolved = serde_json::from_str(&row.opt_text(0).ok()??).ok()?;
    let crate::models::ResolvedExecution::Declarative { settings, .. } = resolved else {
        return None;
    };
    let line = settings.line();
    let Some(kind) = row.opt_text(1).ok().flatten() else {
        return Some(line);
    };
    let text = |index| row.opt_text(index).ok().flatten();
    let number = |index| row.opt_i64(index).ok().flatten().map(|value| value as i32);
    let uri = match (text(2), text(3)) {
        (Some(key), Some(name)) => Some(cairn_uri::build_thread_uri(
            &key,
            &cairn_db::lineage::thread_home(name, text(4)),
        )),
        (Some(key), None) => match (number(5), number(6), text(7)) {
            (Some(issue), Some(seq), Some(segment)) => {
                Some(cairn_uri::build_node_uri(&key, issue, seq, &segment))
            }
            _ => None,
        },
        _ => None,
    };
    Some(match uri {
        Some(uri) => format!("{line} · filed by {kind} {uri}"),
        None => format!("{line} · filed by {kind}"),
    })
}

async fn filed_shape(conn: &TrackedConnection, execution_id: &str) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT e.snapshot,
                    (SELECT r.preview FROM recipe_resolutions r WHERE r.execution_id = e.id)
               FROM executions e WHERE e.id = ?1",
            params![execution_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let snapshot = crate::config::snapshot_migrate::load(&row.opt_text(0).ok()??).ok()?;
    let preview: Vec<serde_json::Value> = row
        .opt_text(1)
        .ok()
        .flatten()
        .and_then(|preview| serde_json::from_str(&preview).ok())
        .unwrap_or_default();
    let mut lines = vec![end_line(&snapshot.recipe)];
    for step in preview {
        let Some(node) = step.get("node").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let name = snapshot
            .recipe
            .nodes
            .iter()
            .find(|candidate| candidate.id == node)
            .map_or(node, |candidate| candidate.name.as_str());
        let pick = match (
            step.get("model").and_then(serde_json::Value::as_str),
            step.get("error").and_then(serde_json::Value::as_str),
        ) {
            (Some(model), _) => model.to_string(),
            (None, Some(error)) => format!("could not launch ({error})"),
            (None, None) => "no prediction".to_string(),
        };
        lines.push(format!("{name} at filing: {pick}"));
    }
    Some(lines.join("\n"))
}

async fn named_recipe_line(conn: &TrackedConnection, execution_id: &str) -> Option<String> {
    let mut rows = conn
        .query(
            "SELECT resolved_recipe, source, measured_by, abstain_reason, created_by_kind, created_by
               FROM recipe_resolutions WHERE execution_id = ?1",
            params![execution_id],
        )
        .await
        .ok()?;
    let row = rows.next().await.ok()??;
    let measured_by = row.text(2).ok()?;
    let why = match row.text(1).ok()?.as_str() {
        "named" => "named".to_string(),
        "chosen" => format!("chosen ({measured_by})"),
        "default_after_abstain" => format!(
            "workspace default, chooser abstained: {}",
            row.opt_text(3)
                .ok()
                .flatten()
                .unwrap_or_else(|| "no reason given".into())
        ),
        _ => format!("workspace default ({measured_by})"),
    };
    let kind = row.text(4).ok()?;
    let by = match row.opt_text(5).ok().flatten() {
        Some(uri) => format!("{kind} {uri}"),
        None => kind,
    };
    Some(format!(
        "recipe: {} · {why} · filed by {by}",
        row.text(0).ok()?
    ))
}
