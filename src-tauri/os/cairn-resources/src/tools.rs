use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::tools::access::ToolAccess;
use cairn_core::tools::definition::ToolDefinition;
use cairn_core::tools::params::ParamType;
use cairn_core::tools::store::ToolAddress;
use cairn_uri::CairnResource;
use serde_json::{json, Map, Value};

pub(crate) async fn read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: CairnResource,
) -> Result<String, String> {
    let address = ToolAddress::from_resource(resource).ok_or("Expected a scoped tool address")?;
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let db = orch
        .db
        .for_project(address.resource.project().ok_or("Expected a project")?)
        .await;
    let rows = address.read(&db, Some(&agent.job_id)).await?;
    let uri = address.resource.to_uri();
    if address.name.is_some() {
        let row = rows.into_iter().next().ok_or("Tool not found")?;
        let definition: ToolDefinition =
            serde_json::from_value(row.definition.clone()).map_err(|error| error.to_string())?;
        let args: Map<String, Value> = definition
            .params
            .into_iter()
            .filter_map(|(name, spec)| {
                (spec.required && spec.default.is_none()).then(|| {
                    (
                        name,
                        match spec.kind {
                            ParamType::String => json!("example"),
                            ParamType::Number => json!(1),
                            ParamType::Boolean => json!(true),
                            ParamType::Json => Value::Null,
                        },
                    )
                })
            })
            .collect();
        let invocation = json!({"commands":[{"target":uri,"payload":{"args_json":args}}]});
        return Ok(format!(
            "# {}\n\n````json\n{}\n````\n\n```js\nrun({})\n```",
            row.name,
            serde_json::to_string_pretty(&row.definition).map_err(|error| error.to_string())?,
            invocation
        ));
    }
    let mut lines = vec!["# Tools".to_owned()];
    if rows.is_empty() {
        lines.push("No tools defined.".to_owned());
    }
    for row in rows {
        let target = match &address.resource {
            CairnResource::ThreadTools { project, home } => {
                cairn_uri::build_thread_tool_uri(project, home, &row.name)
            }
            CairnResource::NodeTools {
                project,
                number,
                exec_seq,
                node_id,
            } => cairn_uri::build_node_tool_uri(project, *number, *exec_seq, node_id, &row.name),
            _ => unreachable!("a tool catalog uses a collection URI"),
        };
        let params = row.definition["params"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, spec)| {
                let kind = spec["type"].as_str().unwrap_or("json");
                let marker = if spec["required"] == true && spec.get("default").is_none() {
                    ""
                } else {
                    "?"
                };
                format!("{name}{marker}: {kind}")
            })
            .collect::<Vec<_>>()
            .join(", ");
        let defaults = row.definition["defaults"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, value)| !value.is_null())
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<Map<_, _>>();
        let description = row.definition["description"].as_str().unwrap_or_default();
        let defaults = if defaults.is_empty() {
            String::new()
        } else {
            format!("; defaults: {}", Value::Object(defaults))
        };
        lines.push(format!(
            "- [{}]({target}) ({params}) — {description}{defaults}",
            row.name
        ));
    }
    Ok(lines.join("\n"))
}

pub(crate) async fn mutate(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
    dry_run: bool,
    address: ToolAddress,
) -> Result<String, String> {
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let db = orch
        .db
        .for_project(address.resource.project().ok_or("Expected a project")?)
        .await;
    let caller = Some(agent.job_id.as_str());
    let fields = || match &item.payload {
        Some(Value::Object(fields)) => Ok(fields.clone()),
        None => Ok(Map::new()),
        _ => Err("A tool definition must be an object".to_owned()),
    };
    if dry_run {
        address
            .authorize(&db, caller, ToolAccess::OwnerOnly)
            .await?;
        match item.mode {
            ChangeMode::Create => {
                ToolDefinition::parse(fields()?)?;
            }
            ChangeMode::Patch => {
                let row = address
                    .read(&db, caller)
                    .await?
                    .into_iter()
                    .next()
                    .ok_or("Tool not found")?;
                let definition: ToolDefinition =
                    serde_json::from_value(row.definition).map_err(|error| error.to_string())?;
                definition.patched(fields()?)?;
            }
            _ => {}
        }
        return Ok(format!("Would update {}", address.resource.to_uri()));
    }
    let (verb, timeout) = match item.mode {
        ChangeMode::Create => {
            let row = address.create(&db, caller, fields()?).await?;
            (
                "Created",
                row.definition
                    .pointer("/defaults/timeout")
                    .and_then(Value::as_u64),
            )
        }
        ChangeMode::Patch => {
            let row = address.patch(&db, caller, fields()?).await?;
            (
                "Updated",
                row.definition
                    .pointer("/defaults/timeout")
                    .and_then(Value::as_u64),
            )
        }
        ChangeMode::Delete => {
            address.delete(&db, caller).await?;
            ("Deleted", None)
        }
        _ => return Err("Expected create, patch or delete".into()),
    };
    let mut text = format!("{verb} {}", address.resource.to_uri());
    if let Some(timeout) = timeout {
        text.push_str(&format!(
            "\nDefault timeout: {}.",
            cairn_common::duration::format_timeout_ms(timeout)
        ));
    }
    Ok(text)
}
