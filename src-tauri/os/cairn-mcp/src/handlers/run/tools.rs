use cairn_common::adjustment::Adjustment;
use cairn_common::executor_protocol::ExecutorSelector;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri;
use cairn_core::internal::runs::batches::types::{RunPayload, ScopedToolSnapshot};
use cairn_core::tools::access::ToolAccess;
use cairn_core::tools::definition::ToolDefinition;
use cairn_core::tools::params::{resolve_params, TOOL_BATCH_JSON_LIMIT};
use cairn_core::tools::store::ToolAddress;
use cairn_uri::{delegate_thread_descendant, parse_uri};

fn address(uri: &str) -> Option<ToolAddress> {
    ToolAddress::from_resource(delegate_thread_descendant(parse_uri(uri)?).ok()?)
}

pub(crate) async fn authorize_replay(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    stored: &RunPayload,
) -> Result<(), String> {
    let scopes: Vec<_> = stored
        .commands
        .iter()
        .filter_map(|item| {
            let snapshot = item.scoped_tool.as_ref()?;
            Some((snapshot.uri.clone(), snapshot.owner.clone()))
        })
        .collect();
    if scopes.is_empty() {
        return Ok(());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    for (uri, original_owner) in scopes {
        let target = address(&uri).ok_or("Invalid stored tool address")?;
        let db = orch
            .db
            .for_project(target.resource.project().ok_or("Tool has no project")?)
            .await;
        let owner = target
            .authorize(
                &db,
                Some(&agent.job_id),
                ToolAccess::IncludeReportingChildren,
            )
            .await?;
        if owner != original_owner {
            return Err("The stored tool scope no longer names the original owner".into());
        }
    }
    Ok(())
}

pub(super) async fn expand(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &mut RunPayload,
    replay: bool,
    adjustments: &mut Vec<Adjustment>,
) -> Result<(), String> {
    let explicit_executor = payload.executor.is_some();
    let explicit_grants = request.payload.get("grants").is_some();
    let count = payload.commands.len();
    let mut executor = item_options(&request.payload, count, "executor", explicit_executor)?;
    let mut grants = item_options(&request.payload, count, "grants", explicit_grants)?;
    let mut bytes = 0;
    for (index, item) in payload.commands.iter_mut().enumerate() {
        if item.scoped_tool.is_some() {
            if !replay {
                return Err("Scoped tool snapshots are internal run metadata".into());
            }
            continue;
        }
        let Some(target) = item.target.as_deref() else {
            continue;
        };
        let resolved = resolve_home_relative_resource_uri(&orch.db, request, target).await?;
        let Some(target) = address(&resolved) else {
            continue;
        };
        if target.name.is_none() {
            return Err("A scoped tool run must address a named tool".into());
        }
        let uri = target.resource.to_uri();
        if item.command.is_some()
            || item.code.is_some()
            || item.interpreter.is_some()
            || item.repl.is_some()
            || item.wait_for.is_some()
            || item.background.is_some()
            || request
                .payload
                .pointer(&format!("/commands/{index}/payload/args"))
                .is_some()
        {
            return Err(format!(
                "{uri}: a tool target accepts only named arguments and ordinary run options"
            ));
        }
        let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
        let db = orch
            .db
            .for_project(target.resource.project().ok_or("Tool has no project")?)
            .await;
        let (owner, row) = target.load_item(&db, Some(&agent.job_id)).await?;
        let tool: ToolDefinition = serde_json::from_value(row.definition)
            .map_err(|_| format!("{uri}: invalid stored tool definition"))?;
        let arguments = resolve_params(
            &uri,
            &tool.params,
            request
                .payload
                .pointer(&format!("/commands/{index}/payload/args_json")),
        )?;
        bytes += serde_json::to_vec(&arguments)
            .map_err(|error| error.to_string())?
            .len();
        if bytes > TOOL_BATCH_JSON_LIMIT {
            return Err(
                "Scoped tool arguments exceed 1 MiB across the batch; split the call".into(),
            );
        }
        if !explicit_executor && executor[index].1.is_none() {
            executor[index].1 = tool
                .defaults
                .executor
                .and_then(|selector| placed_default(&uri, selector, adjustments));
        }
        if !explicit_grants && grants[index].1.is_none() {
            grants[index].1 = tool.defaults.grants;
        }
        item.admission = item.admission.or(tool.defaults.admission);
        item.timeout = item.timeout.or(tool.defaults.timeout);
        item.pinned_metrics = item.pinned_metrics.take().or(tool.defaults.pinned_metrics);
        item.command = tool.command;
        item.code = tool.code;
        item.interpreter = tool.interpreter;
        item.description = Some(format!(
            "{} — {}",
            target.resource.label(&Default::default()),
            tool.description
        ));
        item.target = None;
        item.payload = None;
        item.scoped_tool = Some(ScopedToolSnapshot {
            owner,
            uri,
            arguments,
        });
    }
    for (_, labels) in &mut grants {
        if let Some(values) = labels {
            values.sort();
            values.dedup();
            if values.is_empty() {
                *labels = None;
            }
        }
    }
    if let Some(selected) = lift(executor, count, "executor")? {
        selected.validate()?;
        payload.executor = Some(selected);
    }
    if let Some(labels) = lift(grants, count, "grants")? {
        payload.grants = labels;
    }
    if payload
        .commands
        .iter()
        .any(|item| item.scoped_tool.is_some())
    {
        let encoded = serde_json::to_vec(payload).map_err(|_| "Cannot encode scoped tool batch")?;
        if encoded.len() > cairn_core::internal::runs::batches::ledger::SCOPED_PAYLOAD_CAP_BYTES {
            return Err(
                "Scoped tool snapshot exceeds the 2 MiB replay limit; split the call".into(),
            );
        }
        let mut probe = request.clone();
        probe.payload =
            serde_json::to_value(payload).map_err(|_| "Cannot encode scoped tool batch")?;
        if let Err(rejected) = cairn_core::internal::security::CheckedInvocation::from_model(&probe)
        {
            return Err(rejected.refusal());
        }
    }
    Ok(())
}

fn placed_default(
    uri: &str,
    selector: ExecutorSelector,
    adjustments: &mut Vec<Adjustment>,
) -> Option<ExecutorSelector> {
    if selector.name.is_none() {
        return Some(selector);
    }
    let mut placed = selector.clone();
    placed.name = None;
    let placed = (!placed.is_empty()).then_some(placed);
    adjustments.push(Adjustment::new(
        format!("{uri} defaults.executor"),
        serde_json::to_string(&selector).unwrap_or_default(),
        placed.as_ref().map_or_else(
            || "none".to_string(),
            |selector| serde_json::to_string(selector).unwrap_or_default(),
        ),
        "a scoped tool's default never pins a machine, so the run is placed across the fleet; patch the tool's defaults.executor to {os:\"...\"}, or pass executor:{name:\"...\"} on a call for host-specific work",
    ));
    placed
}

fn item_options<T: serde::de::DeserializeOwned>(
    payload: &serde_json::Value,
    count: usize,
    key: &str,
    batch_override: bool,
) -> Result<Vec<(usize, Option<T>)>, String> {
    (0..count)
        .map(|index| {
            let path = format!("/commands/{index}/{key}");
            let option = payload
                .pointer(&path)
                .filter(|_| !batch_override)
                .map(|value| {
                    serde_json::from_value(value.clone())
                        .map_err(|_| format!("commands[{index}].{key} is not a valid run option"))
                })
                .transpose()?;
            Ok((index, option))
        })
        .collect()
}

fn lift<T: PartialEq>(
    defaults: Vec<(usize, Option<T>)>,
    count: usize,
    key: &str,
) -> Result<Option<T>, String> {
    let Some((first, selected)) = defaults
        .iter()
        .find_map(|(index, value)| value.as_ref().map(|value| (*index, value)))
    else {
        return Ok(None);
    };
    let mut items = defaults.iter().peekable();
    for index in 0..count {
        let value = if items.peek().is_some_and(|(item, _)| *item == index) {
            items.next().and_then(|(_, value)| value.as_ref())
        } else {
            None
        };
        if value != Some(selected) {
            return Err(format!(
                "commands[{first}] and commands[{index}] have different {key} defaults; specify one batch-level {key} or split the call"
            ));
        }
    }
    Ok(defaults.into_iter().find_map(|(_, value)| value))
}

#[cfg(test)]
mod tests {
    use super::{lift, placed_default};
    use cairn_common::executor_protocol::ExecutorSelector;

    #[test]
    fn a_legacy_machine_default_is_dropped_with_an_adjustment() {
        let selector = |value: serde_json::Value| -> ExecutorSelector {
            serde_json::from_value(value).unwrap()
        };
        let mut adjustments = Vec::new();
        let platform = selector(serde_json::json!({"os": "linux"}));
        assert_eq!(
            placed_default("t", platform.clone(), &mut adjustments),
            Some(platform)
        );
        assert!(adjustments.is_empty());

        assert_eq!(
            placed_default(
                "t",
                selector(serde_json::json!({"name": "bbs"})),
                &mut adjustments
            ),
            None
        );
        assert_eq!(
            placed_default(
                "t",
                selector(serde_json::json!({"name": "bbs", "requiredToolchains": ["rust"]})),
                &mut adjustments
            ),
            Some(selector(
                serde_json::json!({"requiredToolchains": ["rust"]})
            ))
        );
        assert_eq!(adjustments.len(), 2);
        let line = adjustments[0].to_string();
        assert!(
            line.starts_with("Adjusted: `t defaults.executor` {\"name\":\"bbs\"} \u{2192} none (")
                && line.contains("placed across the fleet"),
            "{line}"
        );
    }

    #[test]
    fn scoped_tool_defaults_never_widen_an_item_without_matching_defaults() {
        let named = || vec!["local-share"];
        let error = lift(vec![(0, Some(named()))], 2, "grants").unwrap_err();
        assert!(error.contains("commands[0] and commands[1]"));
        assert!(!error.contains("local-share"));
        assert_eq!(
            lift(vec![(0, Some(named())), (1, Some(named()))], 2, "grants").unwrap(),
            Some(named())
        );
    }
}
