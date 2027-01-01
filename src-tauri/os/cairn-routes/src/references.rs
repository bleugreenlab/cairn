use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{
    ArgumentBinding, Bindable, RouteDefinition, RouteGraph, RouteNodeConfig, RouteSink,
};
use cairn_uri::{parse_uri, CairnResource};

pub async fn validate_references(
    orch: &Orchestrator,
    route: &RouteDefinition,
    response: &(impl Fn(&str) -> Result<Option<cairn_core::responses::ResponseDefinition>, String>
          + Sync),
    check_execution: &(impl Fn(&cairn_core::models::ExecutionSettings) -> Result<(), String> + Sync),
) -> Result<(), String> {
    let response_definition = response;
    let graph = RouteGraph::new(route)?;
    for node in graph.nodes() {
        match &node.config {
            RouteNodeConfig::Response { response, args } => {
                let definition = response_definition(response)?;
                let file = definition.ok_or_else(|| format!("Unknown response '{response}'"))?;
                let mut arguments = serde_json::Map::new();
                for (name, binding) in args {
                    let value = match binding {
                        ArgumentBinding::Value { value } => value.clone(),
                        _ => serde_json::Value::String(String::new()),
                    };
                    arguments.insert(name.clone(), value);
                }
                file.render(&serde_json::Value::Object(arguments))
                    .map_err(|error| {
                        format!("Invalid arguments for response '{response}': {error}")
                    })?;
            }
            RouteNodeConfig::Sink { sink } => {
                validate_sink_references(orch, sink, check_execution).await?
            }
            RouteNodeConfig::Trigger { .. } | RouteNodeConfig::Decision { .. } => {}
        }
    }
    Ok(())
}

async fn validate_sink_references(
    orch: &Orchestrator,
    sink: &RouteSink,
    check_execution: &(impl Fn(&cairn_core::models::ExecutionSettings) -> Result<(), String> + Sync),
) -> Result<(), String> {
    if let RouteSink::Issue(cairn_core::routes::IssueSink {
        execution: Some(settings),
        ..
    }) = sink
    {
        check_execution(settings).map_err(|error| format!("Issue sink execution: {error}"))?;
    }
    if let RouteSink::Message {
        target: Bindable::Fixed(target),
        ..
    } = sink
    {
        let (project, number) = match parse_uri(target) {
            Some(CairnResource::Project { project }) => (project, None),
            Some(CairnResource::Issue { project, number }) => (project, Some(number)),
            _ => {
                return Err(format!(
                    "message target must resolve to a project or issue: {target}"
                ))
            }
        };
        let db = orch.db.for_project(&project).await;
        let found = if let Some(number) = number {
            db.query_text(
                "SELECT i.id FROM issues i JOIN projects p ON p.id=i.project_id WHERE UPPER(p.key)=UPPER(?1) AND i.number=?2 LIMIT 1",
                (project.clone(), number),
            )
            .await
        } else {
            db.query_text(
                "SELECT id FROM projects WHERE UPPER(key)=UPPER(?1) LIMIT 1",
                (project.clone(),),
            )
            .await
        }
        .map_err(|error| error.to_string())?;
        if found.is_none() {
            return Err(match number {
                Some(number) => format!(
                    "Issue not found: {}-{number}",
                    cairn_uri::canonical_project(project)
                ),
                None => format!(
                    "Project not found: {}",
                    cairn_uri::canonical_project(project)
                ),
            });
        }
    }
    Ok(())
}
