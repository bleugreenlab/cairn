use super::definition::Bindable;
use super::{ArgumentBinding, RouteDefinition, RouteGraph, RouteNodeConfig, RouteSink};
use crate::orchestrator::Orchestrator;
use cairn_uri::{parse_uri, CairnResource};

pub async fn validate_references(
    orch: &Orchestrator,
    route: &RouteDefinition,
    project_id: Option<&str>,
) -> Result<(), String> {
    let roots = orch.library_roots_async(project_id).await?;
    validate_references_with(
        orch,
        route,
        &|reference| {
            crate::config::responses::get_response(&roots, reference)
                .map(|file| file.map(|file| file.definition))
        },
        &|reference| {
            crate::config::recipes::get_recipe(&roots, reference).map(|file| file.is_some())
        },
    )
    .await
}

pub async fn validate_references_with(
    orch: &Orchestrator,
    route: &RouteDefinition,
    response: &(impl Fn(&str) -> Result<Option<crate::responses::ResponseDefinition>, String> + Sync),
    recipe_exists: &(impl Fn(&str) -> Result<bool, String> + Sync),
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
                validate_sink_references(orch, sink, recipe_exists).await?
            }
            RouteNodeConfig::Trigger { .. } | RouteNodeConfig::Decision { .. } => {}
        }
    }
    Ok(())
}

async fn validate_sink_references(
    orch: &Orchestrator,
    sink: &RouteSink,
    recipe_exists: &(impl Fn(&str) -> Result<bool, String> + Sync),
) -> Result<(), String> {
    if let RouteSink::Issue {
        recipe: Some(recipe),
        ..
    } = sink
    {
        if !recipe_exists(recipe)? {
            return Err(format!("Unknown recipe '{recipe}'"));
        }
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
