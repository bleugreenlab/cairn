//! Reference checking for a route definition.
//!
//! `RouteDefinition::validate` answers whether a definition is well formed on
//! its own terms — a legal graph whose bindings resolve against what reaches
//! them. This answers the other half: whether the things it names actually
//! exist — the Response a response node invokes, the recipe an issue sink
//! starts, the project or issue a message sink addresses.
//!
//! Both authoring doors run it. A route saved from the settings canvas and a
//! route written through `cairn://` are the same object, so they are held to the
//! same standard; without this the editor would be the lenient door, saving
//! routes that fail only at fire time, when the operator is not watching.

use super::definition::Bindable;
use super::{ArgumentBinding, RouteDefinition, RouteGraph, RouteNodeConfig, RouteSink};
use crate::orchestrator::Orchestrator;
use cairn_uri::{parse_uri, CairnResource};

/// Validate references against `project_id`'s selected config source, or the
/// workspace alone for `None`.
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

/// Validate references with the caller's immutable library view. Project
/// authoring supplies branch definitions instead of the checkout projection.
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
                    // A field or an upstream node only has a value at fire time,
                    // and `validate` has already confirmed each one resolves;
                    // rendering here is about the Response's own required
                    // variables, so a placeholder stands in.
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
            // Every sink's references are checked: a route is only as valid as
            // its least-resolvable delivery.
            RouteNodeConfig::Sink { sink } => {
                validate_sink_references(orch, sink, recipe_exists).await?
            }
            // A decision names a model, which the decision diagnostics check
            // against the catalog, and option sources, which resolve per
            // firing; neither is a reference this check can settle.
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
        // A recipe is addressed by its file id, not its display name.
        if !recipe_exists(recipe)? {
            return Err(format!("Unknown recipe '{recipe}'"));
        }
    }
    // A bound target is only known per firing, and an undeliverable one is
    // journaled as dropped then; a literal one is checked now.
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
