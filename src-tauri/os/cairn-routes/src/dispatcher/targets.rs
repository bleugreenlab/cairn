use std::collections::HashSet;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{ArgumentBinding, Bindable, RouteFact};
use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

use super::firing::SinkDrop;
use super::walk::Bindings;

pub const MAX_TARGETS_PER_SINK: usize = 8;

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum MessageTarget {
    Stream {
        project: String,
        number: Option<i32>,
    },
    Thread {
        project: String,
        home: cairn_uri::ThreadHome,
    },
}

#[doc(hidden)]
pub fn resolve_message_target(target: &str) -> Result<(MessageTarget, String), String> {
    match parse_uri(target) {
        Some(CairnResource::Project { project }) => {
            let canonical = cairn_uri::build_project_uri(&project);
            Ok((
                MessageTarget::Stream {
                    project,
                    number: None,
                },
                canonical,
            ))
        }
        Some(CairnResource::Issue { project, number }) => {
            let canonical = cairn_uri::build_issue_uri(&project, number);
            Ok((
                MessageTarget::Stream {
                    project,
                    number: Some(number),
                },
                canonical,
            ))
        }
        resource => {
            let Some((project, home)) = resource.as_ref().and_then(cairn_uri::thread_root) else {
                return Err(format!(
                    "message target must resolve to a project, issue, or thread: {target}"
                ));
            };
            let canonical = cairn_uri::build_thread_uri(&project, &home);
            Ok((MessageTarget::Thread { project, home }, canonical))
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum TargetPlan {
    Deliver {
        target: MessageTarget,
        canonical: String,
    },
    SinkDrop(SinkDrop),
}

fn describe_binding(binding: &ArgumentBinding) -> String {
    match binding {
        ArgumentBinding::Field { field } => format!("field '{field}'"),
        ArgumentBinding::Node { from } => format!("node '{from}'"),
        ArgumentBinding::Value { .. } => "the literal".to_string(),
    }
}

fn bound_addresses(
    bindings: &Bindings<'_>,
    binding: &ArgumentBinding,
) -> Result<Vec<String>, SinkDrop> {
    let unbound = |error: String| SinkDrop::new("unbound_target", None, error);
    let described = describe_binding(binding);
    let addresses = match bindings.value(binding) {
        Value::String(address) => vec![address],
        Value::Array(items) => items
            .into_iter()
            .map(|item| match item {
                Value::String(address) => Ok(address),
                other => Err(unbound(format!(
                    "{described} resolved to a list holding {other}, which is not an address"
                ))),
            })
            .collect::<Result<_, _>>()?,
        Value::Null => return Err(unbound(format!("{described} resolved to nothing"))),
        other => {
            return Err(unbound(format!(
                "{described} resolved to {other}, which is not an address"
            )))
        }
    };
    let mut seen = HashSet::new();
    let addresses: Vec<String> = addresses
        .into_iter()
        .map(|address| address.trim().to_string())
        .filter(|address| !address.is_empty() && seen.insert(address.clone()))
        .collect();
    if addresses.is_empty() {
        return Err(unbound(format!("{described} resolved to no address")));
    }
    Ok(addresses)
}

#[doc(hidden)]
pub fn message_targets(bindings: &Bindings<'_>, target: &Bindable<String>) -> Vec<TargetPlan> {
    let addresses = match target {
        Bindable::Fixed(target) => vec![target.clone()],
        Bindable::Bound(binding) => match bound_addresses(bindings, binding) {
            Ok(addresses) => addresses,
            Err(drop) => return vec![TargetPlan::SinkDrop(drop)],
        },
    };
    addresses
        .into_iter()
        .enumerate()
        .map(|(position, address)| {
            if position >= MAX_TARGETS_PER_SINK {
                return TargetPlan::SinkDrop(SinkDrop::new(
                    "fan_out_limit",
                    Some(address),
                    format!(
                        "a message sink delivers to at most {MAX_TARGETS_PER_SINK} addresses per firing"
                    ),
                ));
            }
            match resolve_message_target(&address) {
                Ok((target, canonical)) => TargetPlan::Deliver { target, canonical },
                Err(error) => TargetPlan::SinkDrop(SinkDrop::new("undeliverable", Some(address), error)),
            }
        })
        .collect()
}

pub(super) async fn message_targets_for_fact(
    orch: &Orchestrator,
    bindings: &Bindings<'_>,
    target: &Bindable<String>,
    fact: &RouteFact,
) -> Vec<TargetPlan> {
    let plans = message_targets(bindings, target);
    let registry = cairn_core::routes::FactRegistry::default();
    let Some(spec) = registry.source(&fact.source) else {
        return plans;
    };
    let actor = match crate::worker::actor_home_recipient(orch, spec, &fact.fields).await {
        Ok(Some(actor)) => actor,
        Ok(None) => return plans,
        Err(error) => {
            log::warn!("route message sink could not resolve the fact's actor: {error}");
            return plans;
        }
    };
    let mut checked = Vec::with_capacity(plans.len());
    for plan in plans {
        let TargetPlan::Deliver { canonical, .. } = &plan else {
            checked.push(plan);
            continue;
        };
        let is_actor = cairn_core::internal::orchestrator::wakes::home_recipient_for_uri(
            &orch.db.local,
            canonical,
        )
        .await
        .ok()
        .flatten()
        .is_some_and(|home| home == actor);
        checked.push(if is_actor {
            TargetPlan::SinkDrop(SinkDrop::new(
                "actor",
                Some(canonical.clone()),
                format!("{canonical} wrote this fact, and a route never delivers a fact to its own actor"),
            ))
        } else {
            plan
        });
    }
    checked
}
