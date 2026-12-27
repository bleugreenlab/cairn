use cairn_workflow_types::{TurnState, PUBLISH_HANDLE};
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeView<'a> {
    pub source: &'a str,
    pub target: &'a str,
    pub edge_type: &'a str,
    pub source_handle: &'a str,
    pub target_handle: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeView<'a> {
    pub kind: &'a str,
    pub config: Option<&'a str>,
}

impl NodeView<'_> {
    pub fn artifact_name(&self) -> Option<String> {
        config_str(self.config, &["name"])
    }

    pub fn publication_input(&self) -> Option<String> {
        config_str(self.config, &["inputSchema", "name"])
    }
}

fn config_str(config: Option<&str>, path: &[&str]) -> Option<String> {
    let config: serde_json::Value = serde_json::from_str(config?).ok()?;
    let mut value = &config;
    for key in path {
        value = value.get(*key)?;
    }
    value.as_str().map(str::to_owned)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Requirement<'a> {
    ActionComplete { source: &'a str },
    ConditionRouted { source: &'a str, port: &'a str },
    PublicationConfirmed { source: &'a str, input: String },
    ArtifactSubmitted { producer: &'a str, name: String },
    PrPortFired { source: &'a str, port: &'a str },
    JobComplete { source: &'a str },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readiness<'a> {
    Ready,
    NotReady,
    Requires(Vec<Requirement<'a>>),
}

pub fn node_requirements<'a>(
    node_id: &str,
    edges: &[EdgeView<'a>],
    node: impl Fn(&str) -> Option<NodeView<'a>>,
) -> Readiness<'a> {
    let incoming: Vec<&EdgeView<'a>> = edges
        .iter()
        .filter(|edge| edge.target == node_id && edge.edge_type == "control")
        .collect();
    if incoming.is_empty() {
        let triggered = edges
            .iter()
            .filter(|edge| edge.target == node_id)
            .any(|edge| node(edge.source).is_some_and(|source| source.kind == "trigger"));
        return if triggered {
            Readiness::Ready
        } else {
            Readiness::NotReady
        };
    }

    let mut requirements = Vec::new();
    for edge in incoming {
        if edge.target_handle == "continue" {
            continue;
        }
        let source = node(edge.source);
        let requirement = match source.map(|source| source.kind) {
            Some("trigger") => continue,
            Some("action") => Requirement::ActionComplete {
                source: edge.source,
            },
            Some("condition" | "decision") => Requirement::ConditionRouted {
                source: edge.source,
                port: edge.source_handle,
            },
            Some("agent") if edge.source_handle == PUBLISH_HANDLE => {
                let Some(input) = node(edge.target).and_then(|target| target.publication_input())
                else {
                    return Readiness::NotReady;
                };
                Requirement::PublicationConfirmed {
                    source: edge.source,
                    input,
                }
            }
            Some("artifact") if edge.source_handle == "submitted" => {
                let Some(name) = source.and_then(|source| source.artifact_name()) else {
                    return Readiness::NotReady;
                };
                let Some(producer) = edges.iter().find(|producer| {
                    producer.target == edge.source
                        && producer.edge_type == "context"
                        && producer.source_handle == "context-out"
                }) else {
                    return Readiness::NotReady;
                };
                Requirement::ArtifactSubmitted {
                    producer: producer.source,
                    name,
                }
            }
            Some("pr") => Requirement::PrPortFired {
                source: edge.source,
                port: edge.source_handle,
            },
            _ => Requirement::JobComplete {
                source: edge.source,
            },
        };
        requirements.push(requirement);
    }
    if requirements.is_empty() {
        Readiness::Ready
    } else {
        Readiness::Requires(requirements)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct DependencyFacts<'a> {
    pub work_stopped: bool,
    pub completed_work_failed: bool,
    pub work_state: Option<TurnState>,
    pub run_status: Option<&'a str>,
    pub run_stopped: bool,
    pub work_live: bool,
    pub job_complete: bool,
    pub job_failed_projected: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dependency {
    Protected,
    Failed { unprojected: bool },
    Neutral,
}

pub fn classify_dependency(facts: &DependencyFacts) -> Dependency {
    let own_failure = !facts.work_stopped
        && (facts.completed_work_failed
            || facts.work_state == Some(TurnState::Failed)
            || (facts.work_state.is_none()
                && !facts.run_stopped
                && matches!(facts.run_status, Some("failed" | "crashed"))));
    if facts.work_stopped
        || matches!(
            facts.work_state,
            Some(TurnState::Interrupted | TurnState::Cancelled)
        )
        || facts.work_live
        || (!own_failure && (facts.job_complete || facts.work_state == Some(TurnState::Complete)))
    {
        Dependency::Protected
    } else if own_failure {
        Dependency::Failed {
            unprojected: !facts.job_failed_projected,
        }
    } else {
        Dependency::Neutral
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub index: usize,
    pub failed_source: bool,
}

pub fn never_fails(kind: &str) -> bool {
    kind == "trigger"
}

fn propagates_failure(edge: &EdgeView<'_>) -> bool {
    edge.edge_type == "control" && edge.target_handle != "continue"
}

pub fn can_inherit_failure<'a>(
    target: &str,
    edges: &[EdgeView<'a>],
    node: impl Fn(&str) -> Option<NodeView<'a>>,
) -> bool {
    edges.iter().any(|edge| {
        edge.target == target
            && propagates_failure(edge)
            && node(edge.source).is_some_and(|source| !never_fails(source.kind))
    })
}

pub fn propagation_candidates<'a>(
    edges: &[EdgeView<'a>],
    failed: &HashSet<String>,
    protected: &HashSet<String>,
    node: impl Fn(&str) -> Option<NodeView<'a>>,
) -> Vec<Candidate> {
    edges
        .iter()
        .enumerate()
        .filter(|(_, edge)| propagates_failure(edge) && !protected.contains(edge.target))
        .map(|(index, edge)| Candidate {
            index,
            failed_source: failed.contains(edge.source)
                && !protected.contains(edge.source)
                && !matches!(
                    node(edge.source).map(|source| source.kind),
                    Some("action" | "pr" | "condition" | "decision" | "trigger")
                ),
        })
        .collect()
}

pub fn impossible_nodes<'a>(
    mut failed: HashSet<String>,
    protected: &HashSet<String>,
    edges: &[EdgeView<'a>],
    node: impl Fn(&str) -> Option<NodeView<'a>>,
    blocked: &HashSet<usize>,
) -> (HashSet<String>, HashSet<String>) {
    let mut outgoing: HashMap<&str, Vec<&str>> = HashMap::new();
    for (index, edge) in edges.iter().enumerate() {
        if blocked.contains(&index) {
            outgoing.entry(edge.source).or_default().push(edge.target);
        }
    }
    failed.retain(|id| !protected.contains(id) && node(id).is_some());
    let mut queue: VecDeque<String> = failed.iter().cloned().collect();
    let mut visited = failed.clone();
    let mut impossible = HashSet::new();
    while let Some(source) = queue.pop_front() {
        if let Some(targets) = outgoing.get(source.as_str()) {
            for target in targets {
                if node(target).is_none() {
                    continue;
                }
                if !failed.contains(*target) {
                    impossible.insert(target.to_string());
                }
                if visited.insert(target.to_string()) {
                    queue.push_back(target.to_string());
                }
            }
        }
    }
    (impossible, failed)
}
