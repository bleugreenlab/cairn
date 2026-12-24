use super::*;
use crate::{EffectiveExecutionSettings, ExecutionDelivery, StandardDelivery, StructuredDelivery};
use serde_json::{json, Value};

#[derive(Clone, Copy)]
pub enum SystemWorker {
    InferenceProfiler,
}

impl SystemWorker {
    pub const ALL: [Self; 1] = [Self::InferenceProfiler];

    pub fn agent_id(self) -> &'static str {
        match self {
            Self::InferenceProfiler => "inference-profiler",
        }
    }
}

impl ExecutionPresetFile {
    pub fn compile(
        &self,
        settings: &EffectiveExecutionSettings,
        system: Option<SystemWorker>,
    ) -> Result<Recipe, String> {
        self.compile_graph(settings, system, false)
    }

    pub fn compile_projection(
        &self,
        settings: &EffectiveExecutionSettings,
        system: Option<SystemWorker>,
    ) -> Result<Recipe, String> {
        self.compile_graph(settings, system, true)
    }

    fn compile_graph(
        &self,
        settings: &EffectiveExecutionSettings,
        system: Option<SystemWorker>,
        stable_graph_ids: bool,
    ) -> Result<Recipe, String> {
        if self.system != system.is_some() {
            return Err("A system preset requires a trusted worker binding".into());
        }
        let (owner, owner_name, worker) = match system {
            Some(worker @ SystemWorker::InferenceProfiler) => {
                ("profiler-1", "Profiler", worker.agent_id())
            }
            None => ("builder-1", "Builder", settings.agent.as_str()),
        };
        let mut file = RecipeFile {
            cairn_version: self.cairn_version,
            name: self.name.clone(),
            description: self.description.clone(),
            bundles: self.bundles.clone(),
            trigger: RecipeTrigger::Manual,
            system: self.system,
            branch_targets: self.branch_targets.clone(),
            context: None,
            nodes: Vec::new(),
            edges: Vec::new(),
        };
        file.push_node(
            "trigger-1",
            "Trigger",
            RecipeNodeType::Trigger,
            NodeFileConfig {
                trigger_type: Some(RecipeTrigger::Manual),
                scope: Some(TriggerScope::Issue),
                ..Default::default()
            },
        );
        file.push_node(
            owner,
            owner_name,
            RecipeNodeType::Agent,
            NodeFileConfig {
                agent: Some(worker.into()),
                models: (!settings.models.is_empty()).then(|| settings.models.clone()),
                ..Default::default()
            },
        );
        file.connect(
            "trigger-1",
            "control-out",
            owner,
            "control-in",
            RecipeEdgeType::Control,
        );
        file.connect(
            "trigger-1",
            "context-out",
            owner,
            "context-in",
            RecipeEdgeType::Context,
        );

        let mut checkpoints = std::collections::BTreeSet::new();
        let delivery_name = match &settings.deliver {
            ExecutionDelivery::Standard(StandardDelivery::Report) => Some("report"),
            ExecutionDelivery::Structured(delivery) => Some(delivery.artifact.as_str()),
            ExecutionDelivery::Dual(delivery) => Some(delivery.artifact.artifact.as_str()),
            _ => None,
        };
        for artifact in settings
            .addons_pinned
            .iter()
            .filter_map(|addon| addon.frontmatter.artifact.as_ref())
        {
            let name = artifact.name.as_str();
            if matches!(name, "create-pr" | "verdict" | "review-verdict")
                || delivery_name == Some(name)
                || !checkpoints.insert(name)
            {
                return Err(format!(
                    "Addon artifact '{name}' conflicts with another execution artifact"
                ));
            }
            let node_id = format!("checkpoint-{name}");
            file.push_artifact(
                &node_id,
                name,
                name,
                Some(artifact.schema.clone()),
                artifact.confirm_policy,
            );
            file.connect(
                owner,
                "context-self",
                &node_id,
                "context-in",
                RecipeEdgeType::Context,
            );
        }

        let (publish, artifact) = match &settings.deliver {
            ExecutionDelivery::Standard(StandardDelivery::Pr) => (true, None),
            ExecutionDelivery::Standard(StandardDelivery::None) => (false, None),
            ExecutionDelivery::Standard(StandardDelivery::Report) => (
                false,
                Some(StructuredDelivery {
                    artifact: "report".into(),
                    schema: Some(title_body_schema()),
                    confirm: Some(true),
                }),
            ),
            ExecutionDelivery::Structured(artifact) => (false, Some(artifact.clone())),
            ExecutionDelivery::Dual(dual) => (true, Some(dual.artifact.clone())),
        };
        if publish {
            file.push_node(
                "pr-1",
                "PR",
                RecipeNodeType::Pr,
                NodeFileConfig {
                    action_params: Some(json!({})),
                    input_schema: Some(SchemaConfig {
                        name: "create-pr".into(),
                        schema: Some(title_body_schema()),
                        confirm_policy: ConfirmPolicy::Auto,
                        tool_name: None,
                        description: None,
                    }),
                    ..Default::default()
                },
            );
            file.connect(
                owner,
                "publish",
                "pr-1",
                "control-in",
                RecipeEdgeType::Control,
            );
        }

        let artifact_id = artifact.map(|artifact| {
            let (id, label) = match system {
                Some(SystemWorker::InferenceProfiler) => ("profile-1", "Profile"),
                _ if artifact.artifact == "report" => ("report-1", "Report"),
                _ => ("delivery-1", "Delivery"),
            };
            file.push_artifact(
                id,
                label,
                &artifact.artifact,
                Some(artifact.schema.unwrap_or_else(|| json!({"type": "object"}))),
                if artifact.confirm.unwrap_or(true) {
                    ConfirmPolicy::User
                } else {
                    ConfirmPolicy::Auto
                },
            );
            file.connect(
                owner,
                "context-out",
                id,
                "context-in",
                RecipeEdgeType::Context,
            );
            if !publish && !matches!(system, Some(SystemWorker::InferenceProfiler)) {
                file.connect(
                    owner,
                    "control-out",
                    id,
                    "control-in",
                    RecipeEdgeType::Control,
                );
            }
            id
        });

        if publish {
            file.connect(
                owner,
                "context-out",
                "pr-1",
                "context-in",
                RecipeEdgeType::Context,
            );
        }

        if settings.review {
            file.push_node(
                "review-1",
                "Review",
                RecipeNodeType::Agent,
                NodeFileConfig {
                    agent: Some("review".into()),
                    branch_mode: Some(BranchMode::Inherit),
                    rounds: Some(settings.review_rounds),
                    constraints: Some(NodeConstraints {
                        same_band_as: Some(owner.into()),
                        different_maker_from: Some(owner.into()),
                    }),
                    ..Default::default()
                },
            );
            if publish {
                file.connect(
                    "pr-1",
                    "open",
                    "review-1",
                    "control-in",
                    RecipeEdgeType::Control,
                );
            } else if artifact_id.is_none() {
                file.connect(
                    owner,
                    "control-out",
                    "review-1",
                    "control-in",
                    RecipeEdgeType::Control,
                );
            }
            for checkpoint in checkpoints {
                file.connect(
                    &format!("checkpoint-{checkpoint}"),
                    "context-out",
                    "review-1",
                    "context-ref",
                    RecipeEdgeType::Context,
                );
            }
            if let Some(id) = artifact_id {
                file.connect(
                    id,
                    "submitted",
                    "review-1",
                    "control-in",
                    RecipeEdgeType::Control,
                );
                file.connect(
                    id,
                    "context-out",
                    "review-1",
                    "context-in",
                    RecipeEdgeType::Context,
                );
            }
            file.push_artifact(
                "verdict-1",
                "Verdict",
                "verdict",
                Some(json!("review-verdict")),
                ConfirmPolicy::Auto,
            );
            file.connect(
                "review-1",
                "context-out",
                "verdict-1",
                "context-in",
                RecipeEdgeType::Context,
            );
        }

        let validation = file.validate();
        if !validation.valid {
            return Err(format!(
                "Invalid compiled recipe: {}",
                validation.errors.join(", ")
            ));
        }
        Ok(file.into_recipe_with_graph_ids(None, None, stable_graph_ids))
    }
}

fn title_body_schema() -> Value {
    json!({
        "type": "object",
        "required": ["title", "body"],
        "properties": {"title": {"type": "string"}, "body": {"type": "string"}}
    })
}

impl RecipeFile {
    fn push_node(
        &mut self,
        id: &str,
        name: &str,
        node_type: RecipeNodeType,
        config: NodeFileConfig,
    ) {
        self.nodes.push(RecipeFileNode {
            id: id.into(),
            name: name.into(),
            node_type,
            position: format!("60@{}", 50 + self.nodes.len() * 170),
            parent_id: None,
            config: Some(config),
        });
    }

    fn push_artifact(
        &mut self,
        id: &str,
        label: &str,
        name: &str,
        schema: Option<Value>,
        confirm_policy: ConfirmPolicy,
    ) {
        self.push_node(
            id,
            label,
            RecipeNodeType::Artifact,
            NodeFileConfig {
                artifact_type: Some(name.into()),
                schema,
                confirm_policy: Some(confirm_policy),
                ..Default::default()
            },
        );
    }

    fn connect(&mut self, from: &str, out: &str, to: &str, input: &str, edge_type: RecipeEdgeType) {
        self.edges.push(RecipeFileEdge {
            id: None,
            from: format!("{from}@{out}"),
            to: format!("{to}@{input}"),
            edge_type,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExecutionSettings;

    #[test]
    fn named_presets_compile_with_their_declared_roles() {
        for (yaml, binding, owner) in [
            (
                include_str!("../../../../packs/core/recipes/build.yaml"),
                None,
                "agent",
            ),
            (
                include_str!("../../../../packs/core/recipes/chore.yaml"),
                None,
                "agent",
            ),
            (
                include_str!("../../../../packs/core/recipes/report.yaml"),
                None,
                "agent",
            ),
            (
                include_str!("../../../../packs/core/recipes/coordinator.yaml"),
                None,
                "agent",
            ),
            (
                include_str!("../../../../packs/core/recipes/setup.yaml"),
                None,
                "agent",
            ),
            (
                "cairnVersion: 1\nname: Lead\nexecution: {team: true, plan: true, review: true}",
                None,
                "agent",
            ),
            (
                include_str!("../../../../packs/core/recipes/inference-generate.yaml"),
                Some(SystemWorker::InferenceProfiler),
                "inference-profiler",
            ),
            (
                include_str!("../../tests/fixtures/autoresearch.yaml"),
                None,
                "agent",
            ),
        ] {
            let RecipeDefinition::Preset(preset) = RecipeDefinition::parse(yaml).unwrap() else {
                panic!("expected a declarative preset");
            };
            let effective = ExecutionSettings::default()
                .resolve(&preset.execution)
                .unwrap();
            let recipe = preset.compile(&effective, binding).unwrap();
            assert_eq!(recipe.is_system, binding.is_some());
            let agents: Vec<_> = recipe
                .nodes
                .iter()
                .filter_map(|node| node.agent_config.as_ref()?.agent_config_id.as_deref())
                .collect();
            assert_eq!(
                agents,
                if effective.review {
                    vec![owner, "review"]
                } else {
                    vec![owner]
                }
            );
        }
    }

    #[test]
    fn delivery_variants_compile_with_one_owner_and_independent_review() {
        for delivery in [
            json!("pr"),
            json!("report"),
            json!("none"),
            json!({"artifact": "memo", "schema": {"type": "object"}}),
            json!({"pr": true, "artifact": {"artifact": "memo"}}),
        ] {
            let preset = ExecutionPresetFile {
                cairn_version: CURRENT_CAIRN_VERSION,
                name: "Example".into(),
                description: None,
                bundles: vec![],
                system: false,
                branch_targets: default_branch_targets(),
                execution: serde_json::from_value(json!({
                    "deliver": delivery,
                    "review": {"rounds": 1},
                    "plan": true,
                    "models": ["lg"],
                }))
                .unwrap(),
            };
            let mut effective = ExecutionSettings::default()
                .resolve(&preset.execution)
                .unwrap();
            effective.addons_pinned.push(crate::PinnedAddon {
                id: "plan".into(),
                address: "cairn://addons/plan".into(),
                revision: "fixture".into(),
                body: "Plan".into(),
                frontmatter: crate::AddonFrontmatter {
                    artifact: Some(crate::AddonArtifact {
                        name: "plan".into(),
                        schema: json!({"type": "object"}),
                        confirm_policy: ConfirmPolicy::User,
                    }),
                    ..Default::default()
                },
            });
            let recipe = preset.compile(&effective, None).unwrap();
            let owner = recipe
                .nodes
                .iter()
                .find(|node| node.name == "Builder")
                .unwrap();
            let owner_config = owner.agent_config.as_ref().unwrap();
            assert_eq!(owner_config.agent_config_id.as_deref(), Some("agent"));
            assert_eq!(
                owner_config.models,
                Some(vec![AllotmentEntry::Pool("lg".into())])
            );
            let reviewer = recipe
                .nodes
                .iter()
                .find(|node| node.name == "Review")
                .unwrap();
            let review = reviewer.agent_config.as_ref().unwrap();
            assert_eq!(review.rounds, Some(1));
            assert_eq!(
                review.constraints.same_band_as.as_deref(),
                Some(owner.id.as_str())
            );
            assert_eq!(
                review.constraints.different_maker_from.as_deref(),
                Some(owner.id.as_str())
            );
            assert_eq!(
                recipe
                    .nodes
                    .iter()
                    .filter(|node| node.node_type == RecipeNodeType::Agent)
                    .count(),
                2
            );
            assert!(recipe.edges.iter().any(
                |edge| edge.source_node_id == owner.id && edge.source_handle == "context-self"
            ));
        }
    }
}
