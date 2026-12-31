pub fn shipping_execution_snapshot_json(issue_id: &str, project_id: &str) -> String {
    use cairn_core::models::{
        AgentNodeConfig, ConfirmPolicy, ExecutionSnapshot, NodePosition, RecipeNode,
        RecipeNodeType, RecipeSnapshot, RecipeTrigger, SchemaConfig, TriggerContext, TriggerType,
    };
    let node = |id: &str, name: &str, node_type, agent_config| RecipeNode {
        id: id.to_string(),
        node_type,
        name: name.to_string(),
        position: NodePosition { x: 0.0, y: 0.0 },
        parent_id: None,
        trigger_config: None,
        agent_config,
        action_config: None,
        checkpoint_config: None,
        artifact_config: None,
        condition_config: None,
        decision_config: None,
        context_config: None,
    };
    let builder = node(
        "builder",
        "Builder",
        RecipeNodeType::Agent,
        Some(AgentNodeConfig {
            rounds: None,
            models: None,
            constraints: Default::default(),
            agent_config_id: Some("builder".to_string()),
            output_schema: Some(SchemaConfig {
                name: "create-pr".to_string(),
                schema: None,
                confirm_policy: ConfirmPolicy::Auto,
                tool_name: None,
                description: None,
            }),
            git_config: None,
        }),
    );
    let pr = node("pr", "PR", RecipeNodeType::Pr, None);
    serde_json::to_string(&ExecutionSnapshot {
        continuity: Default::default(),
        contribution: None,
        cut: None,
        adopted_branch: None,
        provenance: None,
        neutral_owner_body: None,
        pinned_skill_packages: Default::default(),
        launch_adjustments: Vec::new(),
        task_skills: Default::default(),
        branch_target: Default::default(),
        recipe: RecipeSnapshot {
            id: "recipe".to_string(),
            name: "Recipe".to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            nodes: vec![builder, pr],
            edges: vec![],
        },
        agents: std::collections::HashMap::new(),
        skills: std::collections::HashMap::new(),
        trigger_context: TriggerContext {
            issue_id: Some(issue_id.to_string()),
            project_id: project_id.to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
        inline_delegated_packets: vec![],
        created_at: 1,
    })
    .unwrap()
}

pub fn test_surface_ports() -> cairn_core::internal::SurfacePorts {
    cairn_core::internal::SurfacePorts {
        resources: std::sync::Arc::new(crate::ResourcesHost),
        callbacks: std::sync::Arc::new(cairn_mcp::CallbackHost),
        inference: std::sync::Arc::new(cairn_inference_host::InferenceHost),
        pr: std::sync::Arc::new(cairn_pr::PrHost),
        publications: std::sync::Arc::new(cairn_publications::PublicationsHost),
        search: std::sync::Arc::new(cairn_search::SearchHost),
        upstream: std::sync::Arc::new(cairn_upstream::UpstreamHost),
    }
}

pub fn test_orchestrator(
    db: cairn_core_base::storage::LocalDb,
) -> cairn_core::internal::orchestrator::Orchestrator {
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(db_state, services, config_dir, test_surface_ports()).build()
}

pub async fn bare_orchestrator() -> cairn_core::internal::orchestrator::Orchestrator {
    cairn_core::internal::orchestrator::models::testing::bare_orchestrator_on(
        std::sync::Arc::new(cairn_models::subscription::Unsubscribed),
        test_surface_ports(),
    )
    .await
}

pub async fn seeded_orchestrator() -> cairn_core::internal::orchestrator::Orchestrator {
    seeded_orchestrator_with(std::sync::Arc::new(
        cairn_models::subscription::Unsubscribed,
    ))
    .await
}

pub async fn seeded_orchestrator_with(
    subscriptions: std::sync::Arc<dyn cairn_models::subscription::Subscriptions>,
) -> cairn_core::internal::orchestrator::Orchestrator {
    cairn_core::internal::orchestrator::models::testing::seeded_orchestrator_on(
        subscriptions,
        test_surface_ports(),
    )
    .await
}
