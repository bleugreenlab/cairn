//! Fixtures cairn-resources' tests share: orchestrators answering through this
//! crate's host, and rows only the resource surface reads.

/// The frozen snapshot of a shipping recipe — a Builder agent node that writes
/// `create-pr`, then the PR node — as an issue execution carries it.
///
/// Every production insert into `executions` freezes a snapshot, and the
/// advancement recompute and downstream-input resolution load it, so a fixture
/// execution without one is a row the product cannot reach. The PR node keeps
/// the topology derivation reading the builder as shipping work rather than a
/// standing (long-running) node.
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

/// All real surfaces used by resource tests, including fixtures called from
/// other test binaries.
pub fn test_surface_ports() -> cairn_core::internal::SurfacePorts {
    cairn_core::internal::SurfacePorts {
        resources: std::sync::Arc::new(crate::ResourcesHost),
        callbacks: std::sync::Arc::new(cairn_mcp::CallbackHost),
        pr: std::sync::Arc::new(cairn_pr::PrHost),
    }
}

/// An orchestrator over one migrated test database, for tests of readers that
/// append a references block.
pub fn test_orchestrator(
    db: cairn_core::internal::storage::LocalDb,
) -> cairn_core::internal::orchestrator::Orchestrator {
    use cairn_core::internal::db::DbState;
    use cairn_core::internal::orchestrator::OrchestratorBuilder;
    use cairn_core::internal::services::testing::TestServicesBuilder;
    use cairn_core::internal::storage::SearchIndex;
    use std::sync::Arc;
    let root = tempfile::tempdir().unwrap().keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(db_state, services, config_dir, test_surface_ports()).build()
}

/// The models fixtures' orchestrators, answering resources through this crate's
/// host rather than core's tripwire.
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
