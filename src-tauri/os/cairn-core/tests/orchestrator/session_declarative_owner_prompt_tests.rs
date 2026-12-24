use cairn_core::internal::orchestrator::session::{
    declarative_owner_base, declarative_owner_sections,
};
use cairn_domain::{
    default_branch_targets, ExecutionPresetFile, ExecutionSettings, ExecutionSnapshot,
    RecipeSnapshot, TriggerContext, TriggerType,
};
use serde_json::json;

#[test]
fn resumed_v1_lead_keeps_plan_and_team_guidance() {
    let snapshot: ExecutionSnapshot = serde_json::from_value(json!({
            "recipe": {
                "id": "lead", "name": "Lead", "trigger": "manual",
                "nodes": [
                    {"id": "trigger-1", "nodeType": "trigger", "name": "Trigger", "position": {"x": 0, "y": 0}},
                    {"id": "lead-1", "nodeType": "agent", "name": "Lead", "position": {"x": 1, "y": 0}},
                    {"id": "plan-1", "nodeType": "artifact", "name": "Plan", "position": {"x": 2, "y": 0},
                     "artifactConfig": {
                         "name": "plan", "confirmPolicy": "user",
                         "schema": {"type": "object", "required": ["content"], "properties": {"content": {"type": "string"}}}
                     }}
                ],
                "edges": [
                    {"id": "start", "edgeType": "control", "sourceNodeId": "trigger-1",
                     "sourceHandle": "control-out", "targetNodeId": "lead-1", "targetHandle": "control-in"},
                    {"id": "plan", "edgeType": "context", "sourceNodeId": "lead-1",
                     "sourceHandle": "context-self", "targetNodeId": "plan-1", "targetHandle": "context-in"}
                ]
            },
            "agents": {"lead": {"id": "lead", "name": "Lead", "description": "", "prompt": "Stock Lead body"}},
            "skills": {},
            "provenance": {
                "requested": {"preset": "lead"},
                "resolved": {
                    "path": "declarative", "allocator_version": "execution-contract-v1",
                    "deliver": "pr", "plan": true, "team": true, "review": true,
                    "models": ["lg"], "skills": [], "review_rounds": 6, "skills_pinned": [],
                    "source": {"deliver": "preset", "plan": "preset", "team": "preset",
                               "review": "preset", "models": "auto_policy", "skills": "auto_policy"}
                }
            },
            "neutralOwnerBody": "Stock Lead body",
            "triggerContext": {"projectId": "p", "triggerType": "manual"},
            "createdAt": 1
        }))
        .unwrap();
    let cairn_domain::ResolvedExecution::Declarative { settings, .. } =
        &snapshot.provenance.as_ref().unwrap().resolved
    else {
        panic!("expected a declarative v1 row");
    };
    let owner = snapshot.declarative_owner().unwrap();
    let base = declarative_owner_base(
        &snapshot.agents["lead"].prompt,
        snapshot.neutral_owner_body.as_deref(),
    );
    assert_ne!(base, snapshot.agents["lead"].prompt);
    let prompt = declarative_owner_sections(&snapshot, owner, settings);
    assert!(prompt
        .contains("## Plan\n\nWrite your implementation plan to `cairn:~/plan` (mode `create`)."));
    assert!(prompt.contains("Write it on its own: the call waits for confirmation."));
    assert!(prompt.contains("revise the plan with mode `patch` and wait again"));
    assert!(prompt.contains("Resume implementation in this same session after approval."));
    assert!(prompt.contains("`content` (string, required)"));
    assert!(prompt.contains("## Team\n\nExplore the work, delegate separable implementation to writable Build tasks, then review and integrate their results before handoff."));
}

#[test]
fn owner_instructions_match_compiled_delivery_and_workflow_flags() {
    let artifact = json!({
        "artifact": "memo",
        "confirm": false,
        "schema": {"type": "object", "properties": {"finding": {"type": "string"}}}
    });
    let root = tempfile::tempdir().unwrap();
    let roots = cairn_config::library::LibraryRoots::workspace(root.path());
    for id in ["plan", "team", "coordinate"] {
        let shipped = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../packs/core/addons")
            .join(format!("{id}.md"));
        let source = std::fs::read_to_string(shipped).unwrap();
        cairn_config::library::test_support::write_item(
            root.path(),
            cairn_config::library::LibraryKind::Addon,
            id,
            &source,
        );
    }
    for (delivery, pr, memo) in [
        (json!("none"), false, false),
        (json!("pr"), true, false),
        (artifact.clone(), false, true),
        (json!({"pr": true, "artifact": artifact}), true, true),
    ] {
        for enabled in [false, true] {
            let preset = ExecutionPresetFile {
                cairn_version: 1,
                name: "Owner fixture".into(),
                description: None,
                bundles: Vec::new(),
                system: false,
                branch_targets: default_branch_targets(),
                execution: serde_json::from_value(json!({
                    "deliver": delivery,
                    "addons": if enabled && pr { vec!["plan", "team", "coordinate"] }
                        else if enabled { vec!["plan", "team"] }
                        else { vec![] },
                    "review": if enabled { json!({"rounds": 2}) } else { json!(false) },
                }))
                .unwrap(),
            };
            let mut settings = ExecutionSettings::default()
                .resolve(&preset.execution)
                .unwrap();
            settings.addons_pinned = settings
                .addons
                .iter()
                .map(|id| cairn_config::addons::resolve_and_pin_addon(&roots, id).unwrap())
                .collect();
            let recipe = preset.compile(&settings, None).unwrap();
            let snapshot = ExecutionSnapshot::new(
                RecipeSnapshot {
                    id: recipe.id,
                    name: recipe.name,
                    description: recipe.description,
                    trigger: recipe.trigger,
                    nodes: recipe.nodes,
                    edges: recipe.edges,
                },
                Default::default(),
                Default::default(),
                TriggerContext {
                    issue_id: None,
                    project_id: "project".into(),
                    trigger_type: TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            );
            let trigger = snapshot
                .recipe
                .nodes
                .iter()
                .find(|node| node.node_type == cairn_domain::RecipeNodeType::Trigger)
                .unwrap();
            let owner = &snapshot
                .recipe
                .edges
                .iter()
                .find(|edge| {
                    edge.source_node_id == trigger.id && edge.source_handle == "control-out"
                })
                .unwrap()
                .target_node_id;
            let prompt = declarative_owner_sections(&snapshot, owner, &settings);
            assert_eq!(prompt.contains("cairn:~/create-pr"), pr);
            assert_eq!(prompt.contains("pull request"), pr);
            assert_eq!(prompt.contains("cairn:~/memo"), memo);
            assert_eq!(prompt.contains("`finding` (string, optional)"), memo);
            assert_eq!(prompt.contains("Complete both handoffs"), pr && memo);
            assert_eq!(prompt.contains("cairn:~/plan"), enabled);
            assert_eq!(prompt.contains("dispatching parallel"), enabled);
            assert_eq!(prompt.contains("up to 2 review rounds"), enabled);
            assert_eq!(prompt.contains("one worker for a cohesive"), enabled);
            assert_eq!(prompt.contains("cairn:~/board"), enabled && pr);
            assert_eq!(prompt.contains("`action_items`"), enabled && pr);
            for addon in &settings.addons_pinned {
                assert!(prompt.contains(addon.body.trim()));
            }
            assert!(!prompt.contains("artifact waits for user confirmation"));
        }
    }
}
