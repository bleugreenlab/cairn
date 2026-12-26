use std::collections::{HashMap, HashSet, VecDeque};

use crate::db_records::{DbRecipeEdge, DbRecipeNode};
use crate::models::{RecipeEdge, RecipeNode};

pub fn recipe_node_to_db(node: &RecipeNode, recipe_id: &str) -> DbRecipeNode {
    let config = {
        let mut config_map = serde_json::Map::new();
        if let Some(ref agent_cfg) = node.agent_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(agent_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref action_cfg) = node.action_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(action_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref checkpoint_cfg) = node.checkpoint_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(checkpoint_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref condition_cfg) = node.condition_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(condition_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref decision_cfg) = node.decision_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(decision_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref context_cfg) = node.context_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(context_cfg) {
                config_map.extend(map);
            }
        }
        if let Some(ref artifact_cfg) = node.artifact_config {
            if let Ok(serde_json::Value::Object(map)) = serde_json::to_value(artifact_cfg) {
                config_map.extend(map);
            }
        }
        if config_map.is_empty() {
            None
        } else {
            Some(serde_json::Value::Object(config_map).to_string())
        }
    };

    DbRecipeNode {
        id: node.id.clone(),
        recipe_id: recipe_id.to_string(),
        node_type: node.node_type.to_string(),
        name: node.name.clone(),
        position_x: node.position.x,
        position_y: node.position.y,
        config,
        created_at: 0,
        updated_at: 0,
        parent_id: node.parent_id.clone(),
    }
}

pub fn recipe_edge_to_db(edge: &RecipeEdge, recipe_id: &str) -> DbRecipeEdge {
    DbRecipeEdge {
        id: edge.id.clone(),
        recipe_id: recipe_id.to_string(),
        source_node_id: edge.source_node_id.clone(),
        target_node_id: edge.target_node_id.clone(),
        source_handle: edge.source_handle.clone(),
        target_handle: edge.target_handle.clone(),
        edge_type: edge.edge_type.to_string(),
        created_at: 0,
    }
}

pub fn find_reachable_nodes(
    nodes: &[DbRecipeNode],
    edges: &[DbRecipeEdge],
) -> Result<Vec<String>, &'static str> {
    let triggers = nodes
        .iter()
        .filter(|node| node.node_type == "trigger")
        .map(|node| node.id.as_str());
    let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::new();
    for edge in edges.iter().filter(|edge| edge.edge_type == "control") {
        adjacency
            .entry(&edge.source_node_id)
            .or_default()
            .push(&edge.target_node_id);
    }

    let mut reachable = Vec::new();
    let mut visited = HashSet::new();
    let mut queue: VecDeque<_> = triggers.collect();
    while let Some(node_id) = queue.pop_front() {
        if visited.insert(node_id) {
            reachable.push(node_id);
            if let Some(neighbors) = adjacency.get(node_id) {
                queue.extend(neighbors);
            }
        }
    }

    let mut indegree: HashMap<_, usize> = reachable.iter().map(|&node_id| (node_id, 0)).collect();
    for node_id in &reachable {
        if let Some(neighbors) = adjacency.get(node_id) {
            for neighbor in neighbors {
                *indegree.get_mut(neighbor).unwrap() += 1;
            }
        }
    }

    queue.extend(
        reachable
            .iter()
            .copied()
            .filter(|node_id| indegree[node_id] == 0),
    );
    let mut ordered = Vec::with_capacity(reachable.len());
    while let Some(node_id) = queue.pop_front() {
        ordered.push(node_id.to_owned());
        if let Some(neighbors) = adjacency.get(node_id) {
            for neighbor in neighbors {
                let remaining = indegree.get_mut(neighbor).unwrap();
                *remaining -= 1;
                if *remaining == 0 {
                    queue.push_back(neighbor);
                }
            }
        }
    }

    if ordered.len() != reachable.len() {
        return Err("Reachable workflow control edges contain a cycle");
    }
    Ok(ordered)
}
