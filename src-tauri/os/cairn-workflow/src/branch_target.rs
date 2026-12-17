//! Resolve an execution's branch target into recipe topology, once, at launch.
//!
//! The branch target is one property of the execution — where its work lands —
//! and every downstream derivation reads the snapshot, not the recipe file. So
//! the whole difference between "mint a branch and ship a PR" and "work on the
//! base branch" is a transform over the snapshot graph: agent nodes lose their
//! branch, and terminal PR nodes are pruned. The standing-node behaviour then
//! falls out of the existing topology derivation (`is_long_running_node`) with
//! no special-casing anywhere else.

use std::collections::{HashMap, HashSet};

use crate::models::{
    AgentGitConfig, AgentNodeConfig, BranchMode, BranchTarget, ExecutionSnapshot, RecipeNode,
    RecipeNodeType,
};

/// The target an execution takes when its launch named none: the recipe's FIRST
/// declared target.
///
/// `branchTargets` is ordered by intent — a recipe's first entry is the posture
/// it is written for — so a recipe that declares only `base` (a thread, which
/// owns no branch and ships no PR) is launchable through every path that omits
/// the target: the scheduler, an `executions` append with no `branch` key, a
/// trigger. Reading the default off the recipe rather than off the global
/// [`BranchTarget::default`] changes nothing for the recipes that keep the
/// implicit `[new]`, which is every recipe whose file omits `branchTargets`.
fn default_target(declared: &[BranchTarget]) -> BranchTarget {
    declared.first().cloned().unwrap_or_default()
}

/// Transform `snapshot` in place for `requested`, which must be one the recipe
/// declares (`branchTargets` in the recipe file). `None` — a launch that named no
/// target — resolves to [`default_target`] here rather than at the call site, so
/// no launch path can answer "which target" differently from any other.
///
/// `New` is the identity: agent nodes keep their authored branch mode and the
/// terminal PR node ships the branch they mint. `Base` rewrites every agent node
/// to [`BranchMode::None`] and drops every `pr` node together with its edges —
/// legal only because a recipe may declare `base` only when each of its PR nodes
/// is control-terminal (enforced by `RecipeFile::validate`).
pub fn apply_branch_target(
    snapshot: &mut ExecutionSnapshot,
    requested: Option<BranchTarget>,
    declared: &[BranchTarget],
) -> Result<(), String> {
    let target = requested.unwrap_or_else(|| default_target(declared));
    if !declared.contains(&target) {
        let supported = declared
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!(
            "Recipe '{}' does not support branch target '{target}' (supported: {supported})",
            snapshot.recipe.name
        ));
    }

    transform_for_target(
        &mut snapshot.recipe.nodes,
        &mut snapshot.recipe.edges,
        target,
    );
    snapshot.branch_target = target;
    Ok(())
}

/// The graph rewrite itself, over bare nodes and edges so the same transform
/// serves a snapshot being launched and a recipe being inspected before one
/// exists. `New` is the identity; `Base` is described on [`apply_branch_target`].
fn transform_for_target(
    nodes: &mut Vec<RecipeNode>,
    edges: &mut Vec<crate::models::RecipeEdge>,
    target: BranchTarget,
) {
    if target != BranchTarget::Base {
        return;
    }
    for node in nodes.iter_mut() {
        if node.node_type != RecipeNodeType::Agent {
            continue;
        }
        let agent_config = node.agent_config.get_or_insert(AgentNodeConfig {
            rounds: None,
            agent_config_id: None,
            models: None,
            constraints: Default::default(),
            output_schema: None,
            git_config: None,
        });
        agent_config
            .git_config
            .get_or_insert_with(AgentGitConfig::default)
            .branch_mode = BranchMode::None;
    }

    let pruned: HashSet<String> = nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Pr)
        .map(|node| node.id.clone())
        .collect();
    nodes.retain(|node| !pruned.contains(&node.id));
    edges.retain(|edge| {
        !pruned.contains(&edge.source_node_id) && !pruned.contains(&edge.target_node_id)
    });
}

/// The refusal for a recipe an execution stewarding an upstream PR cannot run.
pub const CONTRIBUTION_RECIPE_REFUSAL: &str = "`contribution` runs only on a recipe whose \
PR node is fed by one builder node and is either terminal or fires only nodes that wait on it \
opening (a review): the operator-accepted `update` push to the existing upstream PR replaces \
that PR step, and a review moves to follow the builder. Name a recipe that builds and ends in \
a PR (cairn://p/PROJECT/recipes lists them). Nothing was filed.";

/// The PR node's port that fires once the PR is open, which is the one signal
/// a builder's handoff stands in for. `merged` and `closed` have no stand-in.
const PR_OPEN_PORT: &str = "open";

/// Reshape `snapshot` for an execution that stewards an existing upstream PR
/// (`execution.contribution`): its PR step is replaced by the operator-accepted
/// `update` push, so every `pr` node is pruned. A node the PR's `open` port
/// fired (the review) is kept and rewired to the PR's own control input, the
/// builder's `control-out`, so it reviews the builder's handoff before the
/// round is published. Agent nodes keep their branch: the round's branch is
/// minted at the adopted fork tip.
///
/// Accepted only when each PR node has exactly one control input, from an
/// agent node (the builder), and every surviving node it fires is fired only
/// through PR `open` ports. Anything else (a node also waiting on another
/// node, or on a PR merging or closing) is refused with
/// [`CONTRIBUTION_RECIPE_REFUSAL`] and the graph is left as it was.
pub fn prune_for_contribution(snapshot: &mut ExecutionSnapshot) -> Result<(), String> {
    let (pruned, edges) = contribution_graph(&snapshot.recipe.nodes, &snapshot.recipe.edges)?;
    snapshot
        .recipe
        .nodes
        .retain(|node| !pruned.contains(&node.id));
    snapshot.recipe.edges = edges;
    Ok(())
}

/// The refusal for a recipe an execution porting fork landings upstream
/// cannot run.
pub const CUT_RECIPE_REFUSAL: &str = "`cutFrom` runs only on a recipe whose PR node is fed by \
one builder node and is either terminal or fires only nodes that wait on it opening (a review): \
the PR step files the contribution request for the builder's branch, and the review checks that \
branch before anything leaves Cairn. Name a recipe that builds and ends in a PR \
(cairn://p/PROJECT/recipes lists them). Nothing was filed.";

/// Whether `snapshot` has the shape an execution filed with
/// `execution.cutFrom` needs: the shape [`prune_for_contribution`] accepts.
/// Nothing is pruned: a cut keeps its PR node, which files the contribution
/// request instead of opening a pull request.
pub fn check_cut_shape(snapshot: &ExecutionSnapshot) -> Result<(), String> {
    contribution_graph(&snapshot.recipe.nodes, &snapshot.recipe.edges)
        .map(|_| ())
        .map_err(|_| CUT_RECIPE_REFUSAL.to_string())
}

/// The nodes [`prune_for_contribution`] removes and the edges that remain,
/// rewired, or its refusal.
fn contribution_graph(
    nodes: &[RecipeNode],
    edges: &[crate::models::RecipeEdge],
) -> Result<(HashSet<String>, Vec<crate::models::RecipeEdge>), String> {
    let refuse = || Err(CONTRIBUTION_RECIPE_REFUSAL.to_string());
    let control =
        |edge: &crate::models::RecipeEdge| edge.edge_type == crate::models::RecipeEdgeType::Control;
    let agents: HashSet<&str> = nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Agent)
        .map(|node| node.id.as_str())
        .collect();
    let pruned: HashSet<String> = nodes
        .iter()
        .filter(|node| node.node_type == RecipeNodeType::Pr)
        .map(|node| node.id.clone())
        .collect();
    if pruned.is_empty() {
        return refuse();
    }
    let mut feeder: HashMap<&str, &crate::models::RecipeEdge> = HashMap::new();
    for pr in &pruned {
        let inputs: Vec<_> = edges
            .iter()
            .filter(|edge| control(edge) && &edge.target_node_id == pr)
            .collect();
        match inputs.as_slice() {
            [only] if agents.contains(only.source_node_id.as_str()) => {
                feeder.insert(pr.as_str(), only);
            }
            _ => return refuse(),
        }
    }
    let mut kept: Vec<crate::models::RecipeEdge> = Vec::with_capacity(edges.len());
    for edge in edges {
        if pruned.contains(&edge.target_node_id) {
            continue;
        }
        if !pruned.contains(&edge.source_node_id) {
            kept.push(edge.clone());
            continue;
        }
        // A PR's context output describes a PR that will not exist.
        if !control(edge) {
            continue;
        }
        let fired_only_by_prs = edges
            .iter()
            .filter(|input| control(input) && input.target_node_id == edge.target_node_id)
            .all(|input| pruned.contains(&input.source_node_id));
        if edge.source_handle != PR_OPEN_PORT || !fired_only_by_prs {
            return refuse();
        }
        let from = feeder[edge.source_node_id.as_str()];
        // A builder that publishes its PR mid-session has no PR to publish
        // here: the operator-accepted `update` push replaces it, and the round
        // keeps the handoff contract, so the review follows the builder's
        // completion, not a publication that no longer exists.
        let source_handle = if from.source_handle == crate::models::PUBLISH_HANDLE {
            "control-out".to_string()
        } else {
            from.source_handle.clone()
        };
        let rewired = crate::models::RecipeEdge {
            source_node_id: from.source_node_id.clone(),
            source_handle,
            ..edge.clone()
        };
        let duplicate = kept.iter().any(|existing| {
            control(existing)
                && existing.source_node_id == rewired.source_node_id
                && existing.source_handle == rewired.source_handle
                && existing.target_node_id == rewired.target_node_id
                && existing.target_handle == rewired.target_handle
        });
        if !duplicate {
            kept.push(rewired);
        }
    }
    Ok((pruned, kept))
}

/// Whether `node_id` is the node that ends a contribution round, the one told
/// to file the `update` act: an agent that owns its branch and whose control
/// successors, if any, are agents that only inherit it. After
/// [`prune_for_contribution`] that is the builder: the review rewired after it
/// inherits its branch, and the planner before it feeds a node that mints its
/// own.
pub fn ends_contribution_round(snapshot: &ExecutionSnapshot, node_id: &str) -> bool {
    let nodes = &snapshot.recipe.nodes;
    let inherits = inherits_branch;
    let Some(node) = nodes.iter().find(|node| node.id == node_id) else {
        return false;
    };
    if node.node_type != RecipeNodeType::Agent || inherits(node) {
        return false;
    }
    snapshot
        .recipe
        .edges
        .iter()
        .filter(|edge| {
            edge.edge_type == crate::models::RecipeEdgeType::Control
                && edge.source_node_id == node_id
        })
        .all(|edge| {
            nodes.iter().any(|successor| {
                successor.id == edge.target_node_id
                    && successor.node_type == RecipeNodeType::Agent
                    && inherits(successor)
            })
        })
}

fn inherits_branch(node: &RecipeNode) -> bool {
    node.agent_config
        .as_ref()
        .and_then(|config| config.git_config.as_ref())
        .is_some_and(|git| git.branch_mode == BranchMode::Inherit)
}

/// Whether `node_id` reviews a contribution round on the round's own branch:
/// an agent that inherits its branch, fired by the node that ends the round.
/// Only such a review's verdict can be stored and delivered to the builder, so
/// only it can approve an `update`.
pub fn reviews_contribution_round(snapshot: &ExecutionSnapshot, node_id: &str) -> bool {
    let Some(node) = snapshot.recipe.nodes.iter().find(|node| node.id == node_id) else {
        return false;
    };
    node.node_type == RecipeNodeType::Agent
        && inherits_branch(node)
        && snapshot.recipe.edges.iter().any(|edge| {
            edge.edge_type == crate::models::RecipeEdgeType::Control
                && edge.target_node_id == node_id
                && ends_contribution_round(snapshot, &edge.source_node_id)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{
        ExecutionSnapshot, RecipeFile, RecipeSnapshot, TriggerContext, TriggerType,
    };
    use std::collections::HashMap;

    const COORDINATOR_YAML: &str = include_str!("../../../packs/core/recipes/coordinator.yaml");
    const CHORE_YAML: &str = include_str!("../../../packs/core/recipes/chore.yaml");
    const BUILD_YAML: &str = include_str!("../../../packs/core/recipes/build.yaml");

    fn snapshot_from_yaml(yaml: &str) -> (ExecutionSnapshot, Vec<BranchTarget>) {
        let recipe = RecipeFile::from_yaml(yaml)
            .expect("bundled recipe parses")
            .into_recipe(Some("default".to_string()), None);
        let declared = recipe.branch_targets.clone();
        let snapshot = ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            HashMap::new(),
            HashMap::new(),
            TriggerContext {
                issue_id: None,
                project_id: "p".to_string(),
                trigger_type: TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        );
        (snapshot, declared)
    }

    /// The coordinator agent node's id. `into_recipe` reassigns node ids to fresh
    /// UUIDs, so nodes are keyed by their agent config instead.
    fn coordinator_node_id(snapshot: &ExecutionSnapshot) -> String {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| {
                node.agent_config
                    .as_ref()
                    .and_then(|c| c.agent_config_id.as_deref())
                    == Some("coordinator")
            })
            .expect("coordinator agent node")
            .id
            .clone()
    }

    #[test]
    fn new_target_is_the_identity_transform() {
        let (mut snapshot, declared) = snapshot_from_yaml(COORDINATOR_YAML);
        let before = snapshot.recipe.clone();
        apply_branch_target(&mut snapshot, Some(BranchTarget::New), &declared).unwrap();

        assert_eq!(snapshot.branch_target, BranchTarget::New);
        assert_eq!(
            serde_json::to_value(&snapshot.recipe).unwrap(),
            serde_json::to_value(&before).unwrap(),
            "the new target leaves the graph untouched"
        );
        // Untransformed, the coordinator ships a PR: it is not long-running.
        let node_id = coordinator_node_id(&snapshot);
        assert!(!crate::inputs::is_long_running_node(
            &snapshot, &node_id, false
        ));
    }

    #[test]
    fn base_target_drops_branches_and_prunes_the_pr_node() {
        let (mut snapshot, declared) = snapshot_from_yaml(COORDINATOR_YAML);
        apply_branch_target(&mut snapshot, Some(BranchTarget::Base), &declared).unwrap();

        assert_eq!(snapshot.branch_target, BranchTarget::Base);
        assert!(
            !snapshot
                .recipe
                .nodes
                .iter()
                .any(|node| node.node_type == RecipeNodeType::Pr),
            "every PR node is pruned"
        );

        let node_ids: HashSet<&str> = snapshot
            .recipe
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        for edge in &snapshot.recipe.edges {
            assert!(
                node_ids.contains(edge.source_node_id.as_str())
                    && node_ids.contains(edge.target_node_id.as_str()),
                "pruning left a dangling edge: {edge:?}"
            );
        }

        for node in &snapshot.recipe.nodes {
            if node.node_type != RecipeNodeType::Agent {
                continue;
            }
            assert_eq!(
                node.agent_config
                    .as_ref()
                    .and_then(|c| c.git_config.as_ref())
                    .map(|g| g.branch_mode.clone()),
                Some(BranchMode::None),
                "agent node '{}' stays on the base branch",
                node.name
            );
        }

        // The whole point: with no terminal action node and a contract-less
        // control-terminal coordinator, the standing-mission behaviour falls out
        // of the existing topology derivation.
        let node_id = coordinator_node_id(&snapshot);
        assert!(crate::inputs::is_long_running_node(
            &snapshot, &node_id, false
        ));

        // The living board survives: context-self edges are never touched.
        assert!(snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.node_type == RecipeNodeType::Artifact));
    }

    /// A launch that names no target takes the recipe's OWN first declared one,
    /// resolved inside the transform so every launch path — the composer, the
    /// scheduler, a trigger, an `executions` append with no `branch` key —
    /// answers it identically. Both directions are pinned: the recipes that keep
    /// the implicit `[new]` are unaffected, which is what makes the change safe,
    /// and a recipe written for one posture gets that posture instead of being
    /// refused.
    #[test]
    fn an_unnamed_launch_takes_the_recipes_own_default() {
        assert_eq!(
            default_target(&[BranchTarget::New, BranchTarget::Base]),
            BranchTarget::New
        );

        // A recipe whose file omits `branchTargets` is untouched: unnamed still
        // means `new`, and `new` is still the identity transform.
        let (mut build, build_declared) = snapshot_from_yaml(CHORE_YAML);
        apply_branch_target(&mut build, None, &build_declared).unwrap();
        assert_eq!(build.branch_target, BranchTarget::New);
        assert!(
            build
                .recipe
                .nodes
                .iter()
                .any(|node| node.node_type == RecipeNodeType::Pr),
            "the identity transform leaves build's PR node in place"
        );
    }

    /// A recipe written inline, so the tests name recipes by what they contain
    /// rather than by pack ids that are being renamed.
    fn inline_recipe(nodes: &str, edges: &str) -> ExecutionSnapshot {
        let yaml = format!(
            "cairnVersion: 1\nname: Inline\ndescription: test\ntrigger: manual\nnodes:\n\
             - id: trigger-1\n  type: trigger\n  name: Trigger\n  position: 0@0\n  config:\n    \
             triggerType: manual\n    scope: issue\n{nodes}edges:\n{edges}"
        );
        snapshot_from_yaml(&yaml).0
    }

    fn agent(id: &str, name: &str) -> String {
        format!(
            "- id: {id}\n  type: agent\n  name: {name}\n  position: 0@0\n  config:\n    agent: {id}\n"
        )
    }

    fn pr(id: &str) -> String {
        format!("- id: {id}\n  type: pr\n  name: PR\n  position: 0@0\n  config:\n    actionParams: {{}}\n")
    }

    fn edge(from: &str, to: &str, kind: &str) -> String {
        format!("- from: {from}\n  to: {to}\n  type: {kind}\n")
    }

    fn names(snapshot: &ExecutionSnapshot) -> Vec<String> {
        let mut names: Vec<String> = snapshot
            .recipe
            .nodes
            .iter()
            .map(|node| node.name.clone())
            .collect();
        names.sort();
        names
    }

    fn id_of(snapshot: &ExecutionSnapshot, name: &str) -> String {
        snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == name)
            .unwrap_or_else(|| panic!("node {name}"))
            .id
            .clone()
    }

    /// The bundled `build` shape: a planner, a builder, a PR, and a review the
    /// PR's `open` port fires. The PR goes; the review stays, fired by the
    /// builder's `control-out` instead, so it reviews the round before the
    /// `update` push. No edge dangles, and the builder (not the review that
    /// now follows it) is the node that ends the round.
    #[test]
    fn a_contribution_prunes_the_pr_step_and_rewires_its_review_to_the_builder() {
        let mut snapshot = inline_recipe(
            &[
                agent("planner-1", "Planner"),
                agent("builder-1", "Builder"),
                pr("pr-1"),
                format!("{}    branchMode: inherit\n", agent("review-1", "Review")),
            ]
            .concat(),
            &[
                edge("trigger-1@control-out", "planner-1@control-in", "control"),
                edge("planner-1@control-out", "builder-1@control-in", "control"),
                edge("builder-1@control-out", "pr-1@control-in", "control"),
                edge("builder-1@context-out", "pr-1@context-in", "context"),
                edge("pr-1@open", "review-1@control-in", "control"),
                edge("planner-1@context-out", "review-1@context-ref", "context"),
            ]
            .concat(),
        );
        prune_for_contribution(&mut snapshot).unwrap();
        assert_eq!(
            names(&snapshot),
            ["Builder", "Planner", "Review", "Trigger"]
        );
        let ids: HashSet<&str> = snapshot
            .recipe
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect();
        assert!(snapshot.recipe.edges.iter().all(|edge| {
            ids.contains(edge.source_node_id.as_str()) && ids.contains(edge.target_node_id.as_str())
        }));

        let (planner, builder, review) = (
            id_of(&snapshot, "Planner"),
            id_of(&snapshot, "Builder"),
            id_of(&snapshot, "Review"),
        );
        let review_inputs: Vec<_> = snapshot
            .recipe
            .edges
            .iter()
            .filter(|edge| {
                edge.edge_type == crate::models::RecipeEdgeType::Control
                    && edge.target_node_id == review
            })
            .map(|edge| {
                (
                    edge.source_node_id.as_str(),
                    edge.source_handle.as_str(),
                    edge.target_handle.as_str(),
                )
            })
            .collect();
        assert_eq!(
            review_inputs,
            [(builder.as_str(), "control-out", "control-in")]
        );
        assert!(
            snapshot.recipe.edges.iter().any(|edge| {
                edge.source_node_id == planner
                    && edge.target_node_id == review
                    && edge.target_handle == "context-ref"
            }),
            "the review keeps its plan context"
        );

        assert!(ends_contribution_round(&snapshot, &builder));
        assert!(!ends_contribution_round(&snapshot, &review));
        assert!(!ends_contribution_round(&snapshot, &planner));
    }

    /// The bundled `build` recipe itself is accepted, and its review survives.
    #[test]
    fn the_bundled_build_recipe_keeps_its_review_under_contribution() {
        let (mut snapshot, _) = snapshot_from_yaml(BUILD_YAML);
        prune_for_contribution(&mut snapshot).unwrap();
        assert_eq!(
            names(&snapshot).iter().filter(|n| *n == "Review").count(),
            1
        );
        assert!(!snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.node_type == RecipeNodeType::Pr));
        // The review still writes its verdict, which gates every `update`.
        let id = |name: &str| {
            snapshot
                .recipe
                .nodes
                .iter()
                .find(|node| node.name == name)
                .unwrap()
                .id
                .clone()
        };
        let (review, verdict) = (id("Review"), id("Verdict"));
        assert!(snapshot.recipe.edges.iter().any(|edge| {
            edge.source_node_id == review
                && edge.source_handle == crate::models::CONTEXT_OUT_HANDLE
                && edge.target_node_id == verdict
        }));
    }

    /// A recipe with no PR step, a PR no agent builds, a node waiting on a PR
    /// and on another node, and a node waiting on a PR merging are refused,
    /// and the refusal leaves the graph whole.
    #[test]
    fn a_recipe_whose_pr_step_cannot_be_rewired_is_refused() {
        let no_pr = inline_recipe(
            &agent("builder-1", "Builder"),
            &edge("trigger-1@control-out", "builder-1@control-in", "control"),
        );
        let unbuilt = inline_recipe(
            &pr("pr-1"),
            &edge("trigger-1@control-out", "pr-1@control-in", "control"),
        );
        let not_terminal = inline_recipe(
            &[
                agent("builder-1", "Builder"),
                pr("pr-1"),
                agent("other-1", "Other"),
                agent("after-1", "After"),
            ]
            .concat(),
            &[
                edge("trigger-1@control-out", "builder-1@control-in", "control"),
                edge("trigger-1@control-out", "other-1@control-in", "control"),
                edge("builder-1@control-out", "pr-1@control-in", "control"),
                edge("pr-1@open", "after-1@control-in", "control"),
                edge("other-1@control-out", "after-1@control-in", "control"),
            ]
            .concat(),
        );
        let after_merge = inline_recipe(
            &[
                agent("builder-1", "Builder"),
                pr("pr-1"),
                agent("after-1", "After"),
            ]
            .concat(),
            &[
                edge("trigger-1@control-out", "builder-1@control-in", "control"),
                edge("builder-1@control-out", "pr-1@control-in", "control"),
                edge("pr-1@merged", "after-1@control-in", "control"),
            ]
            .concat(),
        );
        for mut snapshot in [no_pr, unbuilt, not_terminal, after_merge] {
            let before = names(&snapshot);
            let refusal = prune_for_contribution(&mut snapshot).unwrap_err();
            assert!(refusal.contains("Nothing was filed"), "{refusal}");
            assert!(refusal.contains("`update` push"), "{refusal}");
            assert_eq!(names(&snapshot), before);
        }
    }

    /// Pruned of its PR step a builder is control-terminal in a recipe with no
    /// terminal action, which alone would make it a standing node that rests
    /// idle. The contribution is its terminal action, so it completes.
    #[test]
    fn a_contribution_builder_completes_rather_than_standing() {
        let mut snapshot = inline_recipe(
            &[agent("builder-1", "Builder"), pr("pr-1")].concat(),
            &[
                edge("trigger-1@control-out", "builder-1@control-in", "control"),
                edge("builder-1@control-out", "pr-1@control-in", "control"),
            ]
            .concat(),
        );
        prune_for_contribution(&mut snapshot).unwrap();
        let builder = snapshot
            .recipe
            .nodes
            .iter()
            .find(|node| node.name == "Builder")
            .unwrap()
            .id
            .clone();
        assert!(crate::inputs::is_long_running_node(
            &snapshot, &builder, false
        ));
        snapshot.contribution = Some(crate::models::ContributionTarget {
            contribution_id: "c".into(),
            upstream_full_name: "up/repo".into(),
            pr_number: 7,
            head_repository: "fork/repo".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
        });
        assert!(!crate::inputs::is_long_running_node(
            &snapshot, &builder, false
        ));
    }

    #[test]
    fn an_undeclared_target_is_rejected() {
        let (mut snapshot, _) = snapshot_from_yaml(COORDINATOR_YAML);
        apply_branch_target(
            &mut snapshot,
            Some(BranchTarget::Base),
            &[BranchTarget::New],
        )
        .expect_err("a recipe that declares only `new` refuses `base`");
        // A rejected target leaves the graph exactly as it was.
        assert!(snapshot
            .recipe
            .nodes
            .iter()
            .any(|node| node.node_type == RecipeNodeType::Pr));
        assert_eq!(snapshot.branch_target, BranchTarget::New);
    }
}
