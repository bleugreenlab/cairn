//! Publication of planned library effects into a Workspace project's
//! configuration store.
//!
//! A Workspace project's library items keep their original resource items in
//! the batch; only the planner's typed [`ResourceStorePlan`] carries their bytes,
//! never anything the payload says about itself. The first such item the write
//! loop reaches publishes every planned effect in one store transaction against
//! the commit the plan was made on, so a batch's store edits land together or
//! not at all and no checkout commit is involved. Each item then reports its own
//! share of that one store commit.

use cairn_core::config::project_config_store::ProjectConfigStore;
use cairn_core::internal::callback::types::{ChangeItem, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::{
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceStorePlan,
};

const DEFAULT_MESSAGE: &str = "Edit project library definitions";

/// One batch's store publication, attempted at most once.
///
/// The publication is a single effect covering every Workspace item, so the
/// item that performs it also reports every item's outcome. A Stop or an
/// atomic failure later in the batch then cannot leave an item unreported
/// whose bytes already landed in the store.
#[derive(Default)]
pub(super) struct StorePublication {
    reported: std::collections::BTreeSet<usize>,
}

impl StorePublication {
    /// Whether `index` was already reported with the batch's publication.
    pub(super) fn reported(&self, index: usize) -> bool {
        self.reported.contains(&index)
    }

    /// Publish the whole plan and report each Workspace item, in item order:
    /// all applied with the one store commit, or all failed with nothing
    /// published.
    pub(super) async fn publish(
        &mut self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        plan: &ResourceStorePlan,
        changes: &[ChangeItem],
        message: Option<&str>,
    ) -> Vec<ResourceMutationResult<ResourceAppliedChange>> {
        let outcome = publish(orch, request, plan, message).await;
        self.reported.extend(plan.mutations.keys().copied());
        plan.mutations
            .keys()
            .filter_map(|&index| changes.get(index).map(|item| (index, item)))
            .map(|(index, item)| match &outcome {
                Ok(sha) => Ok(report(index, item, plan, Some(sha))),
                Err(error) => Err(ResourceMutationFailure {
                    index,
                    target: item.target.clone(),
                    mode: item.mode.as_str().to_string(),
                    kind: "resource".to_string(),
                    error: format!(
                        "No Workspace configuration changes were published for this batch: \
                         {error}"
                    ),
                }),
            })
            .collect()
    }
}

/// The first item that sits between two Workspace items. The store plan is
/// published as one indivisible effect when its first item is reached, so an
/// unrelated item between them would observe, or fail after, effects that
/// belong to items ordered after it. Such a batch is refused before anything
/// applies; items before or after the contiguous group are fine, and so is a
/// `passable` item, one that is refused without any effect.
pub(super) fn interleaved_index(plan: &ResourceStorePlan, passable: &[usize]) -> Option<usize> {
    let (first, last) = (
        *plan.mutations.keys().next()?,
        *plan.mutations.keys().next_back()?,
    );
    (first..=last).find(|index| !plan.mutations.contains_key(index) && !passable.contains(index))
}

pub(super) fn interleaved_refusal(index: usize) -> String {
    format!(
        "Refused: item {index} sits between project library items bound for the Workspace \
         configuration store. Their edits publish together as one store commit, so nothing \
         else may be ordered among them. Nothing in this batch was applied. Keep the library \
         items adjacent, or send item {index} as its own write."
    )
}

/// Whether a recorded change report published a store commit.
pub(super) fn published(report: &serde_json::Value) -> bool {
    report["applied"].as_array().is_some_and(|applied| {
        applied.iter().any(|change| {
            change["data"]["configSource"] == "workspace"
                && change["data"]["storeCommit"].as_str().is_some_and(|sha| {
                    change["data"]["baseCommit"]
                        .as_str()
                        .is_some_and(|base| sha != base)
                })
        })
    })
}

/// What a preview shows for `index`: the planned paths, published nowhere.
pub(super) fn planned(
    index: usize,
    item: &ChangeItem,
    plan: &ResourceStorePlan,
) -> ResourceAppliedChange {
    report(index, item, plan, None)
}

/// The store's current commit, so a write planned against an older one is
/// re-planned before anything is claimed or applied.
pub(super) async fn current_sha(orch: &Orchestrator, project_id: &str) -> Result<String, String> {
    let (home, project_id) = (orch.config_dir.clone(), project_id.to_string());
    tokio::task::spawn_blocking(move || {
        ProjectConfigStore::current(&home, &project_id).map(|snapshot| snapshot.sha().to_string())
    })
    .await
    .map_err(|error| format!("workspace config store task failed: {error}"))?
}

async fn publish(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    plan: &ResourceStorePlan,
    message: Option<&str>,
) -> Result<String, String> {
    let principal = cairn_core::internal::authorization::mutation_principal(orch, request).await?;
    // The home the planner read the store under.
    let home = orch.config_dir.clone();
    let effects = plan.store_effects();
    let project_id = plan.project_id.clone();
    let expected = plan.sha.clone();
    let message = message
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .unwrap_or(DEFAULT_MESSAGE)
        .to_string();
    let snapshot = tokio::task::spawn_blocking(move || {
        ProjectConfigStore::open(&home, &project_id)?
            .transaction(&expected, &principal, &message, &effects)
    })
    .await
    .map_err(|error| format!("workspace config store task failed: {error}"))??;
    let sha = snapshot.sha().to_string();
    if sha != plan.sha {
        // Services reconcile from the new commit without waiting for a code
        // merge; settings and library views re-read on the change event.
        cairn_core::internal::execution::checks_main::config_publication::published(
            orch,
            &plan.project_id,
            &plan.sha,
            &sha,
        );
        let _ = orch.services.emitter.emit(
            "config-changed",
            serde_json::json!({
                "entity_type": "project_library",
                "project_id": plan.project_id,
                "config_source": "workspace",
                "commit": sha,
            }),
        );
    }
    Ok(sha)
}

fn report(
    index: usize,
    item: &ChangeItem,
    plan: &ResourceStorePlan,
    published: Option<&str>,
) -> ResourceAppliedChange {
    let effects = plan.mutations.get(&index).map(Vec::as_slice).unwrap_or(&[]);
    let listed = if effects.is_empty() {
        "no file changes".to_string()
    } else {
        effects
            .iter()
            .map(|effect| {
                let verb = if effect.after.is_some() {
                    "write"
                } else {
                    "delete"
                };
                format!("{verb} {}", effect.path)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let short = |sha: &str| sha.chars().take(12).collect::<String>();
    let summary = match published {
        Some(sha) if sha == plan.sha => format!(
            "Workspace configuration already matched ({listed}); store unchanged at {}",
            short(sha)
        ),
        Some(sha) => format!(
            "Committed to the project's Workspace configuration at {} ({listed})",
            short(sha)
        ),
        None => format!(
            "Would commit to the project's Workspace configuration on top of {} ({listed})",
            short(&plan.sha)
        ),
    };
    ResourceAppliedChange {
        index,
        target: item.target.clone(),
        mode: item.mode.as_str().to_string(),
        kind: "resource".to_string(),
        summary,
        data: Some(serde_json::json!({
            "configSource": "workspace",
            "projectId": plan.project_id,
            "baseCommit": plan.sha,
            "storeCommit": published.filter(|sha| *sha != plan.sha),
            "paths": effects.iter().map(|effect| effect.path.as_str()).collect::<Vec<_>>(),
        })),
        deferred_pr_sync: None,
        resume_gate: None,
    }
}

#[cfg(test)]
mod tests {
    use cairn_core::config::project_config_store::StoreEffect;
    use cairn_core::internal::resource_support::values::{ResourceFileMutation, ResourceStorePlan};

    fn plan(sha: &str, meta: &str) -> ResourceStorePlan {
        let write = |path: &str, bytes: &str| ResourceFileMutation {
            path: path.into(),
            before: None,
            after: Some(bytes.as_bytes().to_vec()),
        };
        ResourceStorePlan {
            project_id: "stable-id".into(),
            sha: sha.into(),
            mutations: [
                (
                    0,
                    vec![
                        write("skills/a/SKILL.md", "one"),
                        write("skills/a/.meta.json", meta),
                    ],
                ),
                (
                    2,
                    vec![
                        write("skills/a/SKILL.md", "two"),
                        ResourceFileMutation {
                            path: "agents/old.md".into(),
                            before: Some(b"x".to_vec()),
                            after: None,
                        },
                    ],
                ),
            ]
            .into(),
        }
    }

    #[test]
    fn the_preview_hash_binds_the_store_commit_but_not_provenance_clocks() {
        let at = |sha: &str, created: &str| {
            plan(
                sha,
                &format!(r#"{{"source":"x","created_at":"{created}"}}"#),
            )
            .effects_hash()
        };
        assert_eq!(at("a", "1"), at("a", "2"));
        assert_ne!(at("a", "1"), at("b", "1"));
        assert_ne!(
            at("a", "1").hash,
            plan("a", r#"{"source":"y"}"#).effects_hash().hash
        );
    }

    #[test]
    fn store_effects_apply_in_item_order() {
        let effects = plan("a", "{}").store_effects();
        let rendered = effects
            .iter()
            .map(|effect| match effect {
                StoreEffect::Write { path, bytes } => {
                    format!("{path}={}", String::from_utf8_lossy(bytes))
                }
                StoreEffect::Delete { path } => format!("-{path}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rendered,
            [
                "skills/a/SKILL.md=one",
                "skills/a/.meta.json={}",
                "skills/a/SKILL.md=two",
                "-agents/old.md",
            ]
        );
    }

    #[test]
    fn only_items_interleaved_among_store_items_are_refused() {
        let mut plan = plan("a", "{}");
        // Items 0 and 2 are store-bound; item 1 sits between them.
        assert_eq!(super::interleaved_index(&plan, &[]), Some(1));
        // An item refused without effect may sit among them.
        assert_eq!(super::interleaved_index(&plan, &[1]), None);
        plan.mutations.insert(1, Vec::new());
        // A contiguous group with unrelated items before or after it is fine.
        plan.mutations = plan
            .mutations
            .into_iter()
            .map(|(index, files)| (index + 3, files))
            .collect();
        assert_eq!(super::interleaved_index(&plan, &[]), None);
    }

    #[test]
    fn only_a_published_store_commit_counts_as_published() {
        let report = |commit: serde_json::Value| serde_json::json!({"applied": [{"data": {"configSource": "workspace", "baseCommit": "base", "storeCommit": commit}}]});
        assert!(super::published(&report("abc".into())));
        assert!(!super::published(&report("base".into())));
        assert!(!super::published(&report(serde_json::Value::Null)));
        assert!(!super::published(&serde_json::json!({"applied": []})));
    }
}
