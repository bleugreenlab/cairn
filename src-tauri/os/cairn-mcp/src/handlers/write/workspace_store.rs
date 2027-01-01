use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::project_config_store::ProjectConfigStore;
use cairn_core_base::resource_support::values::{
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceStorePlan,
};

const DEFAULT_MESSAGE: &str = "Edit project library definitions";

#[derive(Default)]
pub(super) struct StorePublication {
    reported: std::collections::BTreeSet<usize>,
}

impl StorePublication {
    pub(super) fn reported(&self, index: usize) -> bool {
        self.reported.contains(&index)
    }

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

pub(super) fn planned(
    index: usize,
    item: &ChangeItem,
    plan: &ResourceStorePlan,
) -> ResourceAppliedChange {
    report(index, item, plan, None)
}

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
    // WHY: the plan's sha was read under this home, and the store transaction
    // compares against that store.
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
        cairn_checks::main_cadence::config_publication::published(
            &orch.checks_host(),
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
    use cairn_core_base::project_config_store::StoreEffect;
    use cairn_core_base::resource_support::values::{ResourceFileMutation, ResourceStorePlan};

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
        assert_eq!(super::interleaved_index(&plan, &[]), Some(1));
        assert_eq!(super::interleaved_index(&plan, &[1]), None);
        plan.mutations.insert(1, Vec::new());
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
