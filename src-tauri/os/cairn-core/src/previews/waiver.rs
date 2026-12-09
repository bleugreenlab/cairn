//! Operator waivers are evidence for one branch's UI tree, not a mutable
//! switch that an agent can set or carry onto a different UI.
use serde::{Deserialize, Serialize};

use super::{select, store};
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, ObjectStore, RowExt};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Waiver {
    pub ui_tree_hash: String,
    pub actor: String,
    pub at: u64,
}

/// Look up a waiver for this exact project, branch and candidate UI tree.
/// Other commits with the same UI tree retain the operator's decision.
pub async fn current_tree_waiver(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    ui_tree_hash: &str,
) -> Result<Option<Waiver>, String> {
    db.query_opt(
        "SELECT detail, actor, at FROM preview_events
         WHERE project_id = ?1 AND branch = ?2 AND kind = 'waived'
           AND json_valid(detail) AND json_extract(detail, '$.uiTreeHash') = ?3
           AND actor IS NOT NULL
         ORDER BY at DESC, rowid DESC LIMIT 1",
        (
            project_id.to_string(),
            branch.to_string(),
            ui_tree_hash.to_string(),
        ),
        |row| {
            let detail: String = row.text(0)?;
            let hash = serde_json::from_str::<serde_json::Value>(&detail)
                .ok()
                .and_then(|v| v["uiTreeHash"].as_str().map(str::to_owned))
                .unwrap_or_default();
            Ok(Waiver {
                ui_tree_hash: hash,
                actor: row.text(1)?,
                at: row.i64(2)?.max(0) as u64,
            })
        },
    )
    .await
    .map_err(|error| format!("read preview waiver: {error}"))
}

/// Resolve the actual branch head on the host; callers cannot supply the tree
/// they want waived.
pub async fn current_tree(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<(String, String), String> {
    let db = crate::projects::crud::owning_db(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let project = crate::projects::crud::get_db(&db, project_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Unknown project: {project_id}"))?;
    let repo = std::path::Path::new(&project.repo_path);
    let (range, _) = super::lifecycle::branch_changes(
        orch,
        repo,
        branch,
        project.default_branch.as_deref().unwrap_or("main"),
    )
    .await?;
    let store = ObjectStore::new(repo, None).map_err(|e| e.to_string())?;
    let hash = select::ui_tree_hash(&store, &range.tip)?;
    Ok((range.tip, hash))
}

/// Called only after the transport authenticates operator authority. The actor
/// is the credential's principal, never a field from the invoke arguments.
pub async fn waive(
    orch: &Orchestrator,
    job_id: &str,
    actor: &cairn_common::identity::PrincipalRef,
) -> Result<Waiver, String> {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let context = crate::pr_data::actions::resolve_merge_mr_context_for_job(&db, job_id).await?;
    let (commit, hash) = current_tree(orch, &context.project_id, &context.source_branch).await?;
    let actor = serde_json::to_string(actor).map_err(|e| e.to_string())?;
    record(
        &orch.db.local,
        &context.project_id,
        &context.source_branch,
        context.issue_id,
        &commit,
        &hash,
        actor,
    )
    .await
}

async fn record(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    issue_id: Option<String>,
    commit: &str,
    hash: &str,
    actor: String,
) -> Result<Waiver, String> {
    let at = chrono::Utc::now().timestamp_millis().max(0) as u64;
    store::record_event(
        db,
        &store::PreviewEvent {
            project_id: project_id.into(),
            branch: branch.into(),
            issue_id,
            commit_id: Some(commit.into()),
            kind: store::EventKind::Waived,
            actor: Some(actor.clone()),
            source: "pr_card",
            detail: Some(serde_json::json!({"uiTreeHash": hash})),
            at,
        },
    )
    .await?;
    Ok(Waiver {
        ui_tree_hash: hash.into(),
        actor,
        at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn waiver_is_recorded_without_a_preview_and_matches_only_its_branch_and_tree() {
        let db = crate::storage::migrated_test_db("preview-waiver.db").await;
        db.execute_script(
            "INSERT INTO projects
            (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
            VALUES ('p', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);",
        )
        .await
        .unwrap();
        assert!(current_tree_waiver(&db, "p", "agent/ui", "a")
            .await
            .unwrap()
            .is_none());
        let actor = r#"{"kind":"machine","device_id":"operator-device"}"#.to_string();
        let waiver = record(&db, "p", "agent/ui", None, "commit-a", "a", actor.clone())
            .await
            .unwrap();
        record(&db, "p", "agent/ui", None, "commit-b", "b", actor.clone())
            .await
            .unwrap();
        assert_eq!(
            current_tree_waiver(&db, "p", "agent/ui", "a")
                .await
                .unwrap(),
            Some(waiver)
        );
        assert!(current_tree_waiver(&db, "p", "agent/ui", "c")
            .await
            .unwrap()
            .is_none());
        assert!(current_tree_waiver(&db, "p", "other", "a")
            .await
            .unwrap()
            .is_none());
        assert!(current_tree_waiver(&db, "other", "agent/ui", "a")
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store::event_kinds(&db, "p", "agent/ui").await.unwrap(),
            vec!["waived", "waived"]
        );
        let row = db.query_opt(
            "SELECT commit_id, actor, source, detail FROM preview_events WHERE commit_id = 'commit-a'",
            (), |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?))
        ).await.unwrap().unwrap();
        assert_eq!(row.0, "commit-a");
        assert_eq!(row.1, actor);
        assert_eq!(row.2, "pr_card");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row.3).unwrap()["uiTreeHash"],
            "a"
        );
    }
}
