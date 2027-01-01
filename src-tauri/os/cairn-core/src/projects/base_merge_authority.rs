use cairn_common::identity::{AppearanceSnapshot, PrincipalPosition};
use cairn_core_base::storage::{next_text, DbError, LocalDb};
use cairn_db::models::BaseMergeAuthority;
use cairn_db::turso::params;

pub async fn change_authority(
    orch: &crate::orchestrator::Orchestrator,
    db: &LocalDb,
    project_id: &str,
    authority: BaseMergeAuthority,
    operator: &AppearanceSnapshot,
) -> Result<BaseMergeAuthority, String> {
    let saved = set_authority(db, project_id, authority, operator).await?;
    match cairn_core_base::merge_intents::outstanding_in_project(db, project_id).await {
        Ok(jobs) => {
            for job_id in jobs {
                orch.pr().merge_inputs_changed(orch, &job_id);
            }
        }
        Err(error) => log::warn!(
            "Who may merge in {project_id} changed; its armed merges are judged at the next \
             periodic pass: {error}"
        ),
    }
    Ok(saved)
}

pub async fn set_authority(
    db: &LocalDb,
    project_id: &str,
    authority: BaseMergeAuthority,
    operator: &AppearanceSnapshot,
) -> Result<BaseMergeAuthority, String> {
    operator
        .principal()
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|error| format!("the operator cannot be attributed: {error}"))?;
    operator
        .validate()
        .map_err(|error| format!("the operator's appearance is invalid: {error}"))?;
    let actor_json =
        serde_json::to_string(operator.principal()).map_err(|error| error.to_string())?;
    let appearance_json = serde_json::to_string(operator).map_err(|error| error.to_string())?;
    let project = project_id.to_string();
    let now = chrono::Utc::now().timestamp();
    db.write(move |conn| {
        let (project, actor_json, appearance_json) =
            (project.clone(), actor_json.clone(), appearance_json.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT base_merge_authority FROM projects WHERE id = ?1",
                    (project.as_str(),),
                )
                .await?;
            let prior = next_text(&mut rows, 0)
                .await?
                .ok_or_else(|| DbError::Row(format!("Unknown project: {project}")))?;
            drop(rows);
            if prior == authority.as_str() {
                return Ok(());
            }
            conn.execute(
                "UPDATE projects SET base_merge_authority = ?1 WHERE id = ?2",
                params![authority.as_str(), project.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO base_merge_authority_events (
                    event_id, project_id, prior_authority, authority,
                    actor_principal_json, appearance_snapshot_json, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    project.as_str(),
                    prior.as_str(),
                    authority.as_str(),
                    actor_json.as_str(),
                    appearance_json.as_str(),
                    now,
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("who may merge was not changed: {error}"))?;
    Ok(authority)
}
