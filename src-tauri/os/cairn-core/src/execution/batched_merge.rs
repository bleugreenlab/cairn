use crate::config::project_settings::BatchedMergeSettings;
use crate::orchestrator::Orchestrator;
use cairn_core_base::batch_merge_members::is_batch_issue;
use cairn_core_base::merge_requests::context::try_resolve_mr_context_for_job;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::{LocalDb, RowExt};

pub async fn batched_merge_settings(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<BatchedMergeSettings, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let context = ProjectSourceContext::load_in(&db, &orch.config_dir, project_id).await?;
    let settings = context.live_config(&orch.config_dir)?.settings_in_force()?;
    Ok(settings.batched_merge.unwrap_or_default())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LandingRoute {
    Direct,
    Member,
    Batch,
}

struct Subject {
    project_id: String,
    issue_id: Option<String>,
    base_branch: Option<String>,
    workspace: bool,
}

pub async fn landing_route(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<LandingRoute, String> {
    let subject = db
        .query_opt(
            "SELECT j.project_id, j.issue_id, j.base_branch, p.is_workspace
               FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
            (job_id.to_string(),),
            |row| {
                Ok(Subject {
                    project_id: row.text(0)?,
                    issue_id: row.opt_text(1)?,
                    base_branch: row.opt_text(2)?.filter(|branch| !branch.is_empty()),
                    workspace: row.i64(3)? != 0,
                })
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(subject) = subject else {
        return Ok(LandingRoute::Direct);
    };
    if !batched_merge_settings(orch, &subject.project_id)
        .await?
        .enabled
    {
        return Ok(LandingRoute::Direct);
    }
    if let Some(issue) = subject.issue_id.as_deref() {
        if is_batch_issue(db, issue).await? {
            return Ok(LandingRoute::Batch);
        }
        if crate::orchestrator::upstream_merge::is_sync_issue(db, &subject.project_id, issue)
            .await?
        {
            return Ok(LandingRoute::Direct);
        }
    }
    if subject.workspace {
        return Ok(LandingRoute::Direct);
    }
    let mut target = subject.base_branch;
    if let Some(pull) = try_resolve_mr_context_for_job(db, job_id).await? {
        let armed = db
            .query_opt(
                "SELECT mr.target_branch,
                        COALESCE(i.method, 'squash') = 'squash' AND i.precondition IS NULL
                   FROM merge_requests mr
                   LEFT JOIN merge_intents i ON i.merge_request_id = mr.id AND i.state <> 'settled'
                  WHERE mr.id = ?1",
                (pull.mr_id,),
                |row| Ok((row.text(0)?, row.i64(1)? != 0)),
            )
            .await
            .map_err(|error| error.to_string())?;
        if let Some((branch, batchable)) = armed {
            if !batchable {
                return Ok(LandingRoute::Direct);
            }
            target = Some(branch);
        }
    }
    let default = crate::orchestrator::landing::checkout::resolve_project_default_branch(
        orch,
        &subject.project_id,
        "",
    )
    .await?;
    Ok(if target.is_none_or(|target| target == default) {
        LandingRoute::Member
    } else {
        LandingRoute::Direct
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::PrincipalRef;
    use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};

    #[tokio::test]
    async fn the_setting_in_force_follows_the_selected_source() {
        let fixture = crate::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        assert_eq!(
            batched_merge_settings(orch, "p").await.unwrap(),
            BatchedMergeSettings::default()
        );

        let tree = cairn_config::project_source::live_config_path(&fixture.repo);
        std::fs::create_dir_all(tree.parent().unwrap()).unwrap();
        std::fs::write(&tree, "batchedMerge: {enabled: true, min: 3}\n").unwrap();
        assert_eq!(
            batched_merge_settings(orch, "p").await.unwrap(),
            BatchedMergeSettings {
                enabled: true,
                min: 3,
                ..Default::default()
            }
        );

        let principal = PrincipalRef::Machine {
            device_id: "test".into(),
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            batched_merge_settings(orch, "p").await.unwrap(),
            BatchedMergeSettings::default()
        );
        store
            .publish_file_effects(
                &store.snapshot().unwrap(),
                &principal,
                "Turn on batching",
                vec![StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"batchedMerge: {enabled: true, everyMinutes: 5}\n".to_vec(),
                }],
            )
            .unwrap();
        assert_eq!(
            batched_merge_settings(orch, "p").await.unwrap(),
            BatchedMergeSettings {
                enabled: true,
                every_minutes: 5,
                ..Default::default()
            }
        );

        batched_merge_settings(orch, "missing").await.unwrap_err();
    }
}
