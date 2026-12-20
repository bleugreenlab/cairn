pub use cairn_common::dev_instance_home::LaunchActor;
use cairn_db::turso::params;

use super::launch_ticket::Issuer;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

pub async fn launch_actor(
    orch: &Orchestrator,
    issuer: Option<&Issuer>,
) -> Result<LaunchActor, String> {
    let run_id = match issuer {
        None => return Ok(LaunchActor::Operator),
        Some(Issuer::Run(run_id)) => run_id.clone(),
        Some(Issuer::Terminal(terminal)) => match &terminal.created_by_run_id {
            Some(run_id) => run_id.clone(),
            None => return Ok(LaunchActor::Operator),
        },
    };
    let owned = run_id.clone();
    let job_id = orch
        .db
        .local
        .read(move |conn| {
            let run_id = owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT job_id FROM runs WHERE id = ?1 LIMIT 1",
                        params![run_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                row.opt_text(0)
            })
        })
        .await
        .map_err(|error| {
            format!("Refused: could not read which job run {run_id} belongs to ({error}), so this launch cannot be attributed. Nothing was changed.")
        })?
        .map(|job_id| job_id.trim().to_string())
        .filter(|job_id| !job_id.is_empty())
        .ok_or_else(|| {
            format!("Refused: run {run_id} belongs to no job, so this launch cannot be attributed, and an unattributed launch from inside a run is not the operator's. Nothing was changed.")
        })?;
    let node = crate::messages::delivery::node_uri_for_job(&orch.db.local, &job_id).await;
    Ok(LaunchActor::Job { job_id, node })
}

#[cfg(test)]
mod tests {
    use super::super::launch_ticket::TerminalIssuer;
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_common::wire_vocabulary::ResidentRelayId;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::Arc;

    fn job(id: &str) -> LaunchActor {
        LaunchActor::Job {
            job_id: id.into(),
            node: Some(format!("cairn://p/cairn/1/1/{id}")),
        }
    }

    async fn orchestrator() -> Orchestrator {
        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        cairn_fleet::project_services::testing::seed_project(&local).await;
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn run_of_job(orch: &Orchestrator, id: &str, number: i64) {
        let db = &orch.db.local;
        db.execute(
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES(?1, 'p', ?2, 'I', 'active', 'active', 'none', 1, 1)",
            (id, number),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
             VALUES(?1, 'rec', ?1, 'p', 'running', 1, 1, '{}')",
            (id,),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, status, agent_config_id, created_at, updated_at)
             VALUES(?1, 'p', ?1, ?1, 'builder', 'running', 'build', 1, 1)",
            (id,),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
             VALUES(?1, ?1, 'p', ?1, 'running', 1, 1)",
            (id,),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn the_actor_is_whoever_the_runner_admitted() {
        let orch = orchestrator().await;
        run_of_job(&orch, "run-a", 1).await;
        let terminal = |creator: Option<&str>| {
            Issuer::Terminal(TerminalIssuer {
                relay_id: ResidentRelayId("relay".into()),
                uri: "cairn://p/cairn/terminal/dev".into(),
                created_by_run_id: creator.map(str::to_string),
            })
        };
        assert_eq!(
            launch_actor(&orch, None).await.unwrap(),
            LaunchActor::Operator
        );
        assert_eq!(
            launch_actor(&orch, Some(&terminal(None))).await.unwrap(),
            LaunchActor::Operator,
            "a terminal no run created was started by the app or /api/invoke"
        );
        assert_eq!(
            launch_actor(&orch, Some(&Issuer::Run("run-a".into())))
                .await
                .unwrap(),
            job("run-a")
        );
        assert_eq!(
            launch_actor(&orch, Some(&terminal(Some("run-a"))))
                .await
                .unwrap(),
            job("run-a")
        );
        launch_actor(&orch, Some(&Issuer::Run("run-unknown".into())))
            .await
            .unwrap_err();
    }
}
