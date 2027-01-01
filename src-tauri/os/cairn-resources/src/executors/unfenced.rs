use cairn_common::executor_protocol::ExecutorInspection;
use cairn_core::internal::fleet::unfenced;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt};

async fn running(orch: &Orchestrator, executor: &ExecutorInspection) -> DbResult<Vec<String>> {
    let db = &orch.db.local;
    let executor_id = &executor.health.identity.executor_id;
    let mut rows = Vec::new();
    for (kind, sql) in [
        (
            "terminal",
            "SELECT job_id, slug FROM job_terminals
             WHERE unfenced_executor_id = ?1 AND status != 'exited' ORDER BY created_at",
        ),
        (
            "repl",
            "SELECT job_id, slug FROM job_repls
             WHERE unfenced_executor_id = ?1 AND status = 'running' ORDER BY created_at",
        ),
    ] {
        let held = db
            .query_all(sql, (executor_id.clone(),), |row| {
                Ok((row.opt_text(0)?, row.text(1)?))
            })
            .await?;
        for (job_id, slug) in held {
            let home = match job_id {
                Some(job_id) => {
                    cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id).await?
                }
                None => None,
            };
            rows.push(match home {
                Some(home) => format!("{home}/{kind}/{slug}"),
                None => format!("{kind} `{slug}`"),
            });
        }
    }
    let workflows = db
        .query_all(
            "SELECT job_id, run_id, workflow_id FROM workflow_run
             WHERE unfenced_executor_id = ?1 ORDER BY created_at",
            (executor_id.clone(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await?;
    for (job_id, run_id, workflow_id) in workflows {
        let owning = cairn_core_base::routing::owning_db_for_run(&orch.db, &run_id)
            .await
            .unwrap_or_else(|_| db.clone());
        let status = owning
            .query_opt_text("SELECT status FROM runs WHERE id = ?1", (run_id,))
            .await?;
        if !matches!(status.as_deref(), Some("starting" | "live")) {
            continue;
        }
        let home = cairn_core_base::jobs::queries::home_uri_for_job(&owning, &job_id).await?;
        rows.push(match home {
            Some(home) => format!("workflow `{workflow_id}` ({home})"),
            None => format!("workflow `{workflow_id}`"),
        });
    }
    for request in &executor.occupancy.executing_requests {
        let unsandboxed = db
            .query_opt_text(
                "SELECT json_extract(settlement_json, '$.unfenced.executor_id')
                 FROM run_batch_detached WHERE request_id = ?1",
                (request.request_id.clone(),),
            )
            .await?;
        if unsandboxed.is_some() {
            rows.push(format!(
                "batch {}",
                cairn_core::internal::runs::batches::detached::handle_for(
                    orch,
                    &request.request_id
                )
                .await
            ));
        }
    }
    Ok(rows)
}

pub(crate) async fn section(orch: &Orchestrator, executor: &ExecutorInspection) -> String {
    let executor_id = &executor.health.identity.executor_id;
    let listed =
        cairn_config::settings::load_unfenced_executors(&orch.config_dir).is_ok_and(|entries| {
            entries
                .iter()
                .any(|entry| &entry.executor_id == executor_id)
        });
    let running = running(orch, executor).await;
    if !listed && matches!(&running, Ok(rows) if rows.is_empty()) {
        return String::new();
    }
    let mut out = String::from("\n## Running without a sandbox\n\n");
    out.push_str(&match (listed, unfenced::current(orch, executor_id).await) {
        (true, Some(_)) => format!(
            "The operator lets agents' commands run here without a sandbox when they name this machine ({}).\n",
            cairn_fleet::unfenced::SETTING
        ),
        (true, None) => format!(
            "This machine is listed in {}, but the entry has no effect: it can fence commands now, was enrolled again, or can't be listed.\n",
            cairn_fleet::unfenced::SETTING
        ),
        (false, _) => "Nothing new starts here without a sandbox. These started before the operator's entry was removed and run until they end or someone stops them.\n".to_string(),
    });
    match running {
        Ok(rows) if rows.is_empty() => out.push_str("- Nothing is running without one now.\n"),
        Ok(rows) => {
            for row in rows {
                out.push_str(&format!("- {row}: no sandbox\n"));
            }
        }
        Err(error) => out.push_str(&format!(
            "- What is running without one could not be read: {error}\n"
        )),
    }
    out
}
