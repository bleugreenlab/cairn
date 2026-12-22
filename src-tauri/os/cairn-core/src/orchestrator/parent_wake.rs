use cairn_attention::runtime::{DeliveryOutcome, DeliveryRequest};

use crate::orchestrator::{attention_push, Orchestrator};
use cairn_core_base::storage::{run_db_blocking, LocalDb};

pub fn load_parent_job(db: &LocalDb, child_issue_id: &str) -> Result<Option<String>, String> {
    let child_issue_id = child_issue_id.to_string();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let child_issue_id = child_issue_id.clone();
            Box::pin(async move {
                crate::orchestrator::wakes::coordinating_job_for_child(conn, &child_issue_id).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

pub(crate) async fn queue_passive_parent_push(
    db: &LocalDb,
    child_issue_id: &str,
    content_ref: &str,
    key: &str,
    fingerprint: &str,
) -> Result<bool, String> {
    let Some(parent_job_id) = load_parent_job(db, child_issue_id)? else {
        return Ok(false);
    };
    if crate::threads::is_dormant_thread_session(db, &parent_job_id).await {
        return Ok(false);
    }
    let latest = attention_push::latest_push_fingerprint(db, &parent_job_id, key)
        .await
        .map_err(|error| error.to_string())?;
    if latest.as_ref().and_then(|value| value.as_deref()) == Some(fingerprint) {
        return Ok(false);
    }
    attention_push::push_with_fingerprint(
        db,
        &parent_job_id,
        content_ref,
        attention_push::Wake::Passive,
        attention_push::Boundary::Event,
        key,
        Some(fingerprint),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(true)
}

pub(crate) async fn deliver_direct(
    orch: &Orchestrator,
    request: DeliveryRequest<'_>,
) -> DeliveryOutcome {
    let job_id = request.job_id;
    let short = &job_id[..job_id.len().min(8)];
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    if crate::threads::is_dormant_thread_session(&owning, job_id).await {
        log::debug!("skipped attention for job {short}: its thread is closed");
        return DeliveryOutcome::Refused("its thread is closed".to_string());
    }
    let run = match crate::messages::delivery::latest_run_for_job_async(&owning, job_id).await {
        Ok(run) => run,
        Err(error) => return DeliveryOutcome::Failed(error),
    };
    let receipts = request.receipts.to_vec();
    if run.is_none() && !request.request_settlement {
        if request.urgency == crate::messages::queued::DeliveryUrgency::Passive {
            return DeliveryOutcome::Refused(
                "it has never run, so no next run exists for a passive line to ride along with"
                    .to_string(),
            );
        }
        let carried = request.operator_message_id.or(request.input_message_id);
        let resume = (carried.is_some() || request.reporter_uri.is_some()).then(|| {
            crate::execution::jobs::ResumeContext {
                goal_reactivation: request
                    .operator_message_id
                    .map(crate::execution::jobs::GoalReactivation::operator_message),
                carried_thread_message_id: carried.map(str::to_owned),
                reporter_uri: request.reporter_uri.map(str::to_owned),
                ..Default::default()
            }
        });
        let verified = match request.operator_message_id {
            Some(id) => cairn_db::operator_deliveries::message_names_operator(&owning, id)
                .await
                .unwrap_or_else(|error| {
                    log::warn!("could not read who wrote message {id}: {error}");
                    false
                }),
            None => false,
        };
        let message = if verified {
            crate::execution::jobs::ResumeMessage::operator(request.message)
        } else if request.sender.is_some() || carried.is_some() {
            crate::execution::jobs::ResumeMessage::peer(request.message)
        } else {
            crate::execution::jobs::ResumeMessage::cairn(request.message)
        };
        return match crate::execution::jobs::continue_job_impl(
            request.cause,
            orch,
            job_id,
            Some(message),
            None,
            resume,
        ) {
            Ok(_) => {
                log::info!("launched job {short} for an attention delivery");
                if !receipts.is_empty() {
                    if let Err(error) = cairn_attention::wakes::settle_receipts(
                        &orch.db.local,
                        &receipts,
                        job_id,
                        None,
                        None,
                    )
                    .await
                    {
                        log::warn!("settling receipts for launched job {short}: {error}");
                    }
                }
                DeliveryOutcome::Launched {
                    job_id: job_id.to_string(),
                }
            }
            Err(error) => DeliveryOutcome::Failed(format!("could not launch job {short}: {error}")),
        };
    }
    let message_id = request
        .message_id
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let settle_here = !receipts.is_empty() && std::sync::Arc::ptr_eq(&owning, &orch.db.local);
    let written = owning
        .write(|conn| {
            let (job, run, message_id, receipts) = (
                job_id.to_string(),
                run.clone(),
                message_id.clone(),
                receipts.clone(),
            );
            let sender = request.sender.unwrap_or("system").to_string();
            let content = request.message.to_string();
            let operator = request.operator_message_id.map(str::to_owned);
            let input = request.input_message_id.map(str::to_owned);
            let urgency = request.urgency;
            let reporter = request.reporter_uri.map(str::to_owned);
            Box::pin(async move {
                let (push_id, _) = cairn_attention::direct::settle_direct_for_job_conn(
                    conn,
                    &job,
                    run.as_deref(),
                    &sender,
                    &content,
                    urgency,
                    &message_id,
                    operator
                        .as_deref()
                        .map(cairn_attention::push::DirectTrigger::Operator)
                        .or(input
                            .as_deref()
                            .map(cairn_attention::push::DirectTrigger::Input))
                        .or(reporter
                            .as_deref()
                            .map(cairn_attention::push::DirectTrigger::Reporter)),
                    request.cause,
                )
                .await?;
                if settle_here {
                    cairn_attention::wakes::settle_receipts_conn(
                        conn,
                        &receipts,
                        &job,
                        Some(&message_id),
                        Some(&push_id),
                    )
                    .await?;
                }
                Ok(push_id)
            })
        })
        .await;
    let push_id = match written {
        Ok(push_id) => push_id,
        Err(error) => {
            return DeliveryOutcome::Failed(format!(
                "could not persist the direct for job {short}: {error}"
            ))
        }
    };
    if !settle_here && !receipts.is_empty() {
        if let Err(error) = cairn_attention::wakes::settle_receipts(
            &orch.db.local,
            &receipts,
            job_id,
            Some(&message_id),
            Some(&push_id),
        )
        .await
        {
            log::warn!("settling receipts of direct {message_id} for job {short}: {error}");
        }
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "messages", "action": "insert"}),
    );
    orch.notifier.emit_change("attention_pushes");
    match crate::messages::delivery::nudge_job_for_urgency(orch, job_id, request.urgency) {
        Ok(_) => log::info!(
            "queued attention direct {message_id} for job {short} with {} urgency",
            request.urgency.as_str()
        ),
        Err(error) => log::warn!("failed to nudge job {short} for attention: {error}"),
    }
    DeliveryOutcome::Persisted {
        message_id,
        job_id: job_id.to_string(),
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use cairn_core_base::storage::{LocalDb, RowExt};
    use cairn_db::turso::params;

    async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("parent-wake.db").await
    }

    async fn seed_parent_child(db: &LocalDb, parent_status: &str) {
        let parent_status = parent_status.to_string();
        db.write(|conn| {
            let parent_status = parent_status.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
                     VALUES('parent', 'p', 1, 'Parent', 'backlog', 'backlog', 'none', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at, parent_issue_id)
                     VALUES('child', 'p', 2, 'Child', 'backlog', 'backlog', 'none', 2, 2, 'parent')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
                     VALUES('parent-job', 'p', 'parent', ?1, 'session-parent', 3, 3)",
                    params![parent_status.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn passive_parent_push_is_fingerprinted_and_never_rousing() {
        let db = migrated_db().await;
        seed_parent_child(&db, "complete").await;

        assert!(queue_passive_parent_push(
            &db,
            "child",
            "cairn://p/proj/2/1/builder/checks",
            "turn-checks-infrastructure:child",
            "state-a",
        )
        .await
        .unwrap());
        assert!(!queue_passive_parent_push(
            &db,
            "child",
            "cairn://p/proj/2/1/builder/checks",
            "turn-checks-infrastructure:child",
            "state-a",
        )
        .await
        .unwrap());
        assert!(queue_passive_parent_push(
            &db,
            "child",
            "cairn://p/proj/2/1/builder/checks",
            "turn-checks-infrastructure:child",
            "state-b",
        )
        .await
        .unwrap());

        let row = db
            .query_one(
                "SELECT wake, fingerprint, COUNT(*) OVER () FROM attention_pushes
                 WHERE recipient = 'parent-job' AND key = 'turn-checks-infrastructure:child'
                 ORDER BY created_at DESC LIMIT 1",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(row, ("passive".to_string(), "state-b".to_string(), 1));
    }

    #[tokio::test]
    async fn a_closed_parent_thread_takes_no_passive_push_and_reopening_restores_it() {
        let db = migrated_db().await;
        seed_parent_child(&db, "complete").await;
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','general','closed','none',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, node_name, uri_segment,
                              current_session_id, created_at, updated_at)
               VALUES('thread-job','t','p','idle','thread','thread','session-thread',3,3);
             UPDATE issues SET parent_issue_id = NULL, parent_thread_id = 't' WHERE id = 'child';",
        )
        .await
        .unwrap();

        let push = || {
            queue_passive_parent_push(
                &db,
                "child",
                "cairn://p/proj/2/1/builder/checks",
                "turn-checks-infrastructure:child",
                "state-a",
            )
        };
        assert!(!push().await.unwrap(), "a closed thread takes no push");
        assert_eq!(
            db.query_one("SELECT COUNT(*) FROM attention_pushes", (), |row| row
                .i64(0))
                .await
                .unwrap(),
            0,
            "and nothing is persisted for it to find on reopen"
        );

        db.execute("UPDATE threads SET status='active' WHERE id='t'", ())
            .await
            .unwrap();
        assert!(push().await.unwrap(), "reopening restores the push path");
        assert_eq!(
            db.query_one(
                "SELECT recipient FROM attention_pushes LIMIT 1",
                (),
                |row| row.text(0)
            )
            .await
            .unwrap(),
            "thread-job"
        );
    }

    #[tokio::test]
    async fn load_parent_job_ignores_failed_parent_jobs() {
        let db = migrated_db().await;
        seed_parent_child(&db, "failed").await;

        assert!(load_parent_job(&db, "child").unwrap().is_none());
    }

    #[tokio::test]
    async fn load_parent_job_ignores_delegated_sub_task_jobs() {
        let db = migrated_db().await;
        seed_parent_child(&db, "complete").await;

        db.execute(
            "INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, parent_job_id, created_at, updated_at)
             VALUES('subtask-job', 'p', 'parent', 'complete', 'session-subtask', 'parent-job', 9, 9)",
            (),
        )
        .await
        .unwrap();

        assert_eq!(
            load_parent_job(&db, "child").unwrap().as_deref(),
            Some("parent-job"),
        );
    }

    #[tokio::test]
    async fn load_parent_job_prefers_recorded_spawning_job() {
        let db = migrated_db().await;
        seed_parent_child(&db, "complete").await;
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
            VALUES('other-root', 'p', 'parent', 'running', 'session-other', 50, 50);
            UPDATE issues SET parent_job_id = 'parent-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            load_parent_job(&db, "child").unwrap().as_deref(),
            Some("parent-job"),
        );
    }

    #[tokio::test]
    async fn load_parent_job_drops_a_spawner_whose_execution_was_superseded() {
        let db = migrated_db().await;
        seed_parent_child(&db, "idle").await;
        db.execute_script(
            "
            -- CAIRN-4665: an issue has at most ONE canonical execution, enforced
            -- by a partial unique index. The retired attempt says so explicitly
            -- rather than being inferred from its lower `seq`, which is exactly
            -- the generalization this fixture's contract now rests on.
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
              VALUES('e1', 'r', 'parent', 'p', 'complete', 1, 1, 'superseded');
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
              VALUES('e2', 'r', 'parent', 'p', 'running', 10, 2, 'canonical');
            UPDATE jobs SET execution_id = 'e1' WHERE id = 'parent-job';
            INSERT INTO jobs(id, project_id, issue_id, execution_id, status, current_session_id, started_at, created_at, updated_at)
              VALUES('parent-job-2', 'p', 'parent', 'e2', 'running', 'session-2', 11, 10, 10);
            UPDATE issues SET parent_job_id = 'parent-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            load_parent_job(&db, "child").unwrap().as_deref(),
            Some("parent-job-2"),
        );
    }

    #[tokio::test]
    async fn load_parent_job_edge_falls_back_when_spawner_unresumable() {
        let db = migrated_db().await;
        seed_parent_child(&db, "complete").await;
        db.execute_script(
            "
            INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at)
            VALUES('dead-job', 'p', 'parent', 'failed', 'session-dead', 40, 40);
            UPDATE issues SET parent_job_id = 'dead-job' WHERE id = 'child';
            ",
        )
        .await
        .unwrap();

        assert_eq!(
            load_parent_job(&db, "child").unwrap().as_deref(),
            Some("parent-job"),
        );
    }
}
