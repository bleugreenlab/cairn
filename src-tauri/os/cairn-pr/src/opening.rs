//! Bounded observation of publication already owned by the recipe.
use cairn_core::internal::storage::{DbError, LocalDb, RowExt};
use cairn_core::merge_requests::context::{
    query_mr_context_for_job, try_resolve_mr_context_for_job, MrContext,
};
use cairn_core::models::{ExecutionSnapshot, RecipeNodeType};
use cairn_db::turso::params;
use std::time::Duration;

#[derive(Clone)]
struct Target {
    execution: String,
    node: String,
    project: String,
    number: i32,
    seq: i32,
    fallback_segment: String,
    first_class: bool,
}

struct Opening {
    uri: String,
    status: String,
    error: Option<String>,
    live: bool,
    context: Option<MrContext>,
}

async fn target(db: &LocalDb, job_id: &str) -> Result<Option<Target>, String> {
    let job_id = job_id.to_owned();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT j.recipe_node_id,e.id,e.snapshot,p.key,i.number,e.seq
                 FROM jobs j JOIN executions e ON e.id=j.execution_id
                 JOIN projects p ON p.id=e.project_id
                 JOIN issues i ON i.id=e.issue_id WHERE j.id=?1",
                    params![job_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let source = row.opt_text(0)?;
            let snapshot: ExecutionSnapshot = serde_json::from_str(&row.text(2)?)
                .map_err(|e| DbError::Row(format!("invalid execution snapshot JSON: {e}")))?;
            let targets: Vec<_> = snapshot
                .recipe
                .nodes
                .iter()
                .filter(|node| {
                    (node.node_type == RecipeNodeType::Pr
                        || (node.node_type == RecipeNodeType::Action
                            && node
                                .action_config
                                .as_ref()
                                .is_some_and(|c| c.action == "create_pr")))
                        && snapshot.recipe.edges.iter().any(|edge| {
                            Some(edge.source_node_id.as_str()) == source.as_deref()
                                && edge.target_node_id == node.id
                                && edge.edge_type.to_string() == "context"
                        })
                })
                .collect();
            // Multiple directly connected PR steps do not identify one publication.
            if targets.len() != 1 {
                return Ok(None);
            }
            let node = targets[0];
            Ok(Some(Target {
                execution: row.text(1)?,
                node: node.id.clone(),
                project: row.text(3)?,
                number: row.i64(4)? as i32,
                seq: row.i64(5)? as i32,
                fallback_segment: cairn_workflow::node_segments::node_segment_base(
                    None,
                    Some(&node.name),
                    Some(&node.id),
                ),
                first_class: node.node_type == RecipeNodeType::Pr,
            }))
        })
    })
    .await
    .map_err(|e| format!("Could not inspect PR publication: {e}"))
}

async fn opening(db: &LocalDb, job_id: &str, target: &Target) -> Result<Opening, String> {
    let job_id = job_id.to_owned();
    db.read(|conn| {
        let target = target.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut executions = conn
                .query(
                    concat!(
                        "SELECT e.status IN ('running','paused') AND ",
                        cairn_db::live_execution_sql!(),
                        " FROM executions e WHERE e.id=?1"
                    ),
                    params![target.execution.as_str()],
                )
                .await?;
            let live = executions
                .next()
                .await?
                .map(|row| row.i64(0))
                .transpose()?
                .unwrap_or(0)
                != 0;
            let mut runs = conn
                .query(
                    "SELECT id,parent_job_id,status,error_message,uri_segment FROM action_runs
                 WHERE execution_id=?1 AND recipe_node_id=?2
                 ORDER BY created_at DESC,id DESC LIMIT 1",
                    params![target.execution.as_str(), target.node.as_str()],
                )
                .await?;
            let (run_id, parent, status, error, segment) = match runs.next().await? {
                Some(run) => (
                    Some(run.text(0)?),
                    run.opt_text(1)?,
                    run.text(2)?,
                    run.opt_text(3)?,
                    run.opt_text(4)?,
                ),
                None => (None, None, "pending".into(), None, None),
            };
            let mut context = query_mr_context_for_job(conn, &job_id).await?;
            if context.is_none() {
                if let Some(parent) = parent {
                    context = query_mr_context_for_job(conn, &parent).await?;
                }
            }
            if context.is_none() {
                if let Some(run_id) = run_id {
                    context = query_mr_context_for_job(conn, &run_id).await?;
                }
            }
            let uri = cairn_uri::build_node_uri(
                &target.project,
                target.number,
                target.seq,
                segment.as_deref().unwrap_or(&target.fallback_segment),
            );
            Ok(Opening {
                uri,
                status,
                error,
                live,
                context,
            })
        })
    })
    .await
    .map_err(|e| format!("Could not inspect PR publication: {e}"))
}

/// Resolve a stable existing PR immediately, or observe its exact publication
/// for at most sixty seconds. Observation never starts or retries publication.
/// The caller supplies the database that owns the producing job.
pub async fn resolve_artifact_pr_context(
    db: &LocalDb,
    job_id: &str,
    wait: bool,
) -> Result<(MrContext, Option<String>), String> {
    // Recent publication attempts settled within 39 seconds; allow room for the tail.
    resolve_with_timeout(db, job_id, wait, Duration::from_secs(60)).await
}

async fn resolve_with_timeout(
    db: &LocalDb,
    job_id: &str,
    wait: bool,
    timeout: Duration,
) -> Result<(MrContext, Option<String>), String> {
    resolve_observing(db, job_id, wait, timeout, || {}).await
}

async fn resolve_observing(
    db: &LocalDb,
    job_id: &str,
    wait: bool,
    timeout: Duration,
    mut on_wait: impl FnMut(),
) -> Result<(MrContext, Option<String>), String> {
    let existing = try_resolve_mr_context_for_job(db, job_id).await?;
    if !wait {
        if let Some(context) = existing.clone() {
            return Ok((context, None));
        }
    }
    let Some(target) = target(db, job_id).await? else {
        return existing.map(|context| (context, None)).ok_or_else(||
            "No PR is available. This execution recipe has no unambiguous PR-opening step connected to this producer, so nothing will open its PR. Change the recipe and start a new execution, then repeat the same call.".into());
    };
    let deadline = tokio::time::Instant::now() + timeout;
    let mut waited = false;
    loop {
        let node = opening(db, job_id, &target).await?;
        let pending = matches!(node.status.as_str(), "pending" | "running");
        // A row is inserted before the opener fires ports and settles the node.
        // Acting in that window lets late opening settlement overwrite resolution.
        if !pending {
            if let Some(context) = node.context {
                let note = if waited {
                    let identity = if !context.pr_url.is_empty() {
                        context.pr_url.clone()
                    } else if let Some(number) = context.github_pr_number {
                        format!("PR #{number}")
                    } else {
                        format!("local PR record {}", context.mr_id)
                    };
                    Some(format!(
                        "Waited for {} to finish opening {identity}.",
                        node.uri
                    ))
                } else {
                    None
                };
                return Ok((context, note));
            }
        }
        if !pending {
            let detail = node
                .error
                .as_deref()
                .unwrap_or("No further publication is scheduled");
            if node.status == "failed" && target.first_class && node.live {
                return Err(format!("PR publication at {} failed to open the PR: {detail}. Retry publication by patching that node with {{action:\"retry\"}}, then repeat the same call.", node.uri));
            }
            return Err(format!("PR publication at {} ended without creating an available PR ({}): {detail}. Nothing will open a PR for this attempt. Start a new execution or change the recipe, then repeat the same call.", node.uri, node.status));
        }
        if !node.live {
            return Err(format!("PR publication at {} is not active because its execution has stopped or was superseded. Start a new execution, then repeat the same call.", node.uri));
        }
        let opening_state = if node.status == "pending" {
            "has not started opening"
        } else {
            "is still opening"
        };
        if !wait {
            return Err(format!("The PR {opening_state} at {} ({}). Repeat the same call after publication finishes; preview does not wait.", node.uri, node.status));
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!("The PR {opening_state} at {} ({}) after waiting. Repeat the same call to wait again.{}", node.uri, node.status,
                node.error.map(|e| format!(" Publication detail: {e}")).unwrap_or_default()));
        }
        waited = true;
        on_wait();
        // Each database read above has released its connection before this sleep.
        tokio::time::sleep(Duration::from_millis(200).min(deadline - now)).await;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::storage::migrated_test_db;
    use cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job;

    async fn migrated_db() -> LocalDb {
        migrated_test_db("reconcile-test.db").await
    }

    async fn pending_db() -> LocalDb {
        let db = migrated_db().await;
        seed_pr_node_merge_request_for_artifact_job(&db).await;
        db.execute_script(
            "CREATE TABLE saved_mr AS SELECT * FROM merge_requests;
             DELETE FROM merge_requests;
             UPDATE projects SET key='PROJ';
             UPDATE action_runs SET status='running',uri_segment='publish-change';",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn existing_row_waits_only_while_opening_runs() {
        let db = migrated_db().await;
        seed_pr_node_merge_request_for_artifact_job(&db).await;
        db.execute("UPDATE action_runs SET status='running'", ())
            .await
            .unwrap();
        let (context, note) = resolve_artifact_pr_context(&db, "builder-job", false)
            .await
            .unwrap();
        assert_eq!(context.mr_id, "mr-pr-node");
        assert!(note.is_none());
        let error = resolve_with_timeout(&db, "builder-job", true, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains("after waiting"), "{error}");
        db.execute("UPDATE action_runs SET status='blocked'", ())
            .await
            .unwrap();
        let (_, note) = resolve_artifact_pr_context(&db, "builder-job", true)
            .await
            .unwrap();
        assert!(note.is_none());
    }

    #[tokio::test]
    async fn preview_and_timeout_name_the_exact_node() {
        let db = pending_db().await;
        for wait in [false, true] {
            let mut waits = 0;
            let error =
                resolve_observing(&db, "builder-job", wait, Duration::from_millis(30), || {
                    waits += 1
                })
                .await
                .unwrap_err();
            assert!(
                error.contains("cairn://p/proj/3/1/publish-change"),
                "{error}"
            );
            assert!(error.contains("Repeat the same call"), "{error}");
            if !wait {
                assert_eq!(waits, 0);
            }
            assert_eq!(
                db.query_opt_text("SELECT status FROM action_runs", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("running")
            );
            assert!(error.contains(if wait {
                "after waiting"
            } else {
                "preview does not wait"
            }));
        }
    }

    #[tokio::test]
    async fn failed_and_complete_without_pr_explain_recovery() {
        let db = pending_db().await;
        for status in ["failed", "complete"] {
            db.execute(
                "UPDATE action_runs SET status=?1,error_message='remote refused publication'",
                params![status],
            )
            .await
            .unwrap();
            let error = resolve_artifact_pr_context(&db, "builder-job", true)
                .await
                .unwrap_err();
            assert!(
                error.contains("cairn://p/proj/3/1/publish-change"),
                "{error}"
            );
            assert!(error.contains("remote refused publication"), "{error}");
            assert!(
                error.contains(if status == "failed" {
                    "Retry publication"
                } else {
                    "Start a new execution"
                }),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn missing_target_does_not_wait_for_an_unrelated_pr() {
        let db = pending_db().await;
        db.execute("UPDATE jobs SET recipe_node_id='unrelated'", ())
            .await
            .unwrap();
        let error = resolve_artifact_pr_context(&db, "builder-job", true)
            .await
            .unwrap_err();
        assert!(error.contains("nothing will open its PR"), "{error}");
    }

    #[tokio::test]
    async fn snapshot_pending_before_action_run_has_bounded_wait() {
        let db = pending_db().await;
        db.execute("DELETE FROM action_runs", ()).await.unwrap();
        let error = resolve_with_timeout(&db, "builder-job", true, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains("cairn://p/proj/3/1/pr"), "{error}");
        assert!(error.contains("has not started opening"), "{error}");
        assert!(error.contains("after waiting"), "{error}");
    }

    #[tokio::test]
    async fn waits_through_row_creation_until_opening_is_blocked() {
        let db = pending_db().await;
        let (progress, mut observed) = tokio::sync::mpsc::unbounded_channel();
        let observe = resolve_observing(&db, "builder-job", true, Duration::from_secs(10), || {
            progress.send(()).unwrap();
        });
        let publish = async {
            observed
                .recv()
                .await
                .expect("observer is waiting without a PR");
            db.execute_script("INSERT INTO merge_requests SELECT * FROM saved_mr;")
                .await
                .unwrap();
            observed
                .recv()
                .await
                .expect("observer still waits after the row appears");
            db.execute("UPDATE action_runs SET status='blocked'", ())
                .await
                .unwrap();
        };
        let (result, ()) = tokio::join!(observe, publish);
        let (context, note) = result.unwrap();
        assert_eq!(context.mr_id, "mr-pr-node");
        assert!(note.unwrap().contains("local PR record mr-pr-node"));
        assert_eq!(
            db.query_opt_text("SELECT status FROM action_runs", ())
                .await
                .unwrap()
                .as_deref(),
            Some("blocked")
        );
    }
}
