use crate::orchestrator::Orchestrator;
use cairn_common::protocol::CallbackRequest;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::turso::params;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Actor {
    pub kind: String,
    pub id: Option<String>,
}

pub(crate) async fn request_actor(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<Actor, String> {
    if request.is_desktop_operator() {
        return Ok(Actor {
            kind: "operator".into(),
            id: None,
        });
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await.map_err(|error| format!("Cannot authorize execution withdrawal: {error}. Use the verified operator or the execution's filing node/actual parent thread."))?;
    let (context, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    let direct_thread = cairn_uri::parse_uri(&agent.home)
        .as_ref()
        .and_then(cairn_uri::thread_root)
        .is_some();
    Ok(match context.thread_id.filter(|_| direct_thread) {
        Some(id) => Actor {
            kind: "thread".into(),
            id: Some(id),
        },
        None => Actor {
            kind: "node".into(),
            id: Some(agent.job_id),
        },
    })
}

fn authorized(actor: &Actor, kind: Option<&str>, id: Option<&str>, parent: Option<&str>) -> bool {
    actor.kind == "operator"
        || (actor.id.is_some() && kind == Some(actor.kind.as_str()) && id == actor.id.as_deref())
        || (actor.kind == "thread" && actor.id.is_some() && actor.id.as_deref() == parent)
}

fn require_authorized(
    actor: &Actor,
    kind: Option<&str>,
    filer: Option<&str>,
    parent: Option<&str>,
    label: &str,
    act: &str,
) -> DbResult<()> {
    if authorized(actor, kind, filer, parent) {
        return Ok(());
    }
    let legacy = if kind.is_none() {
        format!(" This legacy execution has no trustworthy filing principal, so filer authority cannot be established; only its actual parent thread or the verified operator may {act} it.")
    } else {
        String::new()
    };
    Err(DbError::Internal(format!(
        "Refusing to {act} {label}: only its authenticated filing node/thread, its issue's actual parent thread, or the verified operator may {act} it.{legacy}"
    )))
}

pub(crate) async fn authorize_conn(
    conn: &TrackedConnection,
    execution: &str,
    actor: &Actor,
    label: &str,
    act: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT e.filing_principal_kind, e.filing_principal_id, i.parent_thread_id
               FROM executions e JOIN issues i ON i.id = e.issue_id WHERE e.id = ?1",
            params![execution],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal(format!("{label} not found")))?;
    let (kind, filer, parent) = (row.opt_text(0)?, row.opt_text(1)?, row.opt_text(2)?);
    drop(rows);
    require_authorized(
        actor,
        kind.as_deref(),
        filer.as_deref(),
        parent.as_deref(),
        label,
        act,
    )
}

async fn validate_conn(
    conn: &TrackedConnection,
    execution: &str,
    actor: &Actor,
    label: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT e.issue_id, e.lifecycle, e.released_at,
                e.filing_principal_kind, e.filing_principal_id, i.parent_thread_id,
                EXISTS(SELECT 1 FROM execution_gates g WHERE g.execution_id = e.id),
                EXISTS(SELECT 1 FROM jobs j WHERE j.execution_id = e.id),
                e.status
           FROM executions e JOIN issues i ON i.id = e.issue_id WHERE e.id = ?1",
            params![execution],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal(format!("{label} not found")))?;
    let issue = row.text(0)?;
    let lifecycle = row.text(1)?;
    let released = row.opt_i64(2)?.is_some();
    let kind = row.opt_text(3)?;
    let filer = row.opt_text(4)?;
    let parent = row.opt_text(5)?;
    let gates = row.i64(6)? != 0;
    let jobs = row.i64(7)? != 0;
    let status = row.text(8)?;
    drop(rows);
    require_authorized(
        actor,
        kind.as_deref(),
        filer.as_deref(),
        parent.as_deref(),
        label,
        "withdraw",
    )?;
    if lifecycle == "withdrawn" {
        return Err(DbError::Internal(format!(
            "{label} is already withdrawn; nothing changed."
        )));
    }
    if lifecycle == "superseded" {
        return Err(DbError::Internal(format!(
            "{label} was superseded and cannot be withdrawn."
        )));
    }
    if released || jobs {
        let mut rows = conn.query(
            "SELECT id FROM jobs WHERE execution_id = ?1 ORDER BY parent_job_id IS NOT NULL, created_at, id",
            params![execution],
        ).await?;
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await? {
            ids.push(row.text(0)?);
        }
        drop(rows);
        let mut nodes = Vec::new();
        for id in ids {
            if let Some(uri) =
                cairn_core_base::jobs::queries::home_uri_for_job_conn(conn, &id).await?
            {
                nodes.push(format!("{uri} PATCH {{action:\"stop\"}}"));
            }
        }
        let stop = if nodes.is_empty() {
            "Read the execution's jobs and PATCH the actual node URI with {action:\"stop\"}."
                .to_string()
        } else {
            nodes.join("; ")
        };
        return Err(DbError::Internal(format!(
            "{label} has released or started and cannot be withdrawn. {stop}. Stop parks a running node; it does not withdraw an execution."
        )));
    }
    if !matches!(lifecycle.as_str(), "pending" | "canonical" | "parallel")
        || matches!(
            status.as_str(),
            "complete" | "failed" | "cancelled" | "withdrawn" | "superseded"
        )
        || !gates
    {
        return Err(DbError::Internal(format!(
            "{label} is not live, held and unreleased. Only an execution still held by gates can be withdrawn."
        )));
    }
    Ok(issue)
}

pub(crate) async fn cancel(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &str,
    actor: Actor,
    label: &str,
    preview: bool,
) -> Result<String, String> {
    let execution_owned = execution.to_string();
    let label_owned = label.to_string();
    if preview {
        db.read(move |conn| {
            let (execution, actor, label) =
                (execution_owned.clone(), actor.clone(), label_owned.clone());
            Box::pin(async move {
                validate_conn(conn, &execution, &actor, &label)
                    .await
                    .map(|_| ())
            })
        })
        .await
        .map_err(|error| error.to_string())?;
        return Ok(format!(
            "Would withdraw {label}; remove its gates without starting or stopping any node."
        ));
    }
    let now = orch.services.clock.now();
    db.write(move |conn| {
        let (execution, actor, label) =
            (execution_owned.clone(), actor.clone(), label_owned.clone());
        Box::pin(async move { withdraw_conn(conn, &execution, &actor, &label, now).await })
    })
    .await
    .map_err(|error| error.to_string())?;
    let change = crate::notify::execution_db_change_for_id(db, execution, "update").await;
    let _ = orch.services.emitter.emit("db-change", change);
    let change =
        crate::notify::execution_gates_db_change_for_execution(db, execution, "delete").await;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(format!(
        "Withdrew {label}; removed every gate. No node was started or stopped."
    ))
}

async fn withdraw_conn(
    conn: &TrackedConnection,
    execution: &str,
    actor: &Actor,
    label: &str,
    now: i64,
) -> DbResult<()> {
    let issue = validate_conn(conn, execution, actor, label).await?;
    conn.execute(
        "UPDATE executions SET lifecycle = 'withdrawn', status = 'withdrawn', completed_at = ?2
          WHERE id = ?1 AND released_at IS NULL",
        params![execution, now],
    )
    .await?;
    conn.execute(
        "DELETE FROM execution_gates WHERE execution_id = ?1",
        params![execution],
    )
    .await?;
    let project_id = cairn_core_base::issues::queries::issue_project_conn(conn, &issue).await?;
    let _ =
        cairn_db::stored_status::executions::set_ungated(conn, execution, project_id.as_deref())
            .await?;
    conn.execute(
        "INSERT INTO execution_supersessions
         (id, issue_id, superseded_execution_id, successor_execution_id, reason, actor_kind, actor_ref, created_at)
         VALUES (?1, ?2, ?3, NULL, 'withdrawn', ?4, ?5, ?6)",
        params![uuid::Uuid::new_v4().to_string(), issue.as_str(), execution, actor.kind.as_str(), actor.id.as_deref(), now],
    ).await?;
    cairn_workflow::transitions::outcome::recompute_issue_status_conn(conn, &issue).await?;
    conn.on_commit(cairn_db::admission_hint::evidence_changed);
    Ok(())
}

pub async fn filing_actor(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<Option<Actor>, String> {
    if request.is_desktop_operator() || request.run_id.is_some() {
        request_actor(orch, request).await.map(Some)
    } else {
        Ok(None)
    }
}

#[cfg(feature = "test-utils")]
pub async fn request_actor_for_test(
    orch: &Orchestrator,
    request: &CallbackRequest,
) -> Result<Actor, String> {
    request_actor(orch, request).await
}

#[cfg(feature = "test-utils")]
pub async fn cancel_for_test(
    orch: &Orchestrator,
    db: &LocalDb,
    execution: &str,
    actor: Actor,
    label: &str,
    preview: bool,
) -> Result<String, String> {
    cancel(orch, db, execution, actor, label, preview).await
}

#[cfg(test)]
mod transition_order_tests {
    use super::*;
    use crate::execution::gates::sweep::testing::{count, env, execution, file};
    use crate::execution::gates::sweep::{self, ConnRelease, ReleaseCause};
    use serde_json::json;

    async fn release(db: &LocalDb, id: String) -> ConnRelease {
        db.write(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                sweep::release_conn(
                    conn,
                    &*crate::execution::creation::project_default_branches(
                        &cairn_common::paths::cairn_home(),
                    ),
                    &id,
                    100,
                    &ReleaseCause::Override {
                        principal: json!({"kind":"operator"}),
                    },
                )
                .await
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn only_one_of_withdrawal_and_release_can_win_after_stale_preflight() {
        let env = env("cancel-release-order.db").await;
        let operator = Actor {
            kind: "operator".into(),
            id: None,
        };
        let gate = json!([{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]);
        file(&env, 1, gate.clone()).await.unwrap();
        let withdrawn = execution(&env, 1).await.0;
        assert!(
            super::super::authoring::hold_state(&env.db, &withdrawn)
                .await
                .unwrap()
                .has_gates
        );
        cancel(
            &env.orch,
            &env.db,
            &withdrawn,
            operator.clone(),
            "held",
            false,
        )
        .await
        .unwrap();
        assert!(matches!(
            release(&env.db, withdrawn).await,
            ConnRelease::NotHeld
        ));
        assert_eq!(execution(&env, 1).await.3, 0);

        file(&env, 2, gate).await.unwrap();
        let released = execution(&env, 2).await.0;
        cancel(
            &env.orch,
            &env.db,
            &released,
            operator.clone(),
            "held",
            true,
        )
        .await
        .unwrap();
        assert!(matches!(
            release(&env.db, released.clone()).await,
            ConnRelease::Released(_)
        ));
        assert!(
            cancel(&env.orch, &env.db, &released, operator, "held", false)
                .await
                .unwrap_err()
                .contains("cannot be withdrawn")
        );
        assert!(execution(&env, 2).await.3 > 0);
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE reason='withdrawn'"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn replacement_and_withdrawal_preserve_exactly_the_committed_winner() {
        let env = env("cancel-replacement-order.db").await;
        let operator = Actor {
            kind: "operator".into(),
            id: None,
        };
        let gate = json!([{"fact":"clock","notBefore":"2099-01-01T00:00:00Z"}]);
        file(&env, 1, gate.clone()).await.unwrap();
        let old = execution(&env, 1).await.0;
        cancel(&env.orch, &env.db, &old, operator.clone(), "held", true)
            .await
            .unwrap();
        file(&env, 1, gate.clone()).await.unwrap();
        assert!(
            cancel(&env.orch, &env.db, &old, operator.clone(), "held", false)
                .await
                .unwrap_err()
                .contains("superseded")
        );
        let newest = execution(&env, 1).await.0;
        cancel(&env.orch, &env.db, &newest, operator, "held", false)
            .await
            .unwrap();
        file(&env, 1, gate).await.unwrap();
        assert_eq!(execution(&env, 1).await.1, "held");
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM executions WHERE lifecycle='pending' AND issue_id='i1'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE reason='withdrawn'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &env,
                "SELECT COUNT(*) FROM execution_supersessions WHERE reason='successor_created'"
            )
            .await,
            1
        );
    }
}
