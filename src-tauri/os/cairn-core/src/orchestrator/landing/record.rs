//! Durable bookkeeping that follows an accepted landing.

use super::bind;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// Add a Cairn-written comment to `issue_id`. A failure is logged: the comment
/// reports something already done.
pub async fn comment_on_issue(orch: &Orchestrator, db: &LocalDb, issue_id: &str, content: &str) {
    let (issue, text) = (issue_id.to_string(), content.to_string());
    let commented = db
        .write(move |conn| {
            let (issue, text) = (issue.clone(), text.clone());
            Box::pin(async move {
                cairn_core_base::issues::comments::insert_conn(
                    conn,
                    &cairn_common::ids::mint_child(&issue),
                    &issue,
                    &text,
                    "agent",
                    now_secs(),
                )
                .await
                .map(|_| ())
            })
        })
        .await;
    match commented {
        Ok(()) => {
            let _ = orch.services.emitter.emit(
                "db-change",
                serde_json::json!({"table": "comments", "action": "insert"}),
            );
        }
        Err(error) => log::warn!("the comment on issue {issue_id} was not written: {error}"),
    }
}

fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

/// One `landing_allocations` row per value `plan` allocated, for the landing
/// of `branch` that put `landed_commit` on the default branch. A failure is
/// logged and never undoes the landing, whose commit already says what it
/// bound.
pub async fn insert_allocations(
    orch: &Orchestrator,
    project_id: &str,
    issue_id: Option<&str>,
    branch: &str,
    landed_commit: Option<&str>,
    plan: &bind::BindPlan,
) {
    let now = now_secs();
    for allocation in &plan.allocations {
        let written = orch
            .db
            .local
            .execute(
                "INSERT INTO landing_allocations
                   (id, project_id, kind, value, name, provisional, issue_id, branch,
                    landed_commit, allocated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                cairn_db::turso::params![
                    uuid::Uuid::new_v4().to_string(),
                    project_id,
                    allocation.kind.as_str(),
                    i64::try_from(allocation.value).unwrap_or(i64::MAX),
                    allocation.name.as_str(),
                    allocation.provisional.as_str(),
                    issue_id,
                    branch,
                    landed_commit,
                    now,
                ],
            )
            .await;
        if let Err(error) = written {
            log::warn!(
                "landing: `{branch}` landed as {} {}, but the allocation was not recorded: {error}",
                allocation.kind,
                allocation.name
            );
        }
    }
}
