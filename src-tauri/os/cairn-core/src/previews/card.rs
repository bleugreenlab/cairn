use std::time::Duration;

use serde::Serialize;

use super::capture::{list_captures, RouteCapture};
use super::lifecycle::{self, EnsureRequest, PreviewSource, PreviewView};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

const OPEN_WAIT: Duration = Duration::from_secs(300);

const CARD_ACTOR: &str = "operator";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewCard {
    pub branch: String,
    pub issue_number: Option<i64>,
    pub relevant: bool,
    pub preview: Option<PreviewView>,
    pub captures: Vec<RouteCapture>,
}

struct Subject {
    project_id: String,
    branch: String,
    issue_id: Option<String>,
    issue_number: Option<i64>,
}

async fn subject(orch: &Orchestrator, job_id: &str) -> Result<Subject, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let context =
        crate::merge_requests::context::resolve_merge_mr_context_for_job(&db, job_id).await?;
    let issue_number = match &context.issue_id {
        Some(issue_id) => db
            .query_opt(
                "SELECT number FROM issues WHERE id = ?1",
                (issue_id.clone(),),
                |row| row.i64(0),
            )
            .await
            .ok()
            .flatten(),
        None => None,
    };
    Ok(Subject {
        project_id: context.project_id,
        branch: context.source_branch,
        issue_id: context.issue_id,
        issue_number,
    })
}

pub async fn card(orch: &Orchestrator, job_id: &str) -> Result<PreviewCard, String> {
    let subject = subject(orch, job_id).await?;
    let relevant = match super::relevance::for_branch(orch, &subject.project_id, &subject.branch)
        .await
    {
        Ok(relevant) => relevant,
        Err(error) => {
            tracing::warn!(%error, branch = %subject.branch, "could not read what the branch changed");
            true
        }
    };
    let preview = lifecycle::get(orch, &subject.project_id, &subject.branch)
        .await
        .map_err(|error| error.to_string())?;
    let captures = list_captures(&orch.db.local, &subject.project_id, &subject.branch)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, branch = %subject.branch, "could not read preview captures");
            Vec::new()
        });
    Ok(PreviewCard {
        branch: subject.branch,
        issue_number: subject.issue_number,
        relevant,
        preview,
        captures,
    })
}

pub async fn open_from_card(orch: &Orchestrator, job_id: &str) -> Result<PreviewView, String> {
    let subject = subject(orch, job_id).await?;
    let view = lifecycle::ensure(
        orch,
        EnsureRequest {
            project_id: subject.project_id,
            branch: subject.branch,
            issue_id: subject.issue_id,
            job_id: Some(job_id.to_string()),
            routes: Vec::new(),
            source: PreviewSource::PrCard,
            actor: Some(CARD_ACTOR.to_string()),
        },
        OPEN_WAIT,
    )
    .await
    .map_err(|error| error.to_string())?;
    lifecycle::record_opened(
        orch,
        &view.project_id,
        &view.branch,
        PreviewSource::PrCard,
        Some(CARD_ACTOR.to_string()),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(view)
}
