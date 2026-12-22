use std::time::Duration;

use serde::Serialize;

use super::lifecycle::{self, EnsureRequest, PreviewSource, PreviewView};
use super::screenshots::{self, Screenshot, Viewport};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

const OPEN_WAIT: Duration = Duration::from_secs(300);

const CARD_ACTOR: &str = "operator";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewScreenshot {
    pub id: String,
    pub label: String,
    pub scene: Option<String>,
    pub state: Option<String>,
    pub theme: Option<String>,
    pub viewport: Option<Viewport>,
    pub image_uri: String,
    pub commit_id: Option<String>,
    pub captured_at: u64,
    pub stale: bool,
}

impl PreviewScreenshot {
    pub fn at_head(screenshot: Screenshot, head: Option<&str>) -> Self {
        let stale = screenshots::is_stale(screenshot.commit_id.as_deref(), head);
        Self {
            id: screenshot.id,
            label: screenshot.label,
            scene: screenshot.scene,
            state: screenshot.state,
            theme: screenshot.theme,
            viewport: screenshot.viewport,
            image_uri: screenshot.image_uri,
            commit_id: screenshot.commit_id,
            captured_at: screenshot.captured_at,
            stale,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PreviewCard {
    pub branch: String,
    pub issue_number: Option<i64>,
    pub head_commit_id: Option<String>,
    pub screenshots: Vec<PreviewScreenshot>,
}

pub async fn card_for_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
    issue_number: Option<i64>,
) -> Result<PreviewCard, String> {
    let stored = screenshots::list(&orch.db.local, project_id, branch).await?;
    let head = match screenshots::branch_head(orch, project_id, branch).await {
        Ok(head) => Some(head),
        Err(error) => {
            tracing::debug!(%error, branch, "a preview card has no branch head to compare with");
            None
        }
    };
    Ok(PreviewCard {
        branch: branch.to_string(),
        issue_number,
        screenshots: stored
            .into_iter()
            .map(|screenshot| PreviewScreenshot::at_head(screenshot, head.as_deref()))
            .collect(),
        head_commit_id: head,
    })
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
    card_for_branch(
        orch,
        &subject.project_id,
        &subject.branch,
        subject.issue_number,
    )
    .await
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
