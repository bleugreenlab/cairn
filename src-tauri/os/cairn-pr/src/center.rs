use std::collections::BTreeMap;

use cairn_core::execution::batched_merge::batched_merge_settings;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{BatchedMergeSettings, PendingMerge, PendingMergeState};
use cairn_core_base::merge_batches;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::{params, Row};
use serde::Serialize;

use crate::batch_coordinator::{measured_pool, Waiting};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectPullRequests {
    pub project_id: String,
    pub project_key: String,
    pub project_name: String,
    pub pull_requests: Vec<OpenPullRequest>,
    pub batch: Option<OpenBatch>,
    pub pool: Option<BatchPool>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenPullRequest {
    pub id: String,
    pub action_run_id: String,
    pub uri: String,
    pub issue_number: Option<i64>,
    pub title: String,
    pub is_local: bool,
    pub target_branch: Option<String>,
    pub merge_method: String,
    pub additions: Option<i64>,
    pub deletions: Option<i64>,
    pub opened_at: i64,
    pub pending_merge: Option<PendingMerge>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenBatch {
    pub id: String,
    pub number: i64,
    pub state: &'static str,
    pub issue: Option<String>,
    pub remediating: bool,
    pub member_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchPool {
    pub waiting: usize,
    pub oldest_enrolled_at: i64,
    pub lines: Option<u64>,
    pub rule: Option<PoolRule>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolRule {
    #[serde(flatten)]
    pub settings: BatchedMergeSettings,
    pub quorum: u32,
    pub due_at: Option<i64>,
}

struct PullRow {
    project: (String, String, String),
    job_id: String,
    addressed: bool,
    enrolled_at: Option<i64>,
    pull: OpenPullRequest,
}

const OPEN_PULLS: &str = "SELECT p.id, p.key, p.name, mr.id, mr.job_id, i.number, mr.title,
        mr.is_local, mr.merge_method, mr.additions, mr.deletions, mr.opened_at,
        e.seq, COALESCE(j.uri_segment, ar.uri_segment), parent.uri_segment,
        COALESCE(m.status, t.state), COALESCE(m.head_sha, t.head_sha),
        COALESCE(m.bounce_count, 0), bi.number, m.enrolled_at, mr.target_branch
   FROM projects p
   JOIN merge_requests mr INDEXED BY idx_mr_project_status
     ON mr.project_id = p.id AND mr.status = 'open'
   LEFT JOIN issues i ON i.id = mr.issue_id
   LEFT JOIN jobs j ON j.id = mr.job_id
   LEFT JOIN jobs parent ON parent.id = j.parent_job_id
   LEFT JOIN action_runs ar ON ar.id = mr.job_id
   LEFT JOIN executions e ON e.id = COALESCE(j.execution_id, ar.execution_id)
   LEFT JOIN batch_merge_members m
     ON m.merge_request_id = mr.id AND m.status IN ('batched', 'sealed', 'rebasing')
   LEFT JOIN issues bi ON bi.id = m.batch_issue_id
   LEFT JOIN merge_intents t ON t.merge_request_id = mr.id AND t.state <> 'settled'
  WHERE (?1 IS NULL OR p.id = ?1)
    AND NOT EXISTS (SELECT 1 FROM merge_batches b
                     WHERE b.project_id = mr.project_id AND b.state IN ('sealing', 'active')
                       AND b.branch = mr.source_branch)
  ORDER BY mr.opened_at DESC, mr.id";

fn read_pull(row: &Row) -> DbResult<PullRow> {
    let key = row.text(1)?;
    let (number, seq, segment) = (row.opt_i64(5)?, row.opt_i64(12)?, row.opt_text(13)?);
    let home = match (number, seq, segment.as_deref()) {
        (Some(number), Some(seq), Some(segment)) => Some(cairn_uri::build_job_base_uri(
            &key,
            number as i32,
            seq as i32,
            segment,
            row.opt_text(14)?.as_deref(),
        )),
        _ => None,
    };
    let uri = match (&home, number) {
        (Some(home), _) => pull_address(home),
        (None, Some(number)) => cairn_uri::build_issue_uri(&key, number as i32),
        (None, None) => cairn_uri::build_project_uri(&key),
    };
    let pending_merge = match row.opt_text(15)? {
        Some(state) => Some(PendingMerge {
            state: state.parse().map_err(DbError::internal)?,
            head_sha: row.text(16)?,
            bounce_count: row.i64(17)?,
            batch_issue: row
                .opt_i64(18)?
                .map(|number| cairn_uri::build_issue_uri(&key, number as i32)),
        }),
        None => None,
    };
    let job_id = row.text(4)?;
    Ok(PullRow {
        pull: OpenPullRequest {
            id: row.text(3)?,
            action_run_id: job_id.clone(),
            uri,
            issue_number: number,
            title: row.text(6)?,
            is_local: row.i64(7)? != 0,
            target_branch: row.opt_text(20)?,
            merge_method: row.text(8)?,
            additions: row.opt_i64(9)?,
            deletions: row.opt_i64(10)?,
            opened_at: row.i64(11)?,
            pending_merge,
        },
        project: (row.text(0)?, key, row.text(2)?),
        job_id,
        addressed: home.is_some(),
        enrolled_at: row.opt_i64(19)?,
    })
}

fn pull_address(home: &str) -> String {
    format!("{home}/create-pr")
}

impl ProjectPullRequests {
    fn new((project_id, project_key, project_name): (String, String, String)) -> Self {
        Self {
            project_id,
            project_key,
            project_name,
            pull_requests: Vec::new(),
            batch: None,
            pool: None,
        }
    }

    fn members_of(&self, issue: &str) -> Vec<String> {
        self.pull_requests
            .iter()
            .filter(|pull| {
                pull.pending_merge.as_ref().is_some_and(|pending| {
                    pending.state == PendingMergeState::Sealed
                        && pending.batch_issue.as_deref() == Some(issue)
                })
            })
            .map(|pull| pull.id.clone())
            .collect()
    }
}

pub async fn list(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Result<Vec<ProjectPullRequests>, String> {
    let mut found = Vec::new();
    for db in orch.db.all_dbs().await {
        found.extend(list_in(orch, &db, project_id).await?);
    }
    found.sort_by(|a, b| a.project_key.cmp(&b.project_key));
    Ok(found)
}

async fn list_in(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: Option<&str>,
) -> Result<Vec<ProjectPullRequests>, String> {
    let rows = db
        .query_all(OPEN_PULLS, params![project_id], read_pull)
        .await
        .map_err(|error| error.to_string())?;
    let mut projects = BTreeMap::<String, ProjectPullRequests>::new();
    let mut pools = BTreeMap::<String, Vec<(String, String, i64)>>::new();
    for mut row in rows {
        if !row.addressed {
            if let Some(home) = cairn_db::lineage::home_uri_for_job(db, &row.job_id)
                .await
                .map_err(|error| error.to_string())?
            {
                row.pull.uri = pull_address(&home);
            }
        }
        if let (Some(pending), Some(enrolled_at)) = (&row.pull.pending_merge, row.enrolled_at) {
            if pending.state == PendingMergeState::Batched {
                pools.entry(row.project.0.clone()).or_default().push((
                    row.pull.id.clone(),
                    pending.head_sha.clone(),
                    enrolled_at,
                ));
            }
        }
        projects
            .entry(row.project.0.clone())
            .or_insert_with(|| ProjectPullRequests::new(row.project))
            .pull_requests
            .push(row.pull);
    }
    for (project, batch) in merge_batches::list_open(db, project_id).await? {
        let entry = projects
            .entry(project.0.clone())
            .or_insert_with(|| ProjectPullRequests::new(project));
        let issue = batch
            .issue_number
            .map(|number| cairn_uri::build_issue_uri(&entry.project_key, number as i32));
        entry.batch = Some(OpenBatch {
            member_ids: issue
                .as_deref()
                .map(|issue| entry.members_of(issue))
                .unwrap_or_default(),
            id: batch.id,
            number: batch.seq,
            state: batch.state.as_str(),
            issue,
            remediating: batch.remediating,
        });
    }
    for (project, waiting) in pools {
        let (Some(entry), Some(oldest)) = (
            projects.get_mut(&project),
            waiting.iter().map(|(.., enrolled_at)| *enrolled_at).min(),
        ) else {
            continue;
        };
        let measured = measured_pool(
            &project,
            waiting.iter().map(|(id, head, enrolled_at)| Waiting {
                id,
                head,
                enrolled_at: *enrolled_at,
            }),
        );
        let rule = match batched_merge_settings(orch, &project).await {
            Ok(settings) => Some(PoolRule {
                settings,
                quorum: settings.quorum(),
                // WHY: a project runs one batch at a time, and the coordinator judges only what it
                // has measured, so no time is known in either case.
                due_at: measured
                    .as_deref()
                    .filter(|_| settings.enabled && entry.batch.is_none())
                    .and_then(|pulls| settings.due_at(pulls)),
            }),
            Err(error) => {
                log::warn!("Batched merge settings of {project} are unavailable: {error}");
                None
            }
        };
        entry.pool = Some(BatchPool {
            waiting: waiting.len(),
            oldest_enrolled_at: oldest,
            lines: measured.map(|pulls| pulls.iter().map(|pull| pull.lines).sum()),
            rule,
        });
    }
    Ok(projects.into_values().collect())
}
