//! Fixtures `watch_attention` shares between cairn-core's and cairn-resources' test
//! binaries; each compiles this file, using what its own tests need.

#![allow(dead_code, unused_imports)]

use cairn_core::internal::storage::DbError;
use cairn_core::internal::storage::LocalDb;
use cairn_db::turso::params;

pub async fn insert_issue(
    db: &LocalDb,
    project_id: &str,
    number: i64,
    attention: &str,
    updated_at: i64,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let project_id = project_id.to_string();
    let attention = attention.to_string();
    let row_id = id.clone();
    db.execute(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
         VALUES (?1, ?2, ?3, 'Watch test', 'active', ?4, ?5, ?5)",
        params![id.as_str(), project_id.as_str(), number, attention.as_str(), updated_at],
    )
    .await
    .unwrap();
    row_id
}

pub async fn set_status(db: &LocalDb, issue_id: &str, status: &str, updated_at: i64) {
    let issue_id = issue_id.to_string();
    let status = status.to_string();
    db.execute(
        "UPDATE issues SET status = ?1, updated_at = ?2 WHERE id = ?3",
        params![status.as_str(), updated_at, issue_id.as_str()],
    )
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// Open-PR idle wake — a builder that finished and opened a PR must wake `watch`
// even when the attention projection is still `none` (GitHub mergeability /
// check / review state unknown right after the PR is opened).
// ---------------------------------------------------------------------------

/// Seed an `(execution, job, open merge_request, /pr artifact)` chain for an
/// issue. The merge_request's GitHub fields are left NULL — the unknown-state
/// case the attention projection deliberately leaves as `none`. `mr_updated_at`
/// drives the cursor gate in the catch-up read.
pub async fn seed_open_pr(
    db: &LocalDb,
    project_id: &str,
    issue_id: &str,
    exec_seq: i64,
    node_segment: &str,
    mr_updated_at: i64,
) {
    let project_id = project_id.to_string();
    let issue_id = issue_id.to_string();
    let node_segment = node_segment.to_string();
    let short = issue_id[..issue_id.len().min(6)].to_string();
    let execution_id = format!("e-{}-{}", short, exec_seq);
    let job_id = format!("j-{}-{}", short, exec_seq);
    let mr_id = format!("mr-{}-{}", short, exec_seq);
    let artifact_id = format!("a-{}-{}", short, exec_seq);
    db.write(move |conn| {
        let project_id = project_id.clone();
        let issue_id = issue_id.clone();
        let node_segment = node_segment.clone();
        let execution_id = execution_id.clone();
        let job_id = job_id.clone();
        let mr_id = mr_id.clone();
        let artifact_id = artifact_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES (?1, 'default', ?2, ?3, 'running', 1, ?4)",
                params![
                    execution_id.as_str(),
                    issue_id.as_str(),
                    project_id.as_str(),
                    exec_seq
                ],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 'complete', ?5, ?5, 1, 1)",
                params![
                    job_id.as_str(),
                    execution_id.as_str(),
                    issue_id.as_str(),
                    project_id.as_str(),
                    node_segment.as_str()
                ],
            )
            .await?;
            // Open PR with unknown GitHub state (github_mergeable / github_review
            // / checks_status all NULL) — the reported bug scenario.
            conn.execute(
                "INSERT INTO merge_requests (
                    id, job_id, project_id, issue_id, title, source_branch, target_branch,
                    status, merge_method, opened_at, updated_at, github_pr_number, github_pr_url
                 ) VALUES (?1, ?2, ?3, ?4, 'PR', 'feature', 'main', 'open', 'squash', 1, ?5, 7,
                           'https://github.com/octo/widget/pull/7')",
                params![
                    mr_id.as_str(),
                    job_id.as_str(),
                    project_id.as_str(),
                    issue_id.as_str(),
                    mr_updated_at
                ],
            )
            .await?;
            // The builder's /pr artifact so the resolved URI is .../builder/pr.
            conn.execute(
                "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at)
                 VALUES (?1, ?2, 'pull_request', '{}', 1, 'pr', 1, 1)",
                params![artifact_id.as_str(), job_id.as_str()],
            )
            .await?;
            Ok::<_, DbError>(())
        })
    })
    .await
    .unwrap();
}
