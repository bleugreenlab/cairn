use crate::models::{Check, MergeableState, PrCache, PrDataSummary, PrState};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

/// Project an accepted local bookmark into its open pull requests. Callers hold
/// the store writer lock and pass the exact accepted head, even when export is
/// pending. A job may publish a shared branch, so ownership is the project and
/// source branch, not the invoking job or a PR targeting that branch.
pub(crate) async fn synchronize_accepted_branch_head(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    head: &str,
) -> DbResult<()> {
    db.execute(
        "UPDATE merge_requests SET head_sha = ?1, updated_at = ?4
         WHERE project_id = ?2 AND source_branch = ?3 AND status = 'open'
           AND head_sha IS NOT ?1",
        params![head, project_id, branch, chrono::Utc::now().timestamp()],
    )
    .await?;
    Ok(())
}

/// Whether a locally sealed managed-workspace commit may wait for the next
/// explicit publication barrier or must advance an already external PR head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationRequirement {
    DeferredUntilPublication,
    RequiredForOpenPr,
}

/// Resolve publication from every durable owner of a managed branch: the one
/// rule for whether a managed branch's head must reach origin now, consulted by
/// every path that advances one (the commit verbs and the base-advance replay).
/// A remote, open PR makes publication mandatory when it is attached to the
/// routed job, when the branch is its head, or when the branch is its base.
/// The base counts because GitHub presents a child PR against its base's copy on
/// origin: an integration branch child PRs target must stay current there even
/// though no PR of its own exists yet. The project's default branch is excluded
/// from that clause, because only a landing ever moves its origin copy. Query
/// failure is intentionally left to callers to classify as `RequiredForOpenPr`;
/// uncertainty must never make a possibly-public branch local-only.
pub async fn publication_requirement_for_managed_branch(
    db: &LocalDb,
    job_id: &str,
    project_id: &str,
    branch: &str,
) -> PublicationRequirement {
    let rows = match db
        .query_all(
            "SELECT is_local, status, github_state
             FROM merge_requests
             WHERE job_id = ?1
                OR (project_id = ?2 AND source_branch = ?3)
                OR (project_id = ?2 AND target_branch = ?3
                    AND ?3 IS NOT (SELECT default_branch FROM projects WHERE id = ?2))",
            params![job_id, project_id, branch],
            |row| {
                Ok((
                    row.opt_i64(0)?.unwrap_or(0) != 0,
                    row.text(1)?,
                    row.opt_text(2)?,
                ))
            },
        )
        .await
    {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("publication requirement lookup failed closed: {error}");
            return PublicationRequirement::RequiredForOpenPr;
        }
    };

    classify_publication_rows(rows)
}

fn classify_publication_rows(rows: Vec<(bool, String, Option<String>)>) -> PublicationRequirement {
    let has_open_remote = rows.into_iter().any(|(is_local, status, github_state)| {
        !is_local
            && status != "merged"
            && status != "closed"
            && !github_state.as_deref().is_some_and(|state| {
                state.eq_ignore_ascii_case("merged") || state.eq_ignore_ascii_case("closed")
            })
    });
    if has_open_remote {
        PublicationRequirement::RequiredForOpenPr
    } else {
        PublicationRequirement::DeferredUntilPublication
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod publication_requirement_tests {
    use cairn_db::turso::params;

    use super::{
        classify_publication_rows, publication_requirement_for_managed_branch,
        PublicationRequirement,
    };

    #[test]
    fn publication_matrix_distinguishes_remote_open_prs() {
        assert_eq!(
            classify_publication_rows(vec![]),
            PublicationRequirement::DeferredUntilPublication
        );
        assert_eq!(
            classify_publication_rows(vec![(true, "open".into(), Some("OPEN".into()))]),
            PublicationRequirement::DeferredUntilPublication
        );
        assert_eq!(
            classify_publication_rows(vec![(false, "open".into(), Some("OPEN".into()))]),
            PublicationRequirement::RequiredForOpenPr
        );
        assert_eq!(
            classify_publication_rows(vec![(false, "closed".into(), Some("CLOSED".into()))]),
            PublicationRequirement::DeferredUntilPublication
        );
    }

    #[tokio::test]
    async fn same_named_branch_in_another_project_does_not_require_publication() {
        let db = cairn_core_base::storage::migrated_test_db("publication-project-scope.db").await;
        for (workspace, project, key) in [("w-a", "p-a", "A"), ("w-b", "p-b", "B")] {
            db.execute(
                "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES (?1, ?2, 1, 1)",
                params![workspace, format!("Workspace {key}")],
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, 1, 1)",
                params![project, workspace, format!("Project {key}"), key, format!("/repo/{key}")],
            ).await.unwrap();
        }
        db.execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
             VALUES ('mr-b', 'job-b', 'p-b', 'Other PR', 'agent/shared', 'main', 'open', 0, 1, 1)",
            (),
        ).await.unwrap();

        assert_eq!(
            publication_requirement_for_managed_branch(&db, "job-a", "p-a", "agent/shared").await,
            PublicationRequirement::DeferredUntilPublication
        );
        assert_eq!(
            publication_requirement_for_managed_branch(&db, "job-b", "p-b", "agent/shared").await,
            PublicationRequirement::RequiredForOpenPr
        );
        db.execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
             VALUES
             ('mr-a', 'job-a', 'p-a', 'Local', 'agent/shared', 'main', 'open', 1, 1, 1),
             ('mr-closed', 'job-closed', 'p-a', 'Closed', 'agent/shared', 'main', 'closed', 1, 1, 1),
             ('mr-child', 'job-child', 'p-a', 'Child', 'child', 'agent/shared', 'open', 1, 1, 1)",
            (),
        ).await.unwrap();
        let export = crate::runs::publication::record_accepted_branch_head(
            &db,
            "p-a",
            "agent/shared",
            "accepted",
            Err("export pending".to_string()),
        )
        .await;
        assert_eq!(export, Err("export pending".to_string()));
        assert_eq!(
            db.query_opt_text("SELECT head_sha FROM merge_requests WHERE id = 'mr-a'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("accepted")
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM merge_requests
                 WHERE id IN ('mr-b', 'mr-closed', 'mr-child') AND head_sha IS NOT NULL",
                (),
            )
            .await
            .unwrap(),
            Some(0),
            "another project, closed PRs and branch dependents retain their own heads"
        );
    }

    /// A Coordinator's integration branch has no pull request of its own while
    /// its children's pull requests target it on GitHub, which presents each
    /// child against origin's copy of that base. The base is therefore one a
    /// pull request needs. The default branch is the base of nearly every pull
    /// request and is never published by this rule: only a landing moves it.
    #[tokio::test]
    async fn a_base_that_open_pull_requests_target_requires_publication() {
        let db = cairn_core_base::storage::migrated_test_db("publication-base-branch.db").await;
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p', 'default', 'Project', 'P', '/repo/p', 'main', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
             VALUES
             ('mr-child', 'job-child', 'p', 'Child', 'agent/child', 'agent/integration', 'open', 0, 1, 1),
             ('mr-local-child', 'job-local', 'p', 'Local child', 'agent/local-child', 'agent/local-base', 'open', 1, 1, 1),
             ('mr-merged-child', 'job-merged', 'p', 'Merged child', 'agent/merged-child', 'agent/finished', 'merged', 0, 1, 1)",
            (),
        )
        .await
        .unwrap();

        for (branch, expected, reason) in [
            (
                "agent/integration",
                PublicationRequirement::RequiredForOpenPr,
                "an open remote child PR targets it",
            ),
            (
                "main",
                PublicationRequirement::DeferredUntilPublication,
                "the default branch is published only by landing",
            ),
            (
                "agent/local-base",
                PublicationRequirement::DeferredUntilPublication,
                "a local merge request is not on GitHub",
            ),
            (
                "agent/finished",
                PublicationRequirement::DeferredUntilPublication,
                "a merged child no longer needs its base",
            ),
        ] {
            assert_eq!(
                publication_requirement_for_managed_branch(&db, "job-coordinator", "p", branch)
                    .await,
                expected,
                "{branch}: {reason}"
            );
        }
    }
}

const PR_COLUMNS: &str = "id, job_id, github_pr_number, github_pr_url, title, body, github_state,
    status, github_review, github_mergeable, additions, deletions, checks_status, checks_json,
    github_fetched_at, updated_at, source_branch, target_branch, is_local";

fn pr_cache_from_row(row: &cairn_db::turso::Row) -> DbResult<PrCache> {
    let checks: Vec<Check> = row
        .opt_text(13)?
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default();
    let status = row.text(7)?;

    // A non-positive number is not a pull request binding; see `bound_pr_number`
    // in `merge_requests::context`.
    let pr_number = row.opt_i64(2)?.filter(|value| *value > 0).map(|v| v as i32);
    let is_local = row.opt_i64(18)?.unwrap_or(0) != 0;

    Ok(PrCache {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        pr_number,
        pr_url: row.opt_text(3)?.unwrap_or_default(),
        title: row.opt_text(4)?,
        body: row.opt_text(5)?,
        // This is the cached read: no probe runs here, so it may not assert more
        // than the row can support. Cairn's recorded merge is authoritative: a
        // squash Cairn published onto the target is merged though GitHub shows
        // the pull request closed. Otherwise GitHub's last-seen state stands
        // when present, and an unresolved change is OPEN only when there is
        // something open to point at — a bound pull request, or a local-only
        // change that is open by construction.
        state: if status == "merged" {
            PrState::Merged
        } else {
            row.opt_text(6)?
                .and_then(|s| s.parse().ok())
                .unwrap_or(match status.as_str() {
                    "closed" => PrState::Closed,
                    _ if pr_number.is_some() || is_local => PrState::Open,
                    _ => PrState::Unpublished,
                })
        },
        is_draft: false,
        conflict_wake: None,
        review_decision: row.opt_text(8)?.and_then(|s| s.parse().ok()),
        mergeable: row
            .opt_text(9)?
            .and_then(|s| s.parse().ok())
            .unwrap_or(MergeableState::Unknown),
        additions: row.opt_i64(10)?.map(|value| value as i32),
        deletions: row.opt_i64(11)?.map(|value| value as i32),
        checks_status: row.opt_text(12)?.and_then(|s| s.parse().ok()),
        checks,
        fetched_at: row.opt_i64(14)?.unwrap_or(0),
        updated_at: row.i64(15)?,
        is_local,
        source_branch: row.opt_text(16)?,
        target_branch: row.opt_text(17)?,
    })
}

pub async fn get_summaries_for_action_runs(
    db: &LocalDb,
    action_run_ids: &[String],
) -> Result<Vec<PrDataSummary>, String> {
    if action_run_ids.is_empty() {
        return Ok(vec![]);
    }

    let mut summaries = Vec::new();
    for action_run_id in action_run_ids {
        // A first-class `pr` node now links its `merge_requests` row to the
        // producing builder job (`parent_job_id`) so the durable key is a real
        // `jobs.id`. Keep the action_run id as a fallback for legacy rows that
        // could not be repaired.
        let mut owner_ids = Vec::new();
        if let Some(parent_job_id) = parent_job_id_for_action_run(db, action_run_id).await? {
            owner_ids.push(parent_job_id);
        }
        owner_ids.push(action_run_id.clone());

        for owner_id in owner_ids {
            if let Some(summary) = pr_summary_for_job(db, &owner_id, action_run_id).await? {
                summaries.push(summary);
                break;
            }
        }
    }
    Ok(summaries)
}

pub async fn get_by_action_run_id(
    db: &LocalDb,
    action_run_id: &str,
) -> Result<Option<PrCache>, String> {
    if let Some(job_id) = parent_job_id_for_action_run(db, action_run_id).await? {
        if let Some(pr) = pr_cache_for_job(db, &job_id).await? {
            return Ok(Some(pr));
        }
    }

    pr_cache_for_job(db, action_run_id).await
}

async fn pr_cache_for_job(db: &LocalDb, job_id: &str) -> Result<Option<PrCache>, String> {
    let job_id = job_id.to_string();
    let row = db
        .query_opt(
            format!(
                "SELECT {PR_COLUMNS}, project_id FROM merge_requests WHERE job_id = ?1 LIMIT 1"
            ),
            params![job_id.as_str()],
            |row| Ok((pr_cache_from_row(row)?, row.text(19)?)),
        )
        .await
        .map_err(|e| format!("Failed to load PR details: {e}"))?;
    let Some((mut cache, project_id)) = row else {
        return Ok(None);
    };
    if matches!(cache.state, PrState::Open | PrState::Unpublished) {
        if let Some(branch) = cache.source_branch.as_deref() {
            cache.conflict_wake =
                crate::orchestrator::conflict_wake::status(db, &project_id, branch).await?;
        }
    }
    Ok(Some(cache))
}

async fn parent_job_id_for_action_run(
    db: &LocalDb,
    action_run_id: &str,
) -> Result<Option<String>, String> {
    let action_run_id = action_run_id.to_string();
    db.query_opt(
        "SELECT parent_job_id FROM action_runs WHERE id = ?1",
        params![action_run_id.as_str()],
        |row| row.opt_text(0),
    )
    .await
    .map(Option::flatten)
    .map_err(|e| format!("Failed to load action run parent: {e}"))
}

async fn pr_summary_for_job(
    db: &LocalDb,
    job_id: &str,
    action_run_id: &str,
) -> Result<Option<PrDataSummary>, String> {
    let job_id = job_id.to_string();
    let action_run_id = action_run_id.to_string();
    db.query_opt(
        "SELECT id, github_pr_number, github_pr_url, status
         FROM merge_requests
         WHERE job_id = ?1
         LIMIT 1",
        params![job_id.as_str()],
        move |row| {
            Ok(PrDataSummary {
                id: row.text(0)?,
                action_run_id: Some(action_run_id.clone()),
                pr_number: row.opt_i64(1)?.filter(|value| *value > 0).map(|v| v as i32),
                pr_url: row.opt_text(2)?.unwrap_or_default(),
                pr_status: row.text(3)?,
            })
        },
    )
    .await
    .map_err(|e| format!("Failed to load PR summary: {e}"))
}
