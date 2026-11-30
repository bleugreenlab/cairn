//! What closing a pull request retires, so the close can say what it did.
//!
//! Closing a PR abandons the attempt. The close resolves the PR's issue as
//! closed (the terminal cascade stops its live work), and teardown then retires
//! the issue's branches as discarded work, with no landing proof asked for. The
//! action contract states those effects, so calling `close` is the decision and
//! nothing asks again; the reply names the issue it resolved, each branch it
//! retired with its head, and the live work it stopped.
//!
//! The assessment is diagnostic: it only narrates. A close whose assessment
//! fails still closes, and its reply says the listing was unavailable and why.

use super::context::{db_error, resolve_merge_mr_context_for_job};
use crate::issues::status::LiveJob;
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

/// The issue a close would resolve.
#[derive(Debug, Clone)]
struct IssueAtStake {
    /// `PROJECT/NUMBER`, as the reader addresses it.
    reference: String,
    status: String,
}

/// A branch teardown would retire after the close.
#[derive(Debug, Clone)]
struct BranchAtStake {
    name: String,
    /// The bookmark's commit in the project store, when it has one.
    head: Option<String>,
    /// The head holds commits not on the PR's target branch. Fails closed: a
    /// head whose landing cannot be shown counts as unlanded.
    unlanded: bool,
}

/// Everything a close of one pull request would retire.
#[derive(Debug, Clone)]
pub struct CloseRetirement {
    github_pr_number: Option<i32>,
    target_branch: String,
    issue: Option<IssueAtStake>,
    branches: Vec<BranchAtStake>,
    live_work: Vec<LiveJob>,
}

impl CloseRetirement {
    fn pr_label(&self) -> String {
        match self.github_pr_number {
            Some(number) => format!("PR #{number}"),
            None => "the local PR".to_string(),
        }
    }

    fn branch_clause(branch: &BranchAtStake, target: &str) -> String {
        let at = branch
            .head
            .as_deref()
            .map(|head| format!(" at {}", short(head)))
            .unwrap_or_default();
        if branch.unlanded {
            format!(
                "branch {}{at}, which holds commits not on {target}",
                branch.name
            )
        } else {
            format!(
                "branch {}{at}, whose commits are all on {target}",
                branch.name
            )
        }
    }

    /// What a close did (`done`) or would do, in one clause per act.
    pub fn outcome(&self, done: bool) -> String {
        let (closed, resolved, retiring, stopped) = if done {
            ("Closed", "resolved", "retired", "stopped")
        } else {
            ("Would close", "would resolve", "would retire", "would stop")
        };
        let mut parts = vec![format!("{closed} {}", self.pr_label())];
        if let Some(issue) = &self.issue {
            parts.push(format!("{resolved} {} as closed", issue.reference));
        }
        let branches: Vec<String> = self
            .branches
            .iter()
            .filter(|branch| branch.head.is_some())
            .map(|branch| Self::branch_clause(branch, &self.target_branch))
            .collect();
        if !branches.is_empty() {
            parts.push(format!(
                "{retiring} {} ({})",
                branches.join(" and "),
                recovery(self.github_pr_number)
            ));
        }
        if !self.live_work.is_empty() {
            let listed: Vec<String> = self.live_work.iter().map(LiveJob::summary).collect();
            parts.push(format!("{stopped} its live work: {}", listed.join(", ")));
        }
        format!("{}.", parts.join("; "))
    }
}

/// Where the closed work can still be read once its branch is gone.
fn recovery(github_pr_number: Option<i32>) -> String {
    match github_pr_number {
        Some(number) => format!("recoverable from refs/pull/{number}/head"),
        None => "never published to GitHub, so no pull request ref holds its commits".to_string(),
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

/// The reply of a close that has run. `assessment` was taken before the close
/// acted; when it failed, the close still ran and the reply says what it could
/// not list instead of failing. `github_pr_number` and `had_issue` come from the
/// close's own reads, so the degraded reply never rests on the failed assessment.
pub fn close_reply(
    assessment: &Result<CloseRetirement, String>,
    github_pr_number: Option<i32>,
    had_issue: bool,
) -> String {
    match assessment {
        Ok(retirement) => retirement.outcome(true),
        Err(error) => {
            let pr = match github_pr_number {
                Some(number) => format!("PR #{number}"),
                None => "the local PR".to_string(),
            };
            if !had_issue {
                // No issue: nothing resolves and teardown never runs.
                return format!("Closed {pr}.");
            }
            format!(
                "Closed {pr}; resolved its issue as closed; retired its branches ({}). The listing of what was retired is unavailable: {error}.",
                recovery(github_pr_number)
            )
        }
    }
}

/// The preview of a close: what it would do, or, when that cannot be assessed,
/// that the close would still run and why its account is unavailable.
pub fn close_preview(assessment: Result<CloseRetirement, String>, subject: &str) -> String {
    match assessment {
        Ok(retirement) => retirement.outcome(false),
        Err(error) => format!(
            "Would close PR for {subject}, resolve its issue as closed and retire its branches; the listing of what it would retire is unavailable: {error}"
        ),
    }
}

/// Work out what closing the PR `job_id` owns would retire.
///
/// It reads the same rows the close and its teardown act on: the PR's issue
/// (resolved only while it is not already terminal), the branches of that
/// issue's jobs (teardown retires each, never the project default or the PR's
/// target), and the issue's live work as issue resolution enumerates it.
pub async fn assess_close(orch: &Orchestrator, job_id: &str) -> Result<CloseRetirement, String> {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    let mut retirement = CloseRetirement {
        github_pr_number: context.mr.github_pr_number,
        target_branch: context.target_branch.clone(),
        issue: None,
        branches: Vec::new(),
        live_work: Vec::new(),
    };
    let Some(issue_id) = context.issue_id.as_deref() else {
        // No issue: the close resolves nothing and teardown never runs.
        return Ok(retirement);
    };
    let Some(issue) = issue_at_stake(&db, issue_id).await? else {
        return Ok(retirement);
    };
    let terminal = issue
        .status
        .parse::<crate::models::IssueStatus>()
        .is_ok_and(|status| status.is_terminal());
    if !terminal {
        retirement.issue = Some(issue);
        retirement.live_work = crate::issues::status::live_work_for_issue(orch, issue_id).await?;
    }

    let mut names = issue_branches(&db, issue_id).await?;
    if !names.contains(&context.source_branch) {
        names.insert(0, context.source_branch.clone());
    }
    names.retain(|name| {
        !name.is_empty() && *name != context.default_branch && *name != context.target_branch
    });
    let store = crate::jj::project_store_dir(
        &orch.config_dir,
        std::path::Path::new(&context.mr.repo_path),
    );
    let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let target = context.target_branch.clone();
    retirement.branches = tokio::task::spawn_blocking(move || {
        // Without a branch store, teardown has nothing it may retire.
        if !crate::jj::is_jj_dir(&store) {
            return Vec::new();
        }
        names
            .into_iter()
            .map(|name| {
                let head = crate::jj::bookmark_commit(&jj, &store, &name);
                let unlanded =
                    head.is_some() && !crate::jj::bookmark_landed_in(&jj, &store, &name, &target);
                BranchAtStake {
                    name,
                    head,
                    unlanded,
                }
            })
            .collect()
    })
    .await
    .map_err(|error| format!("reading the PR's branches failed: {error}"))?;
    Ok(retirement)
}

async fn issue_at_stake(db: &LocalDb, issue_id: &str) -> Result<Option<IssueAtStake>, String> {
    db.query_opt(
        "SELECT p.key, i.number, i.status FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.id = ?1",
        params![issue_id],
        |row| {
            Ok(IssueAtStake {
                reference: format!("{}/{}", row.text(0)?, row.i64(1)?),
                status: row.text(2)?,
            })
        },
    )
    .await
    .map_err(|e| db_error("Failed to load the issue a PR close resolves", e))
}

async fn issue_branches(db: &LocalDb, issue_id: &str) -> Result<Vec<String>, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT branch FROM jobs
                      WHERE issue_id = ?1 AND branch IS NOT NULL AND branch <> ''
                      ORDER BY branch",
                    params![issue_id.as_str()],
                )
                .await?;
            let mut names = Vec::new();
            while let Some(row) = rows.next().await? {
                names.push(row.text(0)?);
            }
            Ok(names)
        })
    })
    .await
    .map_err(|e| db_error("Failed to load the branches a PR close retires", e))
}
