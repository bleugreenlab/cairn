use crate::actions::{refresh_pr_for_job, resolution::resolve_pr_node_reporting};
use cairn_core::github::{api, credentials::get_owner_repo};
use cairn_core::internal::execution::teardown::{
    cleanup_issue_jobs, TeardownReason, TeardownScope,
};
use cairn_core::internal::issues::status::LiveJob;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::broker::github::installation_authority;
use cairn_core_base::merge_requests::context::{
    db_error, load_mr_issue_id, resolve_merge_mr_context_for_job, resolve_mr_context_for_job,
};
use cairn_core_base::merge_requests::resolution::{PrNodeResolution, PrResolutionAttribution};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone)]
struct IssueAtStake {
    reference: String,
    status: String,
}

#[derive(Debug, Clone)]
struct BranchAtStake {
    name: String,
    head: Option<String>,
    unlanded: bool,
}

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

fn recovery(github_pr_number: Option<i32>) -> String {
    match github_pr_number {
        Some(number) => format!("recoverable from refs/pull/{number}/head"),
        None => "never published to GitHub, so no pull request ref holds its commits".to_string(),
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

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
                return format!("Closed {pr}.");
            }
            format!(
                "Closed {pr}; resolved its issue as closed; retired its branches ({}). The listing of what was retired is unavailable: {error}.",
                recovery(github_pr_number)
            )
        }
    }
}

pub fn close_preview(assessment: Result<CloseRetirement, String>, subject: &str) -> String {
    match assessment {
        Ok(retirement) => retirement.outcome(false),
        Err(error) => format!(
            "Would close PR for {subject}, resolve its issue as closed and retire its branches; the listing of what it would retire is unavailable: {error}"
        ),
    }
}

pub async fn assess_close(orch: &Orchestrator, job_id: &str) -> Result<CloseRetirement, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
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
        return Ok(retirement);
    };
    let Some(issue) = issue_at_stake(&db, issue_id).await? else {
        return Ok(retirement);
    };
    let terminal = issue
        .status
        .parse::<cairn_core::models::IssueStatus>()
        .is_ok_and(|status| status.is_terminal());
    if !terminal {
        retirement.issue = Some(issue);
        retirement.live_work =
            cairn_core::internal::issues::status::live_work_for_issue(orch, issue_id).await?;
    }

    let mut names = issue_branches(&db, issue_id).await?;
    if !names.contains(&context.source_branch) {
        names.insert(0, context.source_branch.clone());
    }
    names.retain(|name| {
        !name.is_empty() && *name != context.default_branch && *name != context.target_branch
    });
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        std::path::Path::new(&context.mr.repo_path),
    );
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let target = context.target_branch.clone();
    retirement.branches = tokio::task::spawn_blocking(move || {
        if !cairn_core_base::jj::is_jj_dir(&store) {
            return Vec::new();
        }
        names
            .into_iter()
            .map(|name| {
                let head = cairn_core_base::jj::bookmark_commit(&jj, &store, &name);
                let unlanded = head.is_some()
                    && !cairn_core_base::jj::bookmark_landed_in(&jj, &store, &name, &target);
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

pub async fn close_pr_for_job(
    orch: &Orchestrator,
    job_id: &str,
    attribution: Option<PrResolutionAttribution>,
) -> Result<String, String> {
    // WHY: runs before the close, because the assessment reads only a non-terminal issue.
    let assessment = assess_close(orch, job_id).await;
    close_pr_with_assessment(orch, job_id, attribution, assessment).await
}

pub async fn close_pr_with_assessment(
    orch: &Orchestrator,
    job_id: &str,
    attribution: Option<PrResolutionAttribution>,
    assessment: Result<CloseRetirement, String>,
) -> Result<String, String> {
    if let Err(error) = &assessment {
        log::warn!("PR close for job {job_id}: what it retires could not be assessed: {error}");
    }

    // WHY: GitHub credentials live only in the private database.
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let mr_context = resolve_mr_context_for_job(&db, job_id).await?;
    let mr_id = mr_context.mr_id.clone();
    let repo_path = mr_context.repo_path.clone();

    if let Some(pr_number) = mr_context.github_pr_number {
        let (owner, repo) = get_owner_repo(&repo_path)?;
        let auth = installation_authority(&orch.db.local, &owner).await?;

        let http = &*orch.services.http;
        api::close_pr(http, &auth, &owner, &repo, pr_number).await?;
    }

    let settlement =
        resolve_pr_node_reporting(orch, job_id, PrNodeResolution::Close, attribution, None).await?;

    // WHY: runs after the cascade stops agents; killing a live agent's terminals first
    // lets it open new ones.
    let issue_id = load_mr_issue_id(&db, &mr_id).await?;
    let had_issue = issue_id.is_some();
    if let (Some(issue_id), Some(generation)) = (issue_id, settlement.generation) {
        let orch_inner = orch.clone();
        cairn_common::task::spawn(async move {
            if let Err(e) = cleanup_issue_jobs(
                &orch_inner,
                TeardownScope::Issue {
                    issue_id,
                    generation,
                },
                TeardownReason::Discarded,
            )
            .await
            {
                log::warn!("Worktree teardown after PR close failed: {}", e);
            }
        });
    }

    let _ = refresh_pr_for_job(orch, job_id).await;

    Ok(close_reply(
        &assessment,
        mr_context.github_pr_number,
        had_issue,
    ))
}
