use crate::security::broker::github::{
    AppAuthority, InstallationAuthority, SendOnceError, API_BASE,
};
use cairn_core_base::services::{HttpClient, HttpResponse};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use API_BASE as GITHUB_API_BASE;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct AppInstallation {
    pub id: i64,
    pub account: AppInstallationAccount,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseMergeCheckSpec {
    pub candidate_oid: String,
    pub intent_digest_sha256: String,
    pub details_url: Option<String>,
}

impl BaseMergeCheckSpec {
    fn request_body(&self) -> Result<serde_json::Value, String> {
        if !matches!(self.candidate_oid.len(), 40 | 64)
            || !self
                .candidate_oid
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err("candidate oid must be a canonical Git object id".to_string());
        }
        if self.intent_digest_sha256.len() != 64
            || !self
                .intent_digest_sha256
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err("intent digest must be lowercase SHA-256 hex".to_string());
        }
        Ok(serde_json::json!({
            "name": HUMAN_BASE_MERGE_CHECK_NAME,
            "head_sha": self.candidate_oid,
            "status": "completed",
            "conclusion": "success",
            "external_id": self.intent_digest_sha256,
            "details_url": self.details_url,
            "output": {
                "title": "Provably-human base merge approved",
                "summary": "Cairn accepted a one-shot human approval bound to this exact merge candidate."
            }
        }))
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PublishedCheckRun {
    pub id: i64,
    pub node_id: String,
    pub name: String,
    pub head_sha: String,
    pub external_id: Option<String>,
}

pub async fn create_base_merge_check_run(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    spec: &BaseMergeCheckSpec,
) -> Result<PublishedCheckRun, String> {
    let response = auth
        .post(
            http,
            &format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/check-runs"),
            spec.request_body()?,
        )
        .await?;
    ensure_github_api_success(&response)?;
    let published: PublishedCheckRun = response.json()?;
    if published.name != HUMAN_BASE_MERGE_CHECK_NAME
        || published.head_sha != spec.candidate_oid
        || published.external_id.as_deref() != Some(spec.intent_digest_sha256.as_str())
    {
        return Err(
            "GitHub returned a check run that does not match the approved candidate".into(),
        );
    }
    Ok(published)
}

pub const HUMAN_BASE_MERGE_RULESET_NAME: &str = "Cairn provably-human base merge";
pub const HUMAN_BASE_MERGE_CHECK_NAME: &str = "Cairn / provably-human base merge";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseMergeRulesetSpec {
    pub base_branch: String,
    pub required_check_name: String,
    pub github_app_integration_id: i64,
}

impl BaseMergeRulesetSpec {
    pub fn request_body(&self) -> Result<serde_json::Value, String> {
        let base_branch = self.base_branch.trim();
        let check_name = self.required_check_name.trim();
        if base_branch.is_empty() || base_branch.starts_with("refs/") {
            return Err("base branch must be a non-empty short branch name".to_string());
        }
        if check_name.is_empty() {
            return Err("required check name must not be blank".to_string());
        }
        if self.github_app_integration_id <= 0 {
            return Err("GitHub App integration id must be positive".to_string());
        }
        Ok(serde_json::json!({
            "name": HUMAN_BASE_MERGE_RULESET_NAME,
            "target": "branch",
            "enforcement": "active",
            "bypass_actors": [],
            "conditions": {
                "ref_name": {
                    "include": [format!("refs/heads/{base_branch}")],
                    "exclude": []
                }
            },
            "rules": [
                {"type": "deletion"},
                {"type": "non_fast_forward"},
                {
                    "type": "pull_request",
                    "parameters": {
                        "dismiss_stale_reviews_on_push": true,
                        "require_code_owner_review": false,
                        "require_last_push_approval": false,
                        "required_approving_review_count": 0,
                        "required_review_thread_resolution": false,
                        "allowed_merge_methods": ["merge", "squash", "rebase"]
                    }
                },
                {
                    "type": "required_status_checks",
                    "parameters": {
                        "strict_required_status_checks_policy": true,
                        "do_not_enforce_on_create": false,
                        "required_status_checks": [{
                            "context": check_name,
                            "integration_id": self.github_app_integration_id
                        }]
                    }
                }
            ]
        }))
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct RepositoryRulesetSummary {
    pub id: i64,
    pub name: String,
    pub target: String,
    pub enforcement: String,
}

pub async fn list_repository_rulesets(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
) -> Result<Vec<RepositoryRulesetSummary>, String> {
    github_get_json(
        http,
        auth,
        &format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/rulesets"),
    )
    .await
}

pub async fn get_repository_ruleset(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    ruleset_id: i64,
) -> Result<serde_json::Value, String> {
    github_get_json(
        http,
        auth,
        &format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/rulesets/{ruleset_id}"),
    )
    .await
}

pub async fn create_base_merge_ruleset(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    spec: &BaseMergeRulesetSpec,
) -> Result<RepositoryRulesetSummary, String> {
    let response = auth
        .post(
            http,
            &format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/rulesets"),
            spec.request_body()?,
        )
        .await?;
    ensure_github_api_success(&response)?;
    response.json()
}

pub async fn update_base_merge_ruleset(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    ruleset_id: i64,
    spec: &BaseMergeRulesetSpec,
) -> Result<RepositoryRulesetSummary, String> {
    let response = auth
        .put(
            http,
            &format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/rulesets/{ruleset_id}"),
            spec.request_body()?,
        )
        .await?;
    ensure_github_api_success(&response)?;
    response.json()
}

pub fn verify_base_merge_ruleset(
    ruleset: &serde_json::Value,
    spec: &BaseMergeRulesetSpec,
) -> Result<(), String> {
    let expected = spec.request_body()?;
    for key in [
        "name",
        "target",
        "enforcement",
        "bypass_actors",
        "conditions",
        "rules",
    ] {
        if ruleset.get(key) != expected.get(key) {
            return Err(format!("provider ruleset drifted at {key}"));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct AppInstallationAccount {
    pub login: String,
    #[serde(rename = "type")]
    pub account_type: String,
}

pub async fn list_app_installations(
    http: &dyn HttpClient,
    app: &AppAuthority,
) -> Result<Vec<AppInstallation>, String> {
    let mut installations = Vec::new();
    for page in 1.. {
        let resp = app
            .get(
                http,
                &format!("{GITHUB_API_BASE}/app/installations?per_page=100&page={page}"),
            )
            .await?;
        ensure_github_api_success(&resp)?;
        let mut page_installations: Vec<AppInstallation> = resp.json()?;
        let is_last_page = page_installations.len() < 100;
        installations.append(&mut page_installations);
        if is_last_page {
            return Ok(installations);
        }
    }
    unreachable!("installation pagination always returns from a finite page")
}

pub async fn fetch_app_slug(http: &dyn HttpClient, app: &AppAuthority) -> Result<String, String> {
    #[derive(Deserialize)]
    struct App {
        slug: String,
    }
    let resp = app.get(http, &format!("{GITHUB_API_BASE}/app")).await?;
    ensure_github_api_success(&resp)?;
    resp.json::<App>().map(|app| app.slug)
}

pub async fn revoke_app_installation(
    http: &dyn HttpClient,
    app: &AppAuthority,
    installation_id: i64,
) -> Result<(), String> {
    let resp = app
        .delete(
            http,
            &format!("{GITHUB_API_BASE}/app/installations/{installation_id}"),
        )
        .await?;
    ensure_github_api_success(&resp)
}

fn parse_rate_limit_error(resp: &HttpResponse) -> Option<u64> {
    if let Ok(body) = resp.json::<serde_json::Value>() {
        if body
            .get("message")
            .and_then(|m| m.as_str())
            .map(|m| m.to_lowercase().contains("rate limit"))
            .unwrap_or(false)
        {
            return Some(60);
        }
    }
    None
}

fn check_rate_limit(resp: &HttpResponse) -> Result<(), String> {
    if resp.status == 429 {
        let wait_secs = parse_rate_limit_error(resp).unwrap_or(60);
        return Err(format!(
            "GitHub API rate limit exceeded. Please wait {} seconds before retrying.",
            wait_secs
        ));
    }
    Ok(())
}

fn github_api_error(resp: &HttpResponse) -> String {
    format!("GitHub API error: {} - {}", resp.status, resp.text())
}

fn ensure_github_api_success(resp: &HttpResponse) -> Result<(), String> {
    check_rate_limit(resp)?;
    if !resp.is_success() {
        return Err(github_api_error(resp));
    }
    Ok(())
}

async fn github_get_response(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    url: &str,
) -> Result<HttpResponse, String> {
    let resp = auth.get(http, url).await?;
    ensure_github_api_success(&resp)?;
    Ok(resp)
}

async fn github_get_json<T: DeserializeOwned>(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    url: &str,
) -> Result<T, String> {
    github_get_response(http, auth, url).await?.json()
}

#[derive(Debug, Deserialize)]
pub struct PullRequest {
    pub(crate) title: String,
    pub(crate) body: Option<String>,
    pub(crate) state: String,
    pub(crate) draft: bool,
    pub(crate) mergeable: Option<bool>,
    pub(crate) mergeable_state: Option<String>,
    pub(crate) additions: i32,
    pub(crate) deletions: i32,
    #[serde(default)]
    pub(crate) changed_files: Option<i64>,
    pub(crate) merged: bool,
    // WHY: GitHub also sets this field for a test merge; it is a landing only when merged is true.
    pub(crate) merge_commit_sha: Option<String>,
    pub(crate) head: PrHead,
    #[serde(default)]
    pub(crate) base: Option<PrHead>,
    #[serde(default)]
    pub(crate) merged_at: Option<String>,
    #[serde(default)]
    pub(crate) closed_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PrHead {
    pub sha: String,
}

#[derive(Debug, Deserialize)]
pub struct CheckRunsResponse {
    pub(crate) check_runs: Vec<CheckRun>,
}

#[derive(Debug, Deserialize)]
pub struct CheckRun {
    pub(crate) name: String,
    pub(crate) status: String,
    pub(crate) conclusion: Option<String>,
    pub(crate) html_url: String,
    pub(crate) output: CheckRunOutput,
}

#[derive(Debug, Deserialize)]
pub struct CheckRunOutput {
    pub(crate) summary: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Review {
    pub(crate) state: String,
    pub(crate) user: User,
}

#[derive(Debug, Deserialize)]
pub struct User {
    pub(crate) login: String,
}

#[derive(Debug, Deserialize)]
pub struct JobsResponse {
    pub(crate) jobs: Vec<Job>,
}

#[derive(Debug, Deserialize)]
pub struct Job {
    pub(crate) name: String,
    pub(crate) steps: Option<Vec<Step>>,
}

#[derive(Debug, Deserialize)]
pub struct Step {
    pub(crate) name: String,
    pub(crate) conclusion: Option<String>,
}

pub(crate) fn get_repo_remote(repo_path: &str) -> Result<String, String> {
    let output = cairn_common::git_command::git()
        .args(["remote", "get-url", "origin"])
        .current_dir(repo_path)
        .output()
        .map_err(|e| format!("Failed to get git remote: {}", e))?;

    if !output.status.success() {
        return Err("Failed to get git remote URL".to_string());
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RepositoryIdentity {
    pub id: i64,
    pub full_name: String,
}

pub async fn fetch_repository(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
) -> Result<RepositoryIdentity, String> {
    let url = format!("{}/repos/{}/{}", GITHUB_API_BASE, owner, repo);
    github_get_json(http, auth, &url).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitShape {
    pub parents: Vec<String>,
    pub tree: String,
}

pub async fn fetch_commit_shape(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<CommitShape, String> {
    #[derive(Deserialize)]
    struct Sha {
        sha: String,
    }
    #[derive(Deserialize)]
    struct Inner {
        tree: Sha,
    }
    #[derive(Deserialize)]
    struct Commit {
        parents: Vec<Sha>,
        commit: Inner,
    }
    let url = format!(
        "{}/repos/{}/{}/commits/{}",
        GITHUB_API_BASE, owner, repo, sha
    );
    let commit: Commit = github_get_json(http, auth, &url).await?;
    Ok(CommitShape {
        parents: commit
            .parents
            .into_iter()
            .map(|parent| parent.sha)
            .collect(),
        tree: commit.commit.tree.sha,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PullRequestMergeState {
    pub state: String,
    pub merged: bool,
    pub merge_commit_sha: Option<String>,
    pub head: PrHead,
    #[serde(default)]
    pub mergeable: Option<bool>,
    #[serde(default)]
    pub merged_by: Option<MergedBy>,
    #[serde(default)]
    pub base: Option<MergeBase>,
}

impl PullRequestMergeState {
    pub fn targets(&self, branch: &str) -> bool {
        self.base.as_ref().is_some_and(|base| base.branch == branch)
    }

    pub fn target_label(&self) -> String {
        self.base.as_ref().map_or_else(
            || "a branch GitHub does not name".to_string(),
            |base| format!("`{}`", base.branch),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MergeBase {
    #[serde(rename = "ref")]
    pub branch: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MergedBy {
    pub login: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMethod {
    Squash,
    Merge,
}

impl MergeMethod {
    fn as_str(self) -> &'static str {
        match self {
            Self::Squash => "squash",
            Self::Merge => "merge",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergePullRequest<'a> {
    pub number: i32,
    pub head: &'a str,
    pub method: MergeMethod,
    pub title: &'a str,
    pub message: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeAnswer {
    Merged { commit: String },
    HeadMismatch(String),
    NotMergeable(String),
    Refused(String),
    NotSent(String),
    Unknown(String),
}

fn merge_answer(response: &HttpResponse) -> MergeAnswer {
    #[derive(Deserialize)]
    struct Merged {
        merged: bool,
        sha: String,
    }
    #[derive(Deserialize)]
    struct Message {
        message: String,
    }
    let reason = || {
        let message = response
            .json::<Message>()
            .map(|body| body.message)
            .unwrap_or_else(|_| response.text());
        format!("GitHub answered {}: {message}", response.status)
    };
    match response.status {
        200 => match response.json::<Merged>() {
            Ok(Merged { merged: true, sha }) => MergeAnswer::Merged { commit: sha },
            Ok(_) | Err(_) => MergeAnswer::Unknown(format!(
                "GitHub accepted the merge request but named no merge commit: {}",
                response.text()
            )),
        },
        409 => MergeAnswer::HeadMismatch(reason()),
        405 | 422 => MergeAnswer::NotMergeable(reason()),
        300..=499 => MergeAnswer::Refused(reason()),
        _ => MergeAnswer::Unknown(reason()),
    }
}

pub async fn merge_pull_request(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    merge: &MergePullRequest<'_>,
) -> MergeAnswer {
    let url = format!(
        "{GITHUB_API_BASE}/repos/{owner}/{repo}/pulls/{}/merge",
        merge.number
    );
    let body = serde_json::json!({
        "sha": merge.head,
        "merge_method": merge.method.as_str(),
        "commit_title": merge.title,
        "commit_message": merge.message,
    });
    match auth.put_once(http, &url, body).await {
        Ok(response) => merge_answer(&response),
        Err(SendOnceError::NotSent(reason)) => MergeAnswer::NotSent(reason),
        Err(SendOnceError::Unknown(reason)) => MergeAnswer::Unknown(reason),
    }
}

pub async fn fetch_pr_merge_state(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
) -> Result<PullRequestMergeState, String> {
    let url = format!(
        "{}/repos/{}/{}/pulls/{}",
        GITHUB_API_BASE, owner, repo, pr_number
    );
    github_get_json(http, auth, &url).await
}

pub(crate) async fn fetch_pr(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
) -> Result<PullRequest, String> {
    let url = format!(
        "{}/repos/{}/{}/pulls/{}",
        GITHUB_API_BASE, owner, repo, pr_number
    );
    github_get_json(http, auth, &url).await
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ListedPull {
    pub number: i32,
}

pub async fn list_closed_pulls(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    base: &str,
) -> Result<Vec<ListedPull>, String> {
    let base: String = url::form_urlencoded::byte_serialize(base.as_bytes()).collect();
    let url = format!(
        "{GITHUB_API_BASE}/repos/{owner}/{repo}/pulls?state=closed&base={base}&sort=updated&direction=desc&per_page=30"
    );
    github_get_json(http, auth, &url).await
}

pub(crate) async fn fetch_check_runs(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<CheckRunsResponse, String> {
    let url = format!(
        "{}/repos/{}/{}/commits/{}/check-runs",
        GITHUB_API_BASE, owner, repo, sha
    );
    github_get_json(http, auth, &url).await
}

pub(crate) async fn fetch_reviews(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
) -> Result<Vec<Review>, String> {
    let url = format!(
        "{}/repos/{}/{}/pulls/{}/reviews",
        GITHUB_API_BASE, owner, repo, pr_number
    );
    github_get_json(http, auth, &url).await
}

#[derive(Debug, Deserialize)]
pub struct PrCommit {
    pub commit: PrCommitDetails,
}

#[derive(Debug, Deserialize)]
pub struct PrCommitDetails {
    pub message: String,
}

pub async fn close_pr(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
) -> Result<(), String> {
    let url = format!(
        "{}/repos/{}/{}/pulls/{}",
        GITHUB_API_BASE, owner, repo, pr_number
    );

    let body = serde_json::json!({ "state": "closed" });
    let resp = auth.patch(http, &url, body).await?;
    check_rate_limit(&resp)?;

    if !resp.is_success() {
        return Err(format!(
            "Failed to close PR: {} - {}",
            resp.status,
            resp.text()
        ));
    }

    Ok(())
}

pub async fn fetch_branch_head(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    branch: &str,
) -> Result<String, String> {
    #[derive(Deserialize)]
    struct Object {
        sha: String,
    }
    #[derive(Deserialize)]
    struct GitRef {
        object: Object,
    }
    let url = format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/git/ref/heads/{branch}");
    let reference: GitRef = github_get_json(http, auth, &url).await?;
    Ok(reference.object.sha)
}

pub async fn list_issue_comment_bodies(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    number: i32,
    max_pages: u32,
) -> Result<Vec<String>, String> {
    #[derive(Deserialize)]
    struct Comment {
        #[serde(default)]
        body: Option<String>,
    }
    const PER_PAGE: usize = 100;
    let mut bodies = Vec::new();
    for page in 1..=max_pages {
        let url = format!(
            "{GITHUB_API_BASE}/repos/{owner}/{repo}/issues/{number}/comments?per_page={PER_PAGE}&page={page}"
        );
        let comments: Vec<Comment> = github_get_json(http, auth, &url).await?;
        let count = comments.len();
        bodies.extend(comments.into_iter().filter_map(|comment| comment.body));
        if count < PER_PAGE {
            return Ok(bodies);
        }
    }
    Err(format!(
        "#{number} has more than {} comments, which were not all read",
        max_pages as usize * PER_PAGE
    ))
}

pub async fn create_issue_comment(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    number: i32,
    body: &str,
) -> Result<(), String> {
    let url = format!("{GITHUB_API_BASE}/repos/{owner}/{repo}/issues/{number}/comments");
    let resp = auth
        .post(http, &url, serde_json::json!({ "body": body }))
        .await?;
    ensure_github_api_success(&resp)
}

pub(crate) async fn fetch_run_jobs(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    run_id: i64,
) -> Result<JobsResponse, String> {
    let url = format!(
        "{}/repos/{}/{}/actions/runs/{}/jobs",
        GITHUB_API_BASE, owner, repo, run_id
    );
    github_get_json(http, auth, &url).await
}

pub(crate) async fn fetch_run_logs(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    run_id: i64,
) -> Result<Vec<u8>, String> {
    let url = format!(
        "{}/repos/{}/{}/actions/runs/{}/logs",
        GITHUB_API_BASE, owner, repo, run_id
    );
    log::info!("Fetching workflow logs from: {}", url);

    let resp = auth.get(http, &url).await?;
    log::info!("Logs response status: {}", resp.status);
    check_rate_limit(&resp)?;

    if !resp.is_success() {
        return Err(format!(
            "GitHub API error: {} - {}",
            resp.status,
            resp.text()
        ));
    }

    Ok(resp.body)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AppWebhookConfig {
    #[serde(default)]
    pub url: Option<String>,
}

pub async fn get_app_webhook_config(
    http: &dyn HttpClient,
    app: &AppAuthority,
) -> Result<AppWebhookConfig, String> {
    let resp = app
        .get(http, &format!("{}/app/hook/config", GITHUB_API_BASE))
        .await?;
    ensure_github_api_success(&resp)?;
    resp.json()
}

pub async fn update_app_webhook_url(
    http: &dyn HttpClient,
    app: &AppAuthority,
    new_webhook_url: &str,
    secret: Option<&str>,
) -> Result<(), String> {
    let url = format!("{}/app/hook/config", GITHUB_API_BASE);

    let mut body = serde_json::json!({
        "url": new_webhook_url,
        "content_type": "json"
    });
    if let Some(secret) = secret {
        body["secret"] = serde_json::json!(secret);
    }

    let resp = app.patch(http, &url, body).await?;
    check_rate_limit(&resp)?;

    if !resp.is_success() {
        return Err(format!(
            "Failed to update webhook URL: {} - {}",
            resp.status,
            resp.text()
        ));
    }

    log::info!("Updated GitHub App webhook URL to: {}", new_webhook_url);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::projects::remote::parse_repo_from_url;
    use cairn_core_base::services::{testing::MockHttpClient, HttpResponse};

    fn base_merge_ruleset_spec() -> BaseMergeRulesetSpec {
        BaseMergeRulesetSpec {
            base_branch: "main".into(),
            required_check_name: "Cairn / provably-human base merge".into(),
            github_app_integration_id: 42,
        }
    }

    #[test]
    fn base_merge_ruleset_has_no_bypass_and_binds_exact_app_check() {
        let spec = base_merge_ruleset_spec();
        let body = spec.request_body().unwrap();
        assert_eq!(body["enforcement"], "active");
        assert_eq!(body["bypass_actors"], serde_json::json!([]));
        assert_eq!(
            body["conditions"]["ref_name"]["include"],
            serde_json::json!(["refs/heads/main"])
        );
        assert!(body["rules"]
            .as_array()
            .unwrap()
            .iter()
            .any(|rule| rule["type"] == "pull_request"));
        let checks = body["rules"]
            .as_array()
            .unwrap()
            .iter()
            .find(|rule| rule["type"] == "required_status_checks")
            .unwrap();
        assert_eq!(
            checks["parameters"]["required_status_checks"][0],
            serde_json::json!({
                "context": "Cairn / provably-human base merge",
                "integration_id": 42
            })
        );
        verify_base_merge_ruleset(&body, &spec).unwrap();

        let mut weakened = body;
        weakened["bypass_actors"] = serde_json::json!([{"actor_type":"OrganizationAdmin"}]);
        assert_eq!(
            verify_base_merge_ruleset(&weakened, &spec).unwrap_err(),
            "provider ruleset drifted at bypass_actors"
        );
    }

    #[test]
    fn base_merge_check_binds_candidate_and_intent_digest() {
        let spec = BaseMergeCheckSpec {
            candidate_oid: "ab".repeat(20),
            intent_digest_sha256: "cd".repeat(32),
            details_url: Some("https://cairn.example/approvals/1".into()),
        };
        let body = spec.request_body().unwrap();
        assert_eq!(body["name"], HUMAN_BASE_MERGE_CHECK_NAME);
        assert_eq!(body["head_sha"], "ab".repeat(20));
        assert_eq!(body["external_id"], "cd".repeat(32));
        assert_eq!(body["status"], "completed");
        assert_eq!(body["conclusion"], "success");

        let mut invalid = spec.clone();
        invalid.candidate_oid = "ABC".into();
        assert!(invalid.request_body().is_err());
        let mut invalid = spec;
        invalid.intent_digest_sha256 = "short".into();
        assert!(invalid.request_body().is_err());
    }

    #[test]
    fn base_merge_ruleset_rejects_ambiguous_identity_inputs() {
        let mut spec = base_merge_ruleset_spec();
        spec.base_branch = "refs/heads/main".into();
        assert!(spec.request_body().is_err());
        let mut spec = base_merge_ruleset_spec();
        spec.github_app_integration_id = 0;
        assert!(spec.request_body().is_err());
    }

    #[tokio::test]
    async fn base_merge_ruleset_mutations_use_authenticated_provider_endpoints() {
        let token_body = serde_json::json!({
            "token": "ghs_test_token",
            "expires_at": "2099-01-01T00:00:00Z"
        });
        let ruleset = serde_json::json!({
            "id": 17,
            "name": HUMAN_BASE_MERGE_RULESET_NAME,
            "target": "branch",
            "enforcement": "active"
        });
        let http = MockHttpClient::new()
            .respond_to(
                "access_tokens",
                HttpResponse::new(201, serde_json::to_vec(&token_body).unwrap()),
            )
            .respond_to(
                "/repos/owner/repo/rulesets",
                HttpResponse::new(201, serde_json::to_vec(&ruleset).unwrap()),
            )
            .respond_to(
                "/repos/owner/repo/rulesets/17",
                HttpResponse::new(200, serde_json::to_vec(&ruleset).unwrap()),
            );
        let auth = test_authority();
        let spec = base_merge_ruleset_spec();

        let created = create_base_merge_ruleset(&http, &auth, "owner", "repo", &spec)
            .await
            .unwrap();
        assert_eq!(created.id, 17);
        let updated = update_base_merge_ruleset(&http, &auth, "owner", "repo", 17, &spec)
            .await
            .unwrap();
        assert_eq!(updated.id, 17);

        let requests = http.requests();
        let provider_requests = requests
            .iter()
            .filter(|request| request.url.contains("/repos/owner/repo/rulesets"))
            .collect::<Vec<_>>();
        assert_eq!(provider_requests.len(), 2);
        assert_eq!(
            provider_requests[0].method,
            cairn_core_base::services::HttpMethod::Post
        );
        assert_eq!(
            provider_requests[1].method,
            cairn_core_base::services::HttpMethod::Put
        );
        assert!(provider_requests
            .iter()
            .all(|request| request.authorization() == Some("Bearer ghs_test_token")));
    }

    #[tokio::test]
    async fn base_merge_ruleset_mutation_fails_closed_on_provider_refusal() {
        let http = mock_with_token_and("/repos/owner/repo/rulesets", 403);
        create_base_merge_ruleset(
            &http,
            &test_authority(),
            "owner",
            "repo",
            &base_merge_ruleset_spec(),
        )
        .await
        .unwrap_err();
    }

    #[tokio::test]
    async fn lists_app_installations_with_account_facts() {
        let body = serde_json::json!([
            {"id": 42, "account": {"login": "Acme", "type": "Organization"}},
            {"id": 7, "account": {"login": "mitch", "type": "User"}}
        ]);
        let http = MockHttpClient::new().respond_to(
            "/app/installations?",
            HttpResponse::new(200, serde_json::to_vec(&body).unwrap()),
        );
        let installations = list_app_installations(&http, &test_app_authority())
            .await
            .unwrap();
        assert_eq!(installations[0].id, 42);
        assert_eq!(installations[0].account.login, "Acme");
        assert_eq!(installations[0].account.account_type, "Organization");
    }

    #[tokio::test]
    async fn scoped_revocation_reports_github_failure() {
        let http = MockHttpClient::new().respond_to(
            "/app/installations/42",
            HttpResponse::new(403, br#"{"message":"forbidden"}"#.to_vec()),
        );
        revoke_app_installation(&http, &test_app_authority(), 42)
            .await
            .unwrap_err();
    }

    #[test]
    fn parse_https_url_with_git_suffix() {
        let (owner, repo) = parse_repo_from_url("https://github.com/owner/repo.git").unwrap();
        assert_eq!(owner, "owner");
        assert_eq!(repo, "repo");
    }

    #[test]
    fn parse_ssh_url() {
        let (owner, repo) = parse_repo_from_url("git@github.com:owner/repo.git").unwrap();
        assert_eq!(owner, "owner");
        assert_eq!(repo, "repo");
    }

    #[test]
    fn parse_simple_owner_repo() {
        let (owner, repo) = parse_repo_from_url("owner/repo").unwrap();
        assert_eq!(owner, "owner");
        assert_eq!(repo, "repo");
    }

    #[test]
    fn parse_url_with_special_chars() {
        let (owner, repo) = parse_repo_from_url("https://github.com/my-org/my_repo").unwrap();
        assert_eq!(owner, "my-org");
        assert_eq!(repo, "my_repo");
    }

    #[test]
    fn parse_invalid_url_returns_error() {
        assert!(parse_repo_from_url("not-a-valid-format").is_err());
    }

    #[test]
    fn rate_limit_429_returns_error() {
        let resp = HttpResponse::new(429, vec![]);
        assert!(check_rate_limit(&resp).is_err());
    }

    const TEST_KEY: &str = include_str!("../../tests/fixtures/test_rsa_key.pem");

    fn test_app_authority() -> crate::security::broker::github::AppAuthority {
        crate::security::broker::github::app_authority_from_key(12345, TEST_KEY).unwrap()
    }

    fn test_authority() -> InstallationAuthority {
        crate::security::broker::github::installation_authority_from_key(12345, 99999, TEST_KEY)
            .unwrap()
    }

    fn mock_with_token_and(url_pattern: &str, status: u16) -> MockHttpClient {
        let token_body = serde_json::json!({
            "token": "ghs_test_token",
            "expires_at": "2099-01-01T00:00:00Z"
        });
        MockHttpClient::new()
            .respond_to(
                "access_tokens",
                HttpResponse::new(201, serde_json::to_vec(&token_body).unwrap()),
            )
            .respond_to(url_pattern, HttpResponse::new(status, vec![]))
    }

    fn mock_with_token_and_body(
        url_pattern: &str,
        status: u16,
        body: serde_json::Value,
    ) -> MockHttpClient {
        let token_body = serde_json::json!({
            "token": "ghs_test_token",
            "expires_at": "2099-01-01T00:00:00Z"
        });
        MockHttpClient::new()
            .respond_to(
                "access_tokens",
                HttpResponse::new(201, serde_json::to_vec(&token_body).unwrap()),
            )
            .respond_to(
                url_pattern,
                HttpResponse::new(status, serde_json::to_vec(&body).unwrap()),
            )
    }

    #[tokio::test]
    async fn fetch_pr_success() {
        let pr_json = serde_json::json!({
            "title": "Fix bug",
            "body": "Fixes #123",
            "state": "open",
            "draft": false,
            "mergeable": true,
            "mergeable_state": "clean",
            "additions": 10,
            "deletions": 5,
            "merged": false,
            "head": { "sha": "abc123" }
        });
        let http = mock_with_token_and_body("pulls/42", 200, pr_json);
        let auth = test_authority();
        let pr = fetch_pr(&http, &auth, "owner", "repo", 42).await.unwrap();
        assert_eq!(pr.title, "Fix bug");
        assert_eq!(pr.head.sha, "abc123");
        assert!(!pr.merged);
    }

    #[tokio::test]
    async fn fetch_check_runs_success() {
        let body = serde_json::json!({
            "check_runs": [{
                "name": "CI",
                "status": "completed",
                "conclusion": "success",
                "html_url": "https://github.com/owner/repo/runs/1",
                "output": { "summary": null }
            }]
        });
        let http = mock_with_token_and_body("check-runs", 200, body);
        let auth = test_authority();
        let result = fetch_check_runs(&http, &auth, "owner", "repo", "abc123")
            .await
            .unwrap();
        assert_eq!(result.check_runs.len(), 1);
        assert_eq!(result.check_runs[0].name, "CI");
    }

    #[tokio::test]
    async fn a_merge_is_pinned_and_each_answer_keeps_its_meaning() {
        let head = "a".repeat(40);
        let merge = MergePullRequest {
            number: 42,
            head: &head,
            method: MergeMethod::Squash,
            title: "Fix bug (#42)",
            message: "Why",
        };
        let answer = |status: u16, body: serde_json::Value| {
            let merge = merge.clone();
            async move {
                let http = mock_with_token_and_body("pulls/42/merge", status, body);
                let answer =
                    merge_pull_request(&http, &test_authority(), "owner", "repo", &merge).await;
                let sent = http
                    .requests()
                    .into_iter()
                    .filter(|request| request.url.ends_with("/pulls/42/merge"))
                    .collect::<Vec<_>>();
                assert_eq!(sent.len(), 1);
                assert_eq!(
                    sent[0].body,
                    Some(serde_json::json!({
                        "sha": "a".repeat(40), "merge_method": "squash",
                        "commit_title": "Fix bug (#42)", "commit_message": "Why",
                    }))
                );
                answer
            }
        };
        let refusal = || serde_json::json!({"message": "why"});

        assert_eq!(
            answer(200, serde_json::json!({"merged": true, "sha": "m"})).await,
            MergeAnswer::Merged { commit: "m".into() }
        );
        assert!(matches!(
            answer(200, serde_json::json!({})).await,
            MergeAnswer::Unknown(_)
        ));
        assert_eq!(
            answer(409, refusal()).await,
            MergeAnswer::HeadMismatch("GitHub answered 409: why".into())
        );
        for status in [405, 422] {
            assert!(matches!(
                answer(status, refusal()).await,
                MergeAnswer::NotMergeable(_)
            ));
        }
        for status in [307, 403, 404, 429] {
            assert!(matches!(
                answer(status, refusal()).await,
                MergeAnswer::Refused(_)
            ));
        }
        for status in [500, 502] {
            assert!(matches!(
                answer(status, refusal()).await,
                MergeAnswer::Unknown(_)
            ));
        }
    }

    #[tokio::test]
    async fn a_merge_that_may_have_arrived_is_never_called_unsent() {
        use cairn_core_base::services::TransportKind;
        let merge = MergePullRequest {
            number: 42,
            head: "abc",
            method: MergeMethod::Merge,
            title: "t",
            message: "",
        };
        for (kind, unsent) in [
            (TransportKind::Connect, true),
            (TransportKind::Resolve, true),
            (TransportKind::NoRoute, true),
            (TransportKind::Timeout, false),
            (TransportKind::Reset, false),
            (TransportKind::Other, false),
        ] {
            let http = mock_with_token_and("unused", 200).fail_to("pulls/42/merge", kind, "lost");
            match merge_pull_request(&http, &test_authority(), "owner", "repo", &merge).await {
                MergeAnswer::NotSent(_) => assert!(unsent, "{kind:?}"),
                MergeAnswer::Unknown(reason) => {
                    assert!(!unsent, "{kind:?}");
                    assert!(!reason.contains("Nothing was changed"), "{reason}");
                }
                other => panic!("{kind:?}: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn close_pr_success() {
        let http = mock_with_token_and("pulls/42", 200);
        let auth = test_authority();
        let result = close_pr(&http, &auth, "owner", "repo", 42).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn close_pr_failure() {
        let http = mock_with_token_and("pulls/42", 422);
        let auth = test_authority();
        let result = close_pr(&http, &auth, "owner", "repo", 42).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fetch_run_jobs_success() {
        let body = serde_json::json!({
            "jobs": [{
                "name": "build",
                "steps": [{ "name": "Run tests", "conclusion": "success" }]
            }]
        });
        let http = mock_with_token_and_body("runs/100/jobs", 200, body);
        let auth = test_authority();
        let result = fetch_run_jobs(&http, &auth, "owner", "repo", 100)
            .await
            .unwrap();
        assert_eq!(result.jobs.len(), 1);
        assert_eq!(result.jobs[0].name, "build");
    }
}
