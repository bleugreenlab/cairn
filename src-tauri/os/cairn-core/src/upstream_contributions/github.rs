//! One read of an upstream pull request, with a deadline.

use std::time::Duration;

use serde::Deserialize;

use crate::github::cli::UpstreamRepo;

/// How long a read of the PR may take before filing refuses as unreachable.
pub(crate) const READ_DEADLINE: Duration = Duration::from_secs(15);

/// A pull request as GitHub reports it, reduced to what stewardship uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpstreamPr {
    pub number: i64,
    pub title: String,
    pub url: String,
    /// `open`, `closed` or `merged`; a draft is `open` with `draft` set.
    pub state: String,
    pub draft: bool,
    pub merge_commit_sha: Option<String>,
    /// GitHub's `merged_at` for a merged PR, `closed_at` for a closed one.
    pub settled_at: Option<String>,
    /// `owner/name` of the base repository and the base branch.
    pub base_repository: String,
    pub base_ref: String,
    /// `owner/name` of the head repository; `None` when GitHub reports the
    /// head repository deleted.
    pub head_repository: Option<String>,
    pub head_ref: String,
    pub head_sha: String,
    pub body: String,
}

/// Why a read gave no answer: the value was fine, GitHub was not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadError {
    /// GitHub did not answer inside [`READ_DEADLINE`], or `gh` failed to run
    /// or answered with something other than a pull request.
    Unreachable(String),
    /// GitHub answered that there is no such pull request.
    NotFound,
}

impl ReadError {
    pub(crate) fn sentence(&self, upstream: &str, number: i64) -> String {
        match self {
            ReadError::Unreachable(why) => format!(
                "GitHub could not be read for {upstream}#{number} ({why}). This is not a fault in \
                 what you named; nothing was filed, and filing again is safe."
            ),
            ReadError::NotFound => format!("{upstream} has no pull request #{number}"),
        }
    }
}

#[derive(Deserialize)]
struct WirePr {
    number: i64,
    title: String,
    html_url: String,
    state: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    merged: bool,
    #[serde(default)]
    merged_at: Option<String>,
    #[serde(default)]
    closed_at: Option<String>,
    #[serde(default)]
    merge_commit_sha: Option<String>,
    #[serde(default)]
    body: Option<String>,
    base: WireRef,
    head: WireRef,
}

#[derive(Deserialize)]
struct WireRef {
    #[serde(rename = "ref")]
    branch: String,
    sha: String,
    repo: Option<WireRepo>,
}

#[derive(Deserialize)]
struct WireRepo {
    full_name: String,
}

/// Parse `gh api repos/<o>/<n>/pulls/<n>`'s answer.
pub(crate) fn parse(json: &str) -> Result<UpstreamPr, String> {
    let wire: WirePr =
        serde_json::from_str(json).map_err(|error| format!("unreadable pull request: {error}"))?;
    let merged = wire.merged || wire.merged_at.is_some();
    let state = match (wire.state.as_str(), merged) {
        (_, true) => "merged",
        ("open", false) => "open",
        ("closed", false) => "closed",
        (other, _) => return Err(format!("pull request in unknown state `{other}`")),
    };
    Ok(UpstreamPr {
        number: wire.number,
        title: wire.title,
        url: wire.html_url,
        state: state.to_string(),
        draft: wire.draft,
        merge_commit_sha: merged.then_some(wire.merge_commit_sha).flatten(),
        settled_at: match state {
            "merged" => wire.merged_at,
            "closed" => wire.closed_at,
            _ => None,
        },
        base_repository: wire
            .base
            .repo
            .map(|repo| repo.full_name)
            .ok_or("pull request names no base repository")?,
        base_ref: wire.base.branch,
        head_repository: wire.head.repo.map(|repo| repo.full_name),
        head_ref: wire.head.branch,
        head_sha: wire.head.sha,
        body: wire.body.unwrap_or_default(),
    })
}

async fn read(command: std::process::Command) -> Result<Vec<u8>, ReadError> {
    let mut command = tokio::process::Command::from(command);
    command.kill_on_drop(true);
    let output = match tokio::time::timeout(READ_DEADLINE, command.output()).await {
        Err(_) => {
            return Err(ReadError::Unreachable(format!(
                "no answer in {}s",
                READ_DEADLINE.as_secs()
            )))
        }
        Ok(Err(error)) => return Err(ReadError::Unreachable(format!("gh did not run: {error}"))),
        Ok(Ok(output)) => output,
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("HTTP 404") || stderr.contains("Not Found") {
            return Err(ReadError::NotFound);
        }
        return Err(ReadError::Unreachable(
            stderr.trim().chars().take(300).collect(),
        ));
    }
    Ok(output.stdout)
}

/// Read the pull request, giving up at [`READ_DEADLINE`].
pub(crate) async fn read_pr(upstream: &UpstreamRepo, number: i64) -> Result<UpstreamPr, ReadError> {
    let output = read(upstream.pr_read(number)).await?;
    parse(&String::from_utf8_lossy(&output)).map_err(ReadError::Unreachable)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeadPr {
    pub number: i64,
    pub url: String,
    pub title: String,
    pub body: String,
    pub state: String,
    pub draft: bool,
    pub merged: bool,
    pub head_sha: String,
    pub base_ref: String,
    pub author_id: i64,
    pub author_login: String,
}

#[derive(serde::Deserialize)]
struct WireHeadPr {
    number: i64,
    html_url: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    body: Option<String>,
    state: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    merged_at: Option<String>,
    head: WireHead,
    base: WireBase,
    user: WireAuthor,
}

#[derive(serde::Deserialize)]
struct WireHead {
    sha: String,
}

#[derive(serde::Deserialize)]
struct WireBase {
    #[serde(rename = "ref")]
    name: String,
}

#[derive(serde::Deserialize)]
struct WireAuthor {
    id: i64,
    login: String,
}

pub(crate) fn parse_head_prs(json: &str) -> Result<Vec<HeadPr>, String> {
    let wire: Vec<WireHeadPr> = serde_json::from_str(json)
        .map_err(|error| format!("GitHub's pull request listing is unreadable: {error}"))?;
    Ok(wire
        .into_iter()
        .map(|pr| HeadPr {
            number: pr.number,
            url: pr.html_url,
            title: pr.title,
            body: pr.body.unwrap_or_default(),
            state: pr.state,
            draft: pr.draft,
            merged: pr.merged_at.is_some(),
            head_sha: pr.head.sha,
            base_ref: pr.base.name,
            author_id: pr.user.id,
            author_login: pr.user.login,
        })
        .collect())
}

pub(crate) async fn pulls_for_head(
    upstream: &UpstreamRepo,
    owner: &str,
    branch: &str,
) -> Result<Vec<HeadPr>, String> {
    let output =
        read(upstream.pulls_for_head(owner, branch))
            .await
            .map_err(|error| match error {
                ReadError::Unreachable(why) => why,
                ReadError::NotFound => format!("{} was not found on GitHub", upstream.full_name()),
            })?;
    parse_head_prs(&String::from_utf8_lossy(&output))
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub(crate) struct Account {
    pub id: i64,
    pub login: String,
}

// WHY: never cached, unlike the login activity reads use: an `open` act binds
// the account it read, so a sign-in between the card and the act must show.
pub(crate) async fn operator_account(upstream: &UpstreamRepo) -> Result<Account, String> {
    let output = read(upstream.operator_account()).await.map_err(|error| {
        format!("could not read the GitHub account gh is signed in as: {error:?}")
    })?;
    let account: Account = serde_json::from_slice(&output)
        .map_err(|error| format!("GitHub did not return the signed-in account: {error}"))?;
    if account.id <= 0 || account.login.trim().is_empty() {
        return Err("GitHub did not return the signed-in account".into());
    }
    Ok(account)
}

const CREATE_DEADLINE: Duration = Duration::from_secs(60);

// WHY: `gh pr create` can open the pull request and still exit non-zero, so
// its exit proves nothing; the caller reads GitHub back by the head.
pub(crate) async fn create_pr(command: std::process::Command) -> Result<(), String> {
    let mut command = tokio::process::Command::from(command);
    command.kill_on_drop(true);
    match tokio::time::timeout(CREATE_DEADLINE, command.output()).await {
        Err(_) => Err(format!(
            "gh pr create gave no answer in {}s",
            CREATE_DEADLINE.as_secs()
        )),
        Ok(Err(error)) => Err(format!("gh did not run: {error}")),
        Ok(Ok(output)) if output.status.success() => Ok(()),
        Ok(Ok(output)) => Err(format!(
            "gh pr create failed: {}",
            String::from_utf8_lossy(&output.stderr)
                .trim()
                .chars()
                .take(300)
                .collect::<String>()
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Comment {
    pub id: i64,
    pub author_id: i64,
    pub author_login: String,
    pub body: String,
    pub url: String,
    pub in_reply_to_id: Option<i64>,
    pub parent: Option<String>,
}

impl Comment {
    pub(crate) fn on(&self, upstream: &str, number: i64) -> bool {
        self.parent.as_deref().is_some_and(|parent| {
            let parent = parent.to_ascii_lowercase();
            let repo = format!("/repos/{}/", upstream.to_ascii_lowercase());
            parent.contains(&repo)
                && (parent.ends_with(&format!("/pulls/{number}"))
                    || parent.ends_with(&format!("/issues/{number}")))
        })
    }
}

#[derive(Deserialize)]
struct WireComment {
    id: i64,
    user: Option<WireCommentUser>,
    #[serde(default)]
    body: Option<String>,
    html_url: String,
    #[serde(default)]
    in_reply_to_id: Option<i64>,
    #[serde(default)]
    pull_request_url: Option<String>,
    #[serde(default)]
    issue_url: Option<String>,
}

#[derive(Deserialize)]
struct WireCommentUser {
    id: i64,
    login: String,
}

impl From<WireComment> for Comment {
    fn from(wire: WireComment) -> Self {
        let (author_id, author_login) = wire
            .user
            .map(|user| (user.id, user.login))
            .unwrap_or((0, "ghost".into()));
        Comment {
            id: wire.id,
            author_id,
            author_login,
            body: wire.body.unwrap_or_default(),
            url: wire.html_url,
            in_reply_to_id: wire.in_reply_to_id,
            parent: wire.pull_request_url.or(wire.issue_url),
        }
    }
}

pub(crate) fn parse_comment(json: &[u8]) -> Result<Comment, String> {
    serde_json::from_slice::<WireComment>(json)
        .map(Comment::from)
        .map_err(|error| format!("GitHub's comment is unreadable: {error}"))
}

pub(crate) fn parse_comment_pages(json: &[u8]) -> Result<Vec<Comment>, String> {
    let mut comments = Vec::new();
    for page in serde_json::Deserializer::from_slice(json).into_iter::<Vec<WireComment>>() {
        comments.extend(
            page.map_err(|error| format!("GitHub's comment listing is unreadable: {error}"))?
                .into_iter()
                .map(Comment::from),
        );
    }
    Ok(comments)
}

pub(crate) async fn read_comment(
    upstream: &UpstreamRepo,
    number: i64,
    reply: &cairn_common::requests::ReplyTarget,
) -> Result<Comment, ReadError> {
    let output = read(upstream.comment_read(number, reply)).await?;
    parse_comment(&output).map_err(ReadError::Unreachable)
}

pub(crate) async fn thread_comments(
    upstream: &UpstreamRepo,
    number: i64,
    review_thread: bool,
) -> Result<Vec<Comment>, String> {
    let command = if review_thread {
        upstream.pr_review_comments(number)
    } else {
        upstream.issue_comments(number)
    };
    let output = read(command).await.map_err(|error| match error {
        ReadError::Unreachable(why) => why,
        ReadError::NotFound => format!("{}#{number} was not found on GitHub", upstream.full_name()),
    })?;
    parse_comment_pages(&output)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WriteError {
    Refused(String),
    Unknown(String),
}

impl WriteError {
    pub(crate) fn text(&self) -> &str {
        match self {
            WriteError::Refused(why) | WriteError::Unknown(why) => why,
        }
    }
}

async fn write(command: std::process::Command, what: &str) -> Result<Vec<u8>, WriteError> {
    let mut command = tokio::process::Command::from(command);
    command.kill_on_drop(true);
    match tokio::time::timeout(CREATE_DEADLINE, command.output()).await {
        Err(_) => Err(WriteError::Unknown(format!(
            "{what} gave no answer in {}s",
            CREATE_DEADLINE.as_secs()
        ))),
        Ok(Err(error)) => Err(WriteError::Refused(format!("gh did not run: {error}"))),
        Ok(Ok(output)) if output.status.success() => Ok(output.stdout),
        Ok(Ok(output)) => {
            let stderr: String = String::from_utf8_lossy(&output.stderr)
                .trim()
                .chars()
                .take(300)
                .collect();
            let refused = stderr.contains("HTTP 4");
            let why = format!("{what} failed: {stderr}");
            Err(if refused {
                WriteError::Refused(why)
            } else {
                WriteError::Unknown(why)
            })
        }
    }
}

pub(crate) async fn post_comment(command: std::process::Command) -> Result<Comment, WriteError> {
    let output = write(command, "posting the reply").await?;
    parse_comment(&output).map_err(WriteError::Unknown)
}

pub(crate) async fn edit_pr(command: std::process::Command) -> Result<(), WriteError> {
    write(command, "editing the pull request").await.map(drop)
}

use cairn_db::storage::upstream_contributions::{ActivityItem, ActivityKind};

#[derive(serde::Deserialize)]
struct WireActivity {
    id: i64,
    user: Option<WireUser>,
    author_association: Option<String>,
    state: Option<String>,
    body: Option<String>,
    html_url: String,
    created_at: Option<String>,
    submitted_at: Option<String>,
}

#[derive(serde::Deserialize)]
struct WireUser {
    login: String,
    #[serde(rename = "type")]
    account_type: String,
}

fn activity_page_stream(
    bytes: &[u8],
    kind: ActivityKind,
    login: &str,
) -> Result<Vec<ActivityItem>, String> {
    let mut items = Vec::new();
    for page in serde_json::Deserializer::from_slice(bytes).into_iter::<Vec<WireActivity>>() {
        for wire in page.map_err(|e| format!("invalid GitHub activity page: {e}"))? {
            let Some(user) = wire.user else {
                continue;
            };
            if user.account_type == "Bot" || user.login.eq_ignore_ascii_case(login) {
                continue;
            }
            let excerpt = wire.body.unwrap_or_default();
            if kind == ActivityKind::Review
                && wire.state.as_deref() == Some("COMMENTED")
                && excerpt.trim().is_empty()
            {
                continue;
            }
            // Pending reviews have no submission time and are not activity.
            let Some(created_at) = wire.submitted_at.or(wire.created_at) else {
                continue;
            };
            let created_at_ms = chrono::DateTime::parse_from_rfc3339(&created_at)
                .map_err(|e| format!("invalid GitHub activity timestamp: {e}"))?
                .timestamp_millis();
            items.push(ActivityItem {
                kind,
                github_id: wire.id,
                author: user.login,
                author_association: wire.author_association,
                review_state: wire.state,
                url: wire.html_url,
                created_at,
                created_at_ms,
                excerpt,
            });
        }
    }
    Ok(items)
}

async fn operator_login(upstream: &UpstreamRepo) -> Result<String, String> {
    let output = read(upstream.operator_login())
        .await
        .map_err(|e| format!("could not read the GitHub operator login: {e:?}"))?;
    let login = String::from_utf8_lossy(&output);
    let login = login.trim();
    if login.is_empty() {
        return Err("GitHub did not return the operator login".into());
    }
    Ok(login.to_string())
}

// A successful lookup is process-wide. A failed lookup is remembered only
// for this tick, so a logged-out host does not repeat it for each PR.
pub(crate) type TickLogin = tokio::sync::OnceCell<Result<String, String>>;

async fn cached_operator_login(upstream: &UpstreamRepo) -> Result<String, String> {
    #[cfg(not(test))]
    {
        static LOGIN: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
        LOGIN
            .get_or_try_init(|| operator_login(upstream))
            .await
            .cloned()
    }
    #[cfg(test)]
    operator_login(upstream).await
}

pub(crate) async fn read_activity(
    upstream: &UpstreamRepo,
    number: i64,
    login: &TickLogin,
) -> Result<Vec<ActivityItem>, String> {
    let login = login
        .get_or_init(|| cached_operator_login(upstream))
        .await
        .as_ref()
        .map_err(Clone::clone)?;
    let mut items = Vec::new();
    for (kind, command) in [
        (ActivityKind::Review, upstream.pr_reviews(number)),
        (
            ActivityKind::ReviewComment,
            upstream.pr_review_comments(number),
        ),
        (ActivityKind::IssueComment, upstream.issue_comments(number)),
    ] {
        let output = read(command)
            .await
            .map_err(|e| format!("reading {}: {e:?}", kind.as_str()))?;
        items.extend(activity_page_stream(&output, kind, login)?);
    }
    items.sort_by_key(|item| (item.created_at_ms, item.kind.as_str(), item.github_id));
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pr(state: &str, merged: bool, head_repo: Option<&str>) -> String {
        serde_json::json!({
            "number": 5780, "title": "Prefill", "html_url": "https://github.com/jundot/omlx/pull/5780",
            "state": state, "draft": false, "merged": merged,
            "merge_commit_sha": if merged { Some("m".repeat(40)) } else { None },
            "merged_at": if merged { Some("2026-12-01T10:00:00Z") } else { None },
            "closed_at": if state == "closed" { Some("2026-12-01T10:00:00Z") } else { None },
            "base": {"ref": "main", "sha": "b".repeat(40), "repo": {"full_name": "jundot/omlx"}},
            "head": {"ref": "perf/x", "sha": "h".repeat(40),
                     "repo": head_repo.map(|name| serde_json::json!({"full_name": name}))},
        })
        .to_string()
    }

    #[test]
    fn a_pull_request_reads_as_its_identity_and_state() {
        let open = parse(&pr("open", false, Some("bleugreen/omlx"))).unwrap();
        assert_eq!(open.state, "open");
        assert_eq!(open.head_repository.as_deref(), Some("bleugreen/omlx"));
        assert_eq!(
            (open.base_repository.as_str(), open.base_ref.as_str()),
            ("jundot/omlx", "main")
        );
        assert_eq!(open.merge_commit_sha, None);
        assert_eq!(open.settled_at, None);

        let merged = parse(&pr("closed", true, Some("bleugreen/omlx"))).unwrap();
        assert_eq!(merged.state, "merged");
        assert_eq!(merged.merge_commit_sha, Some("m".repeat(40)));
        assert_eq!(merged.settled_at.as_deref(), Some("2026-12-01T10:00:00Z"));

        assert_eq!(parse(&pr("closed", false, None)).unwrap().state, "closed");
        assert_eq!(
            parse(&pr("closed", false, None)).unwrap().head_repository,
            None
        );
    }

    #[test]
    fn a_comment_belongs_only_to_the_pull_request_it_names() {
        let review = parse_comment(
            serde_json::json!({
                "id": 12, "in_reply_to_id": 11, "body": "Why?",
                "html_url": "https://github.com/jundot/omlx/pull/5780#discussion_r12",
                "user": {"id": 7, "login": "jundot"},
                "pull_request_url": "https://api.github.com/repos/jundot/omlx/pulls/5780",
            })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        assert_eq!(review.in_reply_to_id, Some(11));
        assert!(review.on("jundot/omlx", 5780));
        assert!(!review.on("jundot/omlx", 578));
        assert!(!review.on("other/omlx", 5780));
        let issue = parse_comment(
            serde_json::json!({
                "id": 3, "html_url": "https://github.com/jundot/omlx/pull/5780#issuecomment-3",
                "user": null, "issue_url": "https://api.github.com/repos/jundot/omlx/issues/5780",
            })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        assert!(issue.on("jundot/omlx", 5780));
        assert_eq!(issue.author_id, 0);
    }

    #[test]
    fn an_unreachable_read_says_nothing_was_filed() {
        let sentence =
            ReadError::Unreachable("no answer in 15s".into()).sentence("jundot/omlx", 5780);
        assert!(sentence.contains("nothing was filed"), "{sentence}");
        assert!(sentence.contains("safe"), "{sentence}");
    }
}
