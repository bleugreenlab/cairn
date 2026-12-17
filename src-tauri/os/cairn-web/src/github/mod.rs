mod address;
mod api;
mod render;

pub use address::{Address, Search};

use api::{Api, ApiError, MAX_PAGES};
use render::Timeline;

pub const API_BASE: &str = "https://api.github.com";

const RELEASES_PER_PAGE: usize = 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    NotFound(String),
    Unavailable(String),
}

pub async fn read(address: &Address, api_base: &str) -> Result<String, Failure> {
    let api = Api::new(api_base);
    let read = match address {
        Address::Pull {
            owner,
            repo,
            number,
            files,
        } => read_pull(&api, owner, repo, *number, *files).await,
        Address::Issue {
            owner,
            repo,
            number,
        } => read_issue(&api, owner, repo, *number).await,
        Address::Search(search) => api
            .one(&search.api_path())
            .await
            .map(|result| render::search(search, &result)),
        Address::Releases { owner, repo, page } => read_releases(&api, owner, repo, *page).await,
        Address::Release { owner, repo, tag } => {
            let which = match tag {
                Some(tag) => format!("tags/{}", address::encode_segment(tag)),
                None => "latest".to_string(),
            };
            api.one(&format!("/repos/{owner}/{repo}/releases/{which}"))
                .await
                .map(|release| render::release(&release))
        }
    };
    read.map_err(|error| failure(address, error))
}

async fn read_pull(
    api: &Api<'_>,
    owner: &str,
    repo: &str,
    number: u64,
    files: bool,
) -> Result<String, ApiError> {
    let repo_path = format!("/repos/{owner}/{repo}");
    let pull: render::Pull = api.one(&format!("{repo_path}/pulls/{number}")).await?;
    if files {
        let path = format!("{repo_path}/pulls/{number}/files?per_page=100");
        let files = api.pages(&path).await?;
        let more = files.more.then(|| continuation(api, &path));
        return Ok(render::pull_files(&pull, &files.items, more.as_deref()));
    }
    let timeline = timeline(api, &repo_path, number, true).await?;
    Ok(render::pull(&pull, &timeline))
}

async fn read_issue(
    api: &Api<'_>,
    owner: &str,
    repo: &str,
    number: u64,
) -> Result<String, ApiError> {
    let repo_path = format!("/repos/{owner}/{repo}");
    let issue: render::Issue = api.one(&format!("{repo_path}/issues/{number}")).await?;
    if issue.pull_request.is_some() {
        return read_pull(api, owner, repo, number, false).await;
    }
    let timeline = timeline(api, &repo_path, number, false).await?;
    Ok(render::issue(&issue, &timeline))
}

async fn timeline(
    api: &Api<'_>,
    repo_path: &str,
    number: u64,
    pull: bool,
) -> Result<Timeline, ApiError> {
    let path = format!("{repo_path}/issues/{number}/timeline?per_page=100");
    let events = api.pages::<render::Event>(&path).await?;
    let reviewed = events
        .items
        .iter()
        .any(|event| event.event.as_deref() == Some("reviewed"));
    let (comments, comments_more) = if pull && reviewed {
        let path = format!("{repo_path}/pulls/{number}/comments?per_page=100");
        let comments = api.pages(&path).await?;
        let more = comments.more.then(|| continuation(api, &path));
        (comments.items, more)
    } else {
        (Vec::new(), None)
    };
    Ok(Timeline {
        more: events.more.then(|| continuation(api, &path)),
        events: events.items,
        comments,
        comments_more,
    })
}

async fn read_releases(
    api: &Api<'_>,
    owner: &str,
    repo: &str,
    page: u32,
) -> Result<String, ApiError> {
    let path = format!("/repos/{owner}/{repo}/releases?per_page={RELEASES_PER_PAGE}&page={page}");
    let releases: Vec<render::ReleaseSummary> = api.one(&path).await?;
    let more = releases.len() == RELEASES_PER_PAGE;
    Ok(render::releases(owner, repo, page, &releases, more))
}

fn continuation(api: &Api<'_>, path: &str) -> String {
    format!("{}{path}&page={}", api.base(), MAX_PAGES + 1)
}

fn failure(address: &Address, error: ApiError) -> Failure {
    match error {
        ApiError::NotFound(status) => Failure::NotFound(not_found(address, status)),
        ApiError::Unprocessable(detail)
            if matches!(address, Address::Search(_)) && detail.contains("cannot be searched") =>
        {
            Failure::NotFound(not_found(address, 422))
        }
        ApiError::Unprocessable(detail) => Failure::Unavailable(fallback(&format!(
            "GitHub's API refused the request (HTTP 422: {detail})"
        ))),
        ApiError::RateLimited { reset } => {
            let until = reset
                .and_then(|reset| chrono::DateTime::from_timestamp(reset, 0))
                .map(|at| {
                    format!(
                        " until {} (local)",
                        at.with_timezone(&chrono::Local).format("%H:%M")
                    )
                })
                .unwrap_or_default();
            Failure::Unavailable(format!(
                "GitHub's unauthenticated API limit is spent{until}; this is the page as scraped."
            ))
        }
        ApiError::Other(cause) => Failure::Unavailable(fallback(&format!(
            "GitHub's API could not answer ({cause})"
        ))),
    }
}

fn fallback(cause: &str) -> String {
    format!("{cause}; this is the page as scraped.")
}

fn not_found(address: &Address, status: u16) -> String {
    let (what, missing, command) = match address {
        Address::Pull {
            owner,
            repo,
            number,
            ..
        } => (
            format!("{owner}/{repo}#{number}"),
            "this pull request does not exist".to_string(),
            format!("gh pr view {number} -R {owner}/{repo} --comments"),
        ),
        Address::Issue {
            owner,
            repo,
            number,
        } => (
            format!("{owner}/{repo}#{number}"),
            "this issue does not exist".to_string(),
            format!("gh issue view {number} -R {owner}/{repo} --comments"),
        ),
        Address::Releases { owner, repo, .. } => (
            format!("the releases of {owner}/{repo}"),
            "the repository does not exist".to_string(),
            format!("gh release list -R {owner}/{repo}"),
        ),
        Address::Release {
            owner,
            repo,
            tag: Some(tag),
        } => (
            format!("release {tag} of {owner}/{repo}"),
            "this release does not exist".to_string(),
            format!("gh release view -R {owner}/{repo} -- {}", shell_word(tag)),
        ),
        Address::Release {
            owner,
            repo,
            tag: None,
        } => (
            format!("the latest release of {owner}/{repo}"),
            "it has no published release".to_string(),
            format!("gh release view -R {owner}/{repo}"),
        ),
        Address::Search(search) => {
            let terms: Vec<String> = address::split_terms(&search.query)
                .unwrap_or_default()
                .into_iter()
                .filter(|term| !matches!(term.to_ascii_lowercase().as_str(), "is:pr" | "is:issue"))
                .map(|term| shell_word(&term))
                .collect();
            let verb = if search.pulls { "prs" } else { "issues" };
            (
                format!("the search `{}`", search.query),
                "a repository or user it names does not exist".to_string(),
                format!("gh search {verb} -- {}", terms.join(" ")),
            )
        }
    };
    format!(
        "GitHub answered {status} to an unauthenticated read of {what}: the repository is \
         private, or {missing}. Web reads do not use a GitHub sign-in. To read a private \
         repository, file a run request for `{command}`."
    )
}

fn shell_word(value: &str) -> String {
    let plain = !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._/:@+=,-".contains(&b));
    if plain {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests;
