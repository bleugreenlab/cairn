//! GitHub's own data for the GitHub pages agents read most.
//!
//! A pull request, issue, listing or release page scraped as HTML is mostly
//! site chrome: Readability finds no article on it, so the whole page comes
//! through, menus and all. GitHub publishes the same content through its
//! public REST API without a credential, so [`read`] answers those addresses
//! from the API and renders exactly what the page shows: the description,
//! the conversation, the commits, the table.
//!
//! Reads are unauthenticated, always. A private repository answers 404, and
//! the failure says how to reach it through the operator's own `gh`. When the
//! API cannot answer (the shared 60-an-hour budget spent, a server error), the
//! caller falls back to the page, so a reader failure never leaves an agent
//! with less than the page path gives.

mod address;
mod api;
mod render;

pub use address::{Address, Search};

use api::{Api, ApiError, MAX_PAGES};
use render::Timeline;

/// GitHub's API origin; tests pass a local listener instead.
pub const API_BASE: &str = "https://api.github.com";

/// Why [`read`] did not answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// The address is private or does not exist. Carries the guidance an
    /// agent reads as the read's error; the page would not help.
    NotFound(String),
    /// The API could not answer. Carries the line the caller puts above the
    /// page it fetches instead.
    Unavailable(String),
}

/// The text an agent reads for `address`, from the API at `api_base`.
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

/// The timeline, and for a pull request its inline review comments. Those
/// are not timeline events: every one belongs to a review, so they are only
/// fetched when the timeline has a review to put them under.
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
    let path = format!("/repos/{owner}/{repo}/releases?per_page=30&page={page}");
    let releases: Vec<render::ReleaseSummary> = api.one(&path).await?;
    // A full page is the only sign of an older one that costs no request.
    let more = releases.len() == 30;
    Ok(render::releases(owner, repo, page, &releases, more))
}

/// The API page that continues a paged `path` past the cap.
fn continuation(api: &Api<'_>, path: &str) -> String {
    format!("{}{path}&page={}", api.base(), MAX_PAGES + 1)
}

fn failure(address: &Address, error: ApiError) -> Failure {
    match error {
        ApiError::NotFound(status) => Failure::NotFound(not_found(address, status)),
        // Only GitHub's own visibility answer means private or missing; any
        // other 422 (the 1,000-result window, a qualifier the API refuses)
        // is a search the page can still show.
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

/// What a private or missing address reads as: the read cannot reach it, and
/// the operator's own `gh` can, through a run request.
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
                // `--` so a negated qualifier (`-label:x`) is not a flag.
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

/// `value` as one literal word in a POSIX shell: as written when every byte is
/// plainly safe, otherwise single-quoted. The guidance's command is run in the
/// operator's login shell once approved, and tags and queries come from the
/// URL, so nothing in them may reach the shell as syntax. A word that starts
/// with `-` is still a word to the shell; the commands put such values after
/// `--` so `gh` does not read them as flags.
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
