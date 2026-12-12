//! The API's answers as the text an agent reads: only the fields rendered are
//! decoded, and bodies are other people's markdown, kept verbatim.

use std::fmt::Write as _;

use serde::Deserialize;

use super::address::Search;

/// The `Fetched:` line every GitHub read carries.
pub(super) const FETCHED: &str = "GitHub API (unauthenticated); add ?full for the page";

/// A release document lists at most this many assets; a release can carry
/// hundreds of build artifacts.
const MAX_ASSETS: usize = 40;

#[derive(Debug, Deserialize)]
pub(super) struct User {
    pub login: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct Label {
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct Branch {
    pub label: String,
    #[serde(rename = "ref")]
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct Pull {
    pub number: u64,
    pub title: String,
    pub html_url: String,
    pub state: String,
    #[serde(default)]
    pub draft: bool,
    pub merged_at: Option<String>,
    pub merged_by: Option<User>,
    pub user: Option<User>,
    pub body: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub closed_at: Option<String>,
    pub base: Branch,
    pub head: Branch,
    pub additions: u64,
    pub deletions: u64,
    pub changed_files: u64,
    pub commits: u64,
    #[serde(default)]
    pub labels: Vec<Label>,
    #[serde(default)]
    pub requested_reviewers: Vec<User>,
}

/// An issue, or a search hit (which may be a pull request).
#[derive(Debug, Deserialize)]
pub(super) struct Issue {
    pub number: u64,
    pub title: String,
    pub html_url: String,
    pub state: String,
    pub state_reason: Option<String>,
    #[serde(default)]
    pub draft: bool,
    pub user: Option<User>,
    pub body: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub closed_at: Option<String>,
    #[serde(default)]
    pub labels: Vec<Label>,
    #[serde(default)]
    pub assignees: Vec<User>,
    pub pull_request: Option<IssuePull>,
}

#[derive(Debug, Deserialize)]
pub(super) struct IssuePull {
    pub merged_at: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SearchResult {
    pub total_count: u64,
    #[serde(default)]
    pub incomplete_results: bool,
    pub items: Vec<Issue>,
}

/// One timeline entry. Its shape depends on `event`, so every field but that
/// one is optional.
#[derive(Debug, Deserialize)]
pub(super) struct Event {
    pub event: Option<String>,
    pub id: Option<u64>,
    pub actor: Option<User>,
    pub user: Option<User>,
    pub body: Option<String>,
    pub state: Option<String>,
    pub state_reason: Option<String>,
    pub created_at: Option<String>,
    pub submitted_at: Option<String>,
    /// A commit's.
    pub sha: Option<String>,
    pub message: Option<String>,
    pub author: Option<GitAuthor>,
    /// A cross-reference's.
    pub source: Option<Source>,
}

#[derive(Debug, Deserialize)]
pub(super) struct GitAuthor {
    pub name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Source {
    pub issue: Option<SourceIssue>,
}

#[derive(Debug, Deserialize)]
pub(super) struct SourceIssue {
    pub title: String,
    pub html_url: String,
}

/// An inline review comment, rendered under the review it belongs to.
#[derive(Debug, Deserialize)]
pub(super) struct ReviewComment {
    pub pull_request_review_id: Option<u64>,
    pub path: String,
    pub line: Option<u64>,
    pub original_line: Option<u64>,
    pub body: String,
    pub user: Option<User>,
}

#[derive(Debug, Deserialize)]
pub(super) struct PullFile {
    pub filename: String,
    pub status: String,
    pub additions: u64,
    pub deletions: u64,
    pub previous_filename: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct Release {
    pub tag_name: String,
    pub name: Option<String>,
    pub html_url: String,
    pub author: Option<User>,
    pub published_at: Option<String>,
    pub created_at: Option<String>,
    pub target_commitish: String,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub draft: bool,
    pub body: Option<String>,
    #[serde(default)]
    pub assets: Vec<Asset>,
}

/// A release in a list, without its assets (a list of 30 carries megabytes
/// of them).
#[derive(Debug, Deserialize)]
pub(super) struct ReleaseSummary {
    pub tag_name: String,
    pub name: Option<String>,
    pub published_at: Option<String>,
    pub created_at: Option<String>,
    #[serde(default)]
    pub prerelease: bool,
    #[serde(default)]
    pub draft: bool,
}

#[derive(Debug, Deserialize)]
pub(super) struct Asset {
    pub name: String,
    pub size: u64,
    pub download_count: u64,
}

/// A pull request's or issue's timeline, with its inline review comments.
pub(super) struct Timeline {
    pub events: Vec<Event>,
    pub comments: Vec<ReviewComment>,
    /// The API page that continues a timeline the page cap cut.
    pub more: Option<String>,
    /// The API page that continues inline review comments the page cap cut.
    pub comments_more: Option<String>,
}

fn login(user: &Option<User>) -> &str {
    user.as_ref().map_or("ghost", |user| user.login.as_str())
}

/// The date of an ISO 8601 timestamp.
fn day(stamp: &str) -> &str {
    stamp.get(..10).unwrap_or(stamp)
}

/// A body as written, with Windows line endings made plain.
fn verbatim(body: Option<&str>) -> String {
    match body.map(str::trim) {
        Some(body) if !body.is_empty() => body.replace("\r\n", "\n"),
        _ => "(no description)".to_string(),
    }
}

/// A table cell: one line, with its pipes escaped.
fn cell(text: &str) -> String {
    text.replace('|', "\\|").replace(['\n', '\r'], " ")
}

fn header(out: &mut String, title: &str, url: &str) {
    let _ = write!(out, "# {title}\n\nURL: {url}\nFetched: {FETCHED}\n");
}

fn names<'u>(users: impl IntoIterator<Item = &'u User>) -> String {
    users
        .into_iter()
        .map(|user| user.login.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn pull_state(pull: &Pull) -> &str {
    if pull.merged_at.is_some() {
        "merged"
    } else if pull.draft && pull.state == "open" {
        "draft"
    } else {
        &pull.state
    }
}

/// An issue's state, with why it closed when GitHub says.
fn issue_state(issue: &Issue) -> String {
    match (issue.state.as_str(), issue.state_reason.as_deref()) {
        ("closed", Some("not_planned")) => "closed (not planned)".to_string(),
        ("closed", Some("duplicate")) => "closed (duplicate)".to_string(),
        (state, _) => state.to_string(),
    }
}

/// A pull request's title block and the lines that describe it.
fn pull_head(out: &mut String, pull: &Pull, url: &str) {
    header(out, &format!("{} (#{})", pull.title, pull.number), url);
    let _ = writeln!(
        out,
        "State: {} · Author: {} · {} ← {} · +{} −{} in {} files · {} commits",
        pull_state(pull),
        login(&pull.user),
        pull.base.name,
        pull.head.label,
        pull.additions,
        pull.deletions,
        pull.changed_files,
        pull.commits
    );
    let mut dates = format!(
        "Opened {} · Updated {}",
        day(&pull.created_at),
        day(&pull.updated_at)
    );
    if let Some(merged) = &pull.merged_at {
        let _ = write!(
            dates,
            " · Merged {} by {}",
            day(merged),
            login(&pull.merged_by)
        );
    } else if let Some(closed) = &pull.closed_at {
        let _ = write!(dates, " · Closed {}", day(closed));
    }
    let _ = writeln!(out, "{dates} · Diff: {}.diff", pull.html_url);
    let mut extra = Vec::new();
    if !pull.labels.is_empty() {
        extra.push(format!(
            "Labels: {}",
            pull.labels
                .iter()
                .map(|l| l.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !pull.requested_reviewers.is_empty() {
        extra.push(format!(
            "Reviewers requested: {}",
            names(&pull.requested_reviewers)
        ));
    }
    if !extra.is_empty() {
        let _ = writeln!(out, "{}", extra.join(" · "));
    }
}

/// A pull request: its description, conversation and commits.
pub(super) fn pull(pull: &Pull, timeline: &Timeline) -> String {
    let mut out = String::new();
    pull_head(&mut out, pull, &pull.html_url);
    let _ = write!(out, "\n{}\n", verbatim(pull.body.as_deref()));
    conversation(&mut out, timeline);
    let commits: Vec<&Event> = timeline
        .events
        .iter()
        .filter(|event| event.event.as_deref() == Some("committed"))
        .collect();
    if !commits.is_empty() {
        let _ = write!(out, "\n## Commits ({})\n", commits.len());
        for commit in commits {
            let sha = commit.sha.as_deref().unwrap_or_default();
            let first = commit
                .message
                .as_deref()
                .and_then(|m| m.lines().next())
                .unwrap_or_default();
            let author = commit
                .author
                .as_ref()
                .and_then(|a| a.name.as_deref())
                .unwrap_or("unknown");
            let _ = writeln!(out, "- {} {first} ({author})", sha.get(..7).unwrap_or(sha));
        }
    }
    timeline_cut(&mut out, timeline);
    out
}

/// A pull request's changed files.
pub(super) fn pull_files(pull: &Pull, files: &[PullFile], more: Option<&str>) -> String {
    let mut out = String::new();
    pull_head(&mut out, pull, &format!("{}/files", pull.html_url));
    let _ = write!(out, "\n## Files ({})\n", files.len());
    for file in files {
        let path = match &file.previous_filename {
            Some(previous) => format!("`{previous}` → `{}`", file.filename),
            None => format!("`{}`", file.filename),
        };
        let _ = writeln!(
            out,
            "- {} {path} +{} −{}",
            file.status, file.additions, file.deletions
        );
    }
    if let Some(more) = more {
        let _ = write!(
            out,
            "\nThe first {} files are listed; the rest continue at {more}\n",
            files.len()
        );
    }
    out
}

/// An issue: its description and conversation.
pub(super) fn issue(issue: &Issue, timeline: &Timeline) -> String {
    let mut out = String::new();
    header(
        &mut out,
        &format!("{} (#{})", issue.title, issue.number),
        &issue.html_url,
    );
    let mut dates = format!(
        "State: {} · Author: {} · Opened {} · Updated {}",
        issue_state(issue),
        login(&issue.user),
        day(&issue.created_at),
        day(&issue.updated_at)
    );
    if let Some(closed) = &issue.closed_at {
        let _ = write!(dates, " · Closed {}", day(closed));
    }
    let _ = writeln!(out, "{dates}");
    let mut extra = Vec::new();
    if !issue.labels.is_empty() {
        extra.push(format!(
            "Labels: {}",
            issue
                .labels
                .iter()
                .map(|l| l.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !issue.assignees.is_empty() {
        extra.push(format!("Assignees: {}", names(&issue.assignees)));
    }
    if !extra.is_empty() {
        let _ = writeln!(out, "{}", extra.join(" · "));
    }
    let _ = write!(out, "\n{}\n", verbatim(issue.body.as_deref()));
    conversation(&mut out, timeline);
    timeline_cut(&mut out, timeline);
    out
}

/// The comments and reviews in full, the state changes one line each, and
/// nothing else from the timeline.
fn conversation(out: &mut String, timeline: &Timeline) {
    let mut section = String::new();
    let mut entries = 0;
    for event in &timeline.events {
        let kind = event.event.as_deref().unwrap_or_default();
        let when = event
            .created_at
            .as_deref()
            .or(event.submitted_at.as_deref())
            .map(day)
            .unwrap_or_default();
        let by = login(&event.actor);
        match kind {
            "commented" => {
                entries += 1;
                let _ = write!(
                    section,
                    "\n### {} commented · {when}\n{}\n",
                    login(&event.user),
                    verbatim(event.body.as_deref())
                );
            }
            "reviewed" => {
                let comments: Vec<&ReviewComment> = timeline
                    .comments
                    .iter()
                    .filter(|c| {
                        c.pull_request_review_id.is_some() && c.pull_request_review_id == event.id
                    })
                    .collect();
                let body = event.body.as_deref().map(str::trim).unwrap_or_default();
                let state = event.state.as_deref().unwrap_or("commented");
                // A reply to an inline thread is a review of its own with no
                // body; one with no comments either says nothing.
                if state == "commented" && body.is_empty() && comments.is_empty() {
                    continue;
                }
                entries += 1;
                let _ = writeln!(
                    section,
                    "\n### {} reviewed: {} · {when}",
                    login(&event.user),
                    state.replace('_', " ")
                );
                if !body.is_empty() {
                    let _ = writeln!(section, "{}", body.replace("\r\n", "\n"));
                }
                for comment in comments {
                    let place = match comment.line.or(comment.original_line) {
                        Some(line) => format!("{}:{line}", comment.path),
                        None => comment.path.clone(),
                    };
                    let text = comment
                        .body
                        .trim()
                        .replace("\r\n", "\n")
                        .replace('\n', "\n  ");
                    let replier = match (&comment.user, &event.user) {
                        (Some(a), Some(b)) if a.login != b.login => format!(" ({})", a.login),
                        _ => String::new(),
                    };
                    let _ = writeln!(section, "- `{place}`{replier}: {text}");
                }
            }
            "closed" => {
                let why = match event.state_reason.as_deref() {
                    Some("not_planned") => " as not planned",
                    Some("duplicate") => " as a duplicate",
                    _ => "",
                };
                let _ = write!(section, "\n— closed{why} by {by} · {when}\n");
            }
            "reopened" => {
                let _ = write!(section, "\n— reopened by {by} · {when}\n");
            }
            "merged" => {
                let _ = write!(section, "\n— merged by {by} · {when}\n");
            }
            "ready_for_review" => {
                let _ = write!(section, "\n— marked ready for review by {by} · {when}\n");
            }
            "convert_to_draft" => {
                let _ = write!(section, "\n— converted to draft by {by} · {when}\n");
            }
            "head_ref_force_pushed" => {
                let _ = write!(section, "\n— force-pushed by {by} · {when}\n");
            }
            "cross-referenced" => {
                if let Some(issue) = event.source.as_ref().and_then(|s| s.issue.as_ref()) {
                    let _ = write!(
                        section,
                        "\n— referenced from {}: {} · {when}\n",
                        short_ref(&issue.html_url),
                        issue.title
                    );
                }
            }
            _ => {}
        }
    }
    if !section.is_empty() {
        let _ = write!(out, "\n## Conversation ({entries})\n{section}");
    }
}

/// The closing line of a timeline the page cap cut.
fn timeline_cut(out: &mut String, timeline: &Timeline) {
    if let Some(more) = &timeline.more {
        let _ = write!(
            out,
            "\nThe timeline is cut at its first {} events; it continues at {more}\n",
            timeline.events.len()
        );
    }
    if let Some(more) = &timeline.comments_more {
        let _ = write!(
            out,
            "\nInline review comments are cut at their first {}; they continue at {more}\n",
            timeline.comments.len()
        );
    }
}

/// `o/r#n` for a GitHub issue or pull request address.
fn short_ref(html_url: &str) -> String {
    let path = html_url.trim_start_matches("https://github.com/");
    let parts: Vec<&str> = path.split('/').collect();
    match parts.as_slice() {
        [owner, repo, _, number, ..] => format!("{owner}/{repo}#{number}"),
        _ => html_url.to_string(),
    }
}

/// A listing as a table, one row per hit.
pub(super) fn search(search: &Search, result: &SearchResult) -> String {
    let mut out = String::new();
    let what = if search.pulls {
        "Pull requests"
    } else {
        "Issues"
    };
    let title = match &search.repo {
        Some((owner, repo)) => format!("{what} in {owner}/{repo}"),
        None => format!("{what} on GitHub"),
    };
    header(&mut out, &title, &search.page_url(search.page));
    let first = u64::from(search.page - 1) * 100;
    let shown = result.items.len() as u64;
    let range = if shown == 0 {
        "none shown".to_string()
    } else {
        format!("showing {}–{}", first + 1, first + shown)
    };
    let incomplete = if result.incomplete_results {
        " (GitHub says the count is incomplete)"
    } else {
        ""
    };
    let _ = writeln!(
        out,
        "Query: `{}` · {} results{incomplete}, {range}",
        search.query, result.total_count
    );
    let _ = write!(
        out,
        "\n| # | Title | State | Author | Opened | Closed/merged |\n|---|---|---|---|---|---|\n"
    );
    for item in &result.items {
        let number = match &search.repo {
            Some(_) => format!("#{}", item.number),
            None => short_ref(&item.html_url),
        };
        let merged = item
            .pull_request
            .as_ref()
            .and_then(|p| p.merged_at.as_deref());
        let state = match (&item.pull_request, merged) {
            (Some(_), Some(_)) => "merged".to_string(),
            (Some(_), None) if item.draft && item.state == "open" => "draft".to_string(),
            _ => issue_state(item),
        };
        let ended = merged
            .or(item.closed_at.as_deref())
            .map(day)
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "| {number} | {} | {state} | {} | {} | {ended} |",
            cell(&item.title),
            login(&item.user),
            day(&item.created_at)
        );
    }
    if first + shown < result.total_count.min(1000) {
        let _ = write!(out, "\nNext page: {}\n", search.page_url(search.page + 1));
    }
    out
}

/// A repository's releases as a table.
pub(super) fn releases(
    owner: &str,
    repo: &str,
    page: u32,
    releases: &[ReleaseSummary],
    more: bool,
) -> String {
    let mut out = String::new();
    let base = format!("https://github.com/{owner}/{repo}/releases");
    let url = if page > 1 {
        format!("{base}?page={page}")
    } else {
        base.clone()
    };
    header(&mut out, &format!("Releases of {owner}/{repo}"), &url);
    let _ = write!(
        out,
        "\n| Tag | Name | Published | Pre-release |\n|---|---|---|---|\n"
    );
    for release in releases {
        let published = match (&release.published_at, release.draft) {
            (_, true) => "draft".to_string(),
            (Some(at), _) => day(at).to_string(),
            (None, _) => release
                .created_at
                .as_deref()
                .map(day)
                .unwrap_or_default()
                .to_string(),
        };
        let _ = writeln!(
            out,
            "| {} | {} | {published} | {} |",
            cell(&release.tag_name),
            cell(release.name.as_deref().unwrap_or_default()),
            if release.prerelease { "yes" } else { "" }
        );
    }
    let _ = write!(out, "\nNotes for one release: {base}/tag/<tag>\n");
    if more {
        let _ = writeln!(out, "Older releases: {base}?page={}", page + 1);
    }
    out
}

/// One release: its notes and assets.
pub(super) fn release(release: &Release) -> String {
    let mut out = String::new();
    let name = release
        .name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
        .unwrap_or(&release.tag_name);
    header(&mut out, name, &release.html_url);
    let published = match (&release.published_at, &release.created_at) {
        (Some(at), _) => format!("Published {}", day(at)),
        (None, Some(at)) => format!("Created {}", day(at)),
        (None, None) => "Unpublished".to_string(),
    };
    let mut line = format!(
        "Tag: {} · Author: {} · {published} · Target: {}",
        release.tag_name,
        login(&release.author),
        release.target_commitish
    );
    if release.prerelease {
        line.push_str(" · Pre-release");
    }
    if release.draft {
        line.push_str(" · Draft");
    }
    let _ = writeln!(out, "{line}");
    let _ = write!(out, "\n{}\n", verbatim(release.body.as_deref()));
    if !release.assets.is_empty() {
        let _ = write!(out, "\n## Assets ({})\n", release.assets.len());
        for asset in release.assets.iter().take(MAX_ASSETS) {
            let _ = writeln!(
                out,
                "- {} · {} · {} downloads",
                asset.name,
                size(asset.size),
                asset.download_count
            );
        }
        if release.assets.len() > MAX_ASSETS {
            let _ = writeln!(
                out,
                "- … {} more on {}",
                release.assets.len() - MAX_ASSETS,
                release.html_url
            );
        }
    }
    out
}

fn size(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}
