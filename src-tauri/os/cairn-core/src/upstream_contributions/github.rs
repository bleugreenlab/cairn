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
    })
}

/// Read `upstream`'s pull request `number`, giving up at [`READ_DEADLINE`].
pub(crate) async fn read_pr(upstream: &UpstreamRepo, number: i64) -> Result<UpstreamPr, ReadError> {
    let mut command = tokio::process::Command::from(upstream.pr_read(number));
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
    parse(&String::from_utf8_lossy(&output.stdout)).map_err(ReadError::Unreachable)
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
    fn an_unreachable_read_says_nothing_was_filed() {
        let sentence =
            ReadError::Unreachable("no answer in 15s".into()).sentence("jundot/omlx", 5780);
        assert!(sentence.contains("nothing was filed"), "{sentence}");
        assert!(sentence.contains("safe"), "{sentence}");
    }
}
