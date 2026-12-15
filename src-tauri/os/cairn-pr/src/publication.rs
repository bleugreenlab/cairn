//! What a PR artifact is allowed to claim, and how each claim is established.
//!
//! Every state in this module is the result of a probe against something
//! outside Cairn's own database: origin's refs, GitHub's pull-request list, the
//! branch store's bookmark. The `merge_requests` row records what Cairn
//! *intended* to publish; only these probes establish what the world actually
//! holds.
//!
//! Rendering the row's intention as verified fact is how an artifact came to
//! describe a pull request that had never been opened — "OPEN, MERGEABLE,
//! +2,126,840 −30" over a branch that never reached origin — and how a pull
//! request four commits behind its branch came to read as mergeable. Both
//! numbers were locally computed against a ref nobody else could see.
//!
//! The vocabulary here is deliberately the vocabulary of the work rather than of
//! the machinery: an artifact says "the branch has not reached GitHub yet", never
//! "the bookmark failed to export".

use cairn_core::internal::git::origin_branch_tip;
use cairn_core::internal::services::GitClient;
pub(crate) use cairn_core::merge_requests::snapshot::{
    classify_heads, short_commit, DiscoveredPr, HeadComparison, Publication,
};
use std::path::Path;

/// Ask GitHub whether a pull request exists for this head branch.
///
/// The capability that turns a stranded artifact back into a usable one: a row
/// whose pull-request number was never recorded — because the open failed, or
/// because a person opened the PR outside Cairn — can be re-bound to the real
/// pull request from the branch alone.
pub(crate) fn discover_pull_request_for_head(
    repo_path: &Path,
    branch: &str,
) -> Result<Option<DiscoveredPr>, String> {
    let output = cairn_core::github::cli::OriginRepo::of_checkout(repo_path)?
        .pr_list_for_head(repo_path, branch)
        .output()
        .map_err(|error| format!("failed to run gh pr list: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "gh pr list --head {branch} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    select_discovered_pr(&String::from_utf8_lossy(&output.stdout))
}

/// Pick the pull request to bind from a `gh pr list --json number,url,state`
/// payload.
///
/// An open PR wins over a merged one and a merged one over a closed one: a
/// branch can accumulate several pull requests over its life, and the one the
/// artifact should describe is the live one.
pub(crate) fn select_discovered_pr(stdout: &str) -> Result<Option<DiscoveredPr>, String> {
    let stdout = stdout.trim();
    if stdout.is_empty() {
        return Ok(None);
    }
    let entries: Vec<serde_json::Value> = serde_json::from_str(stdout)
        .map_err(|error| format!("could not parse the pull-request list: {error}"))?;
    let mut discovered: Vec<DiscoveredPr> = entries
        .iter()
        .filter_map(|entry| {
            let number = i32::try_from(entry.get("number")?.as_i64()?).ok()?;
            // A zero or negative number is not a pull request identity; refusing
            // it here is what keeps the `#0` phantom from being re-bound.
            if number <= 0 {
                return None;
            }
            Some(DiscoveredPr {
                number,
                url: entry.get("url")?.as_str()?.to_string(),
                state: entry
                    .get("state")
                    .and_then(|state| state.as_str())
                    .unwrap_or("OPEN")
                    .to_uppercase(),
            })
        })
        .collect();
    discovered.sort_by_key(|pr| match pr.state.as_str() {
        "OPEN" => 0,
        "MERGED" => 1,
        _ => 2,
    });
    Ok(discovered.into_iter().next())
}

/// What one probe of the world established about an unbound change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnboundProbe {
    pub(crate) publication: Publication,
    /// The commit origin holds for the branch, when origin has it. Carried
    /// alongside the state because "the branch is published" and "the published
    /// branch is the one measured here" are different questions, and a diffstat
    /// is honest only when both answer yes.
    pub(crate) origin_tip: Option<String>,
}

/// Establish what the world holds for a change whose row carries no
/// pull-request number.
///
/// `has_remote` is the creation-time fact recorded on the row (`is_local`
/// inverted), not an inference from the missing number: a remote PR also lacks
/// its number during the window between opening it and GitHub answering.
pub(crate) fn probe_unbound_publication(
    git: &dyn GitClient,
    repo_path: &Path,
    source_branch: &str,
    has_remote: bool,
) -> UnboundProbe {
    probe_unbound_publication_with(
        git,
        repo_path,
        source_branch,
        has_remote,
        discover_pull_request_for_head,
    )
}

/// [`probe_unbound_publication`] with the GitHub lookup supplied, so the state
/// machine can be exercised without a `gh` subprocess.
fn probe_unbound_publication_with(
    git: &dyn GitClient,
    repo_path: &Path,
    source_branch: &str,
    has_remote: bool,
    discover: impl Fn(&Path, &str) -> Result<Option<DiscoveredPr>, String>,
) -> UnboundProbe {
    if !has_remote {
        return UnboundProbe {
            publication: Publication::LocalOnly,
            origin_tip: None,
        };
    }
    match origin_branch_tip(git, repo_path, source_branch) {
        Err(reason) => UnboundProbe {
            publication: Publication::Unknown { reason },
            origin_tip: None,
        },
        Ok(None) => UnboundProbe {
            publication: Publication::BranchAbsent,
            origin_tip: None,
        },
        Ok(Some(tip)) => {
            let publication = match discover(repo_path, source_branch) {
                Ok(Some(pr)) => Publication::Bound(pr),
                Ok(None) => Publication::NoPullRequest,
                Err(reason) => Publication::Unknown { reason },
            };
            UnboundProbe {
                publication,
                origin_tip: Some(tip),
            }
        }
    }
}

/// The sentence an agent or a person reads for a change that is not a live pull
/// request.
pub(crate) fn publication_summary(publication: &Publication, source_branch: &str) -> String {
    match publication {
        Publication::LocalOnly => format!(
            "This project has no GitHub remote, so `{source_branch}` is reviewed as a local branch rather than as a pull request."
        ),
        Publication::BranchAbsent => format!(
            "Not published: the branch `{source_branch}` has not reached GitHub yet, so there is no pull request to review."
        ),
        Publication::NoPullRequest => format!(
            "Not published: `{source_branch}` is on GitHub, but no pull request has been opened for it."
        ),
        Publication::Unknown { reason } => format!(
            "Publication unconfirmed: Cairn could not check whether `{source_branch}` has reached GitHub ({reason})."
        ),
        Publication::Bound(pr) => format!("Pull request #{} — {}", pr.number, pr.url),
    }
}

/// Why an unpublished change shows no mergeability verdict and no change counts.
///
/// Both would be computed against a version of the change that nobody else can
/// see, which is exactly how conflict wreckage in a local checkout once rendered
/// as a pull request's diffstat.
pub(crate) const UNVERIFIED_VERDICT_NOTE: &str =
    "No mergeability verdict and no change counts are shown: both would describe a version of this change that only this machine can see.";

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::services::testing::MockGitClient;
    use cairn_core::internal::services::GitOutput;

    fn git_output(success: bool, stdout: &str, stderr: &str) -> GitOutput {
        GitOutput {
            success,
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
        }
    }

    #[test]
    fn probe_reports_local_only_without_a_remote() {
        let mut git = MockGitClient::new();
        git.expect_run().never();
        assert_eq!(
            probe_unbound_publication(&git, Path::new("/repo"), "feature", false).publication,
            Publication::LocalOnly
        );
    }

    #[test]
    fn probe_reports_branch_absent_when_origin_lacks_the_branch() {
        let mut git = MockGitClient::new();
        git.expect_run()
            .returning(|_, _| Ok(git_output(true, "", "")));
        let probe = probe_unbound_publication(&git, Path::new("/repo"), "feature", true);
        assert_eq!(probe.publication, Publication::BranchAbsent);
        assert_eq!(probe.origin_tip, None);
    }

    #[test]
    fn probe_reports_unknown_when_the_remote_cannot_be_reached() {
        let mut git = MockGitClient::new();
        git.expect_run()
            .returning(|_, _| Ok(git_output(false, "", "could not read Username")));
        assert!(matches!(
            probe_unbound_publication(&git, Path::new("/repo"), "feature", true).publication,
            Publication::Unknown { .. }
        ));
    }

    /// The branch is on the remote and GitHub has no pull request for it. This
    /// is the "pushed but never opened" state, and it must be its own answer:
    /// the change is public, but there is nothing to review.
    #[test]
    fn probe_reports_no_pull_request_for_a_published_branch_without_one() {
        let mut git = MockGitClient::new();
        git.expect_run()
            .returning(|_, _| Ok(git_output(true, "abc123\trefs/heads/feature\n", "")));
        let probe =
            probe_unbound_publication_with(&git, Path::new("/repo"), "feature", true, |_, _| {
                Ok(None)
            });
        assert_eq!(probe.publication, Publication::NoPullRequest);
        assert_eq!(probe.origin_tip.as_deref(), Some("abc123"));
    }

    /// The repair: a pull request that exists for this head branch is found and
    /// offered for binding, even though the row never recorded it.
    #[test]
    fn probe_binds_a_pull_request_found_by_head_branch() {
        let mut git = MockGitClient::new();
        git.expect_run()
            .returning(|_, _| Ok(git_output(true, "abc123\trefs/heads/feature\n", "")));
        let probe = probe_unbound_publication_with(
            &git,
            Path::new("/repo"),
            "feature",
            true,
            |_, branch| {
                assert_eq!(branch, "feature");
                Ok(Some(DiscoveredPr {
                    number: 2797,
                    url: "https://github.com/o/r/pull/2797".to_string(),
                    state: "OPEN".to_string(),
                }))
            },
        );
        let Publication::Bound(found) = probe.publication else {
            panic!("a discoverable pull request must be offered for binding");
        };
        assert_eq!(found.number, 2797);
    }

    #[test]
    fn discovery_prefers_the_open_pull_request() {
        let payload = r#"[
            {"number": 2765, "url": "https://github.com/o/r/pull/2765", "state": "CLOSED"},
            {"number": 2797, "url": "https://github.com/o/r/pull/2797", "state": "OPEN"},
            {"number": 2700, "url": "https://github.com/o/r/pull/2700", "state": "MERGED"}
        ]"#;
        let found = select_discovered_pr(payload).unwrap().unwrap();
        assert_eq!(found.number, 2797);
        assert_eq!(found.state, "OPEN");
    }

    #[test]
    fn discovery_falls_back_to_a_merged_pull_request() {
        let payload = r#"[
            {"number": 10, "url": "https://github.com/o/r/pull/10", "state": "CLOSED"},
            {"number": 11, "url": "https://github.com/o/r/pull/11", "state": "MERGED"}
        ]"#;
        assert_eq!(select_discovered_pr(payload).unwrap().unwrap().number, 11);
    }

    #[test]
    fn discovery_finds_nothing_in_an_empty_list() {
        assert_eq!(select_discovered_pr("[]").unwrap(), None);
        assert_eq!(select_discovered_pr("").unwrap(), None);
    }

    /// The repair must never re-create the phantom it exists to clear: a `#0`
    /// entry is not a pull request identity and is refused as a binding target.
    #[test]
    fn discovery_refuses_a_zero_pull_request_number() {
        let payload = r#"[{"number": 0, "url": "https://github.com/o/r/pull/0", "state": "OPEN"}]"#;
        assert_eq!(select_discovered_pr(payload).unwrap(), None);
    }

    /// A comparison that could not run is `Unknown`, never `Equal`.
    #[test]
    fn heads_are_equal_only_when_both_were_read_and_match() {
        let never = |_: &str| panic!("direction is asked only for differing heads");
        assert_eq!(
            classify_heads("", Some("aaaa".to_string()), never),
            HeadComparison::Unknown,
            "an empty PR head from GitHub"
        );
        assert_eq!(
            classify_heads("aaaa", None, never),
            HeadComparison::Unknown,
            "a failed store read"
        );
        assert_eq!(
            classify_heads("aaaa", Some("aaaa".to_string()), never),
            HeadComparison::Equal("aaaa".to_string())
        );
        let HeadComparison::Divergent(divergence) =
            classify_heads("aaaa", Some("bbbb".to_string()), |_| true)
        else {
            panic!("differing heads diverge");
        };
        assert!(divergence.pr_is_behind);
        assert_eq!(divergence.branch_head, "bbbb");
    }
}
