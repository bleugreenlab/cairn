//! A fast-forward push to a branch on origin that the store does not own: the
//! head branch of an upstream pull request opened from the fork.
//!
//! The push names origin only, sends one exact commit to one exact ref, and
//! never overwrites: the new head must descend from the tip the operator
//! accepted (proven locally before anything is sent), and the receive-side
//! update is conditional on origin's ref still holding exactly that tip. The
//! condition is `--force-with-lease=refs/heads/<branch>:<accepted tip>`, the
//! explicit-expect form, which git sends as the update's old value so the
//! server compares and swaps under its own ref lock: a branch deleted, or moved
//! to any other commit (an ancestor of the head included), between the check
//! and the write is refused rather than created or fast-forwarded from the
//! wrong place. The refspec carries no `+`, and no bare `--force` or
//! unqualified lease is ever passed. It runs on whatever credential the
//! checkout's own git configuration supplies for origin, with every prompt
//! disabled.

use std::path::Path;
use std::process::Command;

use cairn_platform::process::{bounded_command_output, NETWORK_TIMEOUT};

/// What a push to a foreign ref did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForeignPush {
    /// git acknowledged updating origin's ref from `expected_old` to the
    /// pushed commit under the lease.
    Pushed,
    /// Nothing was pushed by this call: origin's tip was not `expected_old`
    /// (deleted, moved, or already the pushed commit through someone else's
    /// push). `observed` is what origin held, when known.
    Moved { observed: Option<String> },
}

/// Push `sha` to origin's `refs/heads/<branch>`, as a fast-forward from
/// `expected_old`. Refused before anything is sent when origin's tip is not
/// `expected_old`, or when origin is `refuse_repository` (the upstream
/// repository, which nothing here may ever write to).
pub fn push_fast_forward_to_foreign_ref(
    repo: &Path,
    sha: &str,
    branch: &str,
    expected_old: &str,
    refuse_repository: &str,
) -> Result<ForeignPush, String> {
    let url = origin_url(repo)?;
    push_argv(&url, sha, branch, expected_old)?;
    let origin = origin_repository(repo)?;
    if origin.eq_ignore_ascii_case(refuse_repository) {
        return Err(format!(
            "origin resolves to {origin}, the upstream repository; nothing was pushed"
        ));
    }
    let observed = ls_remote_branch(repo, branch)?;
    if observed.as_deref() != Some(expected_old) {
        return Ok(ForeignPush::Moved { observed });
    }
    conditional_push(repo, &url, sha, branch, expected_old)
}

/// The write itself: refuse unless `sha` descends from `expected_old`, then
/// push with the lease that makes origin's update a compare-and-swap on
/// `expected_old`, and read git's own per-ref result. An update git
/// acknowledges performing is [`ForeignPush::Pushed`], whatever origin shows
/// afterwards; a rejected lease, or origin already holding the commit (an
/// up-to-date no-op, which is someone else's push), is [`ForeignPush::Moved`];
/// a refusal is an error saying nothing was pushed; no result for the ref is
/// an error saying the outcome is uncertain.
fn conditional_push(
    repo: &Path,
    url: &str,
    sha: &str,
    branch: &str,
    expected_old: &str,
) -> Result<ForeignPush, String> {
    let argv = push_argv(url, sha, branch, expected_old)?;
    let ancestry = cairn_platform::env::git()
        .args(["merge-base", "--is-ancestor", expected_old, sha])
        .current_dir(repo)
        .output()
        .map_err(|error| format!("check {sha} descends from {expected_old}: {error}"))?;
    match ancestry.status.code() {
        Some(0) => {}
        Some(1) => {
            return Err(format!(
                "{sha} is not a fast-forward of origin's `{branch}` at {expected_old}; nothing was pushed"
            ))
        }
        _ => {
            return Err(format!(
                "could not check that {sha} descends from {expected_old}: {}; nothing was pushed",
                String::from_utf8_lossy(&ancestry.stderr).trim()
            ))
        }
    }
    let output = bounded_command_output(
        quiet(cairn_platform::env::git().args(&argv).current_dir(repo)),
        NETWORK_TIMEOUT,
        "git push (fast-forward to a foreign ref)",
    )?;
    let listing = String::from_utf8_lossy(&output.stdout);
    let detail = || {
        format!(
            "{}{}",
            listing.trim(),
            String::from_utf8_lossy(&output.stderr).trim()
        )
    };
    match porcelain_flag(&listing, branch) {
        // git acknowledged performing the update under the lease: the write
        // happened. What origin shows afterwards (a third party's next push, an
        // unreachable ls-remote) is for the caller's verification to report;
        // it never undoes the acknowledgement.
        Some(' ' | '+') => Ok(ForeignPush::Pushed),
        // Origin already held the commit when git negotiated: someone else put
        // it there after the check, and this push changed nothing.
        Some('=') => Ok(ForeignPush::Moved {
            observed: Some(sha.to_string()),
        }),
        // Rejected, so nothing was written: the lease no longer held, or the
        // server refused for its own reason.
        Some('!') => match ls_remote_branch(repo, branch) {
            Ok(after) if after.as_deref() != Some(expected_old) => {
                Ok(ForeignPush::Moved { observed: after })
            }
            _ => Err(format!(
                "git push to origin's `{branch}` was refused; nothing was pushed: {}",
                detail()
            )),
        },
        // No result line for the ref: the transport failed somewhere. Whatever
        // origin shows now, the old tip included (a ref can be moved back),
        // does not prove whether this push wrote.
        _ => Err(format!(
            "git push to origin's `{branch}` gave no result for the ref; the outcome is \
             uncertain: {}",
            detail()
        )),
    }
}

/// The status flag `git push --porcelain` printed for `refs/heads/<branch>`:
/// ` ` fast-forward, `+` forced update, `=` up to date, `!` rejected, and so
/// on. A line reads `<flag>\t<from>:<to>\t<summary>`.
fn porcelain_flag(listing: &str, branch: &str) -> Option<char> {
    let to = format!(":refs/heads/{branch}");
    listing.lines().find_map(|line| {
        let mut fields = line.splitn(3, '\t');
        let flag = fields.next()?;
        let refs = fields.next()?;
        let mut chars = flag.chars();
        let first = chars.next()?;
        (chars.next().is_none() && refs.ends_with(&to)).then_some(first)
    })
}

/// The push's argv after `git`: porcelain output, the explicit-expect lease
/// on exactly the pushed ref, origin's URL, and one refspec with no force
/// marker. Every other form is refused here, so nothing upstream of this
/// function can widen it.
///
/// The push names origin's URL, not the `origin` remote: pushing to a remote
/// updates its remote-tracking ref (`refs/remotes/origin/<branch>`), which the
/// next store import would turn into a `<branch>@origin` bookmark for a branch
/// Cairn does not own.
pub fn push_argv(
    url: &str,
    sha: &str,
    branch: &str,
    expected_old: &str,
) -> Result<Vec<String>, String> {
    if url.is_empty() || url.starts_with('-') {
        return Err(format!("`{url}` is not a remote URL"));
    }
    for commit in [sha, expected_old] {
        if !is_commit_id(commit) {
            return Err(format!("`{commit}` is not a full commit id"));
        }
    }
    // A lease expecting the null object would let the push create the branch.
    if expected_old.bytes().all(|byte| byte == b'0') {
        return Err(
            "the expected old tip is the null commit, which would let the push create \
             the branch; nothing was pushed"
                .into(),
        );
    }
    if !plain_branch(branch) {
        return Err(format!("`{branch}` is not a plain branch name"));
    }
    Ok(vec![
        "push".into(),
        "--porcelain".into(),
        format!("--force-with-lease=refs/heads/{branch}:{expected_old}"),
        url.into(),
        format!("{sha}:refs/heads/{branch}"),
    ])
}

/// Origin's tip of `refs/heads/<branch>`, or `None` when origin has no such
/// branch.
pub fn ls_remote_branch(repo: &Path, branch: &str) -> Result<Option<String>, String> {
    if !plain_branch(branch) {
        return Err(format!("`{branch}` is not a plain branch name"));
    }
    let full = format!("refs/heads/{branch}");
    let output = bounded_command_output(
        quiet(
            cairn_platform::env::git()
                .args(["ls-remote", "origin", &full])
                .current_dir(repo),
        ),
        NETWORK_TIMEOUT,
        "git ls-remote origin",
    )?;
    if !output.status.success() {
        return Err(format!(
            "ls-remote could not reach origin: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(exact_ref(&String::from_utf8_lossy(&output.stdout), &full))
}

/// `owner/name` of the GitHub repository the checkout's `origin` remote names,
/// as configured: the URL before any `url.<base>.insteadOf` rewrite, which is
/// the repository name the rest of Cairn resolves origin to.
pub fn origin_repository(repo: &Path) -> Result<String, String> {
    let url = origin_url(repo)?;
    github_full_name(&url).ok_or_else(|| format!("origin's URL `{url}` names no GitHub repository"))
}

/// The checkout's configured `remote.origin.url`.
fn origin_url(repo: &Path) -> Result<String, String> {
    let output = cairn_platform::env::git()
        .args(["config", "--get", "remote.origin.url"])
        .current_dir(repo)
        .output()
        .map_err(|error| format!("read origin's URL: {error}"))?;
    if !output.status.success() {
        return Err("the checkout has no `origin` remote; nothing was pushed".into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// `owner/name` from a GitHub remote URL in any of git's spellings.
pub fn github_full_name(url: &str) -> Option<String> {
    let rest = [
        "https://github.com/",
        "http://github.com/",
        "ssh://git@github.com/",
        "git://github.com/",
        "git@github.com:",
    ]
    .iter()
    .find_map(|prefix| url.strip_prefix(prefix))
    .or_else(|| {
        // `https://<user>@github.com/...`
        let (_, after) = url.strip_prefix("https://")?.split_once("@github.com/")?;
        Some(after)
    })?;
    let rest = rest.trim_end_matches('/');
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    let (owner, name) = rest.split_once('/')?;
    (!owner.is_empty() && !name.is_empty() && !name.contains('/'))
        .then(|| format!("{owner}/{name}"))
}

fn quiet(command: &mut Command) -> &mut Command {
    command
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "true")
}

fn exact_ref(listing: &str, full: &str) -> Option<String> {
    listing.lines().find_map(|line| {
        let (object, name) = line.split_once('\t')?;
        (name.trim() == full).then(|| object.trim().to_string())
    })
}

fn is_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn plain_branch(branch: &str) -> bool {
    !branch.is_empty()
        && !branch.starts_with('-')
        && !branch.starts_with("refs/")
        && !branch.ends_with('/')
        && !branch.ends_with(".lock")
        && !branch.contains([':', ' ', '*', '^', '~', '?', '[', '\\', '+'])
        && !branch.contains("..")
        && !branch.contains("@{")
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHA: &str = "0123456789abcdef0123456789abcdef01234567";
    const OLD: &str = "89abcdef0123456789abcdef0123456789abcdef";

    /// The refspec carries no force marker, and the only force-family argument
    /// is the lease naming exactly the pushed ref and the accepted tip.
    #[test]
    fn the_push_never_forces() {
        const URL: &str = "https://github.com/bleugreen/omlx.git";
        assert!(push_argv("--upload-pack=x", SHA, "perf/x", OLD).is_err());
        let argv = push_argv(URL, SHA, "perf/x", OLD).unwrap();
        let lease = format!("--force-with-lease=refs/heads/perf/x:{OLD}");
        assert_eq!(
            argv,
            [
                "push",
                "--porcelain",
                lease.as_str(),
                URL,
                &format!("{SHA}:refs/heads/perf/x")
            ]
        );
        for arg in &argv {
            assert!(!arg.starts_with('+'), "{arg}");
            assert!(!arg.contains("force") || *arg == lease, "{arg}");
        }
        assert!(!argv.iter().any(|arg| arg == "-f"));
    }

    #[test]
    fn a_ref_that_could_widen_the_push_is_refused() {
        for branch in [
            "+perf/x",
            "perf/x:main",
            "refs/heads/main",
            "--force",
            "a..b",
            "*",
            "",
        ] {
            assert!(
                push_argv("https://github.com/o/r.git", SHA, branch, OLD).is_err(),
                "{branch}"
            );
        }
        let url = "https://github.com/o/r.git";
        assert!(push_argv(url, "HEAD", "perf/x", OLD).is_err());
        assert!(push_argv(url, &SHA.to_uppercase(), "perf/x", OLD).is_err());
        assert!(push_argv(url, SHA, "perf/x", "").is_err());
        // The lease can never mean "create".
        assert!(push_argv(url, SHA, "perf/x", &"0".repeat(40)).is_err());
        assert!(push_argv(url, SHA, "perf/x", &"0".repeat(64)).is_err());
    }

    #[test]
    fn a_github_url_names_its_repository_in_every_spelling() {
        for url in [
            "https://github.com/bleugreen/omlx.git",
            "https://github.com/bleugreen/omlx",
            "git@github.com:bleugreen/omlx.git",
            "ssh://git@github.com/bleugreen/omlx.git",
            "https://token@github.com/bleugreen/omlx.git",
        ] {
            assert_eq!(
                github_full_name(url).as_deref(),
                Some("bleugreen/omlx"),
                "{url}"
            );
        }
        assert_eq!(github_full_name("https://gitlab.com/a/b.git"), None);
    }

    #[test]
    fn ls_remote_reads_only_the_exact_ref() {
        let listing = format!("{SHA}\trefs/heads/perf/x-old\n{SHA}\trefs/heads/perf/x\n");
        assert_eq!(exact_ref(&listing, "refs/heads/perf/x"), Some(SHA.into()));
        assert_eq!(exact_ref(&listing, "refs/heads/perf"), None);
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = cairn_platform::env::git()
            .args(args)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    /// A bare origin with `perf/x`, and a checkout whose `origin` is it. The
    /// remote's URL is a GitHub spelling that `url.<dir>.insteadOf` rewrites
    /// to the bare directory, so `origin_repository` reads a GitHub name while
    /// git talks to the directory.
    fn fixture() -> (tempfile::TempDir, std::path::PathBuf, String) {
        let root = tempfile::tempdir().unwrap();
        let origin = root.path().join("origin.git");
        let checkout = root.path().join("checkout");
        std::fs::create_dir_all(&checkout).unwrap();
        git(
            root.path(),
            &[
                "init",
                "-b",
                "main",
                "--bare",
                "-q",
                origin.to_str().unwrap(),
            ],
        );
        git(&checkout, &["init", "-b", "main", "-q"]);
        git(
            &checkout,
            &[
                "remote",
                "add",
                "origin",
                "https://github.com/bleugreen/omlx.git",
            ],
        );
        git(
            &checkout,
            &[
                "config",
                &format!("url.{}.insteadOf", origin.display()),
                "https://github.com/bleugreen/omlx.git",
            ],
        );
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "one"]);
        let old = git(&checkout, &["rev-parse", "HEAD"]);
        git(
            &checkout,
            &["push", "-q", "origin", &format!("{old}:refs/heads/perf/x")],
        );
        (root, checkout, old)
    }

    #[test]
    fn a_fast_forward_moves_origin_and_a_moved_tip_pushes_nothing() {
        let (_root, checkout, old) = fixture();
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "two"]);
        let new = git(&checkout, &["rev-parse", "HEAD"]);

        let push = |old: &str, upstream: &str| {
            push_fast_forward_to_foreign_ref(&checkout, &new, "perf/x", old, upstream)
        };

        // The upstream repository is never written to.
        let refused = push(&old, "bleugreen/omlx").unwrap_err();
        assert!(refused.contains("upstream"), "{refused}");

        // A tip other than the accepted one: nothing is pushed.
        let stale = "f".repeat(40);
        let moved = ForeignPush::Moved {
            observed: Some(old.clone()),
        };
        assert_eq!(push(&stale, "jundot/omlx").unwrap(), moved);
        let tip = ls_remote_branch(&checkout, "perf/x").unwrap();
        assert_eq!(tip.as_deref(), Some(old.as_str()));

        assert_eq!(push(&old, "jundot/omlx").unwrap(), ForeignPush::Pushed);
        assert_eq!(ls_remote_branch(&checkout, "perf/x").unwrap(), Some(new));
        // The remote-tracking ref the fixture's own push wrote is untouched, so
        // no store import can learn a `perf/x@origin` from this push.
        assert_eq!(
            git(&checkout, &["rev-parse", "refs/remotes/origin/perf/x"]),
            old
        );
    }

    /// A head that does not descend from the accepted tip is refused before
    /// anything is sent, so a commit origin holds is never overwritten.
    #[test]
    fn a_non_descendant_head_is_refused_before_the_push() {
        let (_root, checkout, old) = fixture();
        git(&checkout, &["checkout", "-q", "--orphan", "other"]);
        let message = ["commit", "-q", "--allow-empty", "-m", "unrelated"];
        git(&checkout, &message);
        let unrelated = git(&checkout, &["rev-parse", "HEAD"]);
        let (repo, upstream) = (&checkout, "jundot/omlx");
        let error = push_fast_forward_to_foreign_ref(repo, &unrelated, "perf/x", &old, upstream)
            .unwrap_err();
        assert!(error.contains("not a fast-forward"), "{error}");
        assert_eq!(ls_remote_branch(&checkout, "perf/x").unwrap(), Some(old));
    }

    #[test]
    fn the_porcelain_flag_is_read_for_the_pushed_ref_only() {
        let listing = format!(
            "To https://github.com/o/r.git\n=\t{SHA}:refs/heads/perf/x-old\t[up to date]\n \t{SHA}:refs/heads/perf/x\t{OLD}..{SHA}\nDone\n"
        );
        assert_eq!(porcelain_flag(&listing, "perf/x"), Some(' '));
        assert_eq!(porcelain_flag(&listing, "perf/x-old"), Some('='));
        assert_eq!(porcelain_flag(&listing, "perf"), None);
    }

    /// Origin is moved to the proposed head itself after the tip was checked:
    /// git negotiates an up-to-date no-op, and that is someone else's push,
    /// never reported as this one.
    #[test]
    fn origin_moved_to_the_proposed_head_is_not_our_push() {
        let (_root, checkout, old) = fixture();
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "two"]);
        let new = git(&checkout, &["rev-parse", "HEAD"]);
        // Someone else pushes exactly `new` to the branch.
        git(
            &checkout,
            &["push", "-q", URL, &format!("{new}:refs/heads/perf/x")],
        );
        let result = conditional_push(&checkout, URL, &new, "perf/x", &old).unwrap();
        assert_eq!(
            result,
            ForeignPush::Moved {
                observed: Some(new.clone())
            }
        );
    }

    /// origin's bare repository behind the fixture's rewritten URL.
    fn origin_dir(checkout: &Path) -> std::path::PathBuf {
        checkout.parent().unwrap().join("origin.git")
    }

    const URL: &str = "https://github.com/bleugreen/omlx.git";

    /// The branch is deleted after the tip was checked: the write is refused,
    /// and no branch is created.
    #[test]
    fn a_branch_deleted_after_the_check_is_not_recreated() {
        let (_root, checkout, old) = fixture();
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "two"]);
        let new = git(&checkout, &["rev-parse", "HEAD"]);
        git(
            &origin_dir(&checkout),
            &["update-ref", "-d", "refs/heads/perf/x"],
        );
        let result = conditional_push(&checkout, URL, &new, "perf/x", &old).unwrap();
        assert_eq!(result, ForeignPush::Moved { observed: None });
        assert_eq!(ls_remote_branch(&checkout, "perf/x").unwrap(), None);
    }

    /// The branch moves after the check to a different ancestor of the head:
    /// an ordinary push would fast-forward from there; the lease refuses, and
    /// origin keeps what it holds.
    #[test]
    fn a_branch_moved_to_another_ancestor_is_not_fast_forwarded() {
        let (_root, checkout, first) = fixture();
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "two"]);
        let accepted = git(&checkout, &["rev-parse", "HEAD"]);
        git(
            &checkout,
            &["push", "-q", URL, &format!("{accepted}:refs/heads/perf/x")],
        );
        git(&checkout, &["commit", "-q", "--allow-empty", "-m", "three"]);
        let new = git(&checkout, &["rev-parse", "HEAD"]);
        // Someone resets origin's branch back to `first`, an ancestor of `new`.
        git(
            &origin_dir(&checkout),
            &["update-ref", "refs/heads/perf/x", &first],
        );
        let result = conditional_push(&checkout, URL, &new, "perf/x", &accepted).unwrap();
        assert_eq!(
            result,
            ForeignPush::Moved {
                observed: Some(first.clone())
            }
        );
        assert_eq!(ls_remote_branch(&checkout, "perf/x").unwrap(), Some(first));
    }
}
