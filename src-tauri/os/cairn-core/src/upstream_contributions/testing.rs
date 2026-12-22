//! A fork project whose upstream pull request is real on disk, for tests of
//! stewardship from any crate.
//!
//! `upstream` and `origin` are bare repositories in a tempdir. The project's
//! checkout reaches origin through a `url.<dir>.insteadOf` rewrite of a GitHub
//! URL, and the directory's own path ends `github.com/bleugreen/omlx.git`, so
//! every reader of origin's name (the configured URL and `git remote get-url`
//! alike) answers `bleugreen/omlx` while git talks to the directory. GitHub's
//! reads of the PR are served by a double that logs each call and reports the
//! PR's head as origin's branch tip, read live, as GitHub reports a fork PR.

use std::path::{Path, PathBuf};

use cairn_vcs::jj::testing::{git, git_stdout, init_project, jj_bin};

use crate::orchestrator::Orchestrator;

pub const ORIGIN: &str = "bleugreen/omlx";
pub const HEAD_REF: &str = "perf/x";
pub const PR: i64 = 5780;

/// A project following an upstream whose PR's head lives on origin.
pub struct Fork {
    pub root: tempfile::TempDir,
    pub checkout: PathBuf,
    pub origin: PathBuf,
    pub upstream_git: PathBuf,
    /// `owner/name` of the upstream repository, unique to the fork so its
    /// GitHub double is its own.
    pub upstream: String,
    pub gh_log: PathBuf,
    pub jj: cairn_core_base::jj::JjEnv,
    pub store: PathBuf,
    /// The PR's head as opened: work on the fork that its default branch
    /// lacks.
    pub tip: String,
}

/// Make project `project_id` a fork following a fresh upstream with PR
/// [`PR`] open from origin's [`HEAD_REF`], with its store, upstream tracking
/// and the `upstream_contribution` consumer in place. `None` when jj is not
/// resolvable here.
pub async fn fork(orch: &Orchestrator, project_id: &str) -> Option<Fork> {
    fork_with_config(orch, project_id, None).await
}

pub async fn fork_with_config(
    orch: &Orchestrator,
    project_id: &str,
    config: Option<&str>,
) -> Option<Fork> {
    let bin = jj_bin()?;
    crate::operator_requests::upstream_contribution::install(orch).unwrap();
    let root = tempfile::tempdir().unwrap();
    let upstream = format!(
        "fixture-{}/omlx",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let origin = root.path().join("github.com/bleugreen/omlx.git");
    let upstream_git = root.path().join("upstream.git");
    let checkout = root.path().join("omlx");
    bare(&origin);
    bare(&upstream_git);
    std::fs::create_dir_all(&checkout).unwrap();
    init_project(&checkout);
    let github = format!("https://github.com/{ORIGIN}.git");
    git(&checkout, &["remote", "add", "origin", &github]);
    let rewrite = format!("url.{}.insteadOf", origin.display());
    git(&checkout, &["config", &rewrite, &github]);
    let upstream_url = upstream_git.to_string_lossy().to_string();
    git(&checkout, &["remote", "add", "upstream", &upstream_url]);
    git(&checkout, &["push", "-q", "upstream", "main"]);
    if let Some(config) = config {
        std::fs::create_dir_all(checkout.join(".cairn")).unwrap();
        std::fs::write(checkout.join(".cairn/config.yaml"), config).unwrap();
        git(&checkout, &["add", "-A"]);
        git(&checkout, &["commit", "-q", "-m", "project config"]);
    }
    git(&checkout, &["push", "-q", "origin", "main"]);
    git(&checkout, &["checkout", "-q", "-b", HEAD_REF]);
    std::fs::write(checkout.join("prefill.rs"), "pub fn prefill() {}\n").unwrap();
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-q", "-m", "prefill"]);
    let tip = git_stdout(&checkout, &["rev-parse", "HEAD"]);
    git(&checkout, &["push", "-q", "origin", HEAD_REF]);
    // The fork branch exists only on origin, so the store has never seen the
    // tip and the mint must import it from the adopt act's observation.
    git(&checkout, &["checkout", "-q", "main"]);
    git(&checkout, &["branch", "-D", HEAD_REF]);
    let tracking = format!("refs/remotes/origin/{HEAD_REF}");
    git(&checkout, &["update-ref", "-d", &tracking]);
    let gh_log = serve_pr_reads(root.path(), &upstream, &origin);
    orch.db
        .local
        .execute(
            "UPDATE projects SET repo_path=?1, default_branch='main', upstream_full_name=?2,
                    upstream_default_branch='main', upstream_tracking=1
              WHERE id=?3",
            (
                checkout.to_string_lossy().to_string(),
                upstream.clone(),
                project_id.to_string(),
            ),
        )
        .await
        .unwrap();
    let jj = cairn_core_base::jj::environment(&bin, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &checkout);
    // The store, and what upstream tracking imports into it: `main@upstream`,
    // untracked. Store work runs off the runtime's thread, as preparation's
    // does.
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cairn_core_base::jj::ensure_project_store(&jj, &store, &checkout).unwrap();
                cairn_core_base::jj::import_remote_bookmark(&jj, &store, "upstream", "main")
                    .unwrap();
            })
            .join()
            .unwrap()
    });
    Some(Fork {
        root,
        checkout,
        origin,
        upstream_git,
        upstream,
        gh_log,
        jj,
        store,
        tip,
    })
}

pub fn bare(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    git(path, &["init", "-q", "--bare", "-b", "main"]);
}

/// Register GitHub's read of the PR for `upstream`: a program run in place of
/// `gh` that logs its arguments and answers the PR open on `upstream` into
/// `main`, its head on origin at origin's current tip. Returns the log.
fn serve_pr_reads(root: &Path, upstream: &str, origin: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let log = root.join("gh.log");
    let pr = serde_json::json!({
        "number": PR,
        "title": "Prefill",
        "html_url": format!("https://github.com/{upstream}/pull/{PR}"),
        "state": "open",
        "draft": false,
        "merged": false,
        "merge_commit_sha": null,
        "base": {"ref": "main", "sha": "0".repeat(40), "repo": {"full_name": upstream}},
        "head": {"ref": HEAD_REF, "sha": "HEAD_SHA", "repo": {"full_name": ORIGIN}},
    })
    .to_string()
    .replace("HEAD_SHA", "$head");
    let script = root.join("gh-double");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{log}'\n\
             head=$(git --git-dir='{origin}' rev-parse refs/heads/{HEAD_REF})\n\
             cat <<EOF\n{pr}\nEOF\n",
            log = log.display(),
            origin = origin.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    crate::github::cli::testing::serve_pr_reads(upstream, script);
    log
}
