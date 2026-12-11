//! Read-only facts used to suggest, never authorize, repository configuration.
//!
//! One module answers what a repository is, for a selected folder and for a
//! typed repository URL alike: whether it is a GitHub fork, of what, and
//! whether the operator can push to it. Every unknown answer stays unknown,
//! and unknown always behaves as "not a fork".
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use tokio::time::Instant;

use super::subprocess::{self, GhError};
use crate::models::ProjectUpstream;

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoInspection {
    pub is_git_repo: bool,
    pub has_cairn_dir: bool,
    pub has_tracked_cairn_dir: bool,
    pub is_fork: Option<bool>,
    pub has_write_permission: Option<bool>,
    /// `owner/repo` of the checkout's GitHub origin.
    pub github_repository: Option<String>,
    pub default_branch: Option<String>,
    /// `owner/repo` the origin was forked from, whenever it is a known fork.
    pub fork_parent: Option<String>,
    /// The repository the origin was forked from, set only when it is a fork
    /// whose parent and parent default branch are both known.
    pub upstream: Option<ProjectUpstream>,
    /// How the checkout's own `upstream` remote relates to the fork's parent.
    pub upstream_remote: Option<UpstreamRemote>,
}

/// The state of a checkout's `upstream` remote against a fork's parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UpstreamRemote {
    Absent,
    Matches,
    Conflicts,
}

/// The bound on every local Git call, and on the whole of a folder's GitHub
/// lookup: adding a folder waits on it, so it is one deadline, not one per call.
const DEADLINE: Duration = Duration::from_secs(3);
/// Allowance for a production lookup to kill and reap its own child at the
/// deadline before the outer guard drops it.
const GRACE: Duration = Duration::from_millis(250);
/// The bound on a typed URL's lookups, which run while the form is filled in.
const URL_DEADLINE: Duration = Duration::from_secs(8);

async fn output(command: Command) -> Option<Vec<u8>> {
    subprocess::output_within(command, DEADLINE).await
}

async fn git(root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let mut command = cairn_platform::env::git();
    command
        .args(["--no-optional-locks"])
        .args(args)
        .current_dir(root)
        // Discovery must start from the selected folder, never an inherited repository.
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_TERMINAL_PROMPT", "0");
    output(command).await
}

/// Administration entries whose sharing would make another repository's HEAD,
/// refs, objects or origin answer for this one.
const ADMIN_ENTRIES: [&str; 7] = [
    "HEAD",
    "config",
    "refs",
    "objects",
    "packed-refs",
    "reftable",
    "commondir",
];

fn canonical_against(base: &Path, raw: &str) -> Option<PathBuf> {
    let raw = raw.trim_end_matches(['\r', '\n']);
    if raw.is_empty() {
        return None;
    }
    std::fs::canonicalize(base.join(raw)).ok()
}

fn admin_is_self_contained(dir: &Path) -> bool {
    ADMIN_ENTRIES.iter().all(|entry| {
        let path = dir.join(entry);
        match std::fs::symlink_metadata(&path) {
            Err(_) => true,
            Ok(meta) if !meta.file_type().is_symlink() => true,
            Ok(_) => std::fs::canonicalize(&path).is_ok_and(|target| target.starts_with(dir)),
        }
    })
}

/// Location facts Git reports for the selected folder, canonicalized.
struct GitLocation {
    top: PathBuf,
    git_dir: PathBuf,
    common_dir: PathBuf,
}

/// Whether the selected folder owns the Git administration state that HEAD and
/// origin queries will read. `--show-toplevel` alone is not proof: Git derives it
/// from the marker's location, so a symlinked `.git` or a forged gitfile naming
/// another repository's git dir reports the selected folder as its top level.
///
/// Accepted relationships are the ones Git itself creates: an own `.git`
/// directory, a linked worktree whose admin dir lives under the common dir's
/// `worktrees/` and links back to this folder's `.git`, and a submodule whose git
/// dir's `core.worktree` names this folder. Anything else fails closed.
fn owns_git_admin(root: &Path, location: &GitLocation, core_worktree: Option<&str>) -> bool {
    let marker = root.join(".git");
    let Ok(meta) = std::fs::symlink_metadata(&marker) else {
        return false;
    };
    let GitLocation {
        top,
        git_dir,
        common_dir,
    } = location;
    if top != root || !admin_is_self_contained(git_dir) || !admin_is_self_contained(common_dir) {
        return false;
    }
    if meta.is_dir() {
        return std::fs::canonicalize(&marker).is_ok_and(|own| &own == git_dir)
            && git_dir == common_dir;
    }
    if !meta.is_file() {
        return false;
    }
    if git_dir != common_dir {
        let Ok(canonical_marker) = std::fs::canonicalize(&marker) else {
            return false;
        };
        return git_dir.parent() == Some(common_dir.join("worktrees").as_path())
            && std::fs::read_to_string(git_dir.join("gitdir"))
                .ok()
                .and_then(|back| canonical_against(git_dir, &back))
                .is_some_and(|back| back == canonical_marker);
    }
    core_worktree
        .and_then(|worktree| canonical_against(git_dir, worktree))
        .is_some_and(|worktree| worktree == root)
}

/// Accept only an explicit GitHub identity, never a shell fragment or gh shorthand.
fn github_identity(origin: &str) -> Option<String> {
    let origin = origin.trim();
    let path = if let Some(path) = origin.strip_prefix("git@github.com:") {
        path.to_owned()
    } else {
        let url = url::Url::parse(origin).ok()?;
        if !matches!(url.scheme(), "https" | "ssh")
            || url.host_str()? != "github.com"
            || url.port().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.password().is_some()
            || (url.scheme() == "https" && !url.username().is_empty())
            || (url.scheme() == "ssh" && url.username() != "git")
        {
            return None;
        }
        url.path().strip_prefix('/')?.to_owned()
    };
    let path = path.strip_suffix(".git").unwrap_or(&path);
    let (owner, repo) = path.split_once('/')?;
    if owner.is_empty()
        || owner.starts_with('-')
        || repo.is_empty()
        || matches!(repo, "." | "..")
        || !owner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || !repo
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return None;
    }
    Some(format!("github.com/{owner}/{repo}"))
}

/// `owner/repo` of a validated `github.com/owner/repo` identity.
fn full_name(identity: &str) -> Option<String> {
    identity.strip_prefix("github.com/").map(str::to_owned)
}

/// `owner/repo` from a name GitHub returned, under the same grammar as an origin.
fn valid_full_name(owner: &str, repo: &str) -> Option<String> {
    github_identity(&format!("https://github.com/{owner}/{repo}"))
        .and_then(|identity| full_name(&identity))
        .filter(|name| name == &format!("{owner}/{repo}"))
}

/// `owner/repo` for a repository the operator typed: a bare `owner/repo`, or
/// any origin form [`github_identity`] accepts, with one trailing slash.
pub fn repository_full_name(input: &str) -> Option<String> {
    let input = input.trim();
    let input = input.strip_suffix('/').unwrap_or(input);
    let identity = if !input.contains(':') && input.matches('/').count() == 1 {
        github_identity(&format!("https://github.com/{input}"))
    } else {
        github_identity(input)
    }?;
    full_name(&identity)
}

/// A branch name GitHub reported, accepted only if Git could name it.
pub(crate) fn valid_branch(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.starts_with(['-', '/', '.'])
        && !name.ends_with(['/', '.'])
        && !name.ends_with(".lock")
        && !name.contains("..")
        && !name.contains("//")
        && !name.contains("@{")
        && !name
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || "~^:?*[\\".contains(c))
}

/// One read-only question asked of the host `gh` under the operator's login.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GhRequest {
    /// `gh repo view github.com/<owner/repo> --json owner,isFork,parent,viewerPermission,defaultBranchRef`
    Repository(String),
    /// `gh api --hostname github.com user --jq .login`
    ViewerLogin,
    /// `gh api --hostname github.com repos/<owner/repo>/contents/.cairn`
    CairnContents(String),
}

impl GhRequest {
    pub(crate) fn args(&self) -> Vec<String> {
        match self {
            GhRequest::Repository(name) => vec![
                "repo".into(),
                "view".into(),
                format!("github.com/{name}"),
                "--json".into(),
                "owner,isFork,parent,viewerPermission,defaultBranchRef".into(),
            ],
            // `gh api` targets its configured default host unless told otherwise.
            GhRequest::ViewerLogin => vec![
                "api".into(),
                "--hostname".into(),
                "github.com".into(),
                "user".into(),
                "--jq".into(),
                ".login".into(),
            ],
            GhRequest::CairnContents(name) => vec![
                "api".into(),
                "--hostname".into(),
                "github.com".into(),
                format!("repos/{name}/contents/.cairn"),
            ],
        }
    }
}

/// Answer `request` with the host `gh`, killed and reaped at `deadline`.
pub async fn gh_lookup(request: GhRequest, deadline: Instant) -> Result<Vec<u8>, GhError> {
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(stubbed) = github_stub::answer(&request) {
        return match stubbed {
            Some(answer) => answer,
            None => std::future::pending().await,
        };
    }
    let budget = deadline.saturating_duration_since(Instant::now());
    if budget.is_zero() {
        return Err(GhError::TimedOut);
    }
    subprocess::classify_gh(subprocess::run_within(subprocess::gh(request.args()), budget).await)
}

/// Canned `gh` answers for tests in other crates, which create projects
/// through the production path and must never reach live GitHub. Requests are
/// keyed by repository, so tests that use distinct fixture owners never see
/// each other's answers.
#[cfg(any(test, feature = "test-utils"))]
pub mod github_stub {
    use super::{GhError, GhRequest};
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    type Answer = Option<Result<Vec<u8>, GhError>>;
    static STUBS: LazyLock<Mutex<HashMap<GhRequest, (Answer, usize)>>> =
        LazyLock::new(Default::default);

    /// Answer `request` with `answer` from now on; `None` never answers.
    pub fn stub(request: GhRequest, answer: Answer) {
        STUBS.lock().unwrap().insert(request, (answer, 0));
    }

    /// How many times a stubbed `request` has been asked.
    pub fn calls(request: &GhRequest) -> usize {
        STUBS
            .lock()
            .unwrap()
            .get(request)
            .map_or(0, |(_, calls)| *calls)
    }

    pub(super) fn answer(request: &GhRequest) -> Option<Answer> {
        let mut stubs = STUBS.lock().unwrap();
        let (answer, calls) = stubs.get_mut(request)?;
        *calls += 1;
        Some(answer.clone())
    }
}

#[derive(serde::Deserialize)]
struct Login {
    login: String,
}

#[derive(serde::Deserialize)]
struct ParentRef {
    name: String,
    owner: Login,
}

#[derive(serde::Deserialize)]
struct BranchRef {
    name: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct GithubMetadata {
    is_fork: bool,
    viewer_permission: String,
    #[serde(default)]
    parent: Option<ParentRef>,
    #[serde(default)]
    default_branch_ref: Option<BranchRef>,
}

/// What one repository view established, every identity validated.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct RepositoryFacts {
    pub(crate) is_fork: Option<bool>,
    pub(crate) has_write_permission: Option<bool>,
    pub(crate) default_branch: Option<String>,
    /// `owner/repo` of the parent, set exactly when `is_fork` is `Some(true)`.
    pub(crate) parent: Option<String>,
}

pub(crate) fn repository_facts(bytes: &[u8]) -> RepositoryFacts {
    let Ok(metadata) = serde_json::from_slice::<GithubMetadata>(bytes) else {
        return RepositoryFacts::default();
    };
    let parent = metadata
        .parent
        .and_then(|parent| valid_full_name(&parent.owner.login, &parent.name));
    RepositoryFacts {
        // A fork whose parent cannot be named is unknown, never a fork.
        is_fork: match (metadata.is_fork, &parent) {
            (false, _) => Some(false),
            (true, Some(_)) => Some(true),
            (true, None) => None,
        },
        has_write_permission: match metadata.viewer_permission.as_str() {
            // GitHub's Maintain role can push; Triage and Read cannot.
            "ADMIN" | "MAINTAIN" | "WRITE" => Some(true),
            "READ" | "TRIAGE" => Some(false),
            _ => None,
        },
        default_branch: metadata
            .default_branch_ref
            .map(|branch| branch.name)
            .filter(|name| valid_branch(name)),
        parent: parent.filter(|_| metadata.is_fork),
    }
}

fn apply_metadata(facts: &mut RepoInspection, bytes: Option<Vec<u8>>) -> Option<String> {
    let repository = repository_facts(&bytes?);
    facts.is_fork = repository.is_fork;
    facts.has_write_permission = repository.has_write_permission;
    facts.default_branch = repository.default_branch;
    repository.parent
}

/// How the checkout's `upstream` remote relates to `parent` (`owner/repo`).
async fn upstream_remote(root: &Path, parent: &str) -> UpstreamRemote {
    match git(root, &["config", "--get", "remote.upstream.url"]).await {
        None => UpstreamRemote::Absent,
        Some(url) if remote_names(&url, parent) => UpstreamRemote::Matches,
        Some(_) => UpstreamRemote::Conflicts,
    }
}

/// Whether a remote URL names `full_name` on GitHub (names are case-insensitive).
pub(crate) fn remote_names(url: &[u8], full_name: &str) -> bool {
    std::str::from_utf8(url)
        .ok()
        .and_then(github_identity)
        .and_then(|identity| self::full_name(&identity))
        .is_some_and(|name| name.eq_ignore_ascii_case(full_name))
}

pub async fn inspect(path: PathBuf) -> RepoInspection {
    let deadline = Instant::now() + DEADLINE;
    inspect_with_lookup(path, move |request| gh_lookup(request, deadline)).await
}

/// The upstream a project created from `path` records: the parent of a fork
/// whose ownership, origin, parent and parent default branch are all proven,
/// and whose own `upstream` remote does not name something else. Every
/// unknown, failed or late answer is `None`, exactly as for a non-fork.
pub async fn resolve_upstream(path: PathBuf) -> Option<ProjectUpstream> {
    upstream_of(inspect(path).await)
}

/// [`resolve_upstream`] with an injected lookup, for tests.
#[cfg(any(test, feature = "test-utils"))]
pub async fn resolve_upstream_with<L, Fut>(path: PathBuf, lookup: L) -> Option<ProjectUpstream>
where
    L: Fn(GhRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, GhError>>,
{
    upstream_of(inspect_with_lookup(path, lookup).await)
}

fn upstream_of(facts: RepoInspection) -> Option<ProjectUpstream> {
    if facts.is_fork != Some(true) || facts.upstream_remote == Some(UpstreamRemote::Conflicts) {
        return None;
    }
    facts.upstream
}

/// The GitHub half of a folder's inspection; runs under one overall deadline.
async fn github_facts<L, Fut>(facts: &mut RepoInspection, root: &Path, name: &str, lookup: &L)
where
    L: Fn(GhRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, GhError>>,
{
    let viewed = lookup(GhRequest::Repository(name.to_owned())).await.ok();
    let Some(parent) = apply_metadata(facts, viewed) else {
        return;
    };
    facts.fork_parent = Some(parent.clone());
    facts.upstream_remote = Some(upstream_remote(root, &parent).await);
    let Ok(bytes) = lookup(GhRequest::Repository(parent.clone())).await else {
        return;
    };
    if let Some(default_branch) = repository_facts(&bytes).default_branch {
        facts.upstream = Some(ProjectUpstream {
            full_name: parent,
            default_branch,
        });
    }
}

async fn inspect_with_lookup<L, Fut>(path: PathBuf, lookup: L) -> RepoInspection
where
    L: Fn(GhRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, GhError>>,
{
    let started = Instant::now();
    let fs_path = path.clone();
    let (root, has_git, has_cairn) = tokio::task::spawn_blocking(move || {
        (
            std::fs::canonicalize(&fs_path).ok(),
            fs_path.join(".git").exists(),
            std::fs::symlink_metadata(crate::config::project_source::library_dir(&fs_path)).is_ok(),
        )
    })
    .await
    .unwrap_or_default();
    let mut facts = RepoInspection {
        // Match creation's predicate even when Git cannot inspect the checkout.
        is_git_repo: has_git,
        has_cairn_dir: has_cairn,
        ..Default::default()
    };
    if !has_git {
        return facts;
    }
    let Some(root) = root else { return facts };
    // Every eligibility fact stays unset unless ownership is proven first.
    if !owned(&root).await {
        return facts;
    }
    // HEAD, not the index: staged, ignored, untracked and unborn config never defaults on.
    let Some(tree) = git(&root, &["ls-tree", "-d", "HEAD", "--", ".cairn"]).await else {
        return facts;
    };
    facts.has_tracked_cairn_dir =
        tree.starts_with(b"040000 tree ") && tree.ends_with(b"\t.cairn\n");
    let Some(origin) = git(&root, &["config", "--get", "remote.origin.url"]).await else {
        return facts;
    };
    let Some(name) = std::str::from_utf8(&origin)
        .ok()
        .and_then(github_identity)
        .and_then(|identity| full_name(&identity))
    else {
        return facts;
    };
    facts.github_repository = Some(name.clone());
    // A late answer is dropped; whatever was established before it stands.
    let _ = tokio::time::timeout_at(
        started + DEADLINE + GRACE,
        github_facts(&mut facts, &root, &name, &lookup),
    )
    .await;
    facts
}

/// Why a typed repository could not be inspected.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "detail")]
pub enum UrlProblem {
    /// Not a GitHub repository URL or `owner/repo`.
    InvalidUrl,
    Unavailable,
    SignedOut,
    TimedOut,
    NotFound,
    Failed(String),
}

impl From<GhError> for UrlProblem {
    fn from(error: GhError) -> Self {
        match error {
            GhError::Unavailable => UrlProblem::Unavailable,
            GhError::SignedOut => UrlProblem::SignedOut,
            GhError::TimedOut => UrlProblem::TimedOut,
            GhError::NotFound => UrlProblem::NotFound,
            GhError::Failed(detail) => UrlProblem::Failed(detail),
        }
    }
}

/// What adding a project from a typed repository URL would do, read-only.
#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UrlInspection {
    /// `owner/repo`, once the input parses.
    pub full_name: Option<String>,
    pub is_fork: Option<bool>,
    /// `owner/repo` of the parent when `is_fork` is true.
    pub parent: Option<String>,
    pub default_branch: Option<String>,
    pub has_write_permission: Option<bool>,
    /// Whether the default branch tracks a `.cairn/` directory.
    pub has_tracked_cairn_dir: Option<bool>,
    /// The account a fork would be created under, looked up only when the
    /// operator cannot push.
    pub viewer_login: Option<String>,
    /// Why the facts above are missing, when the repository view failed.
    pub problem: Option<UrlProblem>,
}

pub async fn inspect_url(input: &str) -> UrlInspection {
    let deadline = Instant::now() + URL_DEADLINE;
    inspect_url_with_lookup(input, move |request| gh_lookup(request, deadline)).await
}

async fn inspect_url_with_lookup<L, Fut>(input: &str, lookup: L) -> UrlInspection
where
    L: Fn(GhRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, GhError>>,
{
    let started = Instant::now();
    let Some(name) = repository_full_name(input) else {
        return UrlInspection {
            problem: Some(UrlProblem::InvalidUrl),
            ..Default::default()
        };
    };
    let mut facts = UrlInspection {
        full_name: Some(name.clone()),
        ..Default::default()
    };
    let answered = tokio::time::timeout_at(started + URL_DEADLINE + GRACE, async {
        let repository = match lookup(GhRequest::Repository(name.clone())).await {
            Ok(bytes) => repository_facts(&bytes),
            Err(error) => {
                facts.problem = Some(error.into());
                return;
            }
        };
        facts.is_fork = repository.is_fork;
        facts.parent = repository.parent;
        facts.default_branch = repository.default_branch;
        facts.has_write_permission = repository.has_write_permission;
        let needs_login = repository.has_write_permission != Some(true);
        let (contents, login) =
            tokio::join!(lookup(GhRequest::CairnContents(name.clone())), async {
                if needs_login {
                    Some(lookup(GhRequest::ViewerLogin).await)
                } else {
                    None
                }
            });
        facts.has_tracked_cairn_dir = match contents {
            // The contents API lists a directory as an array, a file as an object.
            Ok(bytes) => serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .map(|value| value.is_array()),
            Err(GhError::NotFound) => Some(false),
            Err(_) => None,
        };
        facts.viewer_login = login
            .and_then(Result::ok)
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .map(|login| login.trim().to_owned())
            .filter(|login| valid_full_name(login, "repo").is_some());
    })
    .await;
    if answered.is_err() && facts.is_fork.is_none() && facts.problem.is_none() {
        facts.problem = Some(UrlProblem::TimedOut);
    }
    facts
}

async fn owned(root: &Path) -> bool {
    let Some(located) = git(
        root,
        &[
            "rev-parse",
            "--show-toplevel",
            "--absolute-git-dir",
            "--git-common-dir",
        ],
    )
    .await
    else {
        return false;
    };
    let Ok(located) = String::from_utf8(located) else {
        return false;
    };
    let lines: Vec<String> = located.lines().map(str::to_owned).collect();
    let [top, git_dir, common_dir] = lines.as_slice() else {
        return false;
    };
    let (root_owned, top, git_dir, common_dir) = (
        root.to_owned(),
        top.clone(),
        git_dir.clone(),
        common_dir.clone(),
    );
    let Some(location) = tokio::task::spawn_blocking(move || {
        Some(GitLocation {
            top: canonical_against(&root_owned, &top)?,
            git_dir: canonical_against(&root_owned, &git_dir)?,
            // Older Git prints the common dir relative to the working directory.
            common_dir: canonical_against(&root_owned, &common_dir)?,
        })
    })
    .await
    .ok()
    .flatten() else {
        return false;
    };
    // Only a submodule-shaped gitfile (own git dir, no common dir) needs the back-link.
    let core_worktree = if location.git_dir == location.common_dir {
        let config = location.git_dir.join("config");
        let config = config.to_string_lossy();
        git(
            &std::env::temp_dir(),
            &["config", "--file", &config, "--get", "core.worktree"],
        )
        .await
        .and_then(|bytes| String::from_utf8(bytes).ok())
    } else {
        None
    };
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || owns_git_admin(&root, &location, core_worktree.as_deref()))
        .await
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git_fixture(root: &Path, args: &[&str]) -> Vec<u8> {
        let result = Command::new("git")
            .args([
                "--no-optional-locks",
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.invalid",
            ])
            .args(args)
            .current_dir(root)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        result.stdout
    }

    fn eligible(facts: &RepoInspection) -> bool {
        facts.has_tracked_cairn_dir
            && facts.is_fork == Some(false)
            && facts.has_write_permission == Some(true)
    }

    #[test]
    fn github_identity_is_explicit_and_closed() {
        for origin in [
            "git@github.com:owner/repo.git",
            "https://github.com/owner/repo",
            "ssh://git@github.com/owner/repo.git",
        ] {
            assert_eq!(
                github_identity(origin).as_deref(),
                Some("github.com/owner/repo")
            );
        }
        for origin in [
            "",
            "owner/repo",
            "https://gitlab.com/owner/repo",
            "https://github.com.evil/owner/repo",
            "https://github.com/owner/repo?x=1",
            "git@github.com:owner/repo/extra",
            "git@github.com:-owner/--exec=evil",
            "https://user@github.com/owner/repo",
            "file:///owner/repo",
            "https://github.com/owner/%72epo",
        ] {
            assert!(github_identity(origin).is_none(), "{origin}");
        }
    }

    #[test]
    fn metadata_defaults_need_each_positive_fact() {
        for tracked in [false, true] {
            for (response, expected_fork, expected_write) in [
                (
                    Some(r#"{"isFork":false,"viewerPermission":"WRITE"}"#),
                    Some(false),
                    Some(true),
                ),
                (
                    Some(r#"{"isFork":false,"viewerPermission":"ADMIN"}"#),
                    Some(false),
                    Some(true),
                ),
                (
                    Some(
                        r#"{"isFork":true,"viewerPermission":"WRITE","parent":{"name":"repo","owner":{"login":"up"}}}"#,
                    ),
                    Some(true),
                    Some(true),
                ),
                // A fork whose parent cannot be named is unknown, never a fork.
                (
                    Some(r#"{"isFork":true,"viewerPermission":"WRITE"}"#),
                    None,
                    Some(true),
                ),
                (
                    Some(
                        r#"{"isFork":true,"viewerPermission":"WRITE","parent":{"name":"--exec=x","owner":{"login":"up"}}}"#,
                    ),
                    None,
                    Some(true),
                ),
                (
                    Some(r#"{"isFork":false,"viewerPermission":"READ"}"#),
                    Some(false),
                    Some(false),
                ),
                (
                    Some(r#"{"isFork":false,"viewerPermission":"MAINTAIN"}"#),
                    Some(false),
                    Some(true),
                ),
                (
                    Some(r#"{"isFork":false,"viewerPermission":"TRIAGE"}"#),
                    Some(false),
                    Some(false),
                ),
                (
                    Some(r#"{"isFork":false,"viewerPermission":"FUTURE"}"#),
                    Some(false),
                    None,
                ),
                (Some(r#"{"isFork":false}"#), None, None),
                (Some("not json"), None, None),
                (None, None, None),
            ] {
                let mut facts = RepoInspection {
                    has_tracked_cairn_dir: tracked,
                    ..Default::default()
                };
                apply_metadata(&mut facts, response.map(|s| s.as_bytes().to_vec()));
                assert_eq!(facts.is_fork, expected_fork);
                assert_eq!(facts.has_write_permission, expected_write);
                assert_eq!(
                    eligible(&facts),
                    tracked && expected_fork == Some(false) && expected_write == Some(true)
                );
            }
        }
    }

    #[tokio::test]
    async fn inspection_uses_head_and_selected_boundary_without_mutation() {
        let temp = tempfile::tempdir().unwrap();
        let unreadable_git = temp.path().join("invalid-git");
        std::fs::create_dir_all(unreadable_git.join(".git")).unwrap();
        let facts = inspect_with_lookup(unreadable_git, |_| async {
            panic!("failed local inspection must not consult GitHub")
        })
        .await;
        assert!(facts.is_git_repo);
        assert!(!facts.has_tracked_cairn_dir && !eligible(&facts));

        let root = temp.path().join("repo");
        std::fs::create_dir(&root).unwrap();
        git_fixture(&root, &["init", "-b", "main"]);
        git_fixture(
            &root,
            &[
                "config",
                "remote.origin.url",
                "git@github.com:owner/repo.git",
            ],
        );
        std::fs::create_dir(root.join(".cairn")).unwrap();
        std::fs::write(root.join(".cairn/config.yaml"), "# local\n").unwrap();
        let unborn = inspect_with_lookup(root.clone(), |_| async {
            panic!("unborn HEAD cannot establish eligibility")
        })
        .await;
        assert!(unborn.is_git_repo && unborn.has_cairn_dir);
        assert!(!unborn.has_tracked_cairn_dir && !eligible(&unborn));
        git_fixture(&root, &["commit", "--allow-empty", "-m", "initial"]);
        for state in ["untracked", "ignored", "staged", "tracked"] {
            match state {
                "ignored" => std::fs::write(root.join(".git/info/exclude"), ".cairn/\n").unwrap(),
                "staged" => {
                    git_fixture(&root, &["add", "-f", ".cairn/config.yaml"]);
                }
                "tracked" => {
                    git_fixture(&root, &["commit", "-m", "configuration"]);
                }
                _ => {}
            }
            let before_head = git_fixture(&root, &["rev-parse", "HEAD"]);
            let before_index = std::fs::read(root.join(".git/index")).ok();
            let before_file = std::fs::read(root.join(".cairn/config.yaml")).unwrap();
            let before_status = git_fixture(&root, &["status", "--porcelain=v1", "--ignored"]);
            let facts = inspect_with_lookup(root.clone(), |request| async move {
                assert_eq!(request, GhRequest::Repository("owner/repo".into()));
                Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
            })
            .await;
            assert!(facts.is_git_repo && facts.has_cairn_dir);
            assert_eq!(facts.has_tracked_cairn_dir, state == "tracked", "{state}");
            assert_eq!(eligible(&facts), state == "tracked");
            let unavailable =
                inspect_with_lookup(root.clone(), |_| async { Err(GhError::TimedOut) }).await;
            assert_eq!(unavailable.has_tracked_cairn_dir, state == "tracked");
            assert!(unavailable.has_cairn_dir && !eligible(&unavailable));
            assert_eq!(git_fixture(&root, &["rev-parse", "HEAD"]), before_head);
            assert_eq!(std::fs::read(root.join(".git/index")).ok(), before_index);
            assert_eq!(
                std::fs::read(root.join(".cairn/config.yaml")).unwrap(),
                before_file
            );
            assert_eq!(
                git_fixture(&root, &["status", "--porcelain=v1", "--ignored"]),
                before_status
            );
        }

        let nested = root.join("nested");
        std::fs::create_dir(&nested).unwrap();
        let facts =
            inspect_with_lookup(nested, |_| async { panic!("must not inherit origin") }).await;
        assert!(!facts.is_git_repo && !facts.has_tracked_cairn_dir);
        let worktree = temp.path().join("worktree");
        git_fixture(
            &root,
            &["worktree", "add", "-b", "other", worktree.to_str().unwrap()],
        );
        assert!(worktree.join(".git").is_file());
        let facts = inspect_with_lookup(worktree, |_| async { Err(GhError::TimedOut) }).await;
        assert!(facts.is_git_repo && facts.has_tracked_cairn_dir);
        git_fixture(&root, &["config", "--unset", "remote.origin.url"]);
        let facts = inspect_with_lookup(root, |_| async { panic!("no origin") }).await;
        assert!(facts.has_tracked_cairn_dir && !eligible(&facts));
    }

    /// A parent repository with tracked `.cairn`, a GitHub origin and a commit.
    fn eligible_parent(root: &Path) {
        std::fs::create_dir_all(root.join(".cairn")).unwrap();
        std::fs::write(root.join(".cairn/config.yaml"), "# parent\n").unwrap();
        git_fixture(root, &["init", "-b", "main"]);
        git_fixture(
            root,
            &[
                "config",
                "remote.origin.url",
                "git@github.com:owner/repo.git",
            ],
        );
        git_fixture(root, &["add", ".cairn"]);
        git_fixture(root, &["commit", "-m", "configuration"]);
    }

    async fn assert_unowned(folder: PathBuf, case: &str) {
        let facts = inspect_with_lookup(folder, |_| async {
            panic!("unproven ownership must not consult GitHub")
        })
        .await;
        assert!(!facts.has_tracked_cairn_dir, "{case}");
        assert_eq!(facts.is_fork, None, "{case}");
        assert_eq!(facts.has_write_permission, None, "{case}");
    }

    #[tokio::test]
    async fn forged_git_markers_do_not_inherit_another_repository() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("parent");
        eligible_parent(&parent);
        let parent_git = std::fs::canonicalize(parent.join(".git")).unwrap();
        let linked = temp.path().join("linked");
        git_fixture(
            &parent,
            &["worktree", "add", "-b", "linked", linked.to_str().unwrap()],
        );
        let linked_admin = std::fs::canonicalize(parent_git.join("worktrees/linked")).unwrap();

        let forged = |name: &str| {
            let folder = parent.join(name);
            std::fs::create_dir(&folder).unwrap();
            folder
        };
        // Each forgery makes Git report the nested folder as its own top level.
        #[cfg(unix)]
        {
            let folder = forged("symlink");
            std::os::unix::fs::symlink(&parent_git, folder.join(".git")).unwrap();
            let top = git_fixture(&folder, &["rev-parse", "--show-toplevel"]);
            assert_eq!(
                std::fs::canonicalize(String::from_utf8(top).unwrap().trim()).unwrap(),
                std::fs::canonicalize(&folder).unwrap()
            );
            assert_unowned(folder, "symlinked .git").await;
        }
        let folder = forged("gitfile");
        std::fs::write(
            folder.join(".git"),
            format!("gitdir: {}\n", parent_git.display()),
        )
        .unwrap();
        assert_unowned(folder, "gitfile naming the parent git dir").await;

        let folder = forged("borrowed-worktree");
        std::fs::write(
            folder.join(".git"),
            format!("gitdir: {}\n", linked_admin.display()),
        )
        .unwrap();
        assert_unowned(folder, "gitfile naming another worktree's admin dir").await;

        let folder = forged("commondir");
        let admin = folder.join(".git");
        std::fs::create_dir_all(admin.join("refs")).unwrap();
        std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(
            admin.join("commondir"),
            format!("{}\n", parent_git.display()),
        )
        .unwrap();
        assert_unowned(folder, ".git directory sharing the parent common dir").await;

        let folder = forged("in-folder-admin");
        let admin = folder.join("admin");
        std::fs::create_dir_all(admin.join("refs")).unwrap();
        std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(
            admin.join("commondir"),
            format!("{}\n", parent_git.display()),
        )
        .unwrap();
        std::fs::write(
            admin.join("gitdir"),
            format!("{}\n", folder.join(".git").display()),
        )
        .unwrap();
        std::fs::write(folder.join(".git"), "gitdir: admin\n").unwrap();
        assert_unowned(folder, "in-folder worktree admin outside the common dir").await;

        #[cfg(unix)]
        {
            let folder = forged("new-workdir");
            let admin = folder.join(".git");
            std::fs::create_dir(&admin).unwrap();
            for entry in ["refs", "objects", "config"] {
                std::os::unix::fs::symlink(parent_git.join(entry), admin.join(entry)).unwrap();
            }
            std::fs::write(admin.join("HEAD"), "ref: refs/heads/main\n").unwrap();
            assert_unowned(folder, "admin entries symlinked into the parent").await;
        }

        // The genuine relationships still inspect as independent roots.
        let facts = inspect_with_lookup(linked, |_| async {
            Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
        })
        .await;
        assert!(eligible(&facts));
        let facts = inspect_with_lookup(parent, |_| async {
            Ok(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
        })
        .await;
        assert!(eligible(&facts));
    }

    #[tokio::test]
    async fn submodule_is_owned_and_bare_repository_is_not() {
        let temp = tempfile::tempdir().unwrap();
        let upstream = temp.path().join("upstream");
        eligible_parent(&upstream);
        let superproject = temp.path().join("superproject");
        std::fs::create_dir(&superproject).unwrap();
        git_fixture(&superproject, &["init", "-b", "main"]);
        git_fixture(
            &superproject,
            &[
                "-c",
                "protocol.file.allow=always",
                "submodule",
                "add",
                upstream.to_str().unwrap(),
                "sub",
            ],
        );
        let submodule = superproject.join("sub");
        assert!(submodule.join(".git").is_file());
        let facts = inspect_with_lookup(submodule, |request| async move {
            // The clone's origin is the local upstream path, not a GitHub identity.
            panic!("unexpected lookup {request:?}")
        })
        .await;
        assert!(facts.is_git_repo && facts.has_tracked_cairn_dir);

        // A submodule-shaped gitfile whose git dir points its worktree elsewhere.
        let forged = superproject.join("forged");
        std::fs::create_dir(&forged).unwrap();
        let modules = std::fs::canonicalize(superproject.join(".git/modules/sub")).unwrap();
        std::fs::write(
            forged.join(".git"),
            format!("gitdir: {}\n", modules.display()),
        )
        .unwrap();
        assert_unowned(forged, "gitfile naming another submodule's git dir").await;

        let bare = temp.path().join("bare.git");
        git_fixture(
            temp.path(),
            &[
                "clone",
                "--bare",
                upstream.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
        );
        git_fixture(
            &bare,
            &[
                "config",
                "remote.origin.url",
                "git@github.com:owner/repo.git",
            ],
        );
        let facts = inspect_with_lookup(bare, |_| async { panic!("bare is not a checkout") }).await;
        assert!(!facts.is_git_repo && !facts.has_tracked_cairn_dir && !eligible(&facts));
    }

    /// A `gh repo view` answer.
    fn view(fork: bool, permission: &str, parent: Option<&str>, branch: &str) -> Vec<u8> {
        let parent = parent.map_or("null".to_owned(), |parent| {
            let (owner, name) = parent.split_once('/').unwrap();
            format!(r#"{{"name":"{name}","owner":{{"login":"{owner}"}}}}"#)
        });
        format!(
            r#"{{"owner":{{"login":"x"}},"isFork":{fork},"viewerPermission":"{permission}","parent":{parent},"defaultBranchRef":{{"name":"{branch}"}}}}"#
        )
        .into_bytes()
    }

    /// An owned checkout with one commit and a GitHub origin.
    fn checkout(root: &Path, origin: &str) {
        std::fs::create_dir_all(root).unwrap();
        git_fixture(root, &["init", "-b", "main"]);
        git_fixture(root, &["config", "remote.origin.url", origin]);
        git_fixture(root, &["commit", "--allow-empty", "-m", "initial"]);
    }

    /// A lookup answering from `answers`, counting the calls it receives.
    fn answering(
        answers: Vec<(GhRequest, Result<Vec<u8>, GhError>)>,
        calls: &std::sync::atomic::AtomicUsize,
    ) -> impl Fn(GhRequest) -> std::future::Ready<Result<Vec<u8>, GhError>> + '_ {
        move |request| {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let answer = answers
                .iter()
                .find(|(asked, _)| asked == &request)
                .map(|(_, answer)| answer.clone())
                .unwrap_or_else(|| panic!("unexpected lookup {request:?}"));
            std::future::ready(answer)
        }
    }

    fn repository(name: &str) -> GhRequest {
        GhRequest::Repository(name.into())
    }

    #[tokio::test]
    async fn fork_facts_resolve_the_parent_as_upstream() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap().join("fork");
        checkout(&root, "git@github.com:me/repo.git");
        let parent_view = (
            repository("up/repo"),
            Ok(view(false, "READ", None, "trunk")),
        );
        let expected = Some(ProjectUpstream {
            full_name: "up/repo".into(),
            default_branch: "trunk".into(),
        });
        let calls = AtomicUsize::new(0);

        // Owned fork, no upstream remote yet.
        let fork = (
            repository("me/repo"),
            Ok(view(true, "ADMIN", Some("up/repo"), "main")),
        );
        let lookup = answering(vec![fork.clone(), parent_view.clone()], &calls);
        let facts = inspect_with_lookup(root.clone(), &lookup).await;
        assert_eq!(facts.github_repository.as_deref(), Some("me/repo"));
        assert_eq!(facts.default_branch.as_deref(), Some("main"));
        assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Absent));
        assert_eq!(upstream_of(facts), expected);

        // A foreign fork is still a fork of its parent.
        let foreign = (
            repository("me/repo"),
            Ok(view(true, "READ", Some("up/repo"), "main")),
        );
        let lookup = answering(vec![foreign, parent_view.clone()], &calls);
        assert_eq!(resolve_upstream_with(root.clone(), &lookup).await, expected);

        // An upstream remote naming the parent (any case, either protocol) matches.
        git_fixture(
            &root,
            &[
                "remote",
                "add",
                "upstream",
                "https://github.com/UP/repo.git",
            ],
        );
        let lookup = answering(vec![fork.clone(), parent_view.clone()], &calls);
        let facts = inspect_with_lookup(root.clone(), &lookup).await;
        assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Matches));
        assert_eq!(upstream_of(facts), expected);

        // One naming anything else is the operator's, and nothing is resolved.
        git_fixture(
            &root,
            &[
                "remote",
                "set-url",
                "upstream",
                "git@github.com:other/repo.git",
            ],
        );
        let facts = inspect_with_lookup(root.clone(), &lookup).await;
        assert_eq!(facts.upstream_remote, Some(UpstreamRemote::Conflicts));
        assert_eq!(upstream_of(facts), None);
        git_fixture(&root, &["remote", "remove", "upstream"]);

        // Non-forks, owned or not, resolve nothing and never view a parent.
        for permission in ["WRITE", "READ"] {
            calls.store(0, Ordering::SeqCst);
            let plain = (
                repository("me/repo"),
                Ok(view(false, permission, None, "main")),
            );
            let lookup = answering(vec![plain], &calls);
            assert_eq!(resolve_upstream_with(root.clone(), &lookup).await, None);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        // An invalid parent identity is unknown, never a fork.
        calls.store(0, Ordering::SeqCst);
        let forged = (
            repository("me/repo"),
            Ok(view(true, "ADMIN", Some("-up/repo"), "main")),
        );
        let lookup = answering(vec![forged], &calls);
        let facts = inspect_with_lookup(root.clone(), &lookup).await;
        assert_eq!(facts.is_fork, None);
        assert_eq!(upstream_of(facts), None);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // A parent that cannot be viewed leaves the fork without an upstream.
        for failure in [GhError::TimedOut, GhError::SignedOut, GhError::NotFound] {
            let lookup = answering(
                vec![fork.clone(), (repository("up/repo"), Err(failure))],
                &calls,
            );
            let facts = inspect_with_lookup(root.clone(), &lookup).await;
            assert_eq!(facts.is_fork, Some(true));
            assert_eq!(upstream_of(facts), None);
        }
        // So does a repository view that fails outright.
        let lookup = answering(
            vec![(repository("me/repo"), Err(GhError::Unavailable))],
            &calls,
        );
        assert_eq!(resolve_upstream_with(root, &lookup).await, None);
    }

    #[tokio::test]
    async fn a_hanging_lookup_delays_resolution_by_at_most_the_deadline() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("fork");
        checkout(&root, "https://github.com/me/repo");
        let started = std::time::Instant::now();
        let resolved =
            resolve_upstream_with(root, |_| std::future::pending::<Result<Vec<u8>, GhError>>())
                .await;
        assert_eq!(resolved, None);
        assert!(started.elapsed() < DEADLINE + Duration::from_secs(1));
    }

    /// The UI reads these names (`RepoPathInspection`, `UrlInspection`, `UrlProblem`).
    #[test]
    fn inspections_cross_the_wire_as_the_ui_names_them() {
        use serde_json::json;
        let folder = RepoInspection {
            is_git_repo: true,
            is_fork: Some(true),
            github_repository: Some("me/r".into()),
            fork_parent: Some("up/r".into()),
            upstream: Some(ProjectUpstream {
                full_name: "up/r".into(),
                default_branch: "main".into(),
            }),
            upstream_remote: Some(UpstreamRemote::Conflicts),
            ..Default::default()
        };
        let folder = serde_json::to_value(folder).unwrap();
        assert_eq!(folder["githubRepository"], "me/r");
        assert_eq!(folder["forkParent"], "up/r");
        assert_eq!(
            folder["upstream"],
            json!({"fullName": "up/r", "defaultBranch": "main"})
        );
        assert_eq!(folder["upstreamRemote"], "conflicts");
        for (problem, expected) in [
            (UrlProblem::SignedOut, json!({"kind": "signedOut"})),
            (UrlProblem::InvalidUrl, json!({"kind": "invalidUrl"})),
            (
                UrlProblem::Failed("x".into()),
                json!({"kind": "failed", "detail": "x"}),
            ),
        ] {
            assert_eq!(serde_json::to_value(problem).unwrap(), expected);
        }
        let url = serde_json::to_value(UrlInspection {
            full_name: Some("me/r".into()),
            has_tracked_cairn_dir: Some(false),
            viewer_login: Some("me".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(url["fullName"], "me/r");
        assert_eq!(url["hasTrackedCairnDir"], false);
        assert_eq!(url["viewerLogin"], "me");
    }

    #[test]
    fn typed_repositories_parse_to_one_full_name() {
        for input in [
            "owner/repo",
            " owner/repo ",
            "https://github.com/owner/repo",
            "https://github.com/owner/repo/",
            "https://github.com/owner/repo.git",
            "git@github.com:owner/repo.git",
            "ssh://git@github.com/owner/repo",
        ] {
            assert_eq!(
                repository_full_name(input).as_deref(),
                Some("owner/repo"),
                "{input}"
            );
        }
        for input in [
            "",
            "owner",
            "owner/repo/extra",
            "-owner/repo",
            "owner/--upload-pack=x",
            "https://gitlab.com/owner/repo",
            "https://github.com/owner/repo?tab=1",
            "https://github.com/owner/repo//",
            "../owner/repo",
        ] {
            assert_eq!(repository_full_name(input), None, "{input}");
        }
    }

    #[tokio::test]
    async fn url_inspection_reports_what_adding_would_do() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let contents = |name: &str| GhRequest::CairnContents(name.into());

        // Owned, with tracked configuration: no login is needed.
        let lookup = answering(
            vec![
                (
                    repository("me/repo"),
                    Ok(view(false, "WRITE", None, "main")),
                ),
                (
                    contents("me/repo"),
                    Ok(br#"[{"name":"config.yaml"}]"#.to_vec()),
                ),
            ],
            &calls,
        );
        let facts = inspect_url_with_lookup("https://github.com/me/repo", &lookup).await;
        assert_eq!(facts.full_name.as_deref(), Some("me/repo"));
        assert_eq!(facts.is_fork, Some(false));
        assert_eq!(facts.has_write_permission, Some(true));
        assert_eq!(facts.has_tracked_cairn_dir, Some(true));
        assert_eq!(facts.default_branch.as_deref(), Some("main"));
        assert_eq!((facts.viewer_login, facts.problem), (None, None));

        // A foreign fork: forking it is the outcome, so the login is looked up.
        let lookup = answering(
            vec![
                (
                    repository("them/repo"),
                    Ok(view(true, "READ", Some("up/repo"), "dev")),
                ),
                (contents("them/repo"), Err(GhError::NotFound)),
                (GhRequest::ViewerLogin, Ok(b"me\n".to_vec())),
            ],
            &calls,
        );
        let facts = inspect_url_with_lookup("them/repo", &lookup).await;
        assert_eq!(facts.is_fork, Some(true));
        assert_eq!(facts.parent.as_deref(), Some("up/repo"));
        assert_eq!(facts.has_write_permission, Some(false));
        assert_eq!(facts.has_tracked_cairn_dir, Some(false));
        assert_eq!(facts.viewer_login.as_deref(), Some("me"));

        // A contents probe that fails some other way is unknown.
        let lookup = answering(
            vec![
                (
                    repository("them/repo"),
                    Ok(view(false, "READ", None, "main")),
                ),
                (contents("them/repo"), Err(GhError::TimedOut)),
                (GhRequest::ViewerLogin, Err(GhError::TimedOut)),
            ],
            &calls,
        );
        let facts = inspect_url_with_lookup("them/repo", &lookup).await;
        assert_eq!(
            (facts.has_tracked_cairn_dir, facts.viewer_login),
            (None, None)
        );

        // gh's own failure is reported as such, with nothing else claimed.
        for (failure, problem) in [
            (GhError::SignedOut, UrlProblem::SignedOut),
            (GhError::Unavailable, UrlProblem::Unavailable),
            (GhError::NotFound, UrlProblem::NotFound),
        ] {
            let lookup = answering(vec![(repository("me/repo"), Err(failure))], &calls);
            let facts = inspect_url_with_lookup("me/repo", &lookup).await;
            assert_eq!(facts.problem, Some(problem));
            assert_eq!((facts.is_fork, facts.has_write_permission), (None, None));
        }

        let facts =
            inspect_url_with_lookup("not a url", |_| async { panic!("invalid input looked up") })
                .await;
        assert_eq!(facts.problem, Some(UrlProblem::InvalidUrl));
    }
}
