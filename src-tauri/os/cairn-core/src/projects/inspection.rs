use std::path::{Path, PathBuf};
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
    pub github_repository: Option<String>,
    pub default_branch: Option<String>,
    pub fork_parent: Option<String>,
    pub upstream: Option<ProjectUpstream>,
    pub upstream_remote: Option<UpstreamRemote>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum UpstreamRemote {
    Absent,
    Matches,
    Conflicts,
}

#[doc(hidden)]
pub const DEADLINE: Duration = Duration::from_secs(3);
// WHY: The outer deadline leaves time for the inner lookup to kill and reap its child.
const GRACE: Duration = Duration::from_millis(250);
const URL_DEADLINE: Duration = Duration::from_secs(8);

async fn output(
    command: impl cairn_common::git_command::ReadyCommand + Send + 'static,
) -> Option<Vec<u8>> {
    subprocess::output_within(command, DEADLINE).await
}

async fn git(root: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let mut command = cairn_platform::env::git();
    command
        .args(["--no-optional-locks"])
        .args(args)
        .current_dir(root)
        // WHY: An inherited repository can otherwise answer for the selected folder.
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_TERMINAL_PROMPT", "0");
    output(command).await
}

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

struct GitLocation {
    top: PathBuf,
    git_dir: PathBuf,
    common_dir: PathBuf,
}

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

#[doc(hidden)]
pub fn github_identity(origin: &str) -> Option<String> {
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

fn full_name(identity: &str) -> Option<String> {
    identity.strip_prefix("github.com/").map(str::to_owned)
}

fn valid_full_name(owner: &str, repo: &str) -> Option<String> {
    github_identity(&format!("https://github.com/{owner}/{repo}"))
        .and_then(|identity| full_name(&identity))
        .filter(|name| name == &format!("{owner}/{repo}"))
}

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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GhRequest {
    Repository(String),
    ViewerLogin,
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

#[cfg(any(test, feature = "test-utils"))]
pub mod github_stub {
    use super::{GhError, GhRequest};
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    type Answer = Option<Result<Vec<u8>, GhError>>;
    static STUBS: LazyLock<Mutex<HashMap<GhRequest, (Answer, usize)>>> =
        LazyLock::new(Default::default);

    pub fn stub(request: GhRequest, answer: Answer) {
        STUBS.lock().unwrap().insert(request, (answer, 0));
    }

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

#[derive(Debug, Default, PartialEq)]
pub(crate) struct RepositoryFacts {
    pub(crate) is_fork: Option<bool>,
    pub(crate) has_write_permission: Option<bool>,
    pub(crate) default_branch: Option<String>,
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
        is_fork: match (metadata.is_fork, &parent) {
            (false, _) => Some(false),
            (true, Some(_)) => Some(true),
            (true, None) => None,
        },
        has_write_permission: match metadata.viewer_permission.as_str() {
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

#[doc(hidden)]
pub fn apply_metadata(facts: &mut RepoInspection, bytes: Option<Vec<u8>>) -> Option<String> {
    let repository = repository_facts(&bytes?);
    facts.is_fork = repository.is_fork;
    facts.has_write_permission = repository.has_write_permission;
    facts.default_branch = repository.default_branch;
    repository.parent
}

async fn upstream_remote(root: &Path, parent: &str) -> UpstreamRemote {
    match git(root, &["config", "--get", "remote.upstream.url"]).await {
        None => UpstreamRemote::Absent,
        Some(url) if remote_names(&url, parent) => UpstreamRemote::Matches,
        Some(_) => UpstreamRemote::Conflicts,
    }
}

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

pub async fn resolve_upstream(path: PathBuf) -> Option<ProjectUpstream> {
    upstream_of(inspect(path).await)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn resolve_upstream_with<L, Fut>(path: PathBuf, lookup: L) -> Option<ProjectUpstream>
where
    L: Fn(GhRequest) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, GhError>>,
{
    upstream_of(inspect_with_lookup(path, lookup).await)
}

#[doc(hidden)]
pub fn upstream_of(facts: RepoInspection) -> Option<ProjectUpstream> {
    if facts.is_fork != Some(true) || facts.upstream_remote == Some(UpstreamRemote::Conflicts) {
        return None;
    }
    facts.upstream
}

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

#[doc(hidden)]
pub async fn inspect_with_lookup<L, Fut>(path: PathBuf, lookup: L) -> RepoInspection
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
        is_git_repo: has_git,
        has_cairn_dir: has_cairn,
        ..Default::default()
    };
    if !has_git {
        return facts;
    }
    let Some(root) = root else { return facts };
    if !owned(&root).await {
        return facts;
    }
    // WHY: Only committed configuration counts for the default, not index or working-tree content.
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
    let _ = tokio::time::timeout_at(
        started + DEADLINE + GRACE,
        github_facts(&mut facts, &root, &name, &lookup),
    )
    .await;
    facts
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "detail")]
pub enum UrlProblem {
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

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UrlInspection {
    pub full_name: Option<String>,
    pub is_fork: Option<bool>,
    pub parent: Option<String>,
    pub default_branch: Option<String>,
    pub has_write_permission: Option<bool>,
    pub has_tracked_cairn_dir: Option<bool>,
    pub viewer_login: Option<String>,
    pub problem: Option<UrlProblem>,
}

pub async fn inspect_url(input: &str) -> UrlInspection {
    let deadline = Instant::now() + URL_DEADLINE;
    inspect_url_with_lookup(input, move |request| gh_lookup(request, deadline)).await
}

#[doc(hidden)]
pub async fn inspect_url_with_lookup<L, Fut>(input: &str, lookup: L) -> UrlInspection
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
            common_dir: canonical_against(&root_owned, &common_dir)?,
        })
    })
    .await
    .ok()
    .flatten() else {
        return false;
    };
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
