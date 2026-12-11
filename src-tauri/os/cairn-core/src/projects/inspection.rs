//! Read-only facts used to suggest, never authorize, repository configuration.
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoInspection {
    pub is_git_repo: bool,
    pub has_cairn_dir: bool,
    pub has_tracked_cairn_dir: bool,
    pub is_fork: Option<bool>,
    pub has_write_permission: Option<bool>,
}

const DEADLINE: Duration = Duration::from_secs(3);

async fn output(command: Command) -> Option<Vec<u8>> {
    output_within(command, DEADLINE).await
}

/// Stdout of a successful run, or `None`. A child still running at the deadline
/// is killed and reaped here rather than left to Tokio's background reaper.
async fn output_within(command: Command, deadline: Duration) -> Option<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::from(command);
    command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    let finished = tokio::time::timeout(deadline, async {
        let mut bytes = Vec::new();
        let (read, status) = tokio::join!(stdout.read_to_end(&mut bytes), child.wait());
        read.ok()?;
        status.ok()?.success().then_some(bytes)
    })
    .await;
    match finished {
        Ok(result) => result,
        Err(_) => {
            // `kill` sends SIGKILL (TerminateProcess on Windows) and then waits.
            let _ = child.kill().await;
            None
        }
    }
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

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct GithubMetadata {
    is_fork: bool,
    viewer_permission: String,
}

fn apply_metadata(facts: &mut RepoInspection, bytes: Option<Vec<u8>>) {
    let Some(metadata) =
        bytes.and_then(|bytes| serde_json::from_slice::<GithubMetadata>(&bytes).ok())
    else {
        return;
    };
    facts.is_fork = Some(metadata.is_fork);
    facts.has_write_permission = match metadata.viewer_permission.as_str() {
        "ADMIN" | "WRITE" => Some(true),
        "READ" | "TRIAGE" | "MAINTAIN" => Some(false),
        _ => None,
    };
}

async fn github_metadata(identity: String) -> Option<Vec<u8>> {
    let mut command = cairn_platform::env::gh();
    command
        .args([
            "repo",
            "view",
            &identity,
            "--json",
            "isFork,viewerPermission",
        ])
        // Never let gh infer context or discover extensions in the selected checkout.
        .current_dir(std::env::temp_dir())
        .env("GH_PROMPT_DISABLED", "1");
    output(command).await
}

pub async fn inspect(path: PathBuf) -> RepoInspection {
    inspect_with_lookup(path, github_metadata).await
}

async fn inspect_with_lookup<F, Fut>(path: PathBuf, lookup: F) -> RepoInspection
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Option<Vec<u8>>>,
{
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
    if let Some(identity) = std::str::from_utf8(&origin).ok().and_then(github_identity) {
        apply_metadata(&mut facts, lookup(identity).await);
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
                    Some(r#"{"isFork":true,"viewerPermission":"WRITE"}"#),
                    Some(true),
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
            let facts = inspect_with_lookup(root.clone(), |identity| async move {
                assert_eq!(identity, "github.com/owner/repo");
                Some(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
            })
            .await;
            assert!(facts.is_git_repo && facts.has_cairn_dir);
            assert_eq!(facts.has_tracked_cairn_dir, state == "tracked", "{state}");
            assert_eq!(eligible(&facts), state == "tracked");
            let unavailable = inspect_with_lookup(root.clone(), |_| async { None }).await;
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
        let facts = inspect_with_lookup(worktree, |_| async { None }).await;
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
            Some(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
        })
        .await;
        assert!(eligible(&facts));
        let facts = inspect_with_lookup(parent, |_| async {
            Some(br#"{"isFork":false,"viewerPermission":"WRITE"}"#.to_vec())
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
        let facts = inspect_with_lookup(submodule, |identity| async move {
            // The clone's origin is the local upstream path, not a GitHub identity.
            panic!("unexpected lookup {identity}")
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

    #[cfg(unix)]
    #[tokio::test]
    async fn deadline_kills_and_reaps_a_hanging_child() {
        let temp = tempfile::tempdir().unwrap();
        let pid_file = temp.path().join("pid");
        let mut command = Command::new("sh");
        // `exec` keeps the direct child's pid as the one recorded.
        command.args([
            "-c",
            &format!("echo $$ > '{}'; exec sleep 60", pid_file.display()),
        ]);
        let started = std::time::Instant::now();
        assert_eq!(output_within(command, Duration::from_secs(2)).await, None);
        assert!(started.elapsed() < Duration::from_secs(10));
        let pid = std::fs::read_to_string(&pid_file).unwrap();
        // `kill -0` still succeeds on a zombie, so failure here proves the reap.
        let alive = Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success();
        assert!(!alive, "child {} survived or was left unreaped", pid.trim());
    }
}
