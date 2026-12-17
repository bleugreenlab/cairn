//! Turning a repository URL into a folder: forking a repository under the
//! operator's GitHub account, and cloning one into a chosen directory.
//!
//! These are the only network writes made on a project's behalf before it
//! exists, and both run under the operator's own `gh` login: the fork through
//! `gh api`, the clone through `git` with `gh` as its credential helper. Neither
//! creates a project: the folder they produce is added exactly as a folder the
//! operator picked would be. Neither runs anything the repository ships:
//! hooks are never cloned, submodules are not fetched, and Cairn reads no
//! checkout configuration here. The clone is a plain `git clone`, not
//! `gh repo clone`, so it adds no `upstream` remote and fetches no parent:
//! the upstream remote is added at creation, and fetching it is not this step's.
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::inspection::{self, GhRequest};
use super::subprocess::{self, classify_gh, first_line, GhError, Outcome};

/// The bound on the ownership re-check and each readiness probe.
const VIEW_DEADLINE: Duration = Duration::from_secs(10);
/// The bound on the fork request itself.
const FORK_DEADLINE: Duration = Duration::from_secs(30);
/// GitHub creates forks asynchronously; how long to wait for one to answer.
const READY_WITHIN: Duration = Duration::from_secs(60);
const READY_POLL: Duration = Duration::from_secs(2);
/// The bound on a clone. The invoke paths that carry it allow longer.
pub const CLONE_DEADLINE: Duration = Duration::from_secs(20 * 60);

/// The fork GitHub created, or the existing one it returned.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkResult {
    pub full_name: String,
    pub default_branch: String,
    pub parent_full_name: String,
}

/// What a clone into a target directory did.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "status")]
pub enum CloneOutcome {
    Cloned {
        path: PathBuf,
    },
    /// The target already holds a clone of this repository, most often one an
    /// earlier attempt finished after its reply was lost. Nothing was written;
    /// the folder can be added as it is.
    AlreadyCloned {
        path: PathBuf,
    },
}

fn host_gh(args: Vec<String>, deadline: Duration) -> impl Future<Output = Outcome> {
    subprocess::run_within(subprocess::gh(args), deadline)
}

/// `git` authenticated by the operator's `gh` login and nothing else: every
/// other credential helper is cleared, prompts are disabled, and the clone owns
/// its process group so a deadline ends its transport helpers too.
fn host_git(args: Vec<String>, deadline: Duration) -> impl Future<Output = Outcome> {
    let gh = subprocess::gh(Vec::<String>::new());
    let gh = gh.get_program().to_string_lossy().replace('\'', "'\\''");
    let mut command = cairn_platform::env::git();
    command
        .args([
            "-c".to_string(),
            "credential.helper=".to_string(),
            "-c".to_string(),
            format!("credential.helper=!'{gh}' auth git-credential"),
        ])
        .args(args)
        .current_dir(std::env::temp_dir())
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_COMMON_DIR")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GH_PROMPT_DISABLED", "1");
    subprocess::run_group_within(command, deadline)
}

fn validated(full_name: &str) -> Result<String, String> {
    inspection::repository_full_name(full_name)
        .filter(|name| name == full_name)
        .ok_or_else(|| format!("`{full_name}` is not a GitHub repository name (owner/repo)"))
}

/// Fork `full_name` under `login`, the account the operator confirmed.
///
/// `gh` must still be signed in as `login` when the fork is requested, checked
/// under the same credentials the request uses, and every call names
/// github.com rather than `gh`'s configured default host.
///
/// Forks only on a definite "cannot push": a repository the operator can
/// already push to needs no fork, and an ownership check that cannot be
/// answered refuses with its reason rather than guessing.
pub async fn fork_repository(full_name: &str, login: &str) -> Result<ForkResult, String> {
    // The fork itself is a `gh` call, but it exists only to be cloned; making
    // one on GitHub that this machine then cannot clone helps nobody.
    require_git().await?;
    fork_with(full_name, login, host_gh, READY_POLL).await
}

/// Refuse with an installable reason when this machine has no Git that runs.
async fn require_git() -> Result<(), String> {
    let missing = tokio::task::spawn_blocking(|| {
        missing_git(
            cairn_platform::env::find_binary("git").ok().as_deref(),
            macos_developer_tools_installed,
        )
    })
    .await
    .map_err(|error| error.to_string())?;
    missing.map_or(Ok(()), Err)
}

/// Why cloning cannot start, given where `git` resolved: `None` when it can.
/// On macOS `/usr/bin/git` is always present, but until the developer tools
/// are installed it is a shim that only offers to install them, so it counts
/// as Git only when `developer_tools_installed` says so.
fn missing_git(
    resolved: Option<&str>,
    developer_tools_installed: impl FnOnce() -> bool,
) -> Option<String> {
    let usable = match resolved {
        None => false,
        Some("/usr/bin/git") if cfg!(target_os = "macos") => developer_tools_installed(),
        Some(_) => true,
    };
    (!usable).then(|| {
        if cfg!(target_os = "macos") {
            "Cloning needs Git, which isn't installed on this Mac. Run `xcode-select --install` or install it from https://git-scm.com/downloads, then try again.".to_string()
        } else {
            "Cloning needs Git, which isn't installed on this machine. Install it from https://git-scm.com/downloads, then try again.".to_string()
        }
    })
}

/// Whether the macOS developer tools that back `/usr/bin/git` are installed.
/// `xcode-select -p` answers without the install prompt that running the shim
/// would raise.
fn macos_developer_tools_installed() -> bool {
    std::process::Command::new("/usr/bin/xcode-select")
        .arg("-p")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// `run` performs one `gh` invocation with explicit arguments within a deadline.
async fn fork_with<R, Fut>(
    full_name: &str,
    login: &str,
    run: R,
    poll: Duration,
) -> Result<ForkResult, String>
where
    R: Fn(Vec<String>, Duration) -> Fut,
    Fut: Future<Output = Outcome>,
{
    let name = validated(full_name)?;
    let viewed = classify_gh(run(GhRequest::Repository(name.clone()).args(), VIEW_DEADLINE).await)
        .map_err(|error| {
            format!("Cairn could not confirm whether you can push to {name} ({error}), so it did not fork it")
        })?;
    match inspection::repository_facts(&viewed).has_write_permission {
        Some(true) => return Err(format!("You can already push to {name}; no fork is needed")),
        Some(false) => {}
        None => {
            return Err(format!(
                "Cairn could not read your permission on {name}, so it did not fork it"
            ))
        }
    }

    let signed_in = classify_gh(run(GhRequest::ViewerLogin.args(), VIEW_DEADLINE).await)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .map(|current| current.trim().to_owned())
        .filter(|current| !current.is_empty());
    match signed_in {
        Some(current) if current.eq_ignore_ascii_case(login) => {}
        Some(current) => {
            return Err(format!(
                "The GitHub CLI is now signed in as {current}, not {login}. Nothing was forked; check the account and try again"
            ))
        }
        None => {
            return Err("Cairn could not confirm which account the GitHub CLI is signed in as. Nothing was forked".to_string())
        }
    }

    let answer = run(
        vec![
            "api".into(),
            "--hostname".into(),
            "github.com".into(),
            "--method".into(),
            "POST".into(),
            format!("repos/{name}/forks"),
        ],
        FORK_DEADLINE,
    )
    .await;
    let created = classify_gh(answer).map_err(|error| {
        if refused_before_forking(&error) {
            format!("GitHub did not fork {name}: {error}. Nothing was created")
        } else {
            format!(
                "Cairn could not tell whether GitHub forked {name} ({error}). If a fork appears in your account, trying again reuses it"
            )
        }
    })?;
    let fork = fork_from_response(&created)
        .ok_or_else(|| format!("GitHub's answer to forking {name} could not be read"))?;
    let owner = fork.full_name.split('/').next().unwrap_or_default();
    if !owner.eq_ignore_ascii_case(login) {
        return Err(format!(
            "GitHub answered with the fork {}, which is not under {login}, so Cairn did not use it",
            fork.full_name
        ));
    }

    // Forks are created asynchronously; wait until the new one answers.
    let started = tokio::time::Instant::now();
    loop {
        let probe = run(
            vec![
                "repo".into(),
                "view".into(),
                format!("github.com/{}", fork.full_name),
                "--json".into(),
                "name".into(),
            ],
            VIEW_DEADLINE,
        )
        .await;
        if matches!(probe, Outcome::Succeeded(_)) {
            return Ok(fork);
        }
        if started.elapsed() + poll >= READY_WITHIN {
            return Err(format!(
                "GitHub created your fork {} but it did not become available within {} seconds. The fork is kept; try again in a moment",
                fork.full_name,
                READY_WITHIN.as_secs()
            ));
        }
        tokio::time::sleep(poll).await;
    }
}

/// Whether a failed fork request certainly created nothing: `gh` never ran or
/// could not authenticate, or GitHub answered with a client error. A timeout or
/// any other failure may have reached GitHub after the request was accepted.
fn refused_before_forking(error: &GhError) -> bool {
    match error {
        GhError::Unavailable | GhError::SignedOut | GhError::NotFound => true,
        GhError::Failed(detail) => detail.contains("(HTTP 4"),
        GhError::TimedOut => false,
    }
}

fn fork_from_response(bytes: &[u8]) -> Option<ForkResult> {
    #[derive(serde::Deserialize)]
    struct Named {
        full_name: String,
    }
    #[derive(serde::Deserialize)]
    struct Response {
        full_name: String,
        default_branch: String,
        parent: Named,
    }
    let response: Response = serde_json::from_slice(bytes).ok()?;
    let full_name = validated(&response.full_name).ok()?;
    let parent_full_name = validated(&response.parent.full_name).ok()?;
    inspection::valid_branch(&response.default_branch).then_some(ForkResult {
        full_name,
        default_branch: response.default_branch,
        parent_full_name,
    })
}

/// Clone `full_name` into `target`, which must not exist or must be an empty
/// directory whose parent exists.
///
/// The clone is made in a hidden sibling and renamed into place, so a partial
/// clone never appears at `target`. On any failure, a timeout included, only
/// that sibling is removed; nothing that existed before is ever deleted.
pub async fn clone_repository(full_name: &str, target: &Path) -> Result<CloneOutcome, String> {
    require_git().await?;
    clone_with(full_name, target, host_git, CLONE_DEADLINE).await
}

async fn clone_with<R, Fut>(
    full_name: &str,
    target: &Path,
    run: R,
    deadline: Duration,
) -> Result<CloneOutcome, String>
where
    R: Fn(Vec<String>, Duration) -> Fut,
    Fut: Future<Output = Outcome>,
{
    let name = validated(full_name)?;
    if !target.is_absolute() {
        return Err(format!(
            "clone target {} is not an absolute path",
            target.display()
        ));
    }
    let (Some(parent), Some(folder)) = (target.parent(), target.file_name()) else {
        return Err(format!("clone target {} names no folder", target.display()));
    };
    if !parent.is_dir() {
        return Err(format!("the folder {} does not exist", parent.display()));
    }
    if let Some(refusal) = occupied(&name, target).await {
        return refusal;
    }

    let staging = parent.join(format!(
        ".{}.cairn-clone-{}",
        folder.to_string_lossy(),
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    ));
    let cloned = run(
        vec![
            "clone".into(),
            "--no-recurse-submodules".into(),
            "--".into(),
            format!("https://github.com/{name}.git"),
            staging.to_string_lossy().into_owned(),
        ],
        deadline,
    )
    .await;
    let failure = match cloned {
        Outcome::Succeeded(_) => None,
        Outcome::TimedOut => Some(format!(
            "cloning {name} did not finish within {} minutes",
            deadline.as_secs() / 60
        )),
        Outcome::Failed { stderr, .. } => Some(format!(
            "cloning {name} failed: {}",
            first_line(&String::from_utf8_lossy(&stderr))
        )),
        Outcome::Unavailable => Some("git could not be started".to_string()),
        Outcome::Unsettled { .. } => {
            // Something the clone started may still be writing there, so the
            // staging folder is neither removed nor claimed to be gone.
            return Err(format!(
                "cloning {name} was stopped, but Cairn could not confirm that every process it started has exited. Nothing was written to {}; the partial clone at {} can be deleted once nothing is using it",
                target.display(),
                staging.display()
            ));
        }
    };
    if let Some(failure) = failure {
        return Err(match discard(&staging).await {
            Ok(()) => format!("{failure}. Nothing was written to {}", target.display()),
            Err(error) => format!(
                "{failure}. Nothing was written to {}, but the partial clone at {} could not be removed: {error}",
                target.display(),
                staging.display()
            ),
        });
    }

    let into = (staging.clone(), target.to_path_buf());
    let moved = tokio::task::spawn_blocking(move || place(&into.0, &into.1))
        .await
        .map_err(|error| error.to_string())
        .and_then(|result| result);
    match moved {
        Ok(()) => Ok(CloneOutcome::Cloned {
            path: target.to_path_buf(),
        }),
        Err(error) => {
            let leftover = discard(&staging)
                .await
                .err()
                .map(|removal| {
                    format!(
                        "; the clone at {} could not be removed: {removal}",
                        staging.display()
                    )
                })
                .unwrap_or_default();
            // A concurrent attempt (a retry after a lost reply) may have won.
            // Its answer stands; a leftover staging folder is named in any other.
            if let Some(refusal) = occupied(&name, target).await {
                return refusal;
            }
            Err(format!(
                "the clone of {name} could not be moved into {}: {error}. Nothing was written there{leftover}",
                target.display()
            ))
        }
    }
}

/// The answer for a target that already holds something, or `None` when it is
/// absent or an empty directory.
async fn occupied(name: &str, target: &Path) -> Option<Result<CloneOutcome, String>> {
    let probe = target.to_path_buf();
    let empty_or_absent = tokio::task::spawn_blocking(move || match std::fs::read_dir(&probe) {
        Ok(mut entries) => entries.next().is_none(),
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    })
    .await
    .unwrap_or(false);
    if empty_or_absent {
        return None;
    }
    if origin_names(target, name).await {
        return Some(Ok(CloneOutcome::AlreadyCloned {
            path: target.to_path_buf(),
        }));
    }
    Some(Err(format!(
        "{} already exists and is not empty; choose another folder name",
        target.display()
    )))
}

async fn origin_names(checkout: &Path, name: &str) -> bool {
    if !checkout.join(".git").exists() {
        return false;
    }
    let mut git = cairn_platform::env::git();
    git.args([
        "--no-optional-locks",
        "config",
        "--get",
        "remote.origin.url",
    ])
    .current_dir(checkout)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_COMMON_DIR");
    subprocess::output_within(git, Duration::from_secs(3))
        .await
        .is_some_and(|url| inspection::remote_names(&url, name))
}

/// Move the finished clone into place. Renaming onto an existing directory
/// succeeds on Unix but not on Windows, so an empty target is removed first;
/// `remove_dir` refuses a directory that is not empty, so this can never
/// delete anything that appeared meanwhile.
fn place(staging: &Path, target: &Path) -> Result<(), String> {
    match std::fs::remove_dir(target) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("{} is in use: {error}", target.display())),
    }
    std::fs::rename(staging, target).map_err(|error| error.to_string())
}

/// Remove the staging folder this clone created, and only that.
async fn discard(staging: &Path) -> Result<(), String> {
    let staging = staging.to_path_buf();
    tokio::task::spawn_blocking(move || match std::fs::remove_dir_all(&staging) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.to_string()),
    })
    .await
    .map_err(|error| error.to_string())
    .and_then(|removed| removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args(["-c", "user.name=T", "-c", "user.email=t@example.invalid"])
            .args(args)
            .current_dir(dir)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    /// The viewer-login lookup, exactly as the fork asks it.
    const LOGIN: [&str; 6] = ["api", "--hostname", "github.com", "user", "--jq", ".login"];

    fn is_login(args: &[String]) -> bool {
        args == LOGIN
    }

    fn succeeded(body: &str) -> Outcome {
        Outcome::Succeeded(body.as_bytes().to_vec())
    }

    fn view(permission: &str) -> String {
        format!(
            r#"{{"isFork":false,"viewerPermission":"{permission}","parent":null,"defaultBranchRef":{{"name":"main"}}}}"#
        )
    }

    const FORKED: &str = r#"{"full_name":"me/repo-1","default_branch":"main","parent":{"full_name":"them/repo"},"owner":{"login":"me"}}"#;

    /// A runner answering by the first two arguments, recording every call.
    fn scripted<'a>(
        calls: &'a Mutex<Vec<Vec<String>>>,
        answer: impl Fn(&[String]) -> Outcome + 'a,
    ) -> impl Fn(Vec<String>, Duration) -> std::future::Ready<Outcome> + 'a {
        move |args, _| {
            let outcome = answer(&args);
            calls.lock().unwrap().push(args);
            std::future::ready(outcome)
        }
    }

    #[tokio::test]
    async fn fork_refuses_what_the_operator_can_push_to_or_cannot_check() {
        for (answer, expected) in [
            (succeeded(&view("WRITE")), "already push"),
            (succeeded(&view("ADMIN")), "already push"),
            (succeeded(&view("MAINTAIN")), "already push"),
            (succeeded(&view("FUTURE")), "could not read your permission"),
            (succeeded("not json"), "could not read your permission"),
            (Outcome::TimedOut, "could not confirm"),
            (
                Outcome::Failed {
                    code: Some(4),
                    stdout: vec![],
                    stderr: b"gh auth login".to_vec(),
                },
                "signed out",
            ),
        ] {
            let calls = Mutex::new(Vec::new());
            let answer = Mutex::new(Some(answer));
            let run = scripted(&calls, |_| answer.lock().unwrap().take().unwrap());
            let error = fork_with("them/repo", "me", run, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{error}");
            // Only the read happened: nothing was asked to fork.
            assert_eq!(calls.lock().unwrap().len(), 1);
        }
        let calls = Mutex::new(Vec::new());
        let run = scripted(&calls, |_| panic!("invalid names are never looked up"));
        assert!(fork_with("-x/repo", "me", run, Duration::ZERO)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn fork_posts_once_and_waits_for_the_fork_to_answer() {
        let calls = Mutex::new(Vec::new());
        let probes = Mutex::new(0);
        let run = scripted(&calls, |args| match (args[0].as_str(), args[1].as_str()) {
            ("repo", "view") if args[2] == "github.com/them/repo" => succeeded(&view("READ")),
            ("api", _) if is_login(args) => succeeded("me\n"),
            ("api", _) => succeeded(FORKED),
            ("repo", "view") => {
                let mut probes = probes.lock().unwrap();
                *probes += 1;
                if *probes < 3 {
                    Outcome::Failed {
                        code: Some(1),
                        stdout: vec![],
                        stderr: b"Could not resolve to a Repository".to_vec(),
                    }
                } else {
                    succeeded(r#"{"name":"repo-1"}"#)
                }
            }
            _ => panic!("unexpected gh {args:?}"),
        });
        let fork = fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            fork,
            ForkResult {
                full_name: "me/repo-1".into(),
                default_branch: "main".into(),
                parent_full_name: "them/repo".into(),
            }
        );
        {
            let calls = calls.lock().unwrap();
            assert_eq!(calls[1], LOGIN.map(String::from));
            assert_eq!(
                calls[2],
                [
                    "api",
                    "--hostname",
                    "github.com",
                    "--method",
                    "POST",
                    "repos/them/repo/forks"
                ]
                .map(String::from)
            );
            assert_eq!(
                calls.len(),
                6,
                "one view, one login, one POST, three probes"
            );
        }

        // A response naming an invalid fork is refused.
        let calls = Mutex::new(Vec::new());
        let run = scripted(&calls, |args| match args[0].as_str() {
            "repo" => succeeded(&view("READ")),
            _ if is_login(args) => succeeded("me\n"),
            _ => succeeded(
                r#"{"full_name":"me/re po","default_branch":"main","parent":{"full_name":"them/repo"}}"#,
            ),
        });
        assert!(fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn fork_goes_only_to_the_confirmed_account() {
        for (login, expected) in [
            (Some("someone-else\n"), "signed in as someone-else"),
            (None, "could not confirm which account"),
        ] {
            let calls = Mutex::new(Vec::new());
            let run = scripted(&calls, |args| match args[0].as_str() {
                "repo" => succeeded(&view("READ")),
                _ if is_login(args) => match login {
                    Some(login) => succeeded(login),
                    None => Outcome::TimedOut,
                },
                _ => panic!("nothing may be forked: {args:?}"),
            });
            let error = fork_with("them/repo", "me", run, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{error}");
            assert!(error.contains("Nothing was forked"), "{error}");
        }
        // A fork that GitHub placed under another owner is reported, not used.
        let calls = Mutex::new(Vec::new());
        let run = scripted(&calls, |args| match args[0].as_str() {
            "repo" => succeeded(&view("READ")),
            _ if is_login(args) => succeeded("me\n"),
            _ => succeeded(
                r#"{"full_name":"org/repo","default_branch":"main","parent":{"full_name":"them/repo"}}"#,
            ),
        });
        let error = fork_with("them/repo", "me", run, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.contains("org/repo"), "{error}");
    }

    /// A bare repository standing in for GitHub, with one commit.
    fn bare_remote(root: &Path) -> PathBuf {
        let work = root.join("work");
        std::fs::create_dir_all(&work).unwrap();
        git(&work, &["init", "-q", "-b", "main"]);
        std::fs::write(work.join("README"), "hello\n").unwrap();
        git(&work, &["add", "README"]);
        git(&work, &["commit", "-q", "-m", "initial"]);
        let bare = root.join("remote.git");
        git(
            root,
            &[
                "clone",
                "-q",
                "--bare",
                work.to_str().unwrap(),
                bare.to_str().unwrap(),
            ],
        );
        bare
    }

    /// What `gh repo clone` of the fork does: clone, then name the GitHub
    /// origin (and, for a fork, the parent as `upstream`).
    fn cloning<'a>(
        calls: &'a Mutex<Vec<Vec<String>>>,
        bare: &'a Path,
        origin: &'a str,
    ) -> impl Fn(Vec<String>, Duration) -> std::future::Ready<Outcome> + 'a {
        scripted(calls, move |args| {
            assert_eq!(&args[..3], ["clone", "--no-recurse-submodules", "--"]);
            assert!(args[3].starts_with("https://github.com/"), "{args:?}");
            let into = Path::new(&args[4]);
            git(
                into.parent().unwrap(),
                &[
                    "clone",
                    "-q",
                    bare.to_str().unwrap(),
                    into.to_str().unwrap(),
                ],
            );
            git(into, &["remote", "set-url", "origin", origin]);
            succeeded("")
        })
    }

    fn entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn cloning_without_git_names_git_and_where_to_get_it() {
        let probed = std::cell::Cell::new(false);
        let reason = missing_git(None, || {
            probed.set(true);
            true
        })
        .unwrap();
        assert!(reason.starts_with("Cloning needs Git"), "{reason}");
        assert!(reason.contains("https://git-scm.com/downloads"), "{reason}");
        assert!(!probed.get(), "nothing to probe when git does not resolve");

        assert_eq!(missing_git(Some("/opt/homebrew/bin/git"), || false), None);
        assert_eq!(missing_git(Some("/usr/bin/git"), || true), None);
        // The macOS shim is Git only once the developer tools are installed.
        assert_eq!(
            missing_git(Some("/usr/bin/git"), || false).is_some(),
            cfg!(target_os = "macos")
        );
    }

    #[tokio::test]
    async fn clone_lands_whole_or_not_at_all() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let bare = bare_remote(&root);
        let parent = root.join("parent");
        std::fs::create_dir(&parent).unwrap();
        let calls = Mutex::new(Vec::new());
        let run = cloning(&calls, &bare, "https://github.com/me/repo");

        // An absent target and an empty directory behave the same everywhere.
        let target = parent.join("absent");
        let outcome = clone_with("me/repo", &target, &run, CLONE_DEADLINE)
            .await
            .unwrap();
        assert_eq!(
            outcome,
            CloneOutcome::Cloned {
                path: target.clone()
            }
        );
        assert_eq!(
            std::fs::read_to_string(target.join("README")).unwrap(),
            "hello\n"
        );
        let empty = parent.join("empty");
        std::fs::create_dir(&empty).unwrap();
        clone_with("me/repo", &empty, &run, CLONE_DEADLINE)
            .await
            .unwrap();
        assert!(empty.join("README").exists());
        assert_eq!(
            entries(&parent),
            ["absent", "empty"],
            "no staging folder remains"
        );

        // A retry after a lost reply finds its own clone and says so.
        let again = clone_with("me/repo", &target, &run, CLONE_DEADLINE)
            .await
            .unwrap();
        assert_eq!(
            again,
            CloneOutcome::AlreadyCloned {
                path: target.clone()
            }
        );
        // Anything else that is not empty is refused and left alone.
        let other = clone_with("them/other", &target, &run, CLONE_DEADLINE)
            .await
            .unwrap_err();
        assert!(other.contains("not empty"), "{other}");
        let occupied = parent.join("occupied");
        std::fs::create_dir(&occupied).unwrap();
        std::fs::write(occupied.join("keep"), "mine").unwrap();
        assert!(clone_with("me/repo", &occupied, &run, CLONE_DEADLINE)
            .await
            .is_err());
        assert_eq!(
            std::fs::read_to_string(occupied.join("keep")).unwrap(),
            "mine"
        );
        assert_eq!(calls.lock().unwrap().len(), 2, "refusals clone nothing");

        // A clone that fails or times out partway leaves neither target nor staging.
        for outcome in [
            Outcome::TimedOut,
            Outcome::Failed {
                code: Some(128),
                stdout: vec![],
                stderr: b"fatal: early EOF".to_vec(),
            },
        ] {
            let outcome = Mutex::new(Some(outcome));
            let partial = |args: Vec<String>, _: Duration| {
                let into = Path::new(&args[4]);
                std::fs::create_dir_all(into.join(".git")).unwrap();
                std::fs::write(into.join("half"), "x").unwrap();
                std::future::ready(outcome.lock().unwrap().take().unwrap())
            };
            let failed = parent.join("failed");
            let error = clone_with("me/repo", &failed, partial, CLONE_DEADLINE)
                .await
                .unwrap_err();
            assert!(error.contains("Nothing was written"), "{error}");
            assert!(!failed.exists());
            assert_eq!(entries(&parent), ["absent", "empty", "occupied"]);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_hung_clone_is_killed_and_its_staging_removed() {
        let temp = tempfile::tempdir().unwrap();
        let parent = std::fs::canonicalize(temp.path()).unwrap();
        // Like git and its transport helper: a descendant keeps writing into
        // the staging folder while the direct child hangs.
        let hang = |args: Vec<String>, deadline: Duration| {
            let mut command = std::process::Command::new("sh");
            command.args([
                "-c",
                &format!(
                    "mkdir -p '{0}/.git' && (while true; do date >> '{0}/.git/written'; sleep 0.05; done) & exec sleep 60",
                    args[4]
                ),
            ]);
            subprocess::run_group_within(command, deadline)
        };
        let target = parent.join("slow");
        let started = std::time::Instant::now();
        let error = clone_with("me/repo", &target, hang, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(error.contains("did not finish"), "{error}");
        assert!(entries(&parent).is_empty(), "{:?}", entries(&parent));
        // Nothing the clone started recreates the staging folder afterwards.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(entries(&parent).is_empty(), "{:?}", entries(&parent));
    }

    /// The UI matches these tags exactly (`CloneOutcome` in packages/ui types).
    #[test]
    fn clone_outcomes_cross_the_wire_as_the_ui_names_them() {
        assert_eq!(
            serde_json::to_value(CloneOutcome::AlreadyCloned {
                path: "/p/r".into()
            })
            .unwrap(),
            serde_json::json!({"status": "AlreadyCloned", "path": "/p/r"})
        );
        assert_eq!(
            serde_json::to_value(CloneOutcome::Cloned {
                path: "/p/r".into()
            })
            .unwrap(),
            serde_json::json!({"status": "Cloned", "path": "/p/r"})
        );
        assert_eq!(
            serde_json::to_value(ForkResult {
                full_name: "me/r".into(),
                default_branch: "main".into(),
                parent_full_name: "them/r".into(),
            })
            .unwrap(),
            serde_json::json!({"fullName": "me/r", "defaultBranch": "main", "parentFullName": "them/r"})
        );
    }

    #[tokio::test]
    async fn an_unknown_fork_outcome_is_not_reported_as_nothing_created() {
        for (answer, expected) in [
            (Outcome::TimedOut, "could not tell whether GitHub forked"),
            (
                Outcome::Failed {
                    code: Some(1),
                    stdout: vec![],
                    stderr: b"gh: Resource not accessible by integration (HTTP 403)".to_vec(),
                },
                "Nothing was created",
            ),
            (
                Outcome::Failed {
                    code: Some(1),
                    stdout: vec![],
                    stderr: b"gh: Server Error (HTTP 502)".to_vec(),
                },
                "could not tell whether GitHub forked",
            ),
        ] {
            let calls = Mutex::new(Vec::new());
            let answer = Mutex::new(Some(answer));
            let run = scripted(&calls, |args| match args[0].as_str() {
                "repo" => succeeded(&view("READ")),
                _ if is_login(args) => succeeded("me\n"),
                _ => answer.lock().unwrap().take().unwrap(),
            });
            let error = fork_with("them/repo", "me", run, Duration::ZERO)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    /// A foreign repository becomes the operator's fork, cloned, with the
    /// parent recorded as upstream and configured as the `upstream` remote.
    #[tokio::test]
    async fn a_foreign_url_becomes_a_tracked_fork() {
        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let bare = bare_remote(&root);
        let calls = Mutex::new(Vec::new());
        let forking = scripted(&calls, |args| match args[0].as_str() {
            "repo" if args[2] == "github.com/them/repo" => succeeded(&view("READ")),
            "api" if is_login(args) => succeeded("me\n"),
            "api" => succeeded(FORKED),
            _ => succeeded(r#"{"name":"repo-1"}"#),
        });
        let fork = fork_with("them/repo", "me", forking, Duration::ZERO)
            .await
            .unwrap();

        let target = root.join("projects").join("repo");
        std::fs::create_dir(target.parent().unwrap()).unwrap();
        let origin = format!("git@github.com:{}.git", fork.full_name);
        let run = cloning(&calls, &bare, &origin);
        clone_with(&fork.full_name, &target, run, CLONE_DEADLINE)
            .await
            .unwrap();
        // Default-branch detection must stay on this machine.
        let offline = format!("url.{}/offline/.insteadOf", root.display());
        git(&target, &["config", &offline, "git@github.com:"]);

        let lookup = |request: GhRequest| {
            let body = match request {
                GhRequest::Repository(name) if name == "me/repo-1" => {
                    r#"{"isFork":true,"viewerPermission":"ADMIN","parent":{"name":"repo","owner":{"login":"them"}},"defaultBranchRef":{"name":"main"}}"#
                }
                GhRequest::Repository(name) if name == "them/repo" => {
                    r#"{"isFork":false,"viewerPermission":"READ","parent":null,"defaultBranchRef":{"name":"develop"}}"#
                }
                other => panic!("unexpected lookup {other:?}"),
            };
            std::future::ready(Ok::<_, GhError>(body.as_bytes().to_vec()))
        };
        let upstream = inspection::resolve_upstream_with(target.clone(), lookup).await;
        let db = cairn_core_base::storage::LocalDb::open_migrated_for_test(root.join("cairn.db"))
            .await
            .unwrap();
        struct Clock;
        impl cairn_core_base::services::Clock for Clock {
            fn now(&self) -> i64 {
                1
            }
            fn now_u64(&self) -> u64 {
                1
            }
        }
        let project = super::super::crud::create(
            &db,
            &Clock,
            crate::models::CreateProject {
                upstream,
                id: None,
                name: "Repo".into(),
                key: "repo".into(),
                repo_path: target.to_string_lossy().into_owned(),
                config_source: crate::models::CreateProjectConfigSource::InTree,
            },
            None,
            None,
            "test-device",
        )
        .await
        .unwrap();
        assert_eq!(project.upstream_full_name.as_deref(), Some("them/repo"));
        assert_eq!(project.upstream_default_branch.as_deref(), Some("develop"));
        assert_eq!(
            git(&target, &["config", "--get", "remote.upstream.url"]),
            "git@github.com:them/repo.git"
        );
    }
}
