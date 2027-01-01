use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::inspection::{self, GhRequest};
use super::subprocess::{self, classify_gh, first_line, GhError, Outcome};

const VIEW_DEADLINE: Duration = Duration::from_secs(10);
const FORK_DEADLINE: Duration = Duration::from_secs(30);
const READY_WITHIN: Duration = Duration::from_secs(60);
const READY_POLL: Duration = Duration::from_secs(2);
pub const CLONE_DEADLINE: Duration = Duration::from_secs(20 * 60);

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkResult {
    pub full_name: String,
    pub default_branch: String,
    pub parent_full_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "status")]
pub enum CloneOutcome {
    Cloned { path: PathBuf },
    AlreadyCloned { path: PathBuf },
}

fn host_gh(args: Vec<String>, deadline: Duration) -> impl Future<Output = Outcome> {
    subprocess::run_within(subprocess::gh(args), deadline)
}

fn host_git(args: Vec<String>, deadline: Duration) -> impl Future<Output = Outcome> {
    let gh = subprocess::gh(Vec::<String>::new());
    let gh = gh
        .as_command()
        .get_program()
        .to_string_lossy()
        .replace('\'', "'\\''");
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

pub async fn fork_repository(full_name: &str, login: &str) -> Result<ForkResult, String> {
    require_git().await?;
    fork_with(full_name, login, host_gh, READY_POLL).await
}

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

#[doc(hidden)]
pub fn missing_git(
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

// WHY: Probing the macOS Git shim directly can open a developer-tools installation prompt.
fn macos_developer_tools_installed() -> bool {
    cairn_common::spawn::command("/usr/bin/xcode-select")
        .arg("-p")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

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

fn place(staging: &Path, target: &Path) -> Result<(), String> {
    // WHY: Windows cannot rename over an existing directory; remove_dir still refuses a nonempty target.
    match std::fs::remove_dir(target) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("{} is in use: {error}", target.display())),
    }
    std::fs::rename(staging, target).map_err(|error| error.to_string())
}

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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn fork_with<R, Fut>(
        full_name: &str,
        login: &str,
        run: R,
        poll: Duration,
    ) -> Result<ForkResult, String>
    where
        R: Fn(Vec<String>, Duration) -> Fut,
        Fut: Future<Output = Outcome>,
    {
        super::fork_with(full_name, login, run, poll).await
    }

    pub async fn clone_with<R, Fut>(
        full_name: &str,
        target: &Path,
        run: R,
        deadline: Duration,
    ) -> Result<CloneOutcome, String>
    where
        R: Fn(Vec<String>, Duration) -> Fut,
        Fut: Future<Output = Outcome>,
    {
        super::clone_with(full_name, target, run, deadline).await
    }
}
