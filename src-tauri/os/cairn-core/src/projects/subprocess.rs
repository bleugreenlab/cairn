//! Bounded child processes for inspecting and acquiring repositories.
//!
//! Every `gh` and `git` call made on a project's behalf before it exists runs
//! here: explicit arguments, a deadline, and a child that is killed *and
//! reaped* when the deadline passes rather than left to Tokio's background
//! reaper.
use std::process::{Command, Stdio};
use std::time::Duration;

/// How one bounded child process ended.
#[derive(Debug)]
pub(crate) enum Outcome {
    Succeeded(Vec<u8>),
    /// The program could not be started (most often: not installed).
    Unavailable,
    TimedOut,
    Failed {
        code: Option<i32>,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
    /// A command that owned its process tree was stopped, but not every
    /// process it started could be confirmed gone, so whatever it was writing
    /// may still be in use.
    Unsettled {
        timed_out: bool,
    },
}

impl Outcome {
    pub(crate) fn succeeded(self) -> Option<Vec<u8>> {
        match self {
            Outcome::Succeeded(bytes) => Some(bytes),
            _ => None,
        }
    }
}

/// Run `command` to completion or `deadline`, whichever is first. A child still
/// running at the deadline is killed and reaped before this returns.
pub(crate) async fn run_within(command: Command, deadline: Duration) -> Outcome {
    run(command, deadline, false).await
}

/// [`run_within`] for a command that starts children of its own (`git` and its
/// transport and credential helpers). It owns its whole process tree: a process
/// group on Unix, a lifetime job object on Windows. On any outcome but success
/// the tree is ended and confirmed empty before this returns, so nothing it
/// started can still write while the caller cleans up; when emptiness cannot
/// be confirmed the answer is [`Outcome::Unsettled`].
pub(crate) async fn run_group_within(command: Command, deadline: Duration) -> Outcome {
    #[cfg(unix)]
    {
        let mut command = command;
        // `process_group`, never `pre_exec(setpgid)`: a `pre_exec` closure forces
        // `fork()`, which on macOS holds every malloc zone lock while it copies.
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        run(command, deadline, true).await
    }
    #[cfg(windows)]
    {
        run_in_job(command, deadline).await
    }
    #[cfg(not(any(unix, windows)))]
    {
        run(command, deadline, false).await
    }
}

/// Kill every member of the group `leader` led and wait, bounded, until none
/// remains. `false` when that could not be confirmed.
#[cfg(unix)]
async fn end_group(leader: u32) -> bool {
    let _ = nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(leader as i32),
        nix::sys::signal::Signal::SIGKILL,
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match cairn_common::process_identity::process_group_members(leader) {
            Ok(members) if members.is_empty() => return true,
            Ok(_) if tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            _ => return false,
        }
    }
}

type Finished = Result<
    (std::io::Result<std::process::ExitStatus>, Vec<u8>, Vec<u8>),
    tokio::time::error::Elapsed,
>;

fn succeeded(finished: &Finished) -> bool {
    matches!(finished, Ok((Ok(status), _, _)) if status.success())
}

fn outcome_of(finished: Finished) -> Outcome {
    match finished {
        Ok((Ok(status), stdout, _)) if status.success() => Outcome::Succeeded(stdout),
        Ok((Ok(status), stdout, stderr)) => Outcome::Failed {
            code: status.code(),
            stdout,
            stderr,
        },
        Ok((Err(_), stdout, stderr)) => Outcome::Failed {
            code: None,
            stdout,
            stderr,
        },
        Err(_) => Outcome::TimedOut,
    }
}

/// The Windows half of [`run_group_within`]: the command runs in a lifetime job
/// that contains every process it starts. Terminating the job ends them all,
/// and the job's wait returns only once it is empty.
#[cfg(windows)]
async fn run_in_job(command: Command, deadline: Duration) -> Outcome {
    use process_wrap::tokio::{CommandWrap, JobObject, KillOnDrop};
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::from(command);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut wrap = CommandWrap::from(command);
    wrap.wrap(JobObject).wrap(KillOnDrop);
    let Ok(mut child) = wrap.spawn() else {
        return Outcome::Unavailable;
    };
    let (Some(mut stdout), Some(mut stderr)) = (child.stdout().take(), child.stderr().take())
    else {
        let _ = Box::into_pin(child.kill()).await;
        return Outcome::Unavailable;
    };
    let finished: Finished = tokio::time::timeout(deadline, async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let (_, _, status) = tokio::join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        );
        (status, out, err)
    })
    .await;
    if !succeeded(&finished) {
        let _ = child.start_kill();
        let emptied = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .is_ok_and(|waited| waited.is_ok());
        if !emptied {
            return Outcome::Unsettled {
                timed_out: finished.is_err(),
            };
        }
    }
    outcome_of(finished)
}

async fn run(command: Command, deadline: Duration, owns_group: bool) -> Outcome {
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::from(command);
    command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let Ok(mut child) = command.spawn() else {
        return Outcome::Unavailable;
    };
    #[cfg(unix)]
    let leader = child.id().filter(|_| owns_group);
    #[cfg(not(unix))]
    let _ = owns_group;
    let (Some(mut stdout), Some(mut stderr)) = (child.stdout.take(), child.stderr.take()) else {
        let _ = child.kill().await;
        return Outcome::Unavailable;
    };
    let finished: Finished = tokio::time::timeout(deadline, async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let (_, _, status) = tokio::join!(
            stdout.read_to_end(&mut out),
            stderr.read_to_end(&mut err),
            child.wait()
        );
        (status, out, err)
    })
    .await;
    if finished.is_err() {
        // `kill` sends SIGKILL (TerminateProcess on Windows) and then waits.
        let _ = child.kill().await;
    }
    #[cfg(unix)]
    if let Some(leader) = leader {
        if !succeeded(&finished) && !end_group(leader).await {
            return Outcome::Unsettled {
                timed_out: finished.is_err(),
            };
        }
    }
    outcome_of(finished)
}

/// Stdout of a successful run within `deadline`, or `None`.
pub(crate) async fn output_within(command: Command, deadline: Duration) -> Option<Vec<u8>> {
    run_within(command, deadline).await.succeeded()
}

/// The host `gh`, under the operator's own login, that can neither prompt nor
/// infer context or discover extensions from a selected checkout.
pub(crate) fn gh<I, S>(args: I) -> Command
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let mut command = cairn_platform::env::gh();
    command
        .args(args)
        .current_dir(std::env::temp_dir())
        .env("GH_PROMPT_DISABLED", "1")
        .env("GH_NO_UPDATE_NOTIFIER", "1")
        .env("GIT_TERMINAL_PROMPT", "0");
    command
}

/// Why a `gh` call produced no answer, in terms the add-project form can
/// explain to the operator.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "detail")]
pub enum GhError {
    /// `gh` is not installed or could not be started.
    Unavailable,
    /// `gh` needs `gh auth login` first.
    SignedOut,
    TimedOut,
    /// GitHub answered that the repository or path does not exist (or is not
    /// visible to the signed-in account).
    NotFound,
    /// Any other failure, with `gh`'s first line of explanation.
    Failed(String),
}

impl std::fmt::Display for GhError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GhError::Unavailable => f.write_str("the GitHub CLI (gh) is not installed"),
            GhError::SignedOut => f.write_str("the GitHub CLI is signed out; run `gh auth login`"),
            GhError::TimedOut => f.write_str("the GitHub CLI did not answer in time"),
            GhError::NotFound => f.write_str("GitHub found no such repository"),
            GhError::Failed(detail) => write!(f, "the GitHub CLI failed: {detail}"),
        }
    }
}

/// Classify a finished `gh` call. `gh` exits 4 when authentication is required.
pub(crate) fn classify_gh(outcome: Outcome) -> Result<Vec<u8>, GhError> {
    match outcome {
        Outcome::Succeeded(bytes) => Ok(bytes),
        Outcome::Unavailable => Err(GhError::Unavailable),
        Outcome::TimedOut | Outcome::Unsettled { timed_out: true } => Err(GhError::TimedOut),
        Outcome::Unsettled { timed_out: false } => Err(GhError::Failed(
            "stopped, but not every process it started could be confirmed gone".into(),
        )),
        Outcome::Failed {
            code,
            stdout,
            stderr,
        } => {
            let stderr = String::from_utf8_lossy(&stderr);
            let stdout = String::from_utf8_lossy(&stdout);
            if code == Some(4) || stderr.contains("gh auth login") {
                return Err(GhError::SignedOut);
            }
            if stderr.contains("HTTP 404")
                || stderr.contains("Could not resolve to a Repository")
                || stdout.contains("\"status\":\"404\"")
            {
                return Err(GhError::NotFound);
            }
            Err(GhError::Failed(first_line(&stderr)))
        }
    }
}

/// The first non-empty line of a child's explanation, bounded for display.
pub(crate) fn first_line(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("no explanation");
    line.chars().take(200).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(code: i32, stdout: &str, stderr: &str) -> Outcome {
        Outcome::Failed {
            code: Some(code),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        }
    }

    #[test]
    fn gh_failures_are_told_apart() {
        assert_eq!(
            classify_gh(failed(
                4,
                "",
                "To get started with GitHub CLI, please run:  gh auth login"
            )),
            Err(GhError::SignedOut)
        );
        assert_eq!(
            classify_gh(failed(
                1,
                "",
                "GraphQL: Could not resolve to a Repository with the name 'o/r'. (repository)"
            )),
            Err(GhError::NotFound)
        );
        assert_eq!(
            classify_gh(failed(
                1,
                r#"{"message":"Not Found","status":"404"}"#,
                "gh: Not Found (HTTP 404)"
            )),
            Err(GhError::NotFound)
        );
        assert_eq!(
            classify_gh(failed(1, "", "\n  boom\nmore")),
            Err(GhError::Failed("boom".into()))
        );
        assert_eq!(classify_gh(Outcome::TimedOut), Err(GhError::TimedOut));
        assert_eq!(classify_gh(Outcome::Unavailable), Err(GhError::Unavailable));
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

    /// On Windows a detached descendant (`start /B`) must die with the job.
    #[cfg(windows)]
    #[tokio::test]
    async fn a_job_deadline_ends_every_descendant() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("written");
        let writer = temp.path().join("writer.cmd");
        std::fs::write(
            &writer,
            "@echo off\r\n:loop\r\necho x>>\"%~1\"\r\nping -n 1 127.0.0.1 >nul\r\ngoto loop\r\n",
        )
        .unwrap();
        let main = temp.path().join("main.cmd");
        std::fs::write(
            &main,
            "@echo off\r\nstart \"\" /B cmd /C \"%~dp0writer.cmd\" \"%~1\"\r\nping -n 60 127.0.0.1 >nul\r\n",
        )
        .unwrap();
        let mut command = Command::new("cmd");
        command.arg("/C").arg(&main).arg(&target);
        assert!(matches!(
            run_group_within(command, Duration::from_secs(3)).await,
            Outcome::TimedOut
        ));
        let settled = std::fs::read(&target).unwrap_or_default();
        assert!(!settled.is_empty(), "the writer never started");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            std::fs::read(&target).unwrap_or_default(),
            settled,
            "a descendant kept writing after the job was ended"
        );
    }

    /// A grandchild that keeps writing must be gone before the caller cleans up.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_group_deadline_ends_every_descendant() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("written");
        let mut command = Command::new("sh");
        command.args([
            "-c",
            &format!(
                "(while true; do date >> '{}'; sleep 0.05; done) & exec sleep 60",
                target.display()
            ),
        ]);
        assert!(matches!(
            run_group_within(command, Duration::from_secs(1)).await,
            Outcome::TimedOut
        ));
        let settled = std::fs::read(&target).unwrap_or_default();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(
            std::fs::read(&target).unwrap_or_default(),
            settled,
            "a descendant kept writing after the group was ended"
        );
    }
}
