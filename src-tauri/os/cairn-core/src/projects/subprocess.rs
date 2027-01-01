use std::process::{Command, Stdio};
use std::time::Duration;

use cairn_common::git_command::ReadyCommand;

#[derive(Debug)]
#[doc(hidden)]
pub enum Outcome {
    Succeeded(Vec<u8>),
    Unavailable,
    TimedOut,
    Failed {
        code: Option<i32>,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    },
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

async fn ready(
    command: impl ReadyCommand + Send + 'static,
    deadline: Duration,
) -> Result<(Command, Duration), Outcome> {
    cairn_platform::process::ready_within(command, deadline)
        .await
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::TimedOut => Outcome::TimedOut,
            _ => Outcome::Unavailable,
        })
}

pub(crate) async fn run_within(
    command: impl ReadyCommand + Send + 'static,
    deadline: Duration,
) -> Outcome {
    match ready(command, deadline).await {
        Ok((command, left)) => run(command, left, false).await,
        Err(outcome) => outcome,
    }
}

pub(crate) async fn run_group_within(
    command: impl ReadyCommand + Send + 'static,
    deadline: Duration,
) -> Outcome {
    let (command, deadline) = match ready(command, deadline).await {
        Ok(ready) => ready,
        Err(outcome) => return outcome,
    };
    #[cfg(unix)]
    {
        let mut command = command;
        // WHY: A pre_exec hook forces fork, which holds every malloc zone lock on macOS.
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

#[cfg(unix)]
async fn end_group(leader: u32) -> bool {
    let Some(group) = cairn_common::process_identity::signalable_pid(leader) else {
        return false;
    };
    let _ = nix::sys::signal::killpg(
        nix::unistd::Pid::from_raw(group),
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

#[cfg(windows)]
async fn run_in_job(command: Command, deadline: Duration) -> Outcome {
    use process_wrap::tokio::{CommandWrap, KillOnDrop};
    use tokio::io::AsyncReadExt;
    let mut command = tokio::process::Command::from(command);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut wrap = CommandWrap::from(command);
    cairn_common::spawn::wrap_silent_job_object(&mut wrap);
    wrap.wrap(KillOnDrop);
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
        // WHY: Await the reap before callers can clean up the child's files.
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

pub(crate) async fn output_within(
    command: impl ReadyCommand + Send + 'static,
    deadline: Duration,
) -> Option<Vec<u8>> {
    run_within(command, deadline).await.succeeded()
}

pub(crate) fn gh<I, S>(args: I) -> cairn_common::git_command::GitCommand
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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "detail")]
pub enum GhError {
    Unavailable,
    SignedOut,
    TimedOut,
    NotFound,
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

#[doc(hidden)]
pub fn classify_gh(outcome: Outcome) -> Result<Vec<u8>, GhError> {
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

pub(crate) fn first_line(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("no explanation");
    line.chars().take(200).collect()
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::*;

    pub async fn run_group_within(
        command: impl ReadyCommand + Send + 'static,
        deadline: Duration,
    ) -> Outcome {
        super::run_group_within(command, deadline).await
    }

    pub async fn output_within(
        command: impl ReadyCommand + Send + 'static,
        deadline: Duration,
    ) -> Option<Vec<u8>> {
        super::output_within(command, deadline).await
    }
}
