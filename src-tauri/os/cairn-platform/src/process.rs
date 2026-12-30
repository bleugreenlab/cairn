use std::io::Read;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use cairn_common::git_command::ReadyCommand;

pub const NETWORK_TIMEOUT: Duration = Duration::from_secs(600);
const PIPE_READER_JOIN_TIMEOUT: Duration = Duration::from_secs(2);
const SLOW_SPAWN: Duration = Duration::from_millis(100);
const RECENT_SPAWN_WINDOW: Duration = Duration::from_secs(60);

#[derive(Default)]
struct SpawnLedger {
    next_id: u64,
    in_flight: Vec<(u64, Instant)>,
    longest_recent: Option<(Instant, Duration)>,
}

static SPAWNS: Mutex<SpawnLedger> = Mutex::new(SpawnLedger {
    next_id: 0,
    in_flight: Vec::new(),
    longest_recent: None,
});

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpawnStats {
    pub in_flight: usize,
    pub longest_recent: Option<Duration>,
}

pub fn spawn_stats() -> SpawnStats {
    let Ok(ledger) = SPAWNS.lock() else {
        return SpawnStats {
            in_flight: 0,
            longest_recent: None,
        };
    };
    let oldest_in_flight = ledger
        .in_flight
        .iter()
        .map(|(_, started)| started.elapsed())
        .max();
    let recent = ledger
        .longest_recent
        .filter(|(finished, _)| finished.elapsed() <= RECENT_SPAWN_WINDOW)
        .map(|(_, duration)| duration);
    SpawnStats {
        in_flight: ledger.in_flight.len(),
        longest_recent: oldest_in_flight.max(recent),
    }
}

pub fn observed_spawn<C: ReadyCommand>(command: &mut C) -> std::io::Result<Child> {
    let command = command.ready()?;
    let program = command.get_program().to_owned();
    observed(&program, || command.spawn())
}

pub(crate) fn observed<T>(
    program: &std::ffi::OsStr,
    spawn: impl FnOnce() -> std::io::Result<T>,
) -> std::io::Result<T> {
    let started = Instant::now();
    let id = SPAWNS.lock().ok().map(|mut ledger| {
        let id = ledger.next_id;
        ledger.next_id += 1;
        ledger.in_flight.push((id, started));
        id
    });
    let result = {
        let _region = crate::runtime_regions::enter("process.spawn");
        spawn()
    };
    let elapsed = started.elapsed();
    if let (Some(id), Ok(mut ledger)) = (id, SPAWNS.lock()) {
        ledger.in_flight.retain(|(entry, _)| *entry != id);
        let replace = match ledger.longest_recent {
            Some((finished, longest)) => {
                finished.elapsed() > RECENT_SPAWN_WINDOW || elapsed >= longest
            }
            None => true,
        };
        if replace {
            ledger.longest_recent = Some((Instant::now(), elapsed));
        }
    }
    if elapsed >= SLOW_SPAWN {
        log::warn!(
            "slow process spawn: program={} elapsed_ms={}",
            program.to_string_lossy(),
            elapsed.as_millis()
        );
    }
    result
}

pub fn observed_output<C: ReadyCommand>(command: &mut C) -> std::io::Result<Output> {
    let command = command.ready()?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    observed_spawn(command)?.wait_with_output()
}

pub fn observed_status<C: ReadyCommand>(command: &mut C) -> std::io::Result<ExitStatus> {
    observed_spawn(command)?.wait()
}

fn spawn_pipe_reader<R: Read + Send + 'static>(
    mut reader: R,
    closed: Arc<(Mutex<u8>, Condvar)>,
) -> (
    std::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
    thread::JoinHandle<()>,
) {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let handle = thread::spawn(move || {
        let mut bytes = Vec::new();
        let result = reader.read_to_end(&mut bytes).map(|_| bytes);
        let (lock, cvar) = &*closed;
        *lock.lock().unwrap_or_else(|error| error.into_inner()) += 1;
        cvar.notify_one();
        let _ = tx.send(result);
    });
    (rx, handle)
}

fn finish_pipe_reader(
    receiver: std::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
    handle: thread::JoinHandle<()>,
    ctx: &str,
    stream: &str,
    deadline: Option<Instant>,
) -> Result<Vec<u8>, String> {
    let wait = deadline.map_or(PIPE_READER_JOIN_TIMEOUT, |deadline| {
        PIPE_READER_JOIN_TIMEOUT.min(deadline.saturating_duration_since(Instant::now()))
    });
    match receiver.recv_timeout(wait) {
        Ok(result) => {
            handle
                .join()
                .map_err(|_| format!("{ctx}: {stream} reader panicked"))?;
            result.map_err(|error| format!("{ctx}: read {stream}: {error}"))
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(format!(
            "{ctx}: {stream} pipe remained open more than {}s after child exit; reader detached",
            PIPE_READER_JOIN_TIMEOUT.as_secs()
        )),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            let _ = handle.join();
            Err(format!("{ctx}: {stream} reader disconnected"))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SurvivingProcess {
    pub pid: u32,
    pub process_group: u32,
    pub start_token: Option<String>,
    pub outstanding: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundedCommandError {
    Failed(String),
    TerminationUnproven {
        message: String,
        survivor: SurvivingProcess,
    },
}

impl std::fmt::Display for BoundedCommandError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(message) | Self::TerminationUnproven { message, .. } => {
                f.write_str(message)
            }
        }
    }
}

pub fn bounded_command_output<C: ReadyCommand>(
    command: &mut C,
    timeout: Duration,
    ctx: &str,
) -> Result<Output, String> {
    ready_and_run(command, timeout, ctx, None).map_err(|error| error.to_string())
}

pub fn bounded_command_output_reaped<C: ReadyCommand>(
    command: &mut C,
    timeout: Duration,
    ctx: &str,
    reap_deadline: &dyn Fn() -> Instant,
) -> Result<Output, BoundedCommandError> {
    ready_and_run(command, timeout, ctx, Some(reap_deadline))
}

#[derive(Clone, Copy)]
struct Bound {
    timeout: Duration,
    deadline: Instant,
}

impl Bound {
    fn starting_now(timeout: Duration) -> Self {
        Self {
            timeout,
            deadline: Instant::now() + timeout,
        }
    }
}

fn ready_and_run<C: ReadyCommand>(
    command: &mut C,
    timeout: Duration,
    ctx: &str,
    reap_deadline: Option<&dyn Fn() -> Instant>,
) -> Result<Output, BoundedCommandError> {
    let bound = Bound::starting_now(timeout);
    let mut stopped = None;
    let command = command
        .ready_with(&mut |check| {
            run_bounded(check, bound, ctx, reap_deadline).map_err(|error| {
                let message = error.to_string();
                stopped = Some(error);
                std::io::Error::other(message)
            })
        })
        .map_err(|error| {
            stopped
                .take()
                .unwrap_or_else(|| BoundedCommandError::Failed(format!("{ctx}: {error}")))
        })?;
    run_bounded(command, bound, ctx, reap_deadline)
}

// WHY: the checks wait on git, so an async caller must not run them on a runtime thread.
pub async fn ready_within<C: ReadyCommand + Send + 'static>(
    command: C,
    timeout: Duration,
) -> std::io::Result<(Command, Duration)> {
    tokio::task::spawn_blocking(move || {
        let bound = Bound::starting_now(timeout);
        let command = command.into_ready_with(&mut |check| {
            run_bounded(check, bound, "checking git's settings", None).map_err(|error| {
                let kind = if Instant::now() >= bound.deadline {
                    std::io::ErrorKind::TimedOut
                } else {
                    std::io::ErrorKind::Other
                };
                std::io::Error::new(kind, error.to_string())
            })
        })?;
        Ok((
            command,
            bound.deadline.saturating_duration_since(Instant::now()),
        ))
    })
    .await
    .map_err(std::io::Error::other)?
}

// WHY: this forces fork, which holds every malloc zone lock on macOS, so only Linux
// callers use it.
pub fn keep_files_private(command: &mut Command) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o077);
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = command;
}

fn run_bounded(
    command: &mut Command,
    Bound { timeout, deadline }: Bound,
    ctx: &str,
    reap_deadline: Option<&dyn Fn() -> Instant>,
) -> Result<Output, BoundedCommandError> {
    let failed = |error: String| BoundedCommandError::Failed(error);
    if Instant::now() >= deadline {
        return Err(failed(format!(
            "{ctx} timed out after {}s and was killed before it started",
            timeout.as_secs_f64()
        )));
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // WHY: `process_group` rides `posix_spawn`, while any `pre_exec` closure
        // forces `fork()`.
        command.process_group(0);
    }

    let mut child = observed_spawn(command).map_err(|e| failed(format!("{ctx}: {e}")))?;
    // WHY: read before any kill, because afterwards only the token tells a
    // survivor from a reuse of its pid.
    let start_token =
        reap_deadline.and_then(|_| cairn_common::process_identity::process_start_token(child.id()));
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let closed = Arc::new((Mutex::new(0_u8), Condvar::new()));
    let (stdout_rx, stdout_reader) = spawn_pipe_reader(stdout, closed.clone());
    let (stderr_rx, stderr_reader) = spawn_pipe_reader(stderr, closed.clone());

    let mut pipe_deadline = None;
    let mut poll_ms = 1;
    let mut pipes_closed_seen = false;
    let (status, timed_out) = loop {
        match child
            .try_wait()
            .map_err(|e| failed(format!("{ctx}: {e}")))?
        {
            Some(status) => break (status, false),
            None if Instant::now() >= deadline => {
                kill_group(&mut child);
                let Some(reap_deadline) = reap_deadline else {
                    let status = child.wait().map_err(|e| failed(format!("{ctx}: {e}")))?;
                    break (status, true);
                };
                let reap_by = reap_deadline();
                match reap_within(&mut child, reap_by) {
                    Ok(status) => {
                        pipe_deadline = Some(reap_by);
                        break (status, true);
                    }
                    Err(outstanding) => {
                        let pid = child.id();
                        thread::spawn(move || {
                            let _ = child.wait();
                        });
                        return Err(BoundedCommandError::TerminationUnproven {
                            message: format!(
                                "{ctx} timed out after {}s and was killed, but its termination \
                                 was not proven before the reap bound: {outstanding}",
                                timeout.as_secs_f64()
                            ),
                            survivor: SurvivingProcess {
                                pid,
                                process_group: pid,
                                start_token,
                                outstanding,
                            },
                        });
                    }
                }
            }
            None => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let (lock, cvar) = &*closed;
                let guard = lock.lock().unwrap_or_else(|error| error.into_inner());
                if *guard < 2 {
                    let (guard, _) = cvar
                        .wait_timeout(guard, Duration::from_millis(poll_ms).min(remaining))
                        .unwrap_or_else(|error| error.into_inner());
                    if *guard >= 2 && !pipes_closed_seen {
                        pipes_closed_seen = true;
                        poll_ms = 1;
                        continue;
                    }
                } else if !pipes_closed_seen {
                    pipes_closed_seen = true;
                    poll_ms = 1;
                    continue;
                } else {
                    drop(guard);
                    thread::sleep(Duration::from_millis(poll_ms).min(remaining));
                }
                poll_ms = next_poll_ms(poll_ms);
            }
        }
    };
    let stdout = finish_pipe_reader(stdout_rx, stdout_reader, ctx, "stdout", pipe_deadline)
        .map_err(failed)?;
    let stderr = finish_pipe_reader(stderr_rx, stderr_reader, ctx, "stderr", pipe_deadline)
        .map_err(failed)?;
    if timed_out {
        return Err(failed(format!(
            "{ctx} timed out after {}s and was killed",
            timeout.as_secs_f64()
        )));
    }
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn next_poll_ms(ms: u64) -> u64 {
    ms.saturating_mul(2).min(25)
}

fn kill_group(child: &mut Child) {
    #[cfg(unix)]
    unsafe {
        libc::kill(-(child.id() as i32), libc::SIGKILL);
    }
    let _ = child.kill();
}

// WHY: reap the leader first. Darwin answers a group probe with EPERM, not
// ESRCH, while the group holds only its unreaped zombie leader.
fn reap_within(child: &mut Child, reap_by: Instant) -> Result<ExitStatus, String> {
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() >= reap_by => {
                return Err(format!("leader pid {} was not reaped", child.id()));
            }
            Ok(None) => thread::sleep(Duration::from_millis(10)),
            Err(error) => return Err(format!("waiting on leader pid {}: {error}", child.id())),
        }
    };
    #[cfg(unix)]
    {
        let group = child.id();
        loop {
            match cairn_common::process_identity::process_group_members(group) {
                Ok(members) if members.is_empty() => break,
                outcome if Instant::now() >= reap_by => {
                    return Err(match outcome {
                        Ok(members) => format!(
                            "process group {group} still held {} live process(es): {}",
                            members.len(),
                            members
                                .iter()
                                .map(|member| member.pid.to_string())
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                        Err(error) => {
                            format!("process group {group} membership unreadable: {error}")
                        }
                    });
                }
                _ => {
                    unsafe {
                        libc::kill(-(group as i32), libc::SIGKILL);
                    }
                    thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }
    Ok(status)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn observed_output_and_status_answer_as_std_does_and_are_accounted() {
        let output =
            observed_output(Command::new("sh").args(["-c", "echo out; echo err >&2; exit 3"]))
                .unwrap();
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stdout, b"out\n");
        assert_eq!(output.stderr, b"err\n");
        assert!(
            spawn_stats().longest_recent.is_some(),
            "the spawn is in the recent-spawn record"
        );

        let status = observed_status(Command::new("sh").args(["-c", "exit 0"])).unwrap();
        assert!(status.success());
        let refused = observed_output(&mut Command::new("/nonexistent/cairn-test-binary"));
        assert!(
            refused.is_err(),
            "a spawn that fails is an error, as with std"
        );
        assert_eq!(
            spawn_stats().in_flight,
            0,
            "nothing is left in flight once a spawn returns, failed or not"
        );
    }

    #[test]
    fn the_child_leads_its_own_group_and_a_timeout_reaps_it() {
        let temp = tempfile::tempdir().unwrap();
        let pids = temp.path().join("pids");
        let script = format!(
            "/bin/sleep 30 & echo \"$$ $!\" > '{}.tmp' && mv '{0}.tmp' '{0}'; wait",
            pids.display()
        );
        let run = thread::spawn(move || {
            let mut command = Command::new("/bin/sh");
            command.args(["-c", &script]);
            bounded_command_output(&mut command, Duration::from_secs(2), "probe")
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        let recorded = loop {
            if let Ok(recorded) = std::fs::read_to_string(&pids) {
                break recorded;
            }
            assert!(Instant::now() < deadline, "child never recorded its pids");
            thread::sleep(Duration::from_millis(10));
        };
        let mut recorded = recorded
            .split_whitespace()
            .map(|pid| pid.parse::<i32>().unwrap());
        let (shell, grandchild) = (recorded.next().unwrap(), recorded.next().unwrap());
        assert_eq!(unsafe { libc::getpgid(shell) }, shell);
        assert_eq!(unsafe { libc::getpgid(grandchild) }, shell);

        let error = run.join().unwrap().unwrap_err();
        assert!(error.contains("timed out"), "{error}");
        let deadline = Instant::now() + Duration::from_secs(5);
        while unsafe { libc::kill(grandchild, 0) } == 0 {
            assert!(Instant::now() < deadline, "grandchild survived the timeout");
            thread::sleep(Duration::from_millis(20));
        }
    }

    struct Checked {
        check: Command,
        command: Command,
    }

    impl Checked {
        fn new(check: &str, marker: &std::path::Path) -> Self {
            let shell = |script: &str| {
                let mut command = Command::new("/bin/sh");
                command.args(["-c", script]);
                command
            };
            Self {
                check: shell(check),
                command: shell(&format!("echo ran > '{}'; sleep 30", marker.display())),
            }
        }
    }

    impl ReadyCommand for Checked {
        fn ready_with(
            &mut self,
            run: &mut cairn_common::git_command::RunCheck<'_>,
        ) -> std::io::Result<&mut Command> {
            run(&mut self.check)?;
            Ok(&mut self.command)
        }

        fn into_ready_with(
            mut self,
            run: &mut cairn_common::git_command::RunCheck<'_>,
        ) -> std::io::Result<Command> {
            self.ready_with(run)?;
            Ok(self.command)
        }
    }

    #[test]
    fn a_stalled_check_ends_at_the_commands_own_timeout_and_the_command_never_starts() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("ran");
        let timeout = Duration::from_millis(500);
        let started = Instant::now();
        let plain = bounded_command_output(
            &mut Checked::new("exec sleep 30", &marker),
            timeout,
            "git fetch",
        )
        .unwrap_err();
        let reaped = bounded_command_output_reaped(
            &mut Checked::new("exec sleep 30", &marker),
            timeout,
            "git fetch",
            &|| Instant::now() + Duration::from_secs(5),
        )
        .unwrap_err()
        .to_string();
        for error in [plain, reaped] {
            assert_eq!(error, "git fetch timed out after 0.5s and was killed");
        }
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(!marker.exists());
    }

    #[test]
    fn a_check_and_its_command_share_one_timeout() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("ran");
        let started = Instant::now();
        let error = bounded_command_output(
            &mut Checked::new("sleep 1", &marker),
            Duration::from_secs(2),
            "git fetch",
        )
        .unwrap_err();
        assert_eq!(error, "git fetch timed out after 2s and was killed");
        assert!(marker.exists());
        assert!(
            started.elapsed() < Duration::from_millis(2900),
            "the command got a whole timeout of its own: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn an_async_caller_gets_the_time_its_checks_left_or_a_timeout() {
        let temp = tempfile::tempdir().unwrap();
        let marker = temp.path().join("ran");
        let checked = Checked::new("sleep 0.2", &marker);
        let (_, left) = ready_within(checked, Duration::from_secs(20))
            .await
            .unwrap();
        assert!(left < Duration::from_millis(19_800), "{left:?}");
        let stalled = Checked::new("exec sleep 30", &marker);
        let error = ready_within(stalled, Duration::from_millis(300))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(!marker.exists());
    }

    #[test]
    fn polling_backoff_caps_without_resetting() {
        let mut ms = 1;
        for expected in [1, 2, 4, 8, 16, 25, 25, 25] {
            assert_eq!(ms, expected);
            ms = next_poll_ms(ms);
        }
        assert_eq!(next_poll_ms(u64::MAX), 25);
    }

    #[test]
    fn bounded_fast_exit_preserves_output_and_status_without_cleanup() {
        let output = bounded_command_output_reaped(
            Command::new("/bin/sh").args(["-c", "printf out; printf err >&2; exit 3"]),
            Duration::from_secs(5),
            "fast exit",
            &|| panic!("a completed child needs no timeout cleanup"),
        )
        .unwrap();
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stdout, b"out");
        assert_eq!(output.stderr, b"err");
    }

    #[test]
    fn child_exit_is_reaped_even_when_a_descendant_retains_both_pipes() {
        let output = bounded_command_output(
            Command::new("/bin/sh").args([
                "-c",
                "parent=$$; (while kill -0 \"$parent\" 2>/dev/null; do /bin/sleep 0.01; done; printf descendant; printf retained >&2) & exit 0",
            ]),
            Duration::from_secs(5),
            "retained pipes",
        )
        .unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"descendant");
        assert_eq!(output.stderr, b"retained");
    }

    #[test]
    fn child_can_close_both_pipes_before_finishing() {
        let temp = tempfile::tempdir().unwrap();
        let closed = temp.path().join("closed");
        let release = temp.path().join("release");
        let script = format!(
            "exec 1>&- 2>&-; touch '{}'; while test ! -f '{}'; do /bin/sleep 0.01; done; exit 7",
            closed.display(),
            release.display(),
        );
        let run = thread::spawn(move || {
            bounded_command_output(
                Command::new("/bin/sh").args(["-c", &script]),
                Duration::from_secs(5),
                "early EOF",
            )
        });
        let guard = Instant::now() + Duration::from_secs(5);
        while !closed.exists() {
            assert!(Instant::now() < guard, "child never closed its pipes");
            thread::sleep(Duration::from_millis(1));
        }
        std::fs::write(release, b"").unwrap();
        let output = run.join().unwrap().unwrap();
        assert_eq!(output.status.code(), Some(7));
        assert!(output.stdout.is_empty());
        assert!(output.stderr.is_empty());
    }

    #[test]
    fn spawns_are_recorded_after_they_finish() {
        let mut command = Command::new("/usr/bin/true");
        observed_spawn(&mut command).unwrap().wait().unwrap();
        let stats = spawn_stats();
        assert!(stats.longest_recent.is_some());
    }
}
