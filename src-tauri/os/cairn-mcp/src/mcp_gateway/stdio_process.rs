use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWrite};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::{oneshot, watch};

pub(super) const EXIT_GRACE: Duration = Duration::from_secs(3);

const STDERR_DRAIN: Duration = Duration::from_millis(500);

const STDERR_TAIL_LINES: usize = 20;
const STDERR_LINE_CHARS: usize = 512;
const STDERR_LINE_BYTES: usize = 4 * STDERR_LINE_CHARS;

pub(super) struct ServerProcess {
    pub stdout: ChildStdout,
    pub stdin: ReleasingStdin,
    pub watch: Arc<ProcessWatch>,
}

pub(super) fn spawn(server: &str, mut cmd: Command) -> io::Result<ServerProcess> {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // WHY: a backstop for a runtime torn down under the supervisor, which
        // otherwise kills the child itself.
        .kill_on_drop(true);
    let mut child = cmd.spawn()?;
    let missing = |pipe: &str| io::Error::other(format!("spawned child has no {pipe} pipe"));
    let stdin = child.stdin.take().ok_or_else(|| missing("stdin"))?;
    let stdout = child.stdout.take().ok_or_else(|| missing("stdout"))?;
    let stderr = child.stderr.take().ok_or_else(|| missing("stderr"))?;

    let watch = Arc::new(ProcessWatch::new(child.id()));
    let (release, released) = oneshot::channel();
    let reader = cairn_common::task::spawn(read_stderr(server.to_string(), stderr, watch.clone()));
    cairn_common::task::spawn(supervise(child, watch.clone(), released, reader));
    Ok(ServerProcess {
        stdout,
        stdin: ReleasingStdin {
            inner: stdin,
            _release: release,
        },
        watch,
    })
}

pub(super) struct ReleasingStdin {
    inner: ChildStdin,
    _release: oneshot::Sender<()>,
}

impl AsyncWrite for ReleasingStdin {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProcessExit {
    pub status: String,
    pub at_ms: u64,
}

pub(super) struct ProcessWatch {
    pid: Option<u32>,
    state: Mutex<ProcessState>,
    exited: watch::Sender<bool>,
}

#[derive(Default)]
struct ProcessState {
    exit: Option<ProcessExit>,
    stderr: StderrTail,
}

impl ProcessWatch {
    fn new(pid: Option<u32>) -> Self {
        Self {
            pid,
            state: Mutex::default(),
            exited: watch::channel(false).0,
        }
    }

    pub fn pid(&self) -> Option<u32> {
        self.pid
    }

    pub fn exit(&self) -> Option<ProcessExit> {
        self.state.lock().unwrap().exit.clone()
    }

    pub fn stderr_tail(&self) -> Vec<String> {
        self.state.lock().unwrap().stderr.lines()
    }

    pub async fn settle(&self, within: Duration) -> Option<ProcessExit> {
        let mut exited = self.exited.subscribe();
        let _ = tokio::time::timeout(within, exited.wait_for(|exited| *exited)).await;
        self.exit()
    }

    fn record_exit(&self, status: String) {
        self.state.lock().unwrap().exit = Some(ProcessExit {
            status,
            at_ms: now_ms(),
        });
        self.exited.send_replace(true);
    }

    fn push_stderr(&self, bytes: &[u8]) -> Vec<String> {
        self.state.lock().unwrap().stderr.push(bytes)
    }

    fn finish_stderr(&self) -> Option<String> {
        self.state.lock().unwrap().stderr.finish()
    }
}

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

async fn supervise(
    mut child: Child,
    watch: Arc<ProcessWatch>,
    released: oneshot::Receiver<()>,
    reader: tokio::task::JoinHandle<()>,
) {
    let on_its_own = tokio::select! {
        status = child.wait() => Some(status),
        _ = released => None,
    };
    let status = match on_its_own {
        Some(status) => describe_exit(&status),
        None => match tokio::time::timeout(EXIT_GRACE, child.wait()).await {
            Ok(status) => describe_exit(&status),
            Err(_) => {
                let _ = child.start_kill();
                let status = child.wait().await;
                format!(
                    "stopped by Cairn: still running {}s after its connection was released ({})",
                    EXIT_GRACE.as_secs(),
                    describe_exit(&status)
                )
            }
        },
    };
    let _ = tokio::time::timeout(STDERR_DRAIN, reader).await;
    watch.record_exit(status);
}

fn describe_exit(status: &io::Result<ExitStatus>) -> String {
    match status {
        Ok(status) => match status.code() {
            Some(code) => format!("exited with code {code}"),
            None => describe_signal(status),
        },
        Err(error) => format!("ended with an unknown status ({error})"),
    }
}

#[cfg(unix)]
fn describe_signal(status: &ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    let Some(signal) = status.signal() else {
        return status.to_string();
    };
    let name = match signal {
        1 => " (SIGHUP)",
        2 => " (SIGINT)",
        6 => " (SIGABRT)",
        9 => " (SIGKILL)",
        11 => " (SIGSEGV)",
        13 => " (SIGPIPE)",
        15 => " (SIGTERM)",
        _ => "",
    };
    format!("killed by signal {signal}{name}")
}

#[cfg(not(unix))]
fn describe_signal(status: &ExitStatus) -> String {
    status.to_string()
}

async fn read_stderr(server: String, mut stderr: ChildStderr, watch: Arc<ProcessWatch>) {
    let mut buf = [0u8; 4096];
    loop {
        match stderr.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                for line in watch.push_stderr(&buf[..read]) {
                    log_stderr_line(&server, line);
                }
            }
        }
    }
    if let Some(line) = watch.finish_stderr() {
        log_stderr_line(&server, line);
    }
}

fn log_stderr_line(server: &str, line: String) {
    log::debug!(
        "MCP server '{server}' stderr: {}",
        super::scrubbed_for_log(line)
    );
}

#[derive(Default)]
struct StderrTail {
    lines: VecDeque<String>,
    partial: Vec<u8>,
    partial_overflowed: bool,
}

impl StderrTail {
    fn push(&mut self, mut bytes: &[u8]) -> Vec<String> {
        let mut completed = Vec::new();
        while let Some(newline) = bytes.iter().position(|&byte| byte == b'\n') {
            self.extend_partial(&bytes[..newline]);
            completed.extend(self.take_line());
            bytes = &bytes[newline + 1..];
        }
        self.extend_partial(bytes);
        completed
    }

    fn finish(&mut self) -> Option<String> {
        self.take_line()
    }

    fn lines(&self) -> Vec<String> {
        self.lines.iter().cloned().collect()
    }

    fn extend_partial(&mut self, bytes: &[u8]) {
        let room = STDERR_LINE_BYTES.saturating_sub(self.partial.len());
        self.partial
            .extend_from_slice(&bytes[..bytes.len().min(room)]);
        self.partial_overflowed |= bytes.len() > room;
    }

    fn take_line(&mut self) -> Option<String> {
        let text = String::from_utf8_lossy(&self.partial);
        let text = text.trim_end_matches('\r');
        let mut line: String = text.chars().take(STDERR_LINE_CHARS).collect();
        if self.partial_overflowed || text.chars().nth(STDERR_LINE_CHARS).is_some() {
            line.push_str(" …[line truncated]");
        }
        self.partial.clear();
        self.partial_overflowed = false;
        if line.trim().is_empty() {
            return None;
        }
        self.lines.push_back(line.clone());
        while self.lines.len() > STDERR_TAIL_LINES {
            self.lines.pop_front();
        }
        Some(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stderr_tail_splits_chunks_into_lines_across_reads() {
        let mut tail = StderrTail::default();
        assert!(tail.push(b"start").is_empty());
        assert_eq!(
            tail.push(b"ing up\r\nready\n\nfail"),
            ["starting up", "ready"]
        );
        assert_eq!(tail.finish().as_deref(), Some("fail"));
        assert_eq!(tail.lines(), ["starting up", "ready", "fail"]);
        assert_eq!(tail.finish(), None, "nothing is left to flush");
    }

    #[test]
    fn stderr_tail_is_bounded_in_lines_and_line_length() {
        let mut tail = StderrTail::default();
        for line in 0..(STDERR_TAIL_LINES + 5) {
            tail.push(format!("line {line}\n").as_bytes());
        }
        let lines = tail.lines();
        assert_eq!(lines.len(), STDERR_TAIL_LINES);
        assert_eq!(lines[0], "line 5", "the oldest lines are dropped first");

        for _ in 0..100 {
            tail.push(&[b'x'; 4096]);
        }
        assert!(tail.partial.len() <= STDERR_LINE_BYTES);
        let flood = tail.finish().unwrap();
        assert!(flood.ends_with("…[line truncated]"), "{flood}");
        assert!(flood.chars().count() < STDERR_LINE_CHARS + 32);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_exit_is_recorded_with_its_code_and_last_stderr() {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "echo 'fatal: config missing' >&2; exit 3"]);
        let process = spawn("exits", cmd).unwrap();
        let exit = process
            .watch
            .settle(Duration::from_secs(10))
            .await
            .expect("exit recorded");
        assert_eq!(exit.status, "exited with code 3");
        assert_eq!(process.watch.stderr_tail(), ["fatal: config missing"]);
    }
}
