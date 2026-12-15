//! The process behind a stdio MCP connection, spawned so it can be observed.
//!
//! rmcp's own child-process transport inherits the child's stderr and keeps the
//! child handle private, so once a server process ends nothing can say how: the
//! pooled connection simply starts answering "Transport closed". The gateway
//! spawns the child itself and hands rmcp only its pipes. That keeps the two
//! facts a dead server leaves behind, its exit status and the last thing it
//! wrote to stderr, where the gateway can report them.
//!
//! Owning the child also means owning its cleanup. When the connection is
//! released (its transport dropped, which closes the child's stdin) the child
//! gets [`EXIT_GRACE`] to exit on its own and is then killed, matching what
//! rmcp's transport did on close.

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

/// How long a released child has to exit after its stdin closes before it is
/// killed.
pub(super) const EXIT_GRACE: Duration = Duration::from_secs(3);

/// How long an exited child's stderr reader may keep draining before the exit
/// is recorded without it. A grandchild that inherited the pipe can hold it
/// open indefinitely.
const STDERR_DRAIN: Duration = Duration::from_millis(500);

const STDERR_TAIL_LINES: usize = 20;
const STDERR_LINE_CHARS: usize = 512;
/// Bytes buffered for one stderr line before the rest of it is discarded, so a
/// server that never writes a newline cannot grow the buffer without bound.
const STDERR_LINE_BYTES: usize = 4 * STDERR_LINE_CHARS;

/// A spawned server: the pipes rmcp speaks MCP over, and the watch that
/// outlives them.
pub(super) struct ServerProcess {
    pub stdout: ChildStdout,
    pub stdin: ReleasingStdin,
    pub watch: Arc<ProcessWatch>,
}

/// Spawn `cmd` as an MCP stdio server. `server` labels its stderr in the log.
pub(super) fn spawn(server: &str, mut cmd: Command) -> io::Result<ServerProcess> {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // The supervisor owns the child and kills it itself. This only covers a
        // runtime torn down underneath the supervisor, which would otherwise
        // orphan the process.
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

/// The child's stdin, which releases the child when dropped.
///
/// rmcp drops its transport, and with it this writer, when the connection ends
/// for any reason: cancelled, closed by the peer, or abandoned. Tying the
/// release to the writer means every one of those paths reaches the supervisor
/// without the gateway having to remember to tell it.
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

/// How a server process ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProcessExit {
    pub status: String,
    pub at_ms: u64,
}

/// What is known about one server process, shared by its supervisor, its
/// stderr reader, and the pool entry that reports on it.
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

    /// The exit, waiting up to `within` for one to be recorded. A transport
    /// sees the child's stdout close slightly before the child is reaped, so a
    /// caller that just found the connection closed would otherwise usually
    /// read "still running" for a process that is already gone.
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

/// Wait for the child to exit on its own or to be released, and record how it
/// ended either way.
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
    // Let the reader take in the last lines the child wrote before it died, so
    // anyone woken by the exit sees the stderr that explains it.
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

/// Drain the child's stderr for as long as it is open: into the bounded tail,
/// and into the log line by line. Draining is not optional, since a child
/// whose stderr pipe fills blocks on its next write.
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

/// The last few lines a process wrote to stderr, each bounded.
#[derive(Default)]
struct StderrTail {
    lines: VecDeque<String>,
    partial: Vec<u8>,
    partial_overflowed: bool,
}

impl StderrTail {
    /// Take in a chunk of output, returning each line it completed.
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

    /// End of stream: an unterminated last line still counts.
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

        // A server that never writes a newline cannot grow the buffer.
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
