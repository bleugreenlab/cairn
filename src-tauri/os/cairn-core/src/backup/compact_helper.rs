use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin};
use tokio::sync::watch;

use super::db_job::{compact_and_verify, Compacted};
use cairn_core_base::storage::TURSO_MIGRATIONS;

#[doc(hidden)]
pub const HELPER_FLAG: &str = "--cairn-backup-compact-helper";
#[doc(hidden)]
pub const PARENT_GONE_EXIT: i32 = 3;
const STDERR_TAIL_BYTES: usize = 4096;

#[doc(hidden)]
#[derive(Debug, Serialize, Deserialize)]
pub struct Request {
    pub build: String,
    pub clone: PathBuf,
    pub out: PathBuf,
    pub headroom: u64,
}

impl Request {
    pub fn new(clone: &Path, out: &Path, headroom: u64) -> Self {
        Self {
            build: build(),
            clone: clone.to_path_buf(),
            out: out.to_path_buf(),
            headroom,
        }
    }
}

fn build() -> String {
    format!(
        "{} {} {}",
        env!("CARGO_PKG_VERSION"),
        cairn_checkenv::implementation_identity(),
        TURSO_MIGRATIONS
            .last()
            .map_or("none", |migration| migration.version()),
    )
}

pub fn dispatch() -> Option<i32> {
    (std::env::args_os().nth(1)? == HELPER_FLAG).then(serve)
}

fn serve() -> i32 {
    let outcome = read_request().and_then(|request| {
        watch_parent()?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("start the compaction runtime: {error}"))?
            .block_on(compact_and_verify(
                request.clone,
                request.out,
                request.headroom,
            ))
    });
    let written = serde_json::to_string(&outcome)
        .map_err(std::io::Error::other)
        .and_then(|reply| writeln!(std::io::stdout(), "\n{reply}"));
    match written {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("report the compaction's result: {error}");
            1
        }
    }
}

fn read_request() -> Result<Request, String> {
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .map_err(|error| format!("read the compaction request: {error}"))?;
    let request: Request = serde_json::from_str(&line)
        .map_err(|error| format!("parse the compaction request: {error}"))?;
    let own = build();
    if request.build != own {
        return Err(format!(
            "Cairn was updated on disk while it was running, so the compaction was not \
             started; restart Cairn to back up again (running {}, on disk {own})",
            request.build
        ));
    }
    Ok(request)
}

// WHY: the parent holds this pipe open and writes nothing more, so its end is the one
// sign of the parent's death that every platform gives.
fn watch_parent() -> Result<(), String> {
    std::thread::Builder::new()
        .name("backup-parent".into())
        .spawn(|| {
            let _ = std::io::stdin().lock().read_to_end(&mut Vec::new());
            std::process::exit(PARENT_GONE_EXIT);
        })
        .map(drop)
        .map_err(|error| format!("watch the backup's process: {error}"))
}

// WHY: on Linux this names the running image even after an update replaces the file,
// where the path `current_exe` returns no longer opens.
fn program() -> Result<PathBuf, String> {
    if cfg!(target_os = "linux") {
        return Ok(PathBuf::from("/proc/self/exe"));
    }
    std::env::current_exe().map_err(|error| format!("resolve Cairn's own executable: {error}"))
}

#[doc(hidden)]
#[derive(Debug)]
pub enum Compaction {
    Done(Compacted),
    Cancelled,
    Failed(String),
}

#[doc(hidden)]
pub struct Helper {
    child: Child,
    stdin: ChildStdin,
}

impl Helper {
    pub async fn spawn(request: &Request) -> Result<Self, String> {
        let mut line = serde_json::to_vec(request)
            .map_err(|error| format!("encode the compaction request: {error}"))?;
        line.push(b'\n');
        let mut command = cairn_common::spawn::tokio_command(program()?);
        command
            .arg(HELPER_FLAG)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // WHY: a terminal's Ctrl-C would otherwise end the helper before the daemon has
        // recorded its own shutdown, and the pass would read as failed.
        #[cfg(unix)]
        command.process_group(0);
        let mut child = cairn_common::spawn::spawn_staged(&mut command)
            .await
            .map_err(|error| format!("start the compaction process: {error}"))?;
        let mut stdin = child.stdin.take().expect("stdin is piped");
        // WHY: a child that died before reading breaks this pipe, and its exit status and
        // stderr, which `finish` reports, say why.
        let _ = stdin.write_all(&line).await;
        Ok(Self { child, stdin })
    }

    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    pub async fn finish(self, cancel: watch::Receiver<bool>) -> Compaction {
        let Self { mut child, stdin } = self;
        let mut stdout = child.stdout.take().expect("stdout is piped");
        let stderr = child.stderr.take().expect("stderr is piped");
        let mut output = Vec::new();
        let ended = tokio::select! {
            biased;
            () = cancelled(cancel) => None,
            ended = async {
                tokio::join!(child.wait(), stdout.read_to_end(&mut output), tail(stderr))
            } => Some(ended),
        };
        let Some((status, _, stderr)) = ended else {
            if let Err(error) = child.kill().await {
                log::warn!("backup: could not stop the compaction process: {error}");
            }
            return Compaction::Cancelled;
        };
        drop(stdin);
        reply(&output).unwrap_or_else(|| Compaction::Failed(no_result(status, &stderr)))
    }
}

fn reply(output: &[u8]) -> Option<Compaction> {
    let output = String::from_utf8_lossy(output);
    let line = output.lines().rfind(|line| !line.trim().is_empty())?;
    let outcome: Result<Compacted, String> = serde_json::from_str(line).ok()?;
    Some(outcome.map_or_else(Compaction::Failed, Compaction::Done))
}

fn no_result(status: std::io::Result<ExitStatus>, stderr: &str) -> String {
    let ended = match status {
        Ok(status) => format!("the compaction process ended without a result ({status})"),
        Err(error) => format!("the compaction process could not be waited for: {error}"),
    };
    match stderr.trim() {
        "" => ended,
        stderr => format!("{ended}: {stderr}"),
    }
}

async fn tail(mut from: impl AsyncRead + Unpin) -> String {
    let mut kept = Vec::new();
    let mut chunk = [0u8; 1024];
    while let Ok(read @ 1..) = from.read(&mut chunk).await {
        kept.extend_from_slice(&chunk[..read]);
        let excess = kept.len().saturating_sub(STDERR_TAIL_BYTES);
        kept.drain(..excess);
    }
    String::from_utf8_lossy(&kept).into_owned()
}

async fn cancelled(mut cancel: watch::Receiver<bool>) {
    if cancel.wait_for(|cancelled| *cancelled).await.is_err() {
        std::future::pending::<()>().await;
    }
}

pub(super) async fn compact(
    clone: &Path,
    out: &Path,
    headroom: u64,
    cancel: watch::Receiver<bool>,
) -> Compaction {
    match Helper::spawn(&Request::new(clone, out, headroom)).await {
        Ok(helper) => helper.finish(cancel).await,
        Err(error) => Compaction::Failed(error),
    }
}
