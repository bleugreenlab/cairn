//! Disk-backed output captures for terminal and process batch owners.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use cairn_db::turso::params;

use crate::storage::{DbResult, LocalDb, RowExt};

mod files;
mod rolling;
pub use rolling::{
    accept_batch_attempt, append_batch, finalize_terminal, finish_batch, finish_released_terminals,
    ownership_guard, prune, read_owner, read_owner_range, release_batch_attempt, BatchCapture,
    CaptureRoots, OutputSnapshot, OutputState,
};
pub(crate) use rolling::{live_batch_writers, spawn_maintenance, WriterBook};

/// PTY data event payload (mirrors Tauri-side PtyDataPayload)
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct PtyDataPayload {
    pub session_id: String,
    pub data: String,
}

/// Say something in a live terminal's transcript from outside its own event
/// handler — into the screen an attached reader sees and the log a post-exit
/// read replays, which is what makes a restart legible to whoever left the
/// terminal running.
///
/// Returns whether a live transcript took the message.
pub fn announce_in_terminal(
    orch: &crate::orchestrator::Orchestrator,
    session_id: &str,
    message: &str,
) -> bool {
    announce_in_terminal_on(
        &orch.pty_state,
        &*orch.services.emitter,
        session_id,
        message,
    )
}

/// [`announce_in_terminal`] from the parts it reads, for a caller that holds
/// them rather than the orchestrator.
pub fn announce_in_terminal_on(
    pty_state: &crate::services::PtyState,
    emitter: &dyn crate::services::EventEmitter,
    session_id: &str,
    message: &str,
) -> bool {
    let transcript = pty_state
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(session_id).cloned())
        .and_then(|session| {
            let session = session.lock().ok()?;
            Some((session.output_buffer.clone()?, session.output_log.clone()?))
        });
    let Some((buffer, log)) = transcript else {
        return false;
    };
    emit_terminal_data(emitter, session_id, message, &buffer, &log);
    true
}

pub fn emit_terminal_data(
    emitter: &dyn crate::services::EventEmitter,
    session_id: &str,
    data: &str,
    buffer: &Arc<Mutex<crate::services::OutputRing>>,
    log: &Arc<Mutex<Option<TerminalLog>>>,
) {
    let _ = emitter.emit(
        "pty-data",
        serde_json::to_value(PtyDataPayload {
            session_id: session_id.to_string(),
            data: data.to_string(),
        })
        .unwrap_or_default(),
    );
    if let Ok(mut buf_guard) = buffer.lock() {
        buf_guard.push(data.as_bytes());
    }
    // Tee the same bytes the ring buffer received to the retained capture, so a
    // post-exit read shows exactly what a live read displayed — including
    // synthetic Cairn messages (fence denials, restart notices), not just raw PTY
    // output. A capture that could not be opened records why instead.
    if let Ok(mut guard) = log.lock() {
        if let Some(terminal_log) = guard.as_mut() {
            terminal_log.append(data.as_bytes());
            terminal_log.announce_progress();
        }
    }
}

/// The most often one terminal capture announces its progress.
const PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

/// Announces `execution-output-progress` for one registered terminal capture,
/// the same event a batch item's capture emits, so a viewer follows every
/// owner's output through one path. A chatty process is announced at most once
/// per [`PROGRESS_INTERVAL`], and the last chunk of a burst always gets a
/// trailing announcement, so a viewer never stops short of what was written.
pub struct ProgressFeed {
    uri: String,
    generation: String,
    emitter: Arc<dyn crate::services::EventEmitter>,
    state: Arc<Mutex<FeedState>>,
}

#[derive(Default)]
struct FeedState {
    committed: u64,
    announced: u64,
    last_at: Option<std::time::Instant>,
    trailing: bool,
}

impl ProgressFeed {
    pub fn new(
        uri: String,
        generation: String,
        emitter: Arc<dyn crate::services::EventEmitter>,
    ) -> Self {
        Self {
            uri,
            generation,
            emitter,
            state: Arc::default(),
        }
    }

    fn emit(
        emitter: &dyn crate::services::EventEmitter,
        uri: &str,
        generation: &str,
        committed: u64,
    ) {
        let _ = emitter.emit(
            "execution-output-progress",
            serde_json::json!({
                "uri": uri,
                "generation": generation,
                "committedOffset": committed,
            }),
        );
    }

    /// The capture now holds `committed` logical bytes.
    fn advance(&self, committed: u64) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state.committed = committed;
        if committed <= state.announced {
            return;
        }
        let now = std::time::Instant::now();
        let wait = state.last_at.map_or(std::time::Duration::ZERO, |at| {
            PROGRESS_INTERVAL.saturating_sub(now.duration_since(at))
        });
        let runtime = tokio::runtime::Handle::try_current().ok();
        if wait.is_zero() || runtime.is_none() {
            state.announced = committed;
            state.last_at = Some(now);
            drop(state);
            Self::emit(&*self.emitter, &self.uri, &self.generation, committed);
            return;
        }
        if state.trailing {
            return;
        }
        state.trailing = true;
        drop(state);
        let (uri, generation) = (self.uri.clone(), self.generation.clone());
        let (emitter, state) = (self.emitter.clone(), self.state.clone());
        if let Some(runtime) = runtime {
            cairn_common::task::spawn_on(&runtime, async move {
                tokio::time::sleep(wait).await;
                let committed = {
                    let mut state = state.lock().unwrap_or_else(|error| error.into_inner());
                    state.trailing = false;
                    if state.committed <= state.announced {
                        return;
                    }
                    state.announced = state.committed;
                    state.last_at = Some(std::time::Instant::now());
                    state.committed
                };
                Self::emit(&*emitter, &uri, &generation, committed);
            });
        }
    }
}

/// How long a record is kept past the later of exit and resolution.
pub const RETENTION_SECS: i64 = 7 * 86_400;

/// Compaction cap for a capture. When the file grows past this it is rewritten
/// down to its trailing [`KEEP_BYTES`]: for a long-running process (a dev
/// server) the tail is the valuable part.
const MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Bytes kept when a capture is compacted.
const KEEP_BYTES: u64 = 8 * 1024 * 1024;

/// The first line of a compacted capture. It carries the running total of
/// dropped bytes, so the file states its own truncation even when the runner
/// stopped before the record was finalized, and a reopened capture resumes the
/// count.
const COMPACTED_PREFIX: &str = "=== compacted: ";
const COMPACTED_SUFFIX: &str = " earlier bytes dropped ===\n";

/// Records deleted per prune page.
const PRUNE_PAGE_ROWS: i64 = 64;
/// Pages one prune pass walks at most.
const PRUNE_PAGES: usize = 16;

const OUTPUT_DIR: &str = cairn_common::home_retention::EXECUTION_OUTPUTS_DIR;

/// Where retained captures live: `<cairn_home>/execution-outputs`.
///
/// Derived from the scratch root's parent, which is the Cairn home in
/// production and the per-process private home a test pins, so a test never
/// writes into the machine's real home.
pub fn output_root() -> PathBuf {
    let scratch = cairn_common::scratch::scratch_root();
    scratch
        .parent()
        .map(|home| home.join(OUTPUT_DIR))
        .unwrap_or_else(|| scratch.join(OUTPUT_DIR))
}

/// A fresh opaque output id.
pub fn mint_output_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Whether `id` has the shape [`mint_output_id`] produces, so an id read from
/// a URI can never name a path outside [`output_root`].
pub fn is_output_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok()
}

/// The capture file of `output_id`.
pub fn output_log_path(output_id: &str) -> PathBuf {
    let name = if is_output_id(output_id) {
        output_id
    } else {
        "invalid"
    };
    output_root().join(format!("{name}.log"))
}

/// The append handle a terminal tees every chunk into.
///
/// File writes are unbuffered, so what was delivered is on disk on every
/// end-of-life path, including a crash where the finalizer never runs. A
/// failure to open or write is recorded rather than raised: teeing never blocks
/// the terminal, and the record says its capture is incomplete.
pub struct TerminalLog {
    output_id: String,
    terminal_id: Option<String>,
    path: PathBuf,
    file: Option<File>,
    build_root: Option<cairn_common::executor_paths::BuildRootDeclaration>,
    budget: u64,
    /// Tracked length, so the cap check is a comparison rather than a `stat`.
    len: u64,
    dropped_bytes: u64,
    failure: Option<String>,
    /// The executor behind this capture does not report the end of its
    /// output, so the capture cannot say it is whole.
    unreported: bool,
    /// A registered terminal capture's progress announcements; a batch
    /// item's writer announces its own.
    progress: Option<ProgressFeed>,
}

/// What a capture can say about itself when it ends.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CaptureSummary {
    pub dropped_bytes: u64,
    pub bytes: u64,
    pub failure: Option<String>,
    pub unreported: bool,
}

impl TerminalLog {
    /// Open (append) the capture of `output_id`, creating the output root.
    /// Reopening a non-empty capture (a recovery restart or a re-adoption of the
    /// same terminal) writes a separator first, so the two processes' output
    /// stays distinguishable.
    pub fn open(output_id: &str) -> Self {
        Self::open_path(output_id, output_log_path(output_id), true, None)
    }

    fn open_path(
        output_id: &str,
        path: PathBuf,
        separator: bool,
        build_root: Option<cairn_common::executor_paths::BuildRootDeclaration>,
    ) -> Self {
        let mut log = Self {
            output_id: output_id.to_string(),
            terminal_id: None,
            path,
            file: None,
            budget: if build_root.is_some() {
                rolling::BUILD_BUDGET
            } else {
                rolling::HOME_BUDGET
            },
            build_root,
            len: 0,
            dropped_bytes: 0,
            failure: None,
            unreported: false,
            progress: None,
        };
        if let Err(error) = log.reopen() {
            log.failure = Some(format!("could not open the capture: {error}"));
            return log;
        }
        if separator && log.len > 0 {
            let marker = format!(
                "\n=== session restarted {} ===\n",
                chrono::Utc::now().to_rfc3339()
            );
            log.append(marker.as_bytes());
        }
        log
    }

    fn reopen(&mut self) -> std::io::Result<()> {
        let (path, name) = files::split_path(&self.path)?;
        let dir = files::Directory::open(path, self.build_root.as_ref(), true)?;
        let file = dir.append(name)?;
        self.len = file.metadata()?.len();
        self.dropped_bytes = dir.read(name).ok().map_or(0, dropped_from_file);
        self.file = Some(file);
        Ok(())
    }

    pub fn output_id(&self) -> &str {
        &self.output_id
    }

    /// Append one delivered chunk, compacting past the cap.
    pub fn append(&mut self, bytes: &[u8]) {
        for bytes in bytes.chunks((KEEP_BYTES - 96) as usize) {
            if self.file.is_none() {
                if let Err(error) = self.reopen() {
                    self.failure.get_or_insert_with(|| error.to_string());
                    return;
                }
            }
            if self.len.saturating_add(bytes.len() as u64) > MAX_BYTES {
                self.compact();
                if self.len.saturating_add(bytes.len() as u64) > MAX_BYTES {
                    self.failure.get_or_insert_with(|| {
                        "output capture could not compact within its byte limit".to_owned()
                    });
                    return;
                }
            }
            let Some(file) = self.file.as_mut() else {
                return;
            };
            let result = rolling::verify(self.build_root.as_ref()).and_then(|()| {
                rolling::with_growth(&self.path, self.budget, bytes.len() as u64, || {
                    file.write_all(bytes)
                })
            });
            if let Err(error) = result {
                self.failure.get_or_insert_with(|| error.to_string());
                self.len = file.metadata().map_or(self.len, |meta| meta.len());
                self.file = None;
                return;
            }
            self.len += bytes.len() as u64;
        }
    }

    /// Announce the logical bytes committed so far to whoever follows this
    /// capture, when it has a progress feed.
    pub fn announce_progress(&self) {
        if let Some(feed) = &self.progress {
            feed.advance(rolling::committed_offset(self.len, self.dropped_bytes));
        }
    }

    /// Announce this capture's progress through `feed` from now on.
    pub fn with_progress(mut self, feed: ProgressFeed) -> Self {
        self.progress = Some(feed);
        self
    }

    pub fn flush(&mut self) {
        if let Some(file) = self.file.as_mut() {
            let _ = file.flush();
        }
    }

    pub fn summary(&self) -> CaptureSummary {
        CaptureSummary {
            dropped_bytes: self.dropped_bytes,
            bytes: self.len,
            failure: self.failure.clone(),
            unreported: self.unreported,
        }
    }

    /// Record a reason this capture may not hold everything its terminal
    /// produced, beside any it already has.
    pub fn mark_incomplete(&mut self, reason: &str) {
        self.failure = Some(match self.failure.take() {
            Some(earlier) => format!("{earlier}; {reason}"),
            None => reason.to_string(),
        });
    }

    /// Record what the stream behind this capture showed at its exit.
    pub fn settle_stream(&mut self, verdict: StreamVerdict) {
        match verdict {
            StreamVerdict::Whole => {}
            StreamVerdict::Unreported => self.unreported = true,
            StreamVerdict::Short(reason) => self.mark_incomplete(&reason),
        }
    }

    /// Rewrite the file down to its trailing [`KEEP_BYTES`] through a temp-file
    /// swap, then reopen the append handle. Any failure leaves the oversized
    /// file as it was.
    fn compact(&mut self) {
        if rolling::verify(self.build_root.as_ref()).is_err() {
            return;
        }
        self.flush();
        let Ok((dir, name)) = files::split_path(&self.path) else {
            return;
        };
        let Ok(dir) = files::Directory::open(dir, self.build_root.as_ref(), false) else {
            return;
        };
        let Ok(mut src) = dir.read(name) else {
            return;
        };
        let file_len = src.metadata().map(|m| m.len()).unwrap_or(0);
        let keep = KEEP_BYTES.min(file_len);
        let start = file_len - keep;
        if src.seek(SeekFrom::Start(start)).is_err() {
            return;
        }
        let mut tail = Vec::with_capacity(keep as usize);
        if src.read_to_end(&mut tail).is_err() {
            return;
        }
        drop(src);
        // The marker belongs to the file format, not the producer's stream.
        let dropped =
            self.dropped_bytes + start.saturating_sub(rolling::marker_bytes(self.dropped_bytes));
        let marker = format!("{COMPACTED_PREFIX}{dropped}{COMPACTED_SUFFIX}");
        let tmp = self.path.with_extension("log.compacting");
        let Some(tmp) = tmp.file_name() else {
            return;
        };
        let written =
            rolling::with_growth(&self.path, self.budget, marker.len() as u64 + keep, || {
                rolling::verify(self.build_root.as_ref())?;
                let result = (|| {
                    match dir.unlink(tmp) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                    let mut out = dir.create(tmp)?;
                    out.write_all(marker.as_bytes())?;
                    out.write_all(&tail)?;
                    out.flush()?;
                    rolling::verify(self.build_root.as_ref())?;
                    dir.rename(tmp, name)
                })();
                if result.is_err() {
                    let _ = dir.unlink(tmp);
                }
                result
            });
        if written.is_err() {
            return;
        }
        self.len = marker.len() as u64 + tail.len() as u64;
        self.dropped_bytes = dropped;
        self.file = dir.append(name).ok();
    }
}

/// The running total a compacted capture's first line states, or 0.
/// What the runner can vouch for about the executor stream behind a capture.
///
/// An executor numbers a PTY's chunks from 1. One advertising the output end
/// also sends, ahead of the exit, an end naming the last number. A capture can
/// claim to be complete only when that end arrived closed and no number before
/// it went missing: an executor drops what a process writes while its link is
/// down, and an exit announced without the end may have overtaken the final
/// output. From an executor that does not advertise the end, a missing end
/// proves nothing, and completeness is not reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamLedger {
    /// The highest chunk number heard, or `None` before the first chunk of a
    /// stream joined partway through.
    last: Option<u64>,
    missing: u64,
    end: Option<StreamEnd>,
}

/// How a PTY's output ended, as its executor reported it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamEnd {
    /// The PTY closed: nothing follows.
    Closed,
    /// The executor's drain bound passed with the PTY still open.
    StillOpen,
}

/// What a capture can say about the stream behind it once its terminal exits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamVerdict {
    /// Every chunk the executor sent arrived ahead of a closed end.
    Whole,
    /// The executor does not report the end, so completeness is unknown.
    Unreported,
    /// Output may be missing, for the stated reason.
    Short(String),
}

/// The note a capture carries when its exit arrived without the stream's end
/// from an executor that reports one.
const UNCONFIRMED_END_NOTE: &str =
    "the exit arrived without the end of the output, so it may have overtaken the final output";

/// The note a capture carries when the drain bound passed with the PTY open.
const STILL_OPEN_NOTE: &str =
    "the output was still open at the executor's drain bound, so anything written after it is missing";

/// The note a capture carries when its executor went away under it.
const EXECUTOR_LOST_NOTE: &str =
    "the executor went away before the output ended, so the final output may be missing";

/// What a capture whose executor does not report the end says about itself.
pub const UNREPORTED_NOTE: &str =
    "completeness not reported: this terminal's executor predates the output-end marker";

impl StreamLedger {
    /// A capture that listened from before its process's first chunk.
    pub fn from_first_chunk() -> Self {
        Self {
            last: Some(0),
            missing: 0,
            end: None,
        }
    }

    /// A capture that joined a process already running (a re-adoption), which
    /// cannot count the chunks sent before it listened.
    pub fn mid_stream() -> Self {
        Self {
            last: None,
            missing: 0,
            end: None,
        }
    }

    /// Whether the chunk numbered `sequence` is new. A repeated or older number
    /// is refused, so a chunk delivered twice is captured once; a jump counts
    /// the chunks between that never arrived.
    pub fn accept(&mut self, sequence: u64) -> bool {
        match self.last {
            Some(last) if sequence <= last => false,
            Some(last) => {
                self.missing += sequence - last - 1;
                self.last = Some(sequence);
                true
            }
            None => {
                self.last = Some(sequence);
                true
            }
        }
    }

    /// The stream ended at chunk `sequence`; any number up to it not yet heard
    /// never arrived. Only the first end counts.
    pub fn end(&mut self, sequence: u64, end: StreamEnd) {
        if self.end.is_some() {
            return;
        }
        if let Some(last) = self.last {
            self.missing += sequence.saturating_sub(last);
        }
        self.last = Some(self.last.map_or(sequence, |last| last.max(sequence)));
        self.end = Some(end);
    }

    /// What the capture can say about its stream at the exit. `reports_end` is
    /// whether the executor advertises the end; `executor_lost` whether the
    /// exit says the executor went away. A gap in the numbers is lost output
    /// whichever executor sent them.
    pub fn verdict(&self, reports_end: bool, executor_lost: bool) -> StreamVerdict {
        let mut reasons = Vec::new();
        if executor_lost {
            reasons.push(EXECUTOR_LOST_NOTE.to_string());
        } else {
            match (self.end, reports_end) {
                (Some(StreamEnd::Closed), _) | (None, false) => {}
                (Some(StreamEnd::StillOpen), _) => reasons.push(STILL_OPEN_NOTE.to_string()),
                (None, true) => reasons.push(UNCONFIRMED_END_NOTE.to_string()),
            }
        }
        match self.missing {
            0 => {}
            1 => reasons.push("1 output chunk from the executor never arrived".to_string()),
            n => reasons.push(format!("{n} output chunks from the executor never arrived")),
        }
        if !reasons.is_empty() {
            StreamVerdict::Short(reasons.join("; "))
        } else if self.end.is_none() {
            StreamVerdict::Unreported
        } else {
            StreamVerdict::Whole
        }
    }
}

fn read_dropped_bytes(path: &std::path::Path) -> u64 {
    File::open(path).ok().map_or(0, dropped_from_file)
}

fn dropped_from_file(mut file: File) -> u64 {
    let mut head = [0u8; 96];
    let read = file.read(&mut head).unwrap_or(0);
    parse_compacted_marker(&head[..read]).unwrap_or(0)
}

fn parse_compacted_marker(head: &[u8]) -> Option<u64> {
    let line_end = head.iter().position(|byte| *byte == b'\n')?;
    let line = std::str::from_utf8(&head[..=line_end]).ok()?;
    line.strip_prefix(COMPACTED_PREFIX)?
        .strip_suffix(COMPACTED_SUFFIX)?
        .parse()
        .ok()
}

/// Read a capture whole. `None` when the file is gone or empty.
pub fn read_capture(output_id: &str) -> Option<Vec<u8>> {
    let raw = std::fs::read(output_log_path(output_id)).ok()?;
    (!raw.is_empty()).then_some(raw)
}

/// What starts a record's retention clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryBasis {
    /// An issue node or task: the later of exit and the issue's resolution.
    Resolution,
    /// A project or thread terminal, which no resolution ends: its exit.
    Exit,
}

impl ExpiryBasis {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resolution => "resolution",
            Self::Exit => "exit",
        }
    }

    fn parse(value: &str) -> Self {
        if value == "exit" {
            Self::Exit
        } else {
            Self::Resolution
        }
    }

    /// The basis of a terminal created under `resource`.
    pub fn for_resource(resource: &cairn_uri::CairnResource) -> Self {
        use cairn_uri::CairnResource;
        match resource {
            CairnResource::ProjectTerminal { .. } => Self::Exit,
            CairnResource::NodeTerminal {
                number,
                exec_seq,
                node_id,
                ..
            }
            | CairnResource::TaskTerminal {
                number,
                exec_seq,
                node_id,
                ..
            } => match cairn_uri::NodeAddress::new(*number, *exec_seq, node_id) {
                cairn_uri::NodeAddress::Thread { .. } => Self::Exit,
                _ => Self::Resolution,
            },
            _ => Self::Resolution,
        }
    }
}

/// The deadline the rule gives a record now, before [`extend`] keeps it from
/// moving earlier. A record still capturing whose issue has resolved gets a
/// provisional deadline from the resolution, which its exit can only extend.
pub fn deadline(
    basis: ExpiryBasis,
    exited_at: Option<i64>,
    resolved_at: Option<i64>,
) -> Option<i64> {
    match basis {
        ExpiryBasis::Exit => exited_at.map(|at| at + RETENTION_SECS),
        ExpiryBasis::Resolution => {
            resolved_at.map(|resolved| resolved.max(exited_at.unwrap_or(resolved)) + RETENTION_SECS)
        }
    }
}

/// A promised deadline never moves earlier.
pub fn extend(promised: Option<i64>, computed: Option<i64>) -> Option<i64> {
    match (promised, computed) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    }
}

/// One retained capture's record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRecord {
    pub id: String,
    pub terminal_id: Option<String>,
    pub job_id: Option<String>,
    pub project_id: String,
    pub slug: String,
    pub owner_uri: String,
    pub basis: ExpiryBasis,
    /// `capturing`, `complete`, or `incomplete`.
    pub capture: String,
    pub capture_note: Option<String>,
    pub dropped_bytes: i64,
    pub bytes: i64,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
    pub exited_at: Option<i64>,
    pub resolved_at: Option<i64>,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    location: rolling::Location,
    writer_attempt: Option<String>,
    evicted_at: Option<i64>,
    pinned: bool,
    generation: i64,
}

use cairn_db::storage::address_lookup::{
    EXECUTION_OUTPUT_COLUMNS as RECORD_COLUMNS, EXECUTION_OUTPUT_HEAD,
};

fn record_from_row(row: &cairn_db::turso::Row) -> DbResult<OutputRecord> {
    Ok(OutputRecord {
        id: row.text(0)?,
        terminal_id: row.opt_text(1)?,
        job_id: row.opt_text(2)?,
        project_id: row.text(3)?,
        slug: row.text(4)?,
        owner_uri: row.text(5)?,
        basis: ExpiryBasis::parse(&row.text(6)?),
        capture: row.text(7)?,
        capture_note: row.opt_text(8)?,
        dropped_bytes: row.i64(9)?,
        bytes: row.i64(10)?,
        exit_code: row.opt_i64(11)?.map(|code| code as i32),
        exit_reason: row.opt_text(12)?,
        exited_at: row.opt_i64(13)?,
        resolved_at: row.opt_i64(14)?,
        expires_at: row.opt_i64(15)?,
        created_at: row.i64(16)?,
        location: rolling::Location {
            root: row.text(17)?,
            identity: row.opt_text(18)?,
            relative_path: row.opt_text(19)?,
        },
        writer_attempt: row.opt_text(20)?,
        evicted_at: row.opt_i64(21)?,
        pinned: row.i64(22)? != 0,
        generation: row.i64(23)?,
    })
}

impl OutputRecord {
    pub fn retained_uri(&self) -> String {
        self.owner_uri.clone()
    }

    pub fn is_capturing(&self) -> bool {
        self.capture == "capturing"
    }

    /// The age deadline is independent of earlier disk-budget eviction.
    pub fn retention_clause(&self) -> String {
        if let Some(at) = self.evicted_at {
            return format!("evicted at {}", describe_deadline(at));
        }
        let deadline = match (self.expires_at, self.basis) {
            (Some(at), _) => format!("expires {}", describe_deadline(at)),
            (None, ExpiryBasis::Resolution) => {
                "expires 7 days after its issue resolves".to_string()
            }
            (None, ExpiryBasis::Exit) => "expires 7 days after it exits".to_string(),
        };
        format!("{deadline} or earlier under the output storage limit")
    }

    /// What a reader must know about the capture's completeness, or `None`
    /// when it is complete and nothing was dropped.
    pub fn disclosure(&self) -> Option<String> {
        let mut parts = Vec::new();
        if self.dropped_bytes > 0 {
            parts.push(format!(
                "older output was dropped ({} bytes) to keep the capture under 16 MiB",
                self.dropped_bytes
            ));
        }
        if self.capture == "incomplete" {
            parts.push(match self.capture_note.as_deref() {
                Some(note) => format!("capture is incomplete: {note}"),
                None => "capture is incomplete".to_string(),
            });
        } else if self.capture == "unreported" {
            parts.push(UNREPORTED_NOTE.to_string());
        } else if let Some(note) = self.capture_note.as_deref() {
            parts.push(note.to_string());
        }
        (!parts.is_empty()).then(|| parts.join("; "))
    }
}

fn describe_deadline(unix_secs: i64) -> String {
    chrono::DateTime::from_timestamp(unix_secs, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| format!("unix {unix_secs}"))
}

/// What the exit notification says about a record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedNotice {
    pub uri: String,
    pub retention: String,
    pub disclosure: Option<String>,
}

impl From<&OutputRecord> for RetainedNotice {
    fn from(record: &OutputRecord) -> Self {
        Self {
            uri: record.retained_uri(),
            retention: record.retention_clause(),
            disclosure: record.disclosure(),
        }
    }
}

/// The record `output_id` names.
pub async fn load(db: &LocalDb, output_id: &str) -> DbResult<Option<OutputRecord>> {
    db.query_opt(
        format!("SELECT {RECORD_COLUMNS} FROM execution_outputs WHERE id = ?1"),
        params![output_id.to_string()],
        record_from_row,
    )
    .await
}

/// The record the terminal row `terminal_id` captures into.
pub async fn load_for_terminal(db: &LocalDb, terminal_id: &str) -> DbResult<Option<OutputRecord>> {
    db.query_opt(
        format!("SELECT {RECORD_COLUMNS} FROM execution_outputs WHERE terminal_id = ?1 LIMIT 1"),
        params![terminal_id.to_string()],
        record_from_row,
    )
    .await
}

/// The record the terminal process `session_id` captures into.
pub async fn load_for_session(db: &LocalDb, session_id: &str) -> DbResult<Option<OutputRecord>> {
    let id = db
        .query_opt(
            "SELECT o.id FROM job_terminals t JOIN execution_outputs o ON o.terminal_id = t.id
              WHERE t.session_id = ?1 LIMIT 1",
            params![session_id.to_string()],
            |row| row.text(0),
        )
        .await?;
    match id {
        Some(id) => load(db, &id).await,
        None => Ok(None),
    }
}

/// The newest capture registered at the canonical output address.
async fn load_newest_for_uri(db: &LocalDb, owner_uri: &str) -> DbResult<Option<OutputRecord>> {
    let key = owner_uri.to_owned();
    db.read(move |conn| {
        let key = key.clone();
        Box::pin(async move {
            EXECUTION_OUTPUT_HEAD
                .fetch_one(conn, params![key])
                .await?
                .as_ref()
                .map(record_from_row)
                .transpose()
        })
    })
    .await
}

/// Look up a capture from a terminal lifecycle reference, rather than an
/// already typed output owner.
pub async fn load_newest_for_terminal_uri(
    db: &LocalDb,
    terminal_uri: &str,
) -> DbResult<Option<OutputRecord>> {
    let Some(owner) = cairn_uri::parse_uri(terminal_uri)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .and_then(|resource| cairn_uri::OutputOwner::for_terminal(&resource))
    else {
        return Ok(None);
    };
    load_newest_for_uri(db, &owner.uri()).await
}

/// What a new terminal row captures into.
#[derive(Debug, Clone)]
pub struct NewCapture {
    pub owner: cairn_uri::OutputOwner,
    pub slug: String,
    pub job_id: Option<String>,
    pub project_id: String,
    pub basis: ExpiryBasis,
}

/// Why a recovery restart's capture may have a gap.
pub const RESTART_GAP_NOTE: &str =
    "Cairn restarted this terminal after losing its process, so output from the lost process's last moments may be missing";
/// Why a re-adopted terminal's capture may have a gap.
pub const READOPT_GAP_NOTE: &str =
    "Cairn re-attached to this terminal after a restart, so output delivered while it was away may be missing";

/// Attach a capture to the terminal row `terminal_id` inside the transaction
/// that inserts it, and return the record's id.
///
/// A recovery restart (`replaces`) carries the replaced row's record across,
/// noting the possible gap; any other create mints a fresh record, so the
/// previous same-slug terminal's record is left exactly as it was.
pub async fn attach_in(
    conn: &cairn_db::storage::TrackedConnection,
    terminal_id: &str,
    replaces: Option<&str>,
    capture: &NewCapture,
    roots: &CaptureRoots,
    now: i64,
) -> DbResult<String> {
    let owner_uri = capture.owner.uri();
    if let Some(replaces) = replaces {
        let mut rows = conn
            .query(
                "SELECT id FROM execution_outputs
                  WHERE terminal_id = ?1 AND owner_uri = ?2 AND evicted_at IS NULL LIMIT 1",
                params![replaces, owner_uri.as_str()],
            )
            .await?;
        let carried = rows.next().await?.map(|row| row.text(0)).transpose()?;
        drop(rows);
        if let Some(id) = carried {
            conn.execute(
                "UPDATE execution_outputs
                    SET terminal_id = ?2, capture = 'capturing',
                        capture_note = COALESCE(capture_note, ?3), updated_at = ?4
                  WHERE id = ?1",
                params![id.as_str(), terminal_id, RESTART_GAP_NOTE, now],
            )
            .await?;
            return Ok(id);
        }
    }
    let id = mint_output_id();
    let location = roots.select(&id);
    conn.execute(
        "INSERT INTO execution_outputs (
             id, terminal_id, job_id, project_id, slug, owner_uri, expiry_basis,
             capture, created_at, updated_at, storage_root, root_identity, relative_path, generation
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'capturing', ?8, ?8, ?9, ?10, ?11,
                   1 + COALESCE((SELECT MAX(generation) FROM execution_outputs WHERE owner_uri = ?6), 0))",
        params![
            id.as_str(),
            terminal_id,
            capture.job_id.as_deref(),
            capture.project_id.as_str(),
            capture.slug.as_str(),
            owner_uri.as_str(),
            capture.basis.as_str(),
            now,
            location.root.as_str(),
            location.identity.as_deref(),
            location.relative_path.as_deref()
        ],
    )
    .await?;
    Ok(id)
}

/// [`attach_in`] in its own transaction, for a terminal row that exists
/// without a record: one re-adopted from before retained capture.
pub async fn attach(db: &LocalDb, terminal_id: &str, capture: &NewCapture) -> DbResult<String> {
    attach_with_roots(db, terminal_id, capture, CaptureRoots::home_only()).await
}

pub async fn attach_with_roots(
    db: &LocalDb,
    terminal_id: &str,
    capture: &NewCapture,
    roots: CaptureRoots,
) -> DbResult<String> {
    let _guard = ownership_guard(&capture.owner.uri()).await;
    let terminal_id = terminal_id.to_string();
    let capture = capture.clone();
    db.write(move |conn| {
        let terminal_id = terminal_id.clone();
        let capture = capture.clone();
        let roots = roots.clone();
        Box::pin(async move {
            attach_in(
                conn,
                &terminal_id,
                None,
                &capture,
                &roots,
                chrono::Utc::now().timestamp(),
            )
            .await
        })
    })
    .await
}

/// Why an adopted scratch log may be partial.
const LEGACY_NOTE: &str =
    "this capture began in the terminal's scratch log before retained output existed, and may be partial";

/// Move the scratch log a terminal wrote before retained capture into its new
/// record, when that log is attributable: the same job and slug, adopted only
/// for the same terminal continuing (a recovery restart or a re-adoption),
/// never for a new same-slug terminal, and only into a record with no capture
/// yet. The record notes that the adopted capture may be partial.
pub async fn adopt_legacy_capture(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    slug: &str,
    output_id: &str,
) {
    let db = &orch.db.local;
    let roots = CaptureRoots::configured(orch);
    let Ok(Some(record)) = load(db, output_id).await else {
        return;
    };
    let Ok(target) = roots.record_path(&record) else {
        return;
    };
    let legacy = crate::scratch::legacy_terminal_log_path(job_id, slug);
    if target.exists() || !legacy.exists() {
        return;
    }
    let Some(parent) = target.parent() else {
        return;
    };
    let build = roots.build_for(&record.location);
    let move_log = || -> std::io::Result<()> {
        rolling::ensure_dir(parent, build.as_ref())?;
        let len = legacy.metadata()?.len();
        let cap = if build.is_some() {
            rolling::BUILD_BUDGET
        } else {
            rolling::HOME_BUDGET
        };
        rolling::with_growth(&target, cap, len, || {
            rolling::verify(build.as_ref())?;
            if build.is_some() {
                let mut log = File::open(&legacy)?;
                let mut target = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&target)?;
                std::io::copy(&mut log, &mut target)?;
                target.flush()
            } else {
                std::fs::rename(&legacy, &target)
            }
        })
    };
    if let Err(error) = move_log() {
        log::warn!(
            "terminal output {output_id}: could not adopt {}: {error}",
            legacy.display()
        );
        return;
    }
    if let Err(error) = note_gap(db, output_id, LEGACY_NOTE).await {
        log::warn!("terminal output {output_id}: could not note its adopted capture: {error}");
    }
}

/// Note a gap in a capture that keeps running, such as a re-adoption after a
/// runner restart.
pub async fn note_gap(db: &LocalDb, output_id: &str, note: &str) -> DbResult<()> {
    db.execute(
        "UPDATE execution_outputs SET capture_note = COALESCE(capture_note, ?2), updated_at = ?3
          WHERE id = ?1",
        params![output_id, note, chrono::Utc::now().timestamp()],
    )
    .await?;
    Ok(())
}

/// How a capture ended.
#[derive(Debug, Clone, Default)]
pub struct CaptureEnd {
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
    /// What the live capture stream reports, or `None` when no live stream was
    /// attached when the terminal settled, which makes the capture incomplete.
    pub summary: Option<CaptureSummary>,
}

/// The note a capture that ended without its live stream carries.
const NO_LIVE_CAPTURE_NOTE: &str =
    "the capture stream was not attached when the terminal settled, so its final output may be missing";

/// Finalize a capture once its terminal has ended: persist completeness and
/// truncation, record the exit and set the deadline. Exactly one call makes the
/// transition; it returns the finalized record, and every later call (or a
/// call for a record already finalized) returns `None`.
pub async fn finalize(
    db: &LocalDb,
    output_id: &str,
    end: CaptureEnd,
    now: i64,
) -> DbResult<Option<OutputRecord>> {
    let output_id = output_id.to_string();
    db.write(move |conn| {
        let output_id = output_id.clone();
        let end = end.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!(
                        "SELECT {RECORD_COLUMNS} FROM execution_outputs
                          WHERE id = ?1 AND capture = 'capturing'"
                    ),
                    params![output_id.as_str()],
                )
                .await?;
            let Some(mut record) = rows
                .next()
                .await?
                .map(|row| record_from_row(&row))
                .transpose()?
            else {
                return Ok(None);
            };
            drop(rows);
            let failure = match &end.summary {
                Some(summary) => summary.failure.clone(),
                None => Some(NO_LIVE_CAPTURE_NOTE.to_string()),
            };
            if let Some(summary) = &end.summary {
                record.dropped_bytes = record.dropped_bytes.max(summary.dropped_bytes as i64);
                record.bytes = summary.bytes as i64;
            }
            record.capture_note = match (record.capture_note.take(), failure.as_ref()) {
                (Some(note), Some(failure)) => Some(format!("{note}; {failure}")),
                (note, failure) => note.or_else(|| failure.cloned()),
            };
            let unreported = end
                .summary
                .as_ref()
                .is_some_and(|summary| summary.unreported);
            record.capture = if record.capture_note.is_some() {
                "incomplete".to_string()
            } else if unreported {
                "unreported".to_string()
            } else {
                "complete".to_string()
            };
            record.exit_code = end.exit_code;
            record.exit_reason = end.exit_reason.clone();
            record.exited_at = Some(now);
            record.expires_at = extend(
                record.expires_at,
                deadline(record.basis, record.exited_at, record.resolved_at),
            );
            conn.execute(
                "UPDATE execution_outputs
                    SET capture = ?2, capture_note = ?3, dropped_bytes = ?4, bytes = ?5,
                        exit_code = ?6, exit_reason = ?7, exited_at = ?8, expires_at = ?9,
                        updated_at = ?8
                  WHERE id = ?1",
                params![
                    record.id.as_str(),
                    record.capture.as_str(),
                    record.capture_note.as_deref(),
                    record.dropped_bytes,
                    record.bytes,
                    record.exit_code.map(i64::from),
                    record.exit_reason.as_deref(),
                    now,
                    record.expires_at
                ],
            )
            .await?;
            Ok(Some(record))
        })
    })
    .await
}

/// Stamp the resolution of the issue that owns `job_ids` on their records and
/// move each deadline to seven days past the later of exit and resolution,
/// never earlier than it already was. Idempotent: a repeated teardown can only
/// extend. One transaction for all of `job_ids`, which reads their records in
/// bound lists, so an issue with many jobs is not one write per job.
pub async fn record_resolution(
    db: &LocalDb,
    job_ids: &[String],
    resolved_at: i64,
) -> DbResult<usize> {
    if job_ids.is_empty() {
        return Ok(0);
    }
    let job_ids = job_ids.to_vec();
    db.write(move |conn| {
        let job_ids = job_ids.clone();
        Box::pin(async move {
            let mut records = Vec::new();
            for chunk in job_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                let binds: Vec<cairn_db::turso::Value> = chunk
                    .iter()
                    .cloned()
                    .map(cairn_db::turso::Value::Text)
                    .collect();
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT {RECORD_COLUMNS} FROM execution_outputs
                              WHERE job_id IN ({}) AND expiry_basis = 'resolution'",
                            cairn_db::sql::placeholders(chunk.len())
                        ),
                        binds,
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    records.push(record_from_row(&row)?);
                }
            }
            let mut updated = 0;
            for record in records {
                let resolved = extend(record.resolved_at, Some(resolved_at));
                let expires = extend(
                    record.expires_at,
                    deadline(record.basis, record.exited_at, resolved),
                );
                if resolved == record.resolved_at && expires == record.expires_at {
                    continue;
                }
                conn.execute(
                    "UPDATE execution_outputs SET resolved_at = ?2, expires_at = ?3,
                            updated_at = ?4
                      WHERE id = ?1",
                    params![record.id.as_str(), resolved, expires, resolved_at],
                )
                .await?;
                updated += 1;
            }
            Ok(updated)
        })
    })
    .await
}

/// Expire every record of `job_ids` now: their issue is being deleted.
pub async fn expire_for_jobs(db: &LocalDb, job_ids: &[String], now: i64) -> DbResult<()> {
    for job_id in job_ids {
        db.execute(
            "UPDATE execution_outputs SET delete_requested_at = ?2, expires_at = ?2, updated_at = ?2 WHERE job_id = ?1",
            params![job_id.as_str(), now],
        )
        .await?;
    }
    Ok(())
}

/// Expire every record of `project_id` now: the project is being deleted.
pub async fn expire_for_project(db: &LocalDb, project_id: &str, now: i64) -> DbResult<()> {
    db.execute(
        "UPDATE execution_outputs SET delete_requested_at = ?2, expires_at = ?2, updated_at = ?2 WHERE project_id = ?1",
        params![project_id, now],
    )
    .await?;
    Ok(())
}

pub fn remove_capture_file(output_id: &str) -> bool {
    match std::fs::remove_file(output_log_path(output_id)) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            log::warn!("terminal output {output_id}: could not remove its capture: {error}");
            false
        }
    }
}

/// What one [`prune`] pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PruneReport {
    pub pages: usize,
    pub deleted: usize,
    pub evicted: usize,
    pub bytes: u64,
    /// Expired records kept because their terminal is still capturing.
    pub live: usize,
    /// Expired records whose file could not be removed, retried next pass.
    pub failed: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_output_id_cannot_name_a_path_outside_the_root() {
        for id in ["../etc/passwd", "a/b", "", ".."] {
            assert_eq!(output_log_path(id), output_root().join("invalid.log"));
        }
        let id = mint_output_id();
        assert_eq!(
            output_log_path(&id),
            output_root().join(format!("{id}.log"))
        );
    }

    #[test]
    fn the_deadline_is_seven_days_past_the_later_of_exit_and_resolution() {
        let day = 86_400;
        let r = ExpiryBasis::Resolution;
        // Unresolved: no deadline yet, whatever the exit.
        assert_eq!(deadline(r, Some(10), None), None);
        // Exit before resolution, and after.
        assert_eq!(deadline(r, Some(10), Some(100)), Some(100 + 7 * day));
        assert_eq!(deadline(r, Some(500), Some(100)), Some(500 + 7 * day));
        // Still capturing at resolution: provisional from the resolution.
        assert_eq!(deadline(r, None, Some(100)), Some(100 + 7 * day));
        // Project and thread terminals: exit alone.
        assert_eq!(
            deadline(ExpiryBasis::Exit, Some(10), Some(900)),
            Some(10 + 7 * day)
        );
        assert_eq!(deadline(ExpiryBasis::Exit, None, None), None);
    }

    #[test]
    fn the_stream_ledger_vouches_only_for_an_ended_unbroken_stream() {
        let short = |reason: &str| StreamVerdict::Short(reason.to_string());
        let mut whole = StreamLedger::from_first_chunk();
        assert!(whole.accept(1) && whole.accept(2));
        assert!(!whole.accept(2) && !whole.accept(1), "repeats are refused");
        assert_eq!(
            whole.verdict(true, false),
            short(UNCONFIRMED_END_NOTE),
            "no end from an executor that reports one, no claim"
        );
        assert_eq!(
            whole.verdict(false, false),
            StreamVerdict::Unreported,
            "no end from an executor that never reports one proves nothing"
        );
        whole.end(2, StreamEnd::Closed);
        whole.end(9, StreamEnd::StillOpen);
        assert_eq!(
            whole.verdict(true, false),
            StreamVerdict::Whole,
            "the first end counts"
        );
        assert_eq!(whole.verdict(true, true), short(EXECUTOR_LOST_NOTE));

        let mut open = StreamLedger::from_first_chunk();
        open.accept(1);
        open.end(1, StreamEnd::StillOpen);
        assert_eq!(open.verdict(true, false), short(STILL_OPEN_NOTE));

        let mut gapped = StreamLedger::from_first_chunk();
        assert!(gapped.accept(2), "chunk 1 never arrived");
        assert_eq!(
            gapped.verdict(false, false),
            short("1 output chunk from the executor never arrived"),
            "a gap is lost output from any executor"
        );
        gapped.end(4, StreamEnd::Closed);
        assert_eq!(
            gapped.verdict(true, false),
            short("3 output chunks from the executor never arrived")
        );

        let mut silent = StreamLedger::from_first_chunk();
        silent.end(0, StreamEnd::Closed);
        assert_eq!(
            silent.verdict(true, false),
            StreamVerdict::Whole,
            "a process that wrote nothing"
        );

        let mut joined = StreamLedger::mid_stream();
        assert!(joined.accept(40), "a re-adoption starts wherever it joins");
        assert!(joined.accept(41));
        joined.end(41, StreamEnd::Closed);
        assert_eq!(joined.verdict(true, false), StreamVerdict::Whole);
    }

    #[test]
    fn thread_and_project_terminals_expire_from_exit() {
        use cairn_uri::CairnResource;
        let project = CairnResource::ProjectTerminal {
            project: "p".into(),
            slug: "dev".into(),
        };
        assert_eq!(ExpiryBasis::for_resource(&project), ExpiryBasis::Exit);
        let node = cairn_uri::parse_uri("cairn://p/p/12/1/builder/terminal/dev").unwrap();
        assert_eq!(ExpiryBasis::for_resource(&node), ExpiryBasis::Resolution);
        let thread = cairn_uri::delegate_thread_descendant(
            cairn_uri::parse_uri("cairn://p/p/thread-ux/terminal/dev").unwrap(),
        )
        .unwrap();
        assert_eq!(ExpiryBasis::for_resource(&thread), ExpiryBasis::Exit);
    }

    fn capture(slug: &str, job_id: Option<&str>, basis: ExpiryBasis) -> NewCapture {
        NewCapture {
            owner: cairn_uri::OutputOwner::ProjectTerminal {
                project: "k".into(),
                slug: slug.into(),
            },
            slug: slug.to_string(),
            job_id: job_id.map(str::to_string),
            project_id: "proj".to_string(),
            basis,
        }
    }

    fn ended(exit_code: i32) -> CaptureEnd {
        CaptureEnd {
            exit_code: Some(exit_code),
            exit_reason: None,
            summary: Some(CaptureSummary::default()),
        }
    }

    /// Both orders of exit and resolution, a capture still running when its
    /// issue resolves, and a repeated teardown with an earlier stamp: the
    /// deadline is seven days past the later of the two and never moves back.
    #[tokio::test]
    async fn resolution_and_exit_extend_a_deadline_and_never_shorten_it() {
        let db = crate::storage::migrated_test_db("terminal_output_deadline.db").await;
        let job = ["job-a".to_string()];

        let exited_first = attach(
            &db,
            "t1",
            &capture("a", Some("job-a"), ExpiryBasis::Resolution),
        )
        .await
        .unwrap();
        let record = finalize(&db, &exited_first, ended(1), 1_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.expires_at, None, "unresolved: the deadline is open");
        assert!(
            finalize(&db, &exited_first, ended(2), 1_001)
                .await
                .unwrap()
                .is_none(),
            "a capture finalizes once"
        );

        let still_running = attach(
            &db,
            "t2",
            &capture("b", Some("job-a"), ExpiryBasis::Resolution),
        )
        .await
        .unwrap();
        record_resolution(&db, &job, 5_000).await.unwrap();
        let a = load(&db, &exited_first).await.unwrap().unwrap();
        assert_eq!(a.expires_at, Some(5_000 + RETENTION_SECS));
        let b = load(&db, &still_running).await.unwrap().unwrap();
        assert_eq!(
            b.expires_at,
            Some(5_000 + RETENTION_SECS),
            "provisional, from the resolution"
        );

        // A retried teardown stamping an earlier time changes nothing.
        record_resolution(&db, &job, 3_000).await.unwrap();
        assert_eq!(
            load(&db, &exited_first).await.unwrap().unwrap().expires_at,
            Some(5_000 + RETENTION_SECS)
        );

        // Exiting after the resolution moves the deadline to the exit.
        let b = finalize(&db, &still_running, ended(0), 9_000)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b.expires_at, Some(9_000 + RETENTION_SECS));

        // A project or thread terminal: seven days after exit, whatever else.
        let project = attach(&db, "t3", &capture("c", None, ExpiryBasis::Exit))
            .await
            .unwrap();
        let c = finalize(&db, &project, ended(0), 700)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(c.expires_at, Some(700 + RETENTION_SECS));
    }

    /// A capture that ended without its live stream says so, and a capture
    /// whose compaction dropped bytes discloses them.
    #[tokio::test]
    async fn an_incomplete_or_truncated_capture_says_so() {
        let db = crate::storage::migrated_test_db("terminal_output_disclose.db").await;
        let lost = attach(&db, "t1", &capture("a", None, ExpiryBasis::Exit))
            .await
            .unwrap();
        let end = CaptureEnd {
            exit_code: None,
            exit_reason: Some("process lost".into()),
            summary: None,
        };
        let record = finalize(&db, &lost, end, 10).await.unwrap().unwrap();
        assert_eq!(record.capture, "incomplete");
        assert!(
            record
                .disclosure()
                .unwrap()
                .starts_with("capture is incomplete: the capture stream was not attached"),
            "{record:?}"
        );

        let truncated = attach(&db, "t2", &capture("b", None, ExpiryBasis::Exit))
            .await
            .unwrap();
        let end = CaptureEnd {
            exit_code: Some(0),
            exit_reason: None,
            summary: Some(CaptureSummary {
                dropped_bytes: 4096,
                bytes: 10,
                failure: None,
                unreported: false,
            }),
        };
        let record = finalize(&db, &truncated, end, 10).await.unwrap().unwrap();
        assert_eq!(record.capture, "complete");
        assert!(
            record
                .disclosure()
                .unwrap()
                .contains("older output was dropped (4096 bytes)"),
            "{record:?}"
        );
        let notice = RetainedNotice::from(&record);
        assert_eq!(notice.uri, "cairn://p/k/terminal/b/output");
    }

    /// Age expiry unlinks expired files across pages without deleting current
    /// owner metadata or touching a live capture.
    #[tokio::test]
    async fn expiry_retains_tombstones_across_pages_and_keeps_a_live_file() {
        let db = crate::storage::migrated_test_db("terminal_output_prune.db").await;
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('ws', 'WS', 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj', 'ws', 'K', 'k', '/tmp/k', 1, 1);
             INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug)
               VALUES ('live-row', NULL, 'proj', NULL, 'sess-live', 'x', 'running', 1, 'live');",
        )
        .await
        .unwrap();

        let mut expired = Vec::new();
        for index in 0..(PRUNE_PAGE_ROWS + 6) {
            let slug = format!("gone-{index}");
            let id = attach(&db, &slug, &capture(&slug, None, ExpiryBasis::Exit))
                .await
                .unwrap();
            TerminalLog::open(&id).append(b"bytes\n");
            finalize(&db, &id, ended(0), 100).await.unwrap().unwrap();
            expired.push(id);
        }
        let live = attach(&db, "live-row", &capture("live", None, ExpiryBasis::Exit))
            .await
            .unwrap();
        db.execute(
            "UPDATE execution_outputs SET expires_at = 50 WHERE id = ?1",
            params![live.as_str()],
        )
        .await
        .unwrap();
        let fresh = attach(&db, "fresh", &capture("fresh", None, ExpiryBasis::Exit))
            .await
            .unwrap();
        finalize(&db, &fresh, ended(0), 10_000)
            .await
            .unwrap()
            .unwrap();

        let deadline = 100 + RETENTION_SECS;
        let early = rolling::prune_with_roots(&db, &CaptureRoots::home_only(), deadline - 1)
            .await
            .unwrap();
        assert_eq!((early.deleted, early.live), (0, 1), "{early:?}");

        let report = rolling::prune_with_roots(&db, &CaptureRoots::home_only(), deadline)
            .await
            .unwrap();
        assert_eq!(report.evicted, expired.len(), "{report:?}");
        assert_eq!(report.live, 1, "{report:?}");
        assert!(report.pages >= 2, "{report:?}");
        for id in &expired {
            assert_eq!(
                load(&db, id).await.unwrap().unwrap().evicted_at,
                Some(deadline)
            );
            assert!(!output_log_path(id).exists());
        }
        assert!(load(&db, &live).await.unwrap().is_some());
        assert!(load(&db, &fresh).await.unwrap().is_some());

        // An interrupted pass that removed a file but not its row is finished
        // by the next one.
        db.execute(
            "UPDATE execution_outputs SET expires_at = 1 WHERE id = ?1",
            params![fresh.as_str()],
        )
        .await
        .unwrap();
        remove_capture_file(&fresh);
        let resumed = rolling::prune_with_roots(&db, &CaptureRoots::home_only(), deadline)
            .await
            .unwrap();
        assert_eq!(resumed.evicted, 1, "{resumed:?}");
        assert_eq!(
            load(&db, &fresh).await.unwrap().unwrap().evicted_at,
            Some(deadline)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_terminal_capture_announces_progress_coalesced_with_a_trailing_event() {
        use crate::services::testing::CapturingEmitter;
        let emitter = Arc::new(CapturingEmitter::new());
        let uri = "cairn://p/prj/1/1/builder/terminal/dev/output";
        let log = TerminalLog::open(&mint_output_id()).with_progress(ProgressFeed::new(
            uri.into(),
            "3".into(),
            emitter.clone(),
        ));
        let log = Arc::new(Mutex::new(Some(log)));
        let buffer = Arc::new(Mutex::new(crate::services::OutputRing::default()));
        for chunk in ["one\n", "two\n", "three\n"] {
            emit_terminal_data(&*emitter, "sess", chunk, &buffer, &log);
        }
        let offsets = || {
            emitter
                .events_named("execution-output-progress")
                .iter()
                .map(|event| {
                    assert_eq!(
                        (event["uri"].as_str(), event["generation"].as_str()),
                        (Some(uri), Some("3"))
                    );
                    event["committedOffset"].as_u64().unwrap()
                })
                .collect::<Vec<_>>()
        };
        // The first chunk is announced at once; the burst behind it waits.
        assert_eq!(offsets(), vec![4]);
        tokio::time::sleep(PROGRESS_INTERVAL * 2).await;
        assert_eq!(offsets(), vec![4, 14], "one trailing event for the burst");
        assert!(emitter.events_named("pty-data").len() == 3);
    }

    #[test]
    fn a_capture_persists_its_history_and_separates_processes() {
        let id = mint_output_id();
        {
            let mut log = TerminalLog::open(&id);
            log.append(b"first process output\n");
        }
        {
            let mut log = TerminalLog::open(&id);
            log.append(b"second process output\n");
            assert_eq!(log.summary().failure, None);
        }
        let content = String::from_utf8(read_capture(&id).unwrap()).unwrap();
        assert!(content.contains("first process output"));
        assert!(content.contains("second process output"));
        assert!(content.contains("session restarted"));
        assert!(output_log_path(&id).starts_with(output_root()));
        assert!(!output_log_path(&id).starts_with(cairn_common::scratch::scratch_root()));
    }

    #[test]
    fn compaction_keeps_the_tail_and_states_what_it_dropped_across_reopens() {
        let id = mint_output_id();
        let mut log = TerminalLog::open(&id);
        log.append(b"EARLY_SENTINEL\n");
        let chunk = vec![b'x'; 1024 * 1024];
        for _ in 0..30 {
            log.append(&chunk);
        }
        log.append(b"FINAL_SENTINEL\n");
        let summary = log.summary();
        assert!(summary.dropped_bytes > 0, "{summary:?}");
        let raw = read_capture(&id).unwrap();
        assert!(raw.len() as u64 <= MAX_BYTES);
        let text = String::from_utf8_lossy(&raw);
        assert!(text.starts_with(COMPACTED_PREFIX), "{}", &text[..80]);
        assert!(text.contains("FINAL_SENTINEL"));
        assert!(!text.contains("EARLY_SENTINEL"));
        drop(log);
        // A reopened capture resumes the count from the file itself.
        let reopened = TerminalLog::open(&id);
        assert_eq!(reopened.summary().dropped_bytes, summary.dropped_bytes);
    }
}
