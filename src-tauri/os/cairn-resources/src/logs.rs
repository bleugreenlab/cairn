//! `cairn://logs`: a read-only projection of Cairn's daily JSONL log files.
//!
//! Two shapes of read share one renderer. With neither a time window nor grep,
//! a read takes the tail of the newest (or `date=`) file, as Settings → Logs
//! shows it. With `since=`/`until=` or `grep=`, a read seeks into the daily
//! files by timestamp and streams forward, so a window in the middle of a 1 GB
//! orchestrator log costs what the window costs rather than what the file does.
//!
//! Every entry a reader sees, including every line grep searches, has been
//! rendered and then scrubbed against the current secret registry. Grep never
//! runs over raw bytes, so a guessed credential cannot be tested against a
//! match count.
//!
//! Nothing here touches the database except the owner check, which runs before
//! any file work. All file work runs on a blocking thread.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::query::QueryParam;
use cairn_common::security::{Detections, RegistrySnapshot};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::paging::ReadLimits;
use cairn_core::internal::resource_support::values::GrepWindow;
use cairn_core_base::db::DbState;
use cairn_core_base::run_context;
use cairn_mcp::handlers::search::{grep_reader, GrepPayload};
use cairn_uri::CairnResource;
use chrono::{DateTime, NaiveDate, NaiveTime, SecondsFormat, TimeDelta, Utc};

/// The model-facing tail window of a daily log file. Code reads start at the
/// beginning; the shared view applies any line window the caller requested.
const LOGS_TAIL_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Entries a model's read returns: the tail read's window within the byte
/// tail, and a window read's page before it offers `continue:`.
const LOGS_MAX_ENTRIES: usize = 2_000;

/// Raw bytes one windowed read or grep scans before it stops and offers
/// `continue:`. Sized so a read over the orchestrator's 1 GB day answers in a
/// few seconds; the reply says which span the budget covered.
const LOGS_SCAN_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

/// How far a line's timestamp may precede the line before it. Lines are
/// written by concurrent threads, so the file is not strictly ordered: 33,872
/// inversions in a 2 M-line day, the largest 0.652 s. Every seek and stop
/// allows this slack, and a page boundary is drawn on a timestamp with it.
const LOGS_ORDER_SLACK: TimeDelta = TimeDelta::seconds(2);

/// Daily files one window may span.
const LOGS_MAX_DAYS: i64 = 7;

/// Below this many bytes the timestamp seek stops bisecting and streams.
const SEEK_GRANULARITY: u64 = 64 * 1024;

/// The query keys the shared view consumes before or around this renderer.
const VIEW_KEYS: &[&str] = &[
    "offset",
    "limit",
    "char_offset",
    "grep",
    "-i",
    "-n",
    "-A",
    "-B",
    "-C",
    "context",
    "head_limit",
    "head_offset",
    "multiline",
    "output_mode",
    "only_matching",
];

/// Which family of daily files a read selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogProcess {
    App,
    Mcp,
    Server,
    Orch,
    Exec,
}

impl LogProcess {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "app" => Ok(Self::App),
            "mcp" => Ok(Self::Mcp),
            "server" => Ok(Self::Server),
            "orch" => Ok(Self::Orch),
            "exec" => Ok(Self::Exec),
            other => Err(format!(
                "Unknown process '{other}' for cairn://logs (expected app, mcp, server, orch, or exec)"
            )),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::App => "app",
            Self::Mcp => "mcp",
            Self::Server => "server",
            Self::Orch => "orch",
            Self::Exec => "exec",
        }
    }

    /// The file prefixes written by `cairn_common::logging` (`ProcessTag`).
    /// The `mcp` source keeps the older `cairn-mcp` prefix readable after the
    /// binary was renamed to `cairn-cmd`.
    fn prefixes(self) -> &'static [&'static str] {
        match self {
            Self::App => &["cairn-app"],
            Self::Mcp => &["cairn-cmd", "cairn-mcp"],
            Self::Server => &["cairn-server"],
            Self::Orch => &["cairn-orch"],
            Self::Exec => &["cairn-exec"],
        }
    }

    /// The orchestrator and executor logs carry every project's calls,
    /// commands and paths: the install owner's cross-project record.
    fn owner_only(self) -> bool {
        matches!(self, Self::Orch | Self::Exec)
    }
}

/// A window bound as written: an instant, or a UTC clock time on the read's
/// date.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bound {
    Instant(DateTime<Utc>),
    Clock(NaiveTime),
}

impl Bound {
    fn parse(key: &str, value: &str) -> Result<Self, String> {
        if let Ok(instant) = DateTime::parse_from_rfc3339(value) {
            return Ok(Self::Instant(instant.with_timezone(&Utc)));
        }
        NaiveTime::parse_from_str(value, "%H:%M:%S%.f")
            .or_else(|_| NaiveTime::parse_from_str(value, "%H:%M"))
            .map(Self::Clock)
            .map_err(|_| {
                format!(
                    "Invalid {key} '{value}' for cairn://logs: give an RFC 3339 instant (2026-12-11T19:55:00Z) or a UTC clock time HH:MM[:SS], read on date="
                )
            })
    }

    fn instant_date(self) -> Option<NaiveDate> {
        match self {
            Self::Instant(instant) => Some(instant.date_naive()),
            Self::Clock(_) => None,
        }
    }

    fn on(self, date: NaiveDate) -> DateTime<Utc> {
        match self {
            Self::Instant(instant) => instant,
            Self::Clock(clock) => date.and_time(clock).and_utc(),
        }
    }
}

/// A parsed `cairn://logs` query.
#[derive(Debug, Clone)]
struct LogsQuery {
    process: LogProcess,
    date: Option<NaiveDate>,
    since: Option<Bound>,
    until: Option<Bound>,
}

impl LogsQuery {
    fn parse(params: &[QueryParam]) -> Result<Self, String> {
        let mut process = None;
        let mut date = None;
        let mut since = None;
        let mut until = None;
        for param in params {
            match param.key.as_str() {
                "process" => process = Some(LogProcess::parse(&param.value)?),
                "date" => {
                    date = Some(
                        NaiveDate::parse_from_str(&param.value, "%Y-%m-%d").map_err(|_| {
                            format!(
                                "Invalid date '{}' for cairn://logs: give YYYY-MM-DD (a UTC day; files rotate at UTC midnight)",
                                param.value
                            )
                        })?,
                    )
                }
                "since" => since = Some(Bound::parse("since", &param.value)?),
                "until" => until = Some(Bound::parse("until", &param.value)?),
                key if VIEW_KEYS.contains(&key) => {}
                key => {
                    return Err(format!(
                        "Unsupported query parameter '{key}' for cairn://logs (supported: process, date, since, until)"
                    ))
                }
            }
        }
        Ok(Self {
            process: process.unwrap_or(LogProcess::App),
            date,
            since,
            until,
        })
    }

    fn windowed(&self) -> bool {
        self.since.is_some() || self.until.is_some()
    }
}

// ============================================================================
// Who may read the orchestrator and executor logs
// ============================================================================

/// Who a log read's request speaks for, as far as the owner rule cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogReader {
    /// The verified desktop operator: the install owner in person.
    DesktopOperator,
    /// A verified job run, whose project decides whether it acts for the owner.
    JobRun,
    /// An enrolled outside agent.
    ApiClient,
    /// A local process that speaks for no run.
    UnverifiedLocal,
    /// A request carrying no run at all.
    RunLess,
}

fn classify_log_reader(request: &McpCallbackRequest) -> LogReader {
    if request.api_client().is_some() {
        LogReader::ApiClient
    } else if request.is_unverified_local() {
        LogReader::UnverifiedLocal
    } else if request.is_desktop_operator() {
        LogReader::DesktopOperator
    } else if request.row_write_origin().is_some()
        || request.run_id.as_deref().is_none_or(str::is_empty)
    {
        LogReader::RunLess
    } else {
        LogReader::JobRun
    }
}

/// The personal workspace's id: every project on a solo install lives in it.
const PERSONAL_WORKSPACE_ID: &str = "default";

const OWNER_RECORD: &str = "The orchestrator and executor logs (process=orch|exec) are the install owner's cross-project record, served only to a run acting for the install owner; a project-scoped log read does not exist yet.";

/// The owner rule's decision, given who is reading and, for a job run, the
/// workspace its project belongs to.
fn owner_rule(reader: LogReader, run_workspace: Option<&str>) -> Result<(), String> {
    let why = match reader {
        LogReader::DesktopOperator => return Ok(()),
        LogReader::JobRun => match run_workspace {
            Some(PERSONAL_WORKSPACE_ID) => return Ok(()),
            Some(_) => "This run's project is in a team workspace, and Cairn cannot yet resolve which person a team run acts for.",
            None => "This run's project could not be found.",
        },
        LogReader::ApiClient => "An enrolled API client acts for no run.",
        LogReader::UnverifiedLocal => "This request comes from a local process that speaks for no run.",
        LogReader::RunLess => "This request carries no verified run.",
    };
    Err(format!("{OWNER_RECORD} {why}"))
}

/// Whether `request` may read the orchestrator and executor logs: whether it
/// acts for the install owner.
///
/// No resolver yet answers which person a job run acts for, so this fails
/// closed on what the request does show. The desktop operator is served, and
/// so is a verified job run whose project is in the personal workspace, which
/// on today's installs is exactly a run acting for the owner. A run in a team
/// workspace is refused, even one that does act for the owner, as are API
/// clients, run-less callers and unverified local processes. When identity's
/// run-to-person resolver exists, it replaces this body.
pub(crate) async fn log_reader_acts_for_install_owner(
    dbs: &DbState,
    request: &McpCallbackRequest,
) -> Result<(), String> {
    let reader = classify_log_reader(request);
    if reader != LogReader::JobRun {
        return owner_rule(reader, None);
    }
    let workspace = match run_context::lookup_run_routed(dbs, request).await {
        Ok((run, db)) => db
            .query_text(
                "SELECT workspace_id FROM projects WHERE id = ?1",
                (run.project_id.clone(),),
            )
            .await
            .map_err(|error| format!("Failed to load the run's project: {error}"))?,
        Err(_) => None,
    };
    owner_rule(reader, workspace.as_deref())
}

// ============================================================================
// Entry points
// ============================================================================

/// The body of a `cairn://logs` read without grep.
pub(crate) async fn read_logs_body(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
) -> Result<String, String> {
    let query = LogsQuery::parse(params)?;
    if query.process.owner_only() {
        log_reader_acts_for_install_owner(&orch.db, request).await?;
    }
    let dir = cairn_common::paths::cairn_log_dir();
    let limits = ReadLimits::for_request(request);
    let params = params.to_vec();
    let scrub = cairn_common::security::registry().snapshot();
    // Log files run to a gigabyte a day: every byte of file work stays off
    // the async runtime, and none of it holds a database connection.
    tokio::task::spawn_blocking(move || {
        logs_body(&dir, &query, &params, ScanLimits::for_read(limits), &scrub)
    })
    .await
    .map_err(|error| format!("Log read failed: {error}"))?
}

/// A grep of `cairn://logs`, streamed over the scrubbed rendered entries of
/// the window rather than over a materialized body. `None` for any other
/// resource.
pub(crate) async fn grep_logs(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    params: &[QueryParam],
    payload: &GrepPayload,
) -> Option<Result<GrepWindow, String>> {
    if !matches!(resource, CairnResource::Logs) {
        return None;
    }
    Some(grep_logs_inner(orch, request, params, payload).await)
}

async fn grep_logs_inner(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let query = LogsQuery::parse(params)?;
    if query.process.owner_only() {
        log_reader_acts_for_install_owner(&orch.db, request).await?;
    }
    let dir = cairn_common::paths::cairn_log_dir();
    let params = params.to_vec();
    let payload = payload.clone();
    let scrub = cairn_common::security::registry().snapshot();
    tokio::task::spawn_blocking(move || {
        grep_logs_window(&dir, &query, &params, &payload, ScanLimits::grep(), &scrub)
    })
    .await
    .map_err(|error| format!("Log grep failed: {error}"))?
}

// ============================================================================
// Producers (synchronous; called on a blocking thread)
// ============================================================================

/// How much one windowed read may do before it offers `continue:`.
#[derive(Debug, Clone, Copy)]
struct ScanLimits {
    bytes: u64,
    entries: Option<usize>,
}

impl ScanLimits {
    fn for_read(limits: ReadLimits) -> Self {
        Self {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: (limits == ReadLimits::Paged).then_some(LOGS_MAX_ENTRIES),
        }
    }

    fn grep() -> Self {
        Self {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            entries: None,
        }
    }
}

fn logs_body(
    dir: &Path,
    query: &LogsQuery,
    params: &[QueryParam],
    scan: ScanLimits,
    scrub: &Arc<RegistrySnapshot>,
) -> Result<String, String> {
    if !dir.exists() {
        return Ok(format!(
            "No log files found: {} does not exist",
            dir.display()
        ));
    }
    if !query.windowed() {
        return tail_body(dir, query, scan, scrub);
    }
    let plan = plan_window(dir, query)?;
    if plan.files.is_empty() {
        return Ok(no_files_message(dir, query));
    }
    let mut stream = WindowStream::new(&plan, scan, Arc::clone(scrub));
    let mut lines = Vec::new();
    while let Some(entry) = stream.next_entry().map_err(|error| error.to_string())? {
        lines.push(entry);
    }
    let note = stream.page_note(&plan, params, "entries");
    if lines.is_empty() {
        lines.push(format!(
            "(no log entries in the window {})",
            plan.describe_window()
        ));
    }
    if let Some(note) = note {
        lines.push(note);
    }
    Ok(lines.join("\n"))
}

fn grep_logs_window(
    dir: &Path,
    query: &LogsQuery,
    params: &[QueryParam],
    payload: &GrepPayload,
    scan: ScanLimits,
    scrub: &Arc<RegistrySnapshot>,
) -> Result<GrepWindow, String> {
    if payload.line_window.is_some() {
        return Err("offset/limit beside grep choose lines of a rendered body, and a log grep streams its window instead: narrow it with since= and until=".to_string());
    }
    if !dir.exists() {
        return Err(format!(
            "No log files found: {} does not exist",
            dir.display()
        ));
    }
    let plan = plan_window(dir, query)?;
    if plan.files.is_empty() {
        return Err(no_files_message(dir, query));
    }
    let stream = WindowStream::new(&plan, scan, Arc::clone(scrub));
    let mut reader = EntryReader::new(stream);
    let mut window = grep_reader(&mut reader, payload)?;
    if let Some(error) = reader.error.take() {
        return Err(error.to_string());
    }
    if let Some(note) = reader.stream.page_note(&plan, params, "counts") {
        window.body.push('\n');
        window.body.push_str(&note);
    }
    Ok(window)
}

fn no_files_message(dir: &Path, query: &LogsQuery) -> String {
    let process = query.process.name();
    match query.date {
        Some(date) => format!("No {process} log file for {date} in {}", dir.display()),
        None => format!("No {process} log files in {}", dir.display()),
    }
}

fn scrub_entry(scrub: &RegistrySnapshot, entry: String) -> String {
    if scrub.is_empty() {
        return entry;
    }
    let mut found = Detections::new();
    scrub.scrub_str(&entry, &mut found).unwrap_or(entry)
}

// ============================================================================
// The tail read
// ============================================================================

fn date_from_log_filename(name: &str) -> Option<&str> {
    name.strip_suffix(".jsonl")?
        .rsplit_once('.')
        .map(|(_, date)| date)
}

/// Resolve log files for `prefixes`, optionally pinned to `date` (`YYYY-MM-DD`).
/// Without a date, all files for the newest available date in the selected
/// source are returned so same-day `cairn-mcp` and `cairn-cmd` logs remain visible
/// across an upgrade.
fn resolve_log_files(dir: &Path, prefixes: &[&str], date: Option<&str>) -> Vec<PathBuf> {
    let mut matches: Vec<(String, PathBuf)> = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if !name.ends_with(".jsonl") {
            continue;
        }
        let Some(entry_date) = date_from_log_filename(&name) else {
            continue;
        };
        // The prefix is the whole stem before the date, so `cairn-orch` never
        // also selects a file such as `cairn-orch-sample`.
        let stem = &name[..name.len() - ".jsonl".len() - entry_date.len() - 1];
        if !prefixes.contains(&stem) {
            continue;
        }
        if date.is_some_and(|date| date != entry_date) {
            continue;
        }
        matches.push((entry_date.to_string(), entry.path()));
    }

    if date.is_none() {
        let Some(newest_date) = matches.iter().map(|(date, _)| date.clone()).max() else {
            return Vec::new();
        };
        matches.retain(|(entry_date, _)| entry_date == &newest_date);
    }
    matches.sort_by(|(_, a), (_, b)| a.cmp(b));
    matches.into_iter().map(|(_, path)| path).collect()
}

/// Read a daily log whole for code, or for a model up to [`LOGS_MAX_ENTRIES`]
/// trailing lines bounded to the last [`LOGS_TAIL_MAX_BYTES`], and whether
/// earlier lines were left unread. A mid-file seek can land inside a line, so
/// the first (possibly partial) line of a seeked read is dropped.
fn read_log_tail_lines(path: &Path, limits: ScanLimits) -> io::Result<(Vec<String>, bool)> {
    let mut file = File::open(path)?;
    let size = file.metadata()?.len();
    let paged = limits.entries.is_some();
    let start = if paged {
        size.saturating_sub(LOGS_TAIL_MAX_BYTES)
    } else {
        0
    };
    file.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines: Vec<&str> = text.lines().collect();
    if start > 0 && !lines.is_empty() {
        lines.remove(0);
    }
    let take_from = match limits.entries {
        Some(entries) => lines.len().saturating_sub(entries),
        None => 0,
    };
    Ok((
        lines[take_from..].iter().map(|s| s.to_string()).collect(),
        start > 0 || take_from > 0,
    ))
}

fn tail_body(
    dir: &Path,
    query: &LogsQuery,
    scan: ScanLimits,
    scrub: &RegistrySnapshot,
) -> Result<String, String> {
    let date = query.date.map(|date| date.to_string());
    let paths = resolve_log_files(dir, query.process.prefixes(), date.as_deref());
    if paths.is_empty() {
        return Ok(no_files_message(dir, query));
    }

    let mut rendered = Vec::new();
    for path in &paths {
        let (lines, earlier_unread) = read_log_tail_lines(path, scan)
            .map_err(|error| format!("Failed to read {}: {error}", path.display()))?;
        // The read pages within the tail it took; say so where a reader
        // starting at the top would otherwise take this for the file's start.
        if earlier_unread {
            rendered.push(format!(
                "(earlier entries of {} are not shown: a read takes at most the last {LOGS_MAX_ENTRIES} entries within the file's final {} MiB; set since= and until= to read a window anywhere in the day)",
                path.display(),
                LOGS_TAIL_MAX_BYTES / (1024 * 1024)
            ));
        }
        rendered.extend(
            lines
                .iter()
                .filter_map(|line| render_log_entry(line))
                .map(|entry| scrub_entry(scrub, entry)),
        );
    }

    if rendered.is_empty() {
        let file_list = paths
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!("(no log entries in {file_list})"))
    } else {
        Ok(rendered.join("\n"))
    }
}

/// Escape control characters so each rendered entry stays a single greppable
/// line (the universal grep path treats one entry as one line).
fn escape_log_text(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

/// Render a non-string structured field value compactly for `key=value` tails.
fn log_field_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Render one JSONL log line as a single plain text line:
/// `TIMESTAMP LEVEL target: message [key=value ...]`. Returns `None` for blank
/// or unparseable lines. Extra structured fields beyond `message` are appended
/// in sorted-key order for determinism.
fn render_log_entry(line: &str) -> Option<String> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(line).ok()?;
    let timestamp = value
        .get("timestamp")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let level = value
        .get("level")
        .and_then(|v| v.as_str())
        .unwrap_or("INFO");
    let target = value.get("target").and_then(|v| v.as_str()).unwrap_or("");
    let fields = value.get("fields");
    let message = fields
        .and_then(|f| f.get("message"))
        .and_then(|m| m.as_str())
        .unwrap_or("");

    let mut rendered = format!(
        "{timestamp} {level:<5} {target}: {}",
        escape_log_text(message)
    );

    if let Some(serde_json::Value::Object(map)) = fields {
        let mut extras: Vec<(&String, &serde_json::Value)> = map
            .iter()
            .filter(|(key, _)| key.as_str() != "message")
            .collect();
        extras.sort_by(|a, b| a.0.cmp(b.0));
        for (key, val) in extras {
            rendered.push(' ');
            rendered.push_str(key);
            rendered.push('=');
            rendered.push_str(&escape_log_text(&log_field_value(val)));
        }
    }

    // The span chain the event ran in, outermost first, as tracing's text
    // format writes it: a run id or a duration is often a span field, and grep
    // can only find what the line shows.
    let spans: Vec<&serde_json::Value> = match value.get("spans") {
        Some(serde_json::Value::Array(spans)) if !spans.is_empty() => spans.iter().collect(),
        _ => value.get("span").into_iter().collect(),
    };
    let chain: Vec<String> = spans.into_iter().filter_map(render_span).collect();
    if !chain.is_empty() {
        rendered.push_str(" in ");
        rendered.push_str(&chain.join(":"));
    }
    Some(rendered)
}

/// One span as `name{key=value ...}`, its fields in sorted-key order.
fn render_span(span: &serde_json::Value) -> Option<String> {
    let serde_json::Value::Object(map) = span else {
        return None;
    };
    let name = map
        .get("name")
        .and_then(|name| name.as_str())
        .unwrap_or("span");
    let mut fields: Vec<(&String, &serde_json::Value)> = map
        .iter()
        .filter(|(key, _)| key.as_str() != "name")
        .collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let fields: Vec<String> = fields
        .into_iter()
        .map(|(key, value)| format!("{key}={}", escape_log_text(&log_field_value(value))))
        .collect();
    Some(format!("{}{{{}}}", escape_log_text(name), fields.join(" ")))
}

// ============================================================================
// The window read
// ============================================================================

/// The files and exact bounds one windowed read covers.
#[derive(Debug)]
struct WindowPlan {
    files: Vec<PathBuf>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    /// Whether `date=` pinned the read to one day, which a continuation keeps.
    dated: bool,
}

impl WindowPlan {
    fn describe_window(&self) -> String {
        let since = self.since.map_or("the start".to_string(), stamp);
        let until = self.until.map_or("the end".to_string(), stamp);
        format!("{since}–{until}")
    }
}

fn stamp(instant: DateTime<Utc>) -> String {
    instant.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn newest_log_date(dir: &Path, prefixes: &[&str]) -> Option<NaiveDate> {
    resolve_log_files(dir, prefixes, None)
        .first()
        .and_then(|path| path.file_name())
        .and_then(|name| name.to_str())
        .and_then(date_from_log_filename)
        .and_then(|date| NaiveDate::parse_from_str(date, "%Y-%m-%d").ok())
}

/// Resolve a query to the daily files it spans and its exact bounds.
///
/// A clock-time bound reads on `date=`, else on the date of the other bound's
/// instant, else on the newest day with a file. Without `date=`, an instant
/// window spans each daily file from its start's date to its end's (or the
/// newest file's), at most [`LOGS_MAX_DAYS`].
fn plan_window(dir: &Path, query: &LogsQuery) -> Result<WindowPlan, String> {
    let prefixes = query.process.prefixes();
    let instant_date = query
        .since
        .and_then(Bound::instant_date)
        .or_else(|| query.until.and_then(Bound::instant_date));
    let newest = newest_log_date(dir, prefixes);
    let Some(base) = query.date.or(instant_date).or(newest) else {
        return Ok(WindowPlan {
            files: Vec::new(),
            since: None,
            until: None,
            dated: query.date.is_some(),
        });
    };
    let since = query.since.map(|bound| bound.on(base));
    let until = query.until.map(|bound| bound.on(base));
    if let Some(date) = query.date {
        for (key, instant) in [("since", since), ("until", until)] {
            if let Some(instant) = instant.filter(|instant| instant.date_naive() != date) {
                return Err(format!(
                    "{key}={} is not on date={date}: give a clock time HH:MM[:SS] with date=, or drop date= to span days with RFC 3339 instants",
                    stamp(instant)
                ));
            }
        }
    }
    if let (Some(since), Some(until)) = (since, until) {
        if since > until {
            return Err(format!(
                "since={} is after until={}: a window runs forward in time",
                stamp(since),
                stamp(until)
            ));
        }
    }

    let dates: Vec<NaiveDate> = match query.date {
        Some(date) => vec![date],
        None => {
            let first = since.map_or(base, |since| since.date_naive());
            let last = match until {
                Some(until) => until.date_naive(),
                None => newest.filter(|newest| *newest > first).unwrap_or(first),
            };
            let days = (last - first).num_days() + 1;
            if days > LOGS_MAX_DAYS {
                return Err(format!(
                    "The window {first} to {last} spans {days} daily files; a read spans at most {LOGS_MAX_DAYS}. Set until= or narrow since=."
                ));
            }
            first.iter_days().take(days as usize).collect()
        }
    };
    let files = dates
        .iter()
        .flat_map(|date| resolve_log_files(dir, prefixes, Some(&date.to_string())))
        .collect();
    Ok(WindowPlan {
        files,
        since,
        until,
        dated: query.date.is_some(),
    })
}

/// The timestamp of a log line, read from the fixed `{"timestamp":"…"` prefix
/// the JSON writer puts first, with no JSON parse.
fn line_timestamp(line: &[u8]) -> Option<DateTime<Utc>> {
    let rest = line.strip_prefix(b"{\"timestamp\":\"")?;
    let end = rest.iter().position(|byte| *byte == b'"')?;
    let text = std::str::from_utf8(&rest[..end]).ok()?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|instant| instant.with_timezone(&Utc))
}

/// The first timestamp on a line starting after byte `pos`, looking a few
/// lines ahead past any that carry none.
fn timestamp_after(file: &mut File, pos: u64) -> io::Result<Option<DateTime<Utc>>> {
    file.seek(SeekFrom::Start(pos))?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    if pos > 0 {
        reader.read_until(b'\n', &mut line)?;
    }
    for _ in 0..8 {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            return Ok(None);
        }
        if let Some(instant) = line_timestamp(&line) {
            return Ok(Some(instant));
        }
    }
    Ok(None)
}

/// The offset of the first line that starts at or after byte `pos`.
fn line_start_at_or_after(file: &mut File, pos: u64) -> io::Result<u64> {
    if pos == 0 {
        return Ok(0);
    }
    file.seek(SeekFrom::Start(pos - 1))?;
    let mut reader = BufReader::new(file);
    let mut skipped = Vec::new();
    let read = reader.read_until(b'\n', &mut skipped)?;
    Ok(pos - 1 + read as u64)
}

/// Bisect `file` for a line start at or before the first line stamped at or
/// after `target`. A probe that finds no timestamp moves left, which can only
/// make the read start earlier.
fn seek_to(file: &mut File, target: DateTime<Utc>) -> io::Result<u64> {
    let size = file.metadata()?.len();
    let (mut lo, mut hi) = (0u64, size);
    while hi - lo > SEEK_GRANULARITY {
        let mid = lo + (hi - lo) / 2;
        match timestamp_after(file, mid)? {
            Some(instant) if instant < target => lo = mid,
            _ => hi = mid,
        }
    }
    line_start_at_or_after(file, lo)
}

/// The windowed entries of a [`WindowPlan`], streamed in file order.
///
/// Lines are only roughly ordered by time, so a page boundary is drawn on a
/// timestamp, not a byte offset. When the scan budget or the entry cap runs
/// out, the next in-window line's timestamp becomes the cut: this page keeps
/// every in-window entry stamped before it (reading [`LOGS_ORDER_SLACK`] past
/// it to catch late writers) and the continuation starts at it. Entries are
/// held until no later line can still precede them, so an entry stamped at or
/// after the cut that was read before the cut was found is withheld rather
/// than shown twice.
struct WindowStream {
    files: VecDeque<PathBuf>,
    current: Option<BufReader<File>>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    scan: ScanLimits,
    scanned: u64,
    accepted: usize,
    held: VecDeque<(Option<DateTime<Utc>>, String)>,
    newest_seen: Option<DateTime<Utc>>,
    first_entry: Option<DateTime<Utc>>,
    cut: Option<DateTime<Utc>>,
    reading_done: bool,
    scrub: Arc<RegistrySnapshot>,
    line: Vec<u8>,
}

impl WindowStream {
    fn new(plan: &WindowPlan, scan: ScanLimits, scrub: Arc<RegistrySnapshot>) -> Self {
        Self {
            files: plan.files.iter().cloned().collect(),
            current: None,
            since: plan.since,
            until: plan.until,
            scan,
            scanned: 0,
            accepted: 0,
            held: VecDeque::new(),
            newest_seen: None,
            first_entry: None,
            cut: None,
            reading_done: false,
            scrub,
            line: Vec::new(),
        }
    }

    /// The next scrubbed, rendered entry, or `None` once the page is done.
    fn next_entry(&mut self) -> io::Result<Option<String>> {
        loop {
            if let Some((stamped, _)) = self.held.front() {
                let settled = self.reading_done
                    || match (stamped, self.newest_seen) {
                        (Some(stamped), Some(newest)) => newest > *stamped + LOGS_ORDER_SLACK,
                        _ => true,
                    };
                if settled {
                    let (stamped, entry) = self.held.pop_front().expect("front was present");
                    if self.past_cut(stamped) {
                        continue;
                    }
                    return Ok(Some(entry));
                }
            }
            if self.reading_done {
                return Ok(None);
            }
            self.read_line()?;
        }
    }

    fn past_cut(&self, stamped: Option<DateTime<Utc>>) -> bool {
        match (self.cut, stamped) {
            (Some(cut), Some(stamped)) => stamped >= cut,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    fn open_next(&mut self) -> io::Result<bool> {
        let Some(path) = self.files.pop_front() else {
            return Ok(false);
        };
        let mut file = File::open(&path)?;
        let start = match self.since {
            Some(since) => seek_to(&mut file, since - LOGS_ORDER_SLACK)?,
            None => 0,
        };
        file.seek(SeekFrom::Start(start))?;
        self.current = Some(BufReader::with_capacity(256 * 1024, file));
        Ok(true)
    }

    fn read_line(&mut self) -> io::Result<()> {
        if self.current.is_none() && !self.open_next()? {
            self.reading_done = true;
            return Ok(());
        }
        let reader = self.current.as_mut().expect("a file is open");
        self.line.clear();
        let read = reader.read_until(b'\n', &mut self.line)?;
        if read == 0 {
            self.current = None;
            return Ok(());
        }
        let stamped = line_timestamp(&self.line);
        // The seek lands up to one bisection step before the window; those
        // bytes are the seek's cost, not the window's, so they are not
        // charged to the budget.
        let before_window = match (stamped, self.since) {
            (Some(stamped), Some(since)) => stamped < since - LOGS_ORDER_SLACK,
            _ => false,
        };
        if !before_window {
            self.scanned += read as u64;
        }
        if let Some(stamped) = stamped {
            if self.newest_seen.is_none_or(|newest| stamped > newest) {
                self.newest_seen = Some(stamped);
            }
            let stop_after = match (self.until, self.cut) {
                (_, Some(cut)) => Some(cut),
                (Some(until), None) => Some(until),
                (None, None) => None,
            };
            if stop_after.is_some_and(|stop| stamped > stop + LOGS_ORDER_SLACK) {
                // Every later file is later still.
                self.reading_done = true;
                self.current = None;
                return Ok(());
            }
            let in_window = self.since.is_none_or(|since| stamped >= since)
                && self.until.is_none_or(|until| stamped <= until);
            if !in_window {
                return Ok(());
            }
            // A cut falls after the page's first entry, so every page moves
            // the window forward and a continuation never repeats its read.
            if self.cut.is_none()
                && self.first_entry.is_some_and(|first| stamped > first)
                && (self.scanned > self.scan.bytes
                    || self
                        .scan
                        .entries
                        .is_some_and(|entries| self.accepted >= entries))
            {
                self.cut = Some(stamped);
            }
        }
        if self.past_cut(stamped) {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&self.line);
        let Some(rendered) = render_log_entry(&text) else {
            return Ok(());
        };
        if self.first_entry.is_none() {
            self.first_entry = stamped;
        }
        self.accepted += 1;
        let entry = scrub_entry(&self.scrub, rendered);
        self.held.push_back((stamped, entry));
        Ok(())
    }

    /// The sentence a page ends with when it stopped before its window did:
    /// which span it covered and the read that resumes after it.
    fn page_note(&self, plan: &WindowPlan, params: &[QueryParam], noun: &str) -> Option<String> {
        let cut = self.cut?;
        let from = plan
            .since
            .or(self.first_entry)
            .map_or("the start".to_string(), stamp);
        let why = if self.scanned > self.scan.bytes {
            format!(
                "the read scanned its {} MiB budget",
                self.scan.bytes / (1024 * 1024)
            )
        } else {
            format!(
                "a read returns at most {} entries",
                self.scan.entries.unwrap_or(LOGS_MAX_ENTRIES)
            )
        };
        Some(format!(
            "(searched {from}–{} of the window, where {why}; the {noun} above cover that span)\ncontinue: {}",
            stamp(cut),
            continuation_uri(params, cut, plan.dated)
        ))
    }
}

/// The read that resumes a cut window at `cut`: the same query with `since`
/// moved to the cut and any match offset dropped.
fn continuation_uri(params: &[QueryParam], cut: DateTime<Utc>, dated: bool) -> String {
    let mut parts: Vec<String> = params
        .iter()
        .filter(|param| !matches!(param.key.as_str(), "since" | "head_offset"))
        .filter(|param| dated || param.key != "date")
        .map(|param| format!("{}={}", param.key, param.value))
        .collect();
    // Full precision: the cut excludes its own instant from this page, so a
    // `since` rounded below it would repeat entries, and could stop advancing.
    parts.push(format!(
        "since={}",
        cut.to_rfc3339_opts(SecondsFormat::AutoSi, true)
    ));
    format!("cairn://logs?{}", parts.join("&"))
}

/// A [`WindowStream`] as a byte reader: each entry followed by a newline, so
/// grep counts and numbers rendered entries.
struct EntryReader {
    stream: WindowStream,
    pending: Vec<u8>,
    position: usize,
    error: Option<io::Error>,
}

impl EntryReader {
    fn new(stream: WindowStream) -> Self {
        Self {
            stream,
            pending: Vec::new(),
            position: 0,
            error: None,
        }
    }
}

impl Read for EntryReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        while self.position >= self.pending.len() {
            match self.stream.next_entry() {
                Ok(Some(entry)) => {
                    self.pending.clear();
                    self.pending.extend_from_slice(entry.as_bytes());
                    self.pending.push(b'\n');
                    self.position = 0;
                }
                Ok(None) => return Ok(0),
                Err(error) => {
                    // Kept so the caller reports the read failure itself
                    // rather than a grep error about it.
                    let reported = io::Error::new(error.kind(), error.to_string());
                    self.error = Some(error);
                    return Err(reported);
                }
            }
        }
        let available = &self.pending[self.position..];
        let count = available.len().min(buffer.len());
        buffer[..count].copy_from_slice(&available[..count]);
        self.position += count;
        Ok(count)
    }
}

#[cfg(test)]
#[path = "logs_tests.rs"]
mod tests;
