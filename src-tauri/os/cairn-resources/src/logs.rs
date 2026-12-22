use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::query::{QueryParam, GREP_MODIFIER_KEYS};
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

const LOGS_TAIL_MAX_BYTES: u64 = 4 * 1024 * 1024;

const LOGS_MAX_ENTRIES: usize = 2_000;

const LOGS_SCAN_BUDGET_BYTES: u64 = 256 * 1024 * 1024;

const LOGS_SCAN_BUDGET_TIME: Duration = Duration::from_secs(60);

// WHY: concurrent writers interleave lines; the largest measured inversion in a
// 2 M-line day was 0.652 s.
const LOGS_ORDER_SLACK: TimeDelta = TimeDelta::seconds(2);

const LOGS_MAX_DAYS: i64 = 7;

const SEEK_GRANULARITY: u64 = 64 * 1024;

const VIEW_KEYS: &[&str] = &["offset", "limit", "char_offset"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogProcess {
    App,
    Mcp,
    Server,
    Orch,
    Exec,
}

impl LogProcess {
    const ALL: [Self; 5] = [Self::App, Self::Mcp, Self::Server, Self::Orch, Self::Exec];

    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "app" => Ok(Self::App),
            "mcp" => Ok(Self::Mcp),
            "server" => Ok(Self::Server),
            "orch" => Ok(Self::Orch),
            "exec" => Ok(Self::Exec),
            other => Err(format!(
                "Unknown process '{other}' for cairn://logs (expected app, mcp, server, orch, exec, a comma list of them, or all)"
            )),
        }
    }

    fn parse_list(value: &str) -> Result<Vec<Self>, String> {
        if value.trim() == "all" {
            return Ok(Self::ALL.to_vec());
        }
        let mut processes = Vec::new();
        for item in value.split(',') {
            let process = Self::parse(item.trim())?;
            if !processes.contains(&process) {
                processes.push(process);
            }
        }
        Ok(processes)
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

    // WHY: `mcp` keeps reading the `cairn-mcp` prefix written before the binary became `cairn-cmd`.
    fn prefixes(self) -> &'static [&'static str] {
        match self {
            Self::App => &["cairn-app"],
            Self::Mcp => &["cairn-cmd", "cairn-mcp"],
            Self::Server => &["cairn-server"],
            Self::Orch => &["cairn-orch"],
            Self::Exec => &["cairn-exec"],
        }
    }

    fn owner_only(self) -> bool {
        matches!(self, Self::Orch | Self::Exec)
    }
}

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

#[derive(Debug, Clone)]
struct LogsQuery {
    processes: Vec<LogProcess>,
    date: Option<NaiveDate>,
    since: Option<Bound>,
    until: Option<Bound>,
}

impl LogsQuery {
    fn parse(params: &[QueryParam]) -> Result<Self, String> {
        let mut processes = None;
        let mut date = None;
        let mut since = None;
        let mut until = None;
        for param in params {
            match param.key.as_str() {
                "process" => processes = Some(LogProcess::parse_list(&param.value)?),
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
                key if VIEW_KEYS.contains(&key) || GREP_MODIFIER_KEYS.contains(&key) => {}
                key => {
                    return Err(format!(
                        "Unsupported query parameter '{key}' for cairn://logs (supported: process, date, since, until)"
                    ))
                }
            }
        }
        Ok(Self {
            processes: processes.unwrap_or_else(|| vec![LogProcess::App]),
            date,
            since,
            until,
        })
    }

    fn windowed(&self) -> bool {
        self.since.is_some() || self.until.is_some()
    }

    fn owner_only(&self) -> bool {
        self.processes.iter().any(|process| process.owner_only())
    }

    fn tagged(&self) -> bool {
        self.processes.len() > 1
    }

    fn prefixes(&self) -> Vec<&'static str> {
        self.processes
            .iter()
            .flat_map(|process| process.prefixes().iter().copied())
            .collect()
    }
}

fn tag_entry(process: LogProcess, entry: String) -> String {
    format!("[{}] {entry}", process.name())
}

fn earliest_head(heads: impl Iterator<Item = Option<Option<DateTime<Utc>>>>) -> Option<usize> {
    let mut earliest: Option<(usize, DateTime<Utc>)> = None;
    for (index, head) in heads.enumerate() {
        match head {
            None => {}
            Some(None) => return Some(index),
            Some(Some(stamp)) if earliest.is_none_or(|(_, at)| stamp < at) => {
                earliest = Some((index, stamp));
            }
            Some(Some(_)) => {}
        }
    }
    earliest.map(|(index, _)| index)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogReader {
    DesktopOperator,
    JobRun,
    ApiClient,
    UnverifiedLocal,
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

const PERSONAL_WORKSPACE_ID: &str = "default";

const OWNER_RECORD: &str = "The orchestrator and executor logs (process=orch|exec) are the install owner's cross-project record, served only to a run acting for the install owner; a project-scoped log read does not exist yet.";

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

pub(crate) async fn read_logs_body(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    params: &[QueryParam],
) -> Result<String, String> {
    let query = LogsQuery::parse(params)?;
    if query.owner_only() {
        log_reader_acts_for_install_owner(&orch.db, request).await?;
    }
    let dir = cairn_common::paths::cairn_log_dir();
    let limits = ReadLimits::for_request(request);
    let params = params.to_vec();
    let scrub = cairn_common::security::registry().snapshot();
    cancellable_scan(move |cancelled| {
        logs_body(
            &dir,
            &query,
            &params,
            ScanLimits::for_read(limits),
            &scrub,
            cancelled,
        )
    })
    .await
    .map_err(|error| format!("Log read failed: {error}"))?
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// WHY: aborting a read drops this future, but `spawn_blocking` work runs on, so the drop is
// what tells the scan to stop.
async fn cancellable_scan<T: Send + 'static>(
    scan: impl FnOnce(&Arc<AtomicBool>) -> T + Send + 'static,
) -> Result<T, tokio::task::JoinError> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel = CancelOnDrop(Arc::clone(&cancelled));
    tokio::task::spawn_blocking(move || scan(&cancelled)).await
}

fn check_cancelled(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(io::Error::other("the log read was cancelled"));
    }
    Ok(())
}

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
    if query.owner_only() {
        log_reader_acts_for_install_owner(&orch.db, request).await?;
    }
    let dir = cairn_common::paths::cairn_log_dir();
    let params = params.to_vec();
    let payload = payload.clone();
    let scrub = cairn_common::security::registry().snapshot();
    cancellable_scan(move |cancelled| {
        grep_logs_window(
            &dir,
            &query,
            &params,
            &payload,
            ScanLimits::grep(),
            &scrub,
            cancelled,
        )
    })
    .await
    .map_err(|error| format!("Log grep failed: {error}"))?
}

#[derive(Debug, Clone, Copy)]
struct ScanLimits {
    bytes: u64,
    time: Duration,
    entries: Option<usize>,
}

impl ScanLimits {
    fn for_read(limits: ReadLimits) -> Self {
        Self {
            entries: (limits == ReadLimits::Paged).then_some(LOGS_MAX_ENTRIES),
            ..Self::grep()
        }
    }

    fn grep() -> Self {
        Self {
            bytes: LOGS_SCAN_BUDGET_BYTES,
            time: LOGS_SCAN_BUDGET_TIME,
            entries: None,
        }
    }

    fn describe(&self, bound: ScanBound) -> String {
        match bound {
            ScanBound::Bytes => format!(
                "the read scanned its {} MiB budget",
                self.bytes / (1024 * 1024)
            ),
            ScanBound::Time => {
                format!("the read reached its {} s time bound", self.time.as_secs())
            }
            ScanBound::Entries => format!(
                "a read returns at most {} entries",
                self.entries.unwrap_or(LOGS_MAX_ENTRIES)
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanBound {
    Bytes,
    Time,
    Entries,
}

fn logs_body(
    dir: &Path,
    query: &LogsQuery,
    params: &[QueryParam],
    scan: ScanLimits,
    scrub: &Arc<RegistrySnapshot>,
    cancelled: &Arc<AtomicBool>,
) -> Result<String, String> {
    if !dir.exists() {
        return Ok(format!(
            "No log files found: {} does not exist",
            dir.display()
        ));
    }
    if !query.windowed() {
        return tail_body(dir, query, scan, scrub, cancelled);
    }
    let plan = plan_window(dir, query)?;
    if plan.is_empty() {
        return Ok(no_files_message(dir, query));
    }
    let mut stream = WindowStream::new(&plan, scan, Arc::clone(scrub), Arc::clone(cancelled));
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
    cancelled: &Arc<AtomicBool>,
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
    if plan.is_empty() {
        return Err(no_files_message(dir, query));
    }
    let stream = WindowStream::new(&plan, scan, Arc::clone(scrub), Arc::clone(cancelled));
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
    let process = query
        .processes
        .iter()
        .map(|process| process.name())
        .collect::<Vec<_>>()
        .join(", ");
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

fn date_from_log_filename(name: &str) -> Option<&str> {
    name.strip_suffix(".jsonl")?
        .rsplit_once('.')
        .map(|(_, date)| date)
}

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
    cancelled: &AtomicBool,
) -> Result<String, String> {
    let date = query
        .date
        .or_else(|| newest_log_date(dir, &query.prefixes()))
        .map(|date| date.to_string());
    let sources: Vec<(LogProcess, Vec<PathBuf>)> = query
        .processes
        .iter()
        .map(|process| {
            let paths = match date.as_deref() {
                Some(date) => resolve_log_files(dir, process.prefixes(), Some(date)),
                None => Vec::new(),
            };
            (*process, paths)
        })
        .collect();
    if sources.iter().all(|(_, paths)| paths.is_empty()) {
        return Ok(no_files_message(dir, query));
    }

    let tagged = query.tagged();
    let mut rendered = Vec::new();
    let mut merging: Vec<(Option<DateTime<Utc>>, String)> = Vec::new();
    for (process, paths) in &sources {
        let mut last = None;
        for path in paths {
            let (lines, earlier_unread) = read_log_tail_lines(path, scan)
                .map_err(|error| format!("Failed to read {}: {error}", path.display()))?;
            if earlier_unread {
                rendered.push(format!(
                    "(earlier entries of {} are not shown: a read takes at most the last {LOGS_MAX_ENTRIES} entries within the file's final {} MiB; set since= and until= to read a window anywhere in the day)",
                    path.display(),
                    LOGS_TAIL_MAX_BYTES / (1024 * 1024)
                ));
            }
            for line in &lines {
                check_cancelled(cancelled).map_err(|error| error.to_string())?;
                let Some(entry) = render_log_entry(line) else {
                    continue;
                };
                let entry = scrub_entry(scrub, entry);
                if tagged {
                    last = line_timestamp(line.as_bytes()).or(last);
                    merging.push((last, tag_entry(*process, entry)));
                } else {
                    rendered.push(entry);
                }
            }
        }
    }
    if tagged {
        merging.sort_by_key(|(stamped, _)| *stamped);
        let mut merged: Vec<String> = merging.into_iter().map(|(_, entry)| entry).collect();
        if let Some(max) = scan.entries.filter(|max| merged.len() > *max) {
            merged.drain(..merged.len() - max);
            rendered.push(format!(
                "(earlier merged entries are not shown: a read of several processes keeps the last {max} entries across them; set since= and until= to read a window anywhere in the day)"
            ));
        }
        rendered.extend(merged);
    }
    let paths: Vec<&PathBuf> = sources.iter().flat_map(|(_, paths)| paths).collect();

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

fn escape_log_text(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

fn log_field_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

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

#[derive(Debug)]
struct WindowPlan {
    sources: Vec<(LogProcess, Vec<PathBuf>)>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    dated: bool,
}

impl WindowPlan {
    fn is_empty(&self) -> bool {
        self.sources.iter().all(|(_, files)| files.is_empty())
    }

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

fn plan_window(dir: &Path, query: &LogsQuery) -> Result<WindowPlan, String> {
    let instant_date = query
        .since
        .and_then(Bound::instant_date)
        .or_else(|| query.until.and_then(Bound::instant_date));
    let newest = newest_log_date(dir, &query.prefixes());
    let Some(base) = query.date.or(instant_date).or(newest) else {
        return Ok(WindowPlan {
            sources: Vec::new(),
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
    let sources = query
        .processes
        .iter()
        .map(|process| {
            let files = dates
                .iter()
                .flat_map(|date| {
                    resolve_log_files(dir, process.prefixes(), Some(&date.to_string()))
                })
                .collect();
            (*process, files)
        })
        .collect();
    Ok(WindowPlan {
        sources,
        since,
        until,
        dated: query.date.is_some(),
    })
}

fn line_timestamp(line: &[u8]) -> Option<DateTime<Utc>> {
    let rest = line.strip_prefix(b"{\"timestamp\":\"")?;
    let end = rest.iter().position(|byte| *byte == b'"')?;
    let text = std::str::from_utf8(&rest[..end]).ok()?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|instant| instant.with_timezone(&Utc))
}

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

struct LogSource {
    process: LogProcess,
    files: VecDeque<PathBuf>,
    current: Option<BufReader<File>>,
    peeked: Option<PeekedLine>,
    held: VecDeque<HeldEntry>,
    last_stamp: Option<DateTime<Utc>>,
    newest_seen: Option<DateTime<Utc>>,
    done: bool,
}

type HeldEntry = (Option<DateTime<Utc>>, Option<DateTime<Utc>>, String);

struct PeekedLine {
    bytes: Vec<u8>,
    stamped: Option<DateTime<Utc>>,
}

impl LogSource {
    fn open_next(&mut self, since: Option<DateTime<Utc>>) -> io::Result<bool> {
        let Some(path) = self.files.pop_front() else {
            return Ok(false);
        };
        let mut file = File::open(&path)?;
        let start = match since {
            Some(since) => seek_to(&mut file, since - LOGS_ORDER_SLACK)?,
            None => 0,
        };
        file.seek(SeekFrom::Start(start))?;
        self.current = Some(BufReader::with_capacity(256 * 1024, file));
        Ok(true)
    }

    fn fill(&mut self, since: Option<DateTime<Utc>>) -> io::Result<()> {
        while self.peeked.is_none() && !self.done {
            if self.current.is_none() && !self.open_next(since)? {
                self.done = true;
                break;
            }
            let reader = self.current.as_mut().expect("a file is open");
            let mut bytes = Vec::new();
            if reader.read_until(b'\n', &mut bytes)? == 0 {
                self.current = None;
                continue;
            }
            let stamped = line_timestamp(&bytes);
            if let Some(stamped) = stamped {
                if self.newest_seen.is_none_or(|newest| stamped > newest) {
                    self.newest_seen = Some(stamped);
                }
            }
            self.peeked = Some(PeekedLine { bytes, stamped });
        }
        Ok(())
    }

    fn finish(&mut self) {
        self.done = true;
        self.current = None;
        self.peeked = None;
        self.files.clear();
    }
}

struct WindowStream {
    sources: Vec<LogSource>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    scan: ScanLimits,
    scanned: u64,
    accepted: usize,
    first_entry: Option<DateTime<Utc>>,
    cut: Option<Cut>,
    unstamped_skipped: usize,
    scrub: Arc<RegistrySnapshot>,
    tagged: bool,
    started: Instant,
    cancelled: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Copy)]
struct Cut {
    at: DateTime<Utc>,
    bound: ScanBound,
}

impl WindowStream {
    fn new(
        plan: &WindowPlan,
        scan: ScanLimits,
        scrub: Arc<RegistrySnapshot>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            sources: plan
                .sources
                .iter()
                .map(|(process, files)| LogSource {
                    process: *process,
                    files: files.iter().cloned().collect(),
                    current: None,
                    peeked: None,
                    held: VecDeque::new(),
                    last_stamp: None,
                    newest_seen: None,
                    done: false,
                })
                .collect(),
            since: plan.since,
            until: plan.until,
            scan,
            scanned: 0,
            accepted: 0,
            first_entry: None,
            cut: None,
            unstamped_skipped: 0,
            scrub,
            tagged: plan.sources.len() > 1,
            started: Instant::now(),
            cancelled,
        }
    }

    fn spent_work_bound(&self) -> Option<ScanBound> {
        if self.scanned > self.scan.bytes {
            Some(ScanBound::Bytes)
        } else if self.started.elapsed() >= self.scan.time {
            Some(ScanBound::Time)
        } else {
            None
        }
    }

    fn spent_bound(&self) -> Option<ScanBound> {
        self.spent_work_bound().or_else(|| {
            self.scan
                .entries
                .is_some_and(|entries| self.accepted >= entries)
                .then_some(ScanBound::Entries)
        })
    }

    // WHY: the next page starts at the cut, so a cut at this page's own start would repeat it.
    fn cut_advances(&self, stamped: DateTime<Utc>) -> bool {
        self.first_entry
            .or(self.since)
            .is_none_or(|start| stamped > start)
    }

    fn reading_done(&self) -> bool {
        self.sources.iter().all(|source| source.done)
    }

    fn next_entry(&mut self) -> io::Result<Option<String>> {
        loop {
            let heads = self
                .sources
                .iter()
                .map(|source| source.held.front().map(|(key, _, _)| *key));
            if let Some(index) = earliest_head(heads) {
                let key = self.sources[index]
                    .held
                    .front()
                    .expect("head was present")
                    .0;
                // WHY: a log writer lands lines out of order within its slack, so an entry is
                // released only once no source still reading can produce an earlier one.
                let settled = self.reading_done()
                    || key.is_none_or(|stamped| {
                        self.sources
                            .iter()
                            .filter(|source| !source.done)
                            .all(|source| {
                                source
                                    .newest_seen
                                    .is_some_and(|newest| newest > stamped + LOGS_ORDER_SLACK)
                            })
                    });
                if settled {
                    let (_, stamped, entry) = self.sources[index]
                        .held
                        .pop_front()
                        .expect("head was present");
                    if self.past_cut(stamped) {
                        continue;
                    }
                    return Ok(Some(entry));
                }
            }
            if self.reading_done() {
                return Ok(None);
            }
            self.read_line()?;
        }
    }

    fn past_cut(&self, stamped: Option<DateTime<Utc>>) -> bool {
        match (self.cut, stamped) {
            (Some(cut), Some(stamped)) => stamped >= cut.at,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    fn read_line(&mut self) -> io::Result<()> {
        check_cancelled(&self.cancelled)?;
        for source in &mut self.sources {
            source.fill(self.since)?;
        }
        let peeks = self
            .sources
            .iter()
            .map(|source| source.peeked.as_ref().map(|line| line.stamped));
        let Some(index) = earliest_head(peeks) else {
            return Ok(());
        };
        let PeekedLine { bytes, stamped } =
            self.sources[index].peeked.take().expect("peek was present");
        let before_window = match (stamped, self.since) {
            (Some(stamped), Some(since)) => stamped < since - LOGS_ORDER_SLACK,
            _ => false,
        };
        if !before_window {
            self.scanned += bytes.len() as u64;
        }
        if let Some(stamped) = stamped {
            let stop_after = match (self.until, self.cut) {
                (_, Some(cut)) => Some(cut.at),
                (Some(until), None) => Some(until),
                (None, None) => None,
            };
            if stop_after.is_some_and(|stop| stamped > stop + LOGS_ORDER_SLACK) {
                self.sources[index].finish();
                return Ok(());
            }
            let in_window = self.since.is_none_or(|since| stamped >= since)
                && self.until.is_none_or(|until| stamped <= until);
            if !in_window {
                return Ok(());
            }
            if self.cut.is_none() && self.cut_advances(stamped) {
                self.cut = self.spent_bound().map(|bound| Cut { at: stamped, bound });
            }
        } else if self.cut.is_none() && self.spent_work_bound().is_some() {
            // WHY: a page can only resume at a timestamp, so past a bound the scan stops
            // rendering and looks only for the next stamped line.
            self.unstamped_skipped += usize::from(!bytes.trim_ascii().is_empty());
            return Ok(());
        }
        if self.past_cut(stamped) {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&bytes);
        let Some(rendered) = render_log_entry(&text) else {
            return Ok(());
        };
        if self.first_entry.is_none() {
            self.first_entry = stamped;
        }
        self.accepted += 1;
        let source = &mut self.sources[index];
        let entry = scrub_entry(&self.scrub, rendered);
        if self.tagged {
            source.last_stamp = stamped.or(source.last_stamp);
            let key = source.last_stamp;
            let at = source.held.partition_point(|(held, _, _)| *held <= key);
            source
                .held
                .insert(at, (key, stamped, tag_entry(source.process, entry)));
        } else {
            source.held.push_back((stamped, stamped, entry));
        }
        Ok(())
    }

    fn page_note(&self, plan: &WindowPlan, params: &[QueryParam], noun: &str) -> Option<String> {
        let skipped = (self.unstamped_skipped > 0).then(|| {
            format!(
                "({} lines without a timestamp were not searched: the read had reached its bound)",
                self.unstamped_skipped
            )
        });
        let Some(cut) = self.cut else {
            return skipped;
        };
        let from = plan
            .since
            .or(self.first_entry)
            .map_or("the start".to_string(), stamp);
        let why = self.scan.describe(cut.bound);
        let page = format!(
            "(searched {from}–{} of the window, where {why}; the {noun} above cover that span)\ncontinue: {}",
            stamp(cut.at),
            continuation_uri(params, cut.at, plan.dated)
        );
        Some(match skipped {
            Some(skipped) => format!("{skipped}\n{page}"),
            None => page,
        })
    }
}

// WHY: query values arrive decoded, and `%` and `&` are the only bytes the read
// grammar splits on, so both are escaped again.
fn continuation_uri(params: &[QueryParam], cut: DateTime<Utc>, dated: bool) -> String {
    let mut parts: Vec<String> = params
        .iter()
        .filter(|param| !matches!(param.key.as_str(), "since" | "head_offset"))
        .filter(|param| dated || param.key != "date")
        .map(|param| {
            format!(
                "{}={}",
                param.key,
                param.value.replace('%', "%25").replace('&', "%26")
            )
        })
        .collect();
    // WHY: full precision; a rounded `since` would repeat entries and could stop advancing.
    parts.push(format!(
        "since={}",
        cut.to_rfc3339_opts(SecondsFormat::AutoSi, true)
    ));
    format!("cairn://logs?{}", parts.join("&"))
}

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
