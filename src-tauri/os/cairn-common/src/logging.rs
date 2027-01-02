use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Level, Subscriber};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer};

#[derive(Debug, Clone, Copy)]
pub enum ProcessTag {
    App,
    Cmd,
    Executor,
    Server,
    Runner,
}

fn is_housekept_log(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            (name.starts_with("cairn-") && name.ends_with(".jsonl"))
                || (name.starts_with("cairn-orch-sample.") && name.ends_with(".txt"))
        })
}

fn maintain_log_dir(
    log_dir: &Path,
    retention_days: u64,
    now: SystemTime,
    warned_large_files: &mut HashSet<PathBuf>,
) {
    let cutoff = now
        .checked_sub(Duration::from_secs(
            retention_days.saturating_mul(24 * 60 * 60),
        ))
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let Ok(entries) = std::fs::read_dir(log_dir) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if !is_housekept_log(&path) {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.modified().is_ok_and(|modified| modified < cutoff) {
            if let Err(error) = std::fs::remove_file(&path) {
                eprintln!(
                    "WARNING: failed to prune expired Cairn log {}: {error}",
                    path.display()
                );
            } else {
                warned_large_files.remove(&path);
            }
            continue;
        }
        if metadata.len() >= LOG_SIZE_WARNING_BYTES && warned_large_files.insert(path.clone()) {
            eprintln!(
                "WARNING: Cairn daily log {} is {} bytes (threshold {} bytes); investigate runaway logging",
                path.display(), metadata.len(), LOG_SIZE_WARNING_BYTES
            );
        }
    }
}

fn spawn_log_housekeeper(log_dir: PathBuf, retention_days: u64) -> LogHousekeeper {
    let stop = Arc::new((Mutex::new(false), Condvar::new()));
    let thread_stop = Arc::clone(&stop);
    let thread = std::thread::spawn(move || {
        let mut warned_large_files = HashSet::new();
        loop {
            maintain_log_dir(
                &log_dir,
                retention_days,
                SystemTime::now(),
                &mut warned_large_files,
            );
            let (lock, wake) = &*thread_stop;
            let stopped = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let (stopped, _) = wake
                .wait_timeout_while(stopped, LOG_HOUSEKEEPING_INTERVAL, |stopped| !*stopped)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if *stopped {
                break;
            }
        }
    });
    LogHousekeeper {
        stop,
        thread: Some(thread),
    }
}

impl ProcessTag {
    fn prefix(self) -> &'static str {
        match self {
            ProcessTag::App => "cairn-app",
            ProcessTag::Cmd => "cairn-cmd",
            ProcessTag::Executor => "cairn-exec",
            ProcessTag::Server => "cairn-server",
            ProcessTag::Runner => "cairn-orch",
        }
    }
}

pub struct LogConfig {
    pub process: ProcessTag,
    pub log_dir: Option<PathBuf>,
    pub stderr: bool,
    pub level: Option<LogLevel>,
    pub stderr_level: Option<LogLevel>,
    pub retention_days: Option<u64>,
}

pub const DEFAULT_LOG_RETENTION_DAYS: u64 = 7;
const LOG_SIZE_WARNING_BYTES: u64 = 1024 * 1024 * 1024;
const LOG_HOUSEKEEPING_INTERVAL: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LogLevel {
    Quiet,
    #[default]
    Standard,
    Verbose,
}

impl LogLevel {
    fn directives(self) -> &'static str {
        match self {
            LogLevel::Quiet => "warn,profiler=off",
            LogLevel::Standard => "info,profiler=off",
            LogLevel::Verbose => {
                "info,cairn_lib=debug,cairn_buckets=debug,cairn_checks=debug,cairn_core=debug,cairn_inference_host=debug,cairn_ingress=debug,cairn_backup=debug,cairn_judgment=debug,cairn_pages=debug,cairn_publications=debug,cairn_routes=debug,cairn_search=debug,cairn_tenets=debug,cairn_upstream=debug,cairn_cmd=debug,profiler=info"
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            LogLevel::Quiet => "quiet",
            LogLevel::Standard => "standard",
            LogLevel::Verbose => "verbose",
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "quiet" => Ok(LogLevel::Quiet),
            "standard" => Ok(LogLevel::Standard),
            "verbose" => Ok(LogLevel::Verbose),
            _ => Err(()),
        }
    }
}

pub struct LogGuard {
    _worker: Option<WorkerGuard>,
    file_error: Option<String>,
    _housekeeper: Option<LogHousekeeper>,
}

struct LogHousekeeper {
    stop: Arc<(Mutex<bool>, Condvar)>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for LogHousekeeper {
    fn drop(&mut self) {
        let (lock, wake) = &*self.stop;
        *lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
        wake.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl LogGuard {
    pub fn file_logging_enabled(&self) -> bool {
        self.file_error.is_none()
    }

    pub fn file_error(&self) -> Option<&str> {
        self.file_error.as_deref()
    }
}

fn default_log_dir() -> PathBuf {
    crate::paths::cairn_log_dir()
}

fn default_stderr_filter() -> EnvFilter {
    EnvFilter::new("info").add_directive("profiler=off".parse().expect("valid profiler directive"))
}

fn resolve_file_directives(level: Option<LogLevel>) -> String {
    if let Ok(value) = std::env::var("CAIRN_FILE_LOG") {
        let trimmed = value.trim();
        if !trimmed.is_empty() && trimmed.parse::<EnvFilter>().is_ok() {
            return value;
        }
    }

    let resolved = std::env::var("CAIRN_LOG_LEVEL")
        .ok()
        .and_then(|v| v.parse::<LogLevel>().ok())
        .or(level)
        .unwrap_or_default();
    resolved.directives().to_string()
}

fn resolve_stderr_filter(stderr_level: Option<LogLevel>) -> EnvFilter {
    if let Ok(value) = std::env::var("RUST_LOG") {
        if !value.trim().is_empty() {
            if let Ok(filter) = value.parse::<EnvFilter>() {
                return filter;
            }
        }
    }
    match stderr_level {
        Some(level) => EnvFilter::new(level.directives()),
        None => default_stderr_filter(),
    }
}

const PROFILER_TARGET: &str = "profiler";

struct SpanTiming {
    start: Instant,
    fields: serde_json::Map<String, serde_json::Value>,
}

#[derive(Default)]
struct FieldVisitor(serde_json::Map<String, serde_json::Value>);

impl Visit for FieldVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.insert(field.name().to_string(), value.into());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().to_string(), value.into());
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_string(), value.into());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), value.into());
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.into());
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}").into());
    }
}

struct SpanDurationLayer;

impl<S> Layer<S> for SpanDurationLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        if span.metadata().target() != PROFILER_TARGET {
            return;
        }
        let mut visitor = FieldVisitor::default();
        attrs.record(&mut visitor);
        span.extensions_mut().insert(SpanTiming {
            start: Instant::now(),
            fields: visitor.0,
        });
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        let mut ext = span.extensions_mut();
        if let Some(timing) = ext.get_mut::<SpanTiming>() {
            let mut visitor = FieldVisitor(std::mem::take(&mut timing.fields));
            values.record(&mut visitor);
            timing.fields = visitor.0;
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let timing = span.extensions_mut().remove::<SpanTiming>();
        if let Some(SpanTiming { start, fields }) = timing {
            emit_span_profile(span.name(), start.elapsed().as_secs_f64() * 1000.0, fields);
        }
    }
}

fn emit_span_profile(
    name: &str,
    duration_ms: f64,
    mut fields: serde_json::Map<String, serde_json::Value>,
) {
    let status = match fields.remove("status") {
        Some(serde_json::Value::String(s)) => s,
        Some(other) => {
            fields.insert("status".to_string(), other);
            "ok".to_string()
        }
        None => "ok".to_string(),
    };
    let payload = serde_json::json!({
        "v": 1,
        "source": "backend",
        "kind": "backend-span",
        "name": name,
        "durationMs": (duration_ms * 100.0).round() / 100.0,
        "status": status,
        "meta": fields,
    });
    tracing::info!(target: PROFILER_TARGET, "{}", payload);
}

#[cfg(any(test, feature = "test-utils"))]
pub struct ProfilerCapture {
    events: Arc<Mutex<Vec<serde_json::Value>>>,
    _default: tracing::subscriber::DefaultGuard,
}

#[cfg(any(test, feature = "test-utils"))]
impl ProfilerCapture {
    pub fn install() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry()
            .with(
                SpanDurationLayer.with_filter(profiler_span_filter(LogLevel::Verbose.directives())),
            )
            .with(ProfilerEventSink(events.clone()));
        Self {
            events,
            _default: tracing::subscriber::set_default(subscriber),
        }
    }

    pub fn span_meta(&self, name: &str) -> Vec<serde_json::Map<String, serde_json::Value>> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event["name"] == name)
            .filter_map(|event| event["meta"].as_object().cloned())
            .collect()
    }
}

#[cfg(any(test, feature = "test-utils"))]
struct ProfilerEventSink(Arc<Mutex<Vec<serde_json::Value>>>);

#[cfg(any(test, feature = "test-utils"))]
impl<S: Subscriber> Layer<S> for ProfilerEventSink {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != PROFILER_TARGET {
            return;
        }
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        if let Some(serde_json::Value::String(message)) = visitor.0.get("message") {
            if let Ok(payload) = serde_json::from_str(message) {
                self.0.lock().unwrap().push(payload);
            }
        }
    }
}

fn profiler_span_filter(directives: &str) -> Targets {
    if profiler_directive_enabled(directives) {
        Targets::new().with_target(PROFILER_TARGET, LevelFilter::INFO)
    } else {
        Targets::new()
    }
}

fn profiler_directive_enabled(directives: &str) -> bool {
    directives
        .parse::<Targets>()
        .map(|targets| targets.would_enable(PROFILER_TARGET, &Level::INFO))
        .unwrap_or(false)
}

#[derive(Clone, Debug)]
pub struct ProfilerGate {
    pub enabled: bool,
    pub directives: String,
}

static PROFILER_GATE: OnceLock<ProfilerGate> = OnceLock::new();

pub fn profiler_gate() -> Option<&'static ProfilerGate> {
    PROFILER_GATE.get()
}

fn build_file_appender(
    log_dir: &Path,
    process: ProcessTag,
) -> Result<tracing_appender::rolling::RollingFileAppender, String> {
    std::fs::create_dir_all(log_dir)
        .map_err(|error| format!("create log directory {}: {error}", log_dir.display()))?;

    tracing_appender::rolling::RollingFileAppender::builder()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .filename_prefix(process.prefix())
        .filename_suffix("jsonl")
        .build(log_dir)
        .map_err(|error| format!("open a log file in {}: {error}", log_dir.display()))
}

#[derive(Clone, Copy)]
enum RecordFormat {
    Json,
    Text,
}

struct ScrubbedWriter<W> {
    inner: W,
    format: RecordFormat,
}

impl<W> ScrubbedWriter<W> {
    fn json(inner: W) -> Self {
        Self {
            inner,
            format: RecordFormat::Json,
        }
    }

    fn text(inner: W) -> Self {
        Self {
            inner,
            format: RecordFormat::Text,
        }
    }
}

fn scrub_json_record(
    buf: &[u8],
    snapshot: &crate::security::RegistrySnapshot,
    found: &mut crate::security::Detections,
) -> Option<Vec<u8>> {
    let terminator = buf.ends_with(b"\n");
    let body = if terminator {
        &buf[..buf.len() - 1]
    } else {
        buf
    };
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return snapshot.scrub_bytes(buf, found);
    };
    if !scrub_json_value(&mut value, snapshot, found) {
        return None;
    }
    let mut out = serde_json::to_vec(&value).ok()?;
    if terminator {
        out.push(b'\n');
    }
    Some(out)
}

fn scrub_json_value(
    value: &mut serde_json::Value,
    snapshot: &crate::security::RegistrySnapshot,
    found: &mut crate::security::Detections,
) -> bool {
    match value {
        serde_json::Value::String(text) => match snapshot.scrub_bytes(text.as_bytes(), found) {
            Some(scrubbed) => {
                *text = String::from_utf8_lossy(&scrubbed).into_owned();
                true
            }
            None => false,
        },
        // WHY: loops, not `any`/`fold` as clippy suggests: short-circuiting would leave later
        // fields unscrubbed.
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items.iter_mut() {
                if scrub_json_value(item, snapshot, found) {
                    changed = true;
                }
            }
            changed
        }
        serde_json::Value::Object(fields) => {
            let mut changed = false;
            for (_, field) in fields.iter_mut() {
                if scrub_json_value(field, snapshot, found) {
                    changed = true;
                }
            }
            changed
        }
        _ => false,
    }
}

impl<'writer, W: fmt::MakeWriter<'writer>> fmt::MakeWriter<'writer> for ScrubbedWriter<W> {
    type Writer = ScrubbedSink<W::Writer>;

    fn make_writer(&'writer self) -> Self::Writer {
        ScrubbedSink {
            inner: self.inner.make_writer(),
            format: self.format,
        }
    }

    fn make_writer_for(&'writer self, meta: &tracing::Metadata<'_>) -> Self::Writer {
        ScrubbedSink {
            inner: self.inner.make_writer_for(meta),
            format: self.format,
        }
    }
}

struct ScrubbedSink<W> {
    inner: W,
    format: RecordFormat,
}

impl<W: std::io::Write> std::io::Write for ScrubbedSink<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let snapshot = crate::security::registry::registry().snapshot();
        if snapshot.is_empty() {
            return self.inner.write(buf);
        }
        let mut found = crate::security::Detections::new();
        let scrubbed = match self.format {
            RecordFormat::Json => scrub_json_record(buf, &snapshot, &mut found),
            RecordFormat::Text => snapshot.scrub_bytes(buf, &mut found),
        };
        match scrubbed {
            // WHY: `write_all` advances through the caller's bytes, so the count must describe the
            // caller's buffer, not the redacted one.
            Some(scrubbed) => {
                self.inner.write_all(&scrubbed)?;
                Ok(buf.len())
            }
            None => self.inner.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

pub fn init(config: LogConfig) -> Result<LogGuard, Box<dyn std::error::Error>> {
    let log_dir = config.log_dir.unwrap_or_else(default_log_dir);
    let retention_days = config.retention_days.map(|days| days.max(1));

    let (file_layer, worker, file_error, housekeeper) =
        match build_file_appender(&log_dir, config.process) {
            Ok(appender) => {
                let (non_blocking, worker) = tracing_appender::non_blocking(appender);
                let layer = fmt::layer()
                    .json()
                    .with_writer(ScrubbedWriter::json(non_blocking))
                    .with_target(true)
                    .with_level(true)
                    .with_thread_ids(false)
                    .with_thread_names(false);
                (
                    Some(layer),
                    Some(worker),
                    None,
                    retention_days.map(|days| spawn_log_housekeeper(log_dir.clone(), days)),
                )
            }
            Err(error) => (None, None, Some(error), None),
        };

    let file_directives = resolve_file_directives(config.level);
    let file_filter = EnvFilter::new(&file_directives);

    let profiler_enabled = profiler_directive_enabled(&file_directives);
    let span_layer = SpanDurationLayer.with_filter(profiler_span_filter(&file_directives));

    let registry = tracing_subscriber::registry()
        .with(file_layer.map(|layer| layer.with_filter(file_filter)))
        .with(span_layer);

    if config.stderr {
        let stderr_filter = resolve_stderr_filter(config.stderr_level);

        let stderr_layer = fmt::layer()
            .with_writer(ScrubbedWriter::text(std::io::stderr))
            .with_target(true)
            .with_ansi(atty_stderr());

        registry
            .with(stderr_layer.with_filter(stderr_filter))
            .try_init()?;
    } else {
        registry.try_init()?;
    }

    let _ = tracing_log::LogTracer::init();

    let gate = PROFILER_GATE.get_or_init(|| ProfilerGate {
        enabled: profiler_enabled,
        directives: file_directives.clone(),
    });
    tracing::info!(
        profiler_enabled = gate.enabled,
        directives = %gate.directives,
        "resolved profiler gate"
    );

    if let Some(error) = &file_error {
        tracing::warn!(
            %error,
            "file logging disabled; continuing without a log file"
        );
    }

    install_panic_logging(config.process);

    Ok(LogGuard {
        _worker: worker,
        file_error,
        _housekeeper: housekeeper,
    })
}

fn install_panic_logging(process: ProcessTag) {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        let thread = std::thread::current();
        let location = panic
            .location()
            .map_or_else(|| "<unknown>".to_string(), ToString::to_string);
        tracing::error!(
            thread = thread.name().unwrap_or("<unnamed>"),
            %location,
            panic = panic.payload_as_str().unwrap_or("<non-string payload>"),
            "{} panicked",
            process.prefix()
        );
        previous(panic);
    }));
}

fn atty_stderr() -> bool {
    use std::io::IsTerminal;
    std::io::stderr().is_terminal()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::FileTimes;
    use std::str::FromStr;

    #[test]
    fn a_panic_on_any_thread_reaches_the_log_with_its_message_location_and_thread() {
        #[derive(Clone, Default)]
        struct Errors(Arc<Mutex<Vec<serde_json::Map<String, serde_json::Value>>>>);
        impl<S: Subscriber> Layer<S> for Errors {
            fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
                if *event.metadata().level() == Level::ERROR {
                    let mut fields = FieldVisitor::default();
                    event.record(&mut fields);
                    self.0.lock().unwrap().push(fields.0);
                }
            }
        }

        install_panic_logging(ProcessTag::Runner);
        let errors = Errors::default();
        let subscriber = tracing_subscriber::registry().with(errors.clone());
        let joined = std::thread::Builder::new()
            .name("leader-task".into())
            .spawn(move || {
                tracing::subscriber::with_default(subscriber, || {
                    panic!("the in-flight entry was already gone");
                })
            })
            .unwrap()
            .join();

        assert!(joined.is_err(), "the thread panicked");
        let errors = errors.0.lock().unwrap();
        let logged = errors
            .iter()
            .find(|fields| fields["message"] == "cairn-orch panicked")
            .unwrap_or_else(|| panic!("the panic was not logged: {errors:?}"));
        assert_eq!(logged["thread"], "leader-task");
        assert_eq!(logged["panic"], "the in-flight entry was already gone");
        assert!(
            logged["location"]
                .as_str()
                .is_some_and(|location| location.contains("logging.rs:")),
            "{logged:?}"
        );
    }

    #[test]
    fn level_name_parse_roundtrip() {
        for level in [LogLevel::Quiet, LogLevel::Standard, LogLevel::Verbose] {
            assert_eq!(LogLevel::from_str(level.as_str()), Ok(level));
        }
        assert_eq!(LogLevel::from_str("STANDARD"), Ok(LogLevel::Standard));
        assert!(LogLevel::from_str("bogus").is_err());
    }

    // WHY: the only test touching CAIRN_FILE_LOG and CAIRN_LOG_LEVEL, so parallel tests cannot race
    // on them.
    #[test]
    fn resolve_file_directives_precedence() {
        std::env::remove_var("CAIRN_FILE_LOG");
        std::env::remove_var("CAIRN_LOG_LEVEL");

        assert_eq!(
            resolve_file_directives(None),
            LogLevel::Standard.directives()
        );

        assert_eq!(
            resolve_file_directives(Some(LogLevel::Quiet)),
            LogLevel::Quiet.directives()
        );

        std::env::set_var("CAIRN_LOG_LEVEL", "verbose");
        assert_eq!(
            resolve_file_directives(Some(LogLevel::Quiet)),
            LogLevel::Verbose.directives()
        );

        std::env::set_var("CAIRN_FILE_LOG", "warn,cairn_core=trace");
        assert_eq!(
            resolve_file_directives(Some(LogLevel::Quiet)),
            "warn,cairn_core=trace"
        );

        std::env::remove_var("CAIRN_FILE_LOG");
        std::env::remove_var("CAIRN_LOG_LEVEL");
    }

    fn unwritable_log_dir(dir: &tempfile::TempDir) -> PathBuf {
        let blocker = dir.path().join("not-a-directory");
        std::fs::write(&blocker, b"").expect("seed the blocking file");
        blocker.join("logs")
    }

    #[test]
    fn file_appender_creates_a_missing_log_dir() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("deeply/nested/logs");

        build_file_appender(&nested, ProcessTag::Cmd).expect("a writable path must open");

        assert!(nested.is_dir(), "the log directory is created on demand");
    }

    #[test]
    fn housekeeping_prunes_each_expired_log_by_age_and_leaves_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let old_log = dir.path().join("cairn-orch.2026-07-01.jsonl");
        let old_sample = dir.path().join("cairn-orch-sample.20260701T092037.txt");
        let fresh_log = dir.path().join("cairn-app.2026-08-05.jsonl");
        let fresh_sample = dir.path().join("cairn-orch-sample.20260805T092037.txt");
        let unrelated = dir.path().join("notes.jsonl");
        let old_unrelated = dir.path().join("cairn-notes.txt");
        for file in [
            &old_log,
            &old_sample,
            &fresh_log,
            &fresh_sample,
            &unrelated,
            &old_unrelated,
        ] {
            std::fs::write(file, "contents").unwrap();
        }
        let now = SystemTime::now();
        let old_time = now - Duration::from_secs(8 * 24 * 60 * 60);
        for old in [&old_log, &old_sample, &old_unrelated] {
            std::fs::File::options()
                .write(true)
                .open(old)
                .unwrap()
                .set_times(FileTimes::new().set_modified(old_time))
                .unwrap();
        }

        maintain_log_dir(dir.path(), 7, now, &mut HashSet::new());

        assert!(!old_log.exists());
        assert!(!old_sample.exists());
        assert!(fresh_log.exists());
        assert!(fresh_sample.exists());
        assert!(unrelated.exists());
        assert!(old_unrelated.exists());
    }

    #[test]
    fn housekeeping_marks_a_large_daily_file_for_one_warning() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("cairn-orch.2026-08-05.jsonl");
        std::fs::File::create(&log)
            .unwrap()
            .set_len(LOG_SIZE_WARNING_BYTES)
            .unwrap();
        let mut warned = HashSet::new();

        maintain_log_dir(dir.path(), 7, SystemTime::now(), &mut warned);
        maintain_log_dir(dir.path(), 7, SystemTime::now(), &mut warned);

        assert_eq!(warned, HashSet::from([log]));
    }

    // WHY: the only `init` caller in this test binary, since only one test can install the global
    // subscriber.
    #[test]
    fn init_degrades_to_a_fileless_logger_when_the_log_dir_is_unwritable() {
        let dir = tempfile::tempdir().unwrap();
        let target = unwritable_log_dir(&dir);

        let guard = init(LogConfig {
            process: ProcessTag::Cmd,
            log_dir: Some(target.clone()),
            stderr: false,
            level: None,
            stderr_level: None,
            retention_days: None,
        })
        .expect("an unwritable log destination must not fail logging init");

        assert!(
            !guard.file_logging_enabled(),
            "the file layer must be reported as absent"
        );
        assert!(guard
            .file_error()
            .is_some_and(|error| error.contains(&target.display().to_string())));
        tracing::info!("degraded logger still accepts events");
        tracing::warn!(target: PROFILER_TARGET, "and filtered targets too");
    }
}

#[cfg(test)]
mod scrubbed_writer_tests {
    use super::*;
    use crate::security::registry::registry;
    use crate::security::{SecretCategory, SecretId, SecretMaterial};
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);

    impl Sink {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'writer> fmt::MakeWriter<'writer> for Sink {
        type Writer = Sink;
        fn make_writer(&'writer self) -> Self::Writer {
            self.clone()
        }
    }

    fn emit_json_record(message: &str) -> String {
        let sink = Sink::default();
        let layer = fmt::layer()
            .json()
            .with_writer(ScrubbedWriter::json(sink.clone()));
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!("{}", message);
        });
        sink.text()
    }

    fn register(id: &str, value: &str) -> crate::security::SecretGuard<'static> {
        registry()
            .register(
                SecretId::new(id),
                SecretCategory::CallbackCredential,
                "logging-test",
                SecretMaterial::from_string(value.to_string()),
            )
            .expect("test credential must clear the registration threshold")
    }

    #[test]
    fn two_registered_values_are_both_scrubbed_shorter_one_first() {
        let shorter = "shorter-credential-aaaaaaaaaaaa";
        let longer = "longer-credential-bbbbbbbbbbbbbbbbbbbbbbbb";
        let _short_guard = register("log-shorter", shorter);
        let _long_guard = register("log-longer", longer);

        let output = emit_json_record(&format!("child said {shorter} then {longer} and stopped"));

        assert!(
            !output.contains(shorter),
            "the shorter value sitting earlier in the record leaked: {output}"
        );
        assert!(
            !output.contains(longer),
            "the longer value leaked: {output}"
        );
        assert!(
            output.contains(crate::security::REDACTED),
            "the record should carry the redaction marker: {output}"
        );
        assert!(output.contains("child said"), "record body lost: {output}");
        assert!(output.contains("and stopped"), "record tail lost: {output}");
    }

    #[test]
    fn a_shortened_record_does_not_leave_write_all_re_emitting_the_original() {
        let value = "tail-re-emission-credential-dddddddd";
        let _guard = register("log-write-all", value);
        let sink = Sink::default();
        let mut writer = ScrubbedSink {
            inner: sink.clone(),
            format: RecordFormat::Text,
        };
        let record = format!("before {value} after\n");

        writer
            .write_all(record.as_bytes())
            .expect("the scrubbed sink accepts the record");

        let output = sink.text();
        assert_eq!(
            output,
            format!("before {} after\n", crate::security::REDACTED),
            "the record should appear exactly once, scrubbed"
        );
    }

    #[test]
    fn a_credential_containing_json_escapes_is_scrubbed_in_the_file_record() {
        let value = "quote\"back\\slash-credential-hhhh";
        let _guard = register("log-json-escapes", value);
        let escaped = serde_json::to_string(value).expect("a string serializes");
        let escaped_body = escaped.trim_matches('"').to_string();

        let output = emit_json_record(&format!("child echoed {value}"));

        assert!(
            !output.contains(&escaped_body),
            "the escaped spelling reached the record: {output}"
        );
        assert!(!output.contains(value), "the raw spelling leaked: {output}");
        assert!(
            output.contains(crate::security::REDACTED),
            "the record should carry the redaction marker: {output}"
        );
        let parsed: serde_json::Value =
            serde_json::from_str(output.trim()).expect("the rewritten record is still JSON");
        assert_eq!(parsed["level"], "ERROR");
    }

    #[test]
    fn every_field_of_a_record_is_scrubbed_not_just_the_first() {
        let first = "first-field-credential-jjjjjjjj";
        let second = "second-field-credential-kkkkkkkk";
        let _first_guard = register("log-field-first", first);
        let _second_guard = register("log-field-second", second);

        let sink = Sink::default();
        let layer = fmt::layer()
            .json()
            .with_writer(ScrubbedWriter::json(sink.clone()));
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::error!(alpha = %first, beta = %second, "two fields");
        });
        let output = sink.text();

        assert!(!output.contains(first), "first field leaked: {output}");
        assert!(!output.contains(second), "second field leaked: {output}");
    }
}

#[cfg(test)]
mod span_duration_tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Capture {
        events: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let mut visitor = MessageVisitor(None);
            event.record(&mut visitor);
            if let Some(message) = visitor.0 {
                self.events
                    .lock()
                    .unwrap()
                    .push((event.metadata().target().to_string(), message));
            }
        }
    }

    struct MessageVisitor(Option<String>);
    impl Visit for MessageVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    fn profiler_events(capture: &Capture) -> Vec<serde_json::Value> {
        capture
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|(target, _)| target == PROFILER_TARGET)
            .map(|(_, message)| serde_json::from_str(message).expect("profiler payload is json"))
            .collect()
    }

    #[test]
    fn profiler_span_close_emits_one_backend_span_event() {
        let capture = Capture::default();
        let span_layer =
            SpanDurationLayer.with_filter(profiler_span_filter(LogLevel::Verbose.directives()));
        let subscriber = tracing_subscriber::registry()
            .with(span_layer)
            .with(capture.clone());

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(target: "profiler", "embed_batch", size = 7);
            let entered = span.enter();
            std::thread::sleep(std::time::Duration::from_millis(2));
            drop(entered);
            drop(span);
        });

        let events = profiler_events(&capture);
        assert_eq!(events.len(), 1, "exactly one duration event per span close");
        let payload = &events[0];
        assert_eq!(payload["v"], 1);
        assert_eq!(payload["source"], "backend");
        assert_eq!(payload["kind"], "backend-span");
        assert_eq!(payload["name"], "embed_batch");
        assert_eq!(payload["status"], "ok");
        assert_eq!(payload["meta"]["size"], 7);
        let duration = payload["durationMs"]
            .as_f64()
            .expect("durationMs is a number");
        assert!(duration >= 0.0 && duration.is_finite());
    }

    #[test]
    fn fields_recorded_after_creation_arrive_in_meta() {
        let capture = Capture::default();
        let span_layer =
            SpanDurationLayer.with_filter(profiler_span_filter(LogLevel::Verbose.directives()));
        let subscriber = tracing_subscriber::registry()
            .with(span_layer)
            .with(capture.clone());

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(
                target: "profiler",
                "admission_lock",
                site = "sweep_pass",
                wait_ms = tracing::field::Empty,
                held_ms = tracing::field::Empty,
            );
            span.record("wait_ms", 12_u64);
            span.record("held_ms", 34_u64);
            drop(span);
        });

        let events = profiler_events(&capture);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["name"], "admission_lock");
        assert_eq!(events[0]["meta"]["site"], "sweep_pass");
        assert_eq!(events[0]["meta"]["wait_ms"], 12);
        assert_eq!(events[0]["meta"]["held_ms"], 34);
    }

    #[test]
    fn status_field_is_promoted_out_of_meta() {
        let capture = Capture::default();
        let span_layer =
            SpanDurationLayer.with_filter(profiler_span_filter(LogLevel::Verbose.directives()));
        let subscriber = tracing_subscriber::registry()
            .with(span_layer)
            .with(capture.clone());

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(target: "profiler", "team_sync_push", status = "error");
            drop(span);
        });

        let events = profiler_events(&capture);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["status"], "error");
        assert!(events[0]["meta"].get("status").is_none());
    }

    #[test]
    fn profiler_off_emits_nothing() {
        let capture = Capture::default();
        let span_layer =
            SpanDurationLayer.with_filter(profiler_span_filter(LogLevel::Standard.directives()));
        let subscriber = tracing_subscriber::registry()
            .with(span_layer)
            .with(capture.clone());

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!(target: "profiler", "embed_batch");
            let entered = span.enter();
            drop(entered);
            drop(span);
        });

        assert!(
            capture.events.lock().unwrap().is_empty(),
            "no events when the profiler target is filtered off"
        );
    }
}
