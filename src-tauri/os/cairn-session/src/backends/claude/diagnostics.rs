use crate::config::BackendFailure;
use cairn_common::security::StderrTail;
use cairn_models::wire::claude_stream::init::missing_core_verbs;
use cairn_models::wire::claude_stream::{stderr_failure, Init, StderrFailure};
use std::io::BufRead;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub fn sanitize_mcp_diagnostic(line: &str) -> String {
    let policy = cairn_common::security::sanitize::RedactionPolicy::default();
    let mut sanitizer = cairn_common::security::sanitize::Sanitizer::structural(&policy);
    sanitizer.text(line).chars().take(500).collect()
}

fn mcp_tool_inventory_diagnostic(tools: &[&str]) -> String {
    const MAX_NAMES: usize = 16;
    const MAX_NAME_CHARS: usize = 96;

    let mut names = tools
        .iter()
        .take(MAX_NAMES)
        .map(|name| {
            // WHY: redact before truncating so a cut credential cannot evade matching.
            let quoted = format!("{:?}", sanitize_mcp_diagnostic(name));
            let mut chars = quoted.chars();
            let mut bounded: String = chars.by_ref().take(MAX_NAME_CHARS).collect();
            if chars.next().is_some() {
                bounded.push('…');
            }
            bounded
        })
        .collect::<Vec<_>>();
    if tools.len() > MAX_NAMES {
        names.push(format!("… (+{} more)", tools.len() - MAX_NAMES));
    }
    format!("[{}]", names.join(", "))
}

pub fn validate_claude_init(
    data: &serde_json::Value,
    stderr_diagnostics: &[String],
) -> Result<(), String> {
    let init = Init::from_data(data);
    let missing = missing_core_verbs(&init);
    if missing.is_empty() {
        return Ok(());
    }

    let tools = init.tools.iter().map(String::as_str).collect::<Vec<_>>();
    let server_status = init
        .mcp_server_statuses("cairn")
        .into_iter()
        .map(|status| status.unwrap_or("unknown"))
        .collect::<Vec<_>>();
    let diagnostics = if stderr_diagnostics.is_empty() {
        "Claude reported no MCP startup diagnostics".to_string()
    } else {
        stderr_diagnostics.join(" | ")
    };
    Err(format!(
        "Claude started without the required Cairn MCP tools (cairn server status: {}). Declared tools: {}; missing tools: {}. MCP startup diagnostics: {diagnostics}",
        if server_status.is_empty() { "not reported".to_string() } else { server_status.join(", ") },
        mcp_tool_inventory_diagnostic(&tools),
        mcp_tool_inventory_diagnostic(&missing),
    ))
}

fn backend_failure(failure: StderrFailure) -> BackendFailure {
    match failure {
        StderrFailure::SessionUnresolvable => BackendFailure::SessionUnresolvable,
        StderrFailure::SessionIdInUse => BackendFailure::SessionIdInUse,
    }
}

// WHY: The failure cause a caller reads is capped at 2048 characters, summary included.
const CLAUDE_STDERR_BYTES: usize = 1024;
const CLAUDE_STDERR_LINES: usize = 10;
// WHY: A subprocess can inherit stderr and hold it open long after Claude is gone, while what Claude
// itself wrote is already in the pipe.
const STDERR_DRAIN_BOUND: Duration = Duration::from_secs(2);

pub struct StderrWatch {
    join: thread::JoinHandle<()>,
    failure: Arc<Mutex<Option<BackendFailure>>>,
    mcp_diagnostics: Arc<Mutex<Vec<String>>>,
    tail: Arc<Mutex<Option<StderrTail>>>,
}

impl StderrWatch {
    pub fn spawn(stderr: Box<dyn BufRead + Send>) -> Self {
        let failure = Arc::new(Mutex::new(None));
        let thread_failure = failure.clone();
        let mcp_diagnostics = Arc::new(Mutex::new(Vec::new()));
        let thread_mcp_diagnostics = mcp_diagnostics.clone();
        let tail = Arc::new(Mutex::new(None));
        let thread_tail = tail.clone();
        let join = thread::spawn(move || {
            log::debug!("stderr_thread: started");
            for line in stderr.lines().map_while(Result::ok) {
                log::error!("claude stderr: {}", line);
                if let Ok(mut tail) = thread_tail.lock() {
                    let tail = tail.get_or_insert_with(|| {
                        StderrTail::bounded(CLAUDE_STDERR_BYTES, CLAUDE_STDERR_LINES)
                    });
                    tail.push(line.as_bytes());
                    tail.push(b"\n");
                }
                if let Some(classified) = stderr_failure(&line).map(backend_failure) {
                    if let Ok(mut slot) = thread_failure.lock() {
                        slot.get_or_insert(classified);
                    }
                }
                if line.to_ascii_lowercase().contains("mcp") {
                    let sanitized = sanitize_mcp_diagnostic(&line);
                    if let Ok(mut diagnostics) = thread_mcp_diagnostics.lock() {
                        if diagnostics.len() < 5 {
                            diagnostics.push(sanitized.chars().take(500).collect());
                        }
                    }
                }
            }
            log::debug!("stderr_thread: ended");
        });
        Self {
            join,
            failure,
            mcp_diagnostics,
            tail,
        }
    }

    pub(super) fn tail(&self) -> Arc<Mutex<Option<StderrTail>>> {
        self.tail.clone()
    }

    pub fn settle(self) -> Option<BackendFailure> {
        self.settle_with_diagnostics().0
    }

    pub fn settle_with_diagnostics(self) -> (Option<BackendFailure>, Vec<String>) {
        let deadline = Instant::now() + STDERR_DRAIN_BOUND;
        while !self.join.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if !self.join.is_finished() {
            log::warn!("claude stderr is still open after the process ended; settling on what it wrote so far");
        } else if self.join.join().is_err() {
            log::warn!("stderr_thread panicked; treating its diagnosis as absent");
        }
        let failure = self.failure.lock().ok().and_then(|slot| *slot);
        let diagnostics = self
            .mcp_diagnostics
            .lock()
            .map(|diagnostics| diagnostics.clone())
            .unwrap_or_default();
        (failure, diagnostics)
    }
}
