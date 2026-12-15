//! MCP resource handlers for terminal and issue resources.
//!
//! Provides the read_resource handler for terminal output.

use serde::{Deserialize, Serialize};

use cairn_core::internal::callback::types::McpCallbackRequest;

use cairn_common::query::split_target_query;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

/// Terminal read result for read_resource response.
///
/// `output` carries a one-line status banner followed by the rendered buffer.
/// The structured status fields mirror the banner so callers can branch on them
/// without parsing text.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminalReadResult {
    /// Status banner plus rendered terminal output (the full buffer by default,
    /// or only the bytes appended since the cursor when read with `?new=true`).
    output: String,
    /// Terminal status: "running", "exited", or "error".
    status: String,
    /// Exit code if the terminal has exited.
    exit_code: Option<i32>,
    /// Why the terminal ended, present only when Cairn settled it after
    /// proving its process gone ("process lost: ...").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exit_reason: Option<String>,
    /// Bytes returned in this read.
    new_bytes: usize,
    /// Total bytes in the terminal buffer.
    total_bytes: usize,
    /// Seconds the terminal has been (or was) running, measured from spawn time.
    #[serde(default)]
    runtime_secs: Option<i64>,
    /// Seconds since the most recent output byte; `None` when there has been no
    /// output (or the live session is gone).
    #[serde(default)]
    idle_secs: Option<i64>,
    /// For a recovering terminal: when it settles as lost unless an executor
    /// re-advertises it (Unix seconds).
    #[serde(default, rename = "settlesAt", skip_serializing_if = "Option::is_none")]
    settles_at: Option<i64>,
    /// When Cairn lost sight of the terminal's process (Unix seconds), where
    /// its run clock stops.
    #[serde(default, rename = "lostAt", skip_serializing_if = "Option::is_none")]
    lost_at: Option<i64>,
}

/// Explain why a database cannot be addressed beneath an execution node.
pub(crate) fn thread_db_hint(uri: &str) -> Option<String> {
    let identity = split_target_query(uri)
        .map(|split| split.identity)
        .unwrap_or_else(|_| uri.to_string());
    let path = identity.strip_prefix("cairn://p/")?;
    let segments: Vec<&str> = path
        .split('/')
        .filter(|segment| !segment.is_empty())
        .collect();
    if segments.last() != Some(&"db") {
        return None;
    }
    let node_shape = segments.len() >= 5
        && segments[1].parse::<i32>().is_ok()
        && segments[2].parse::<i32>().is_ok();
    if !node_shape {
        return None;
    }
    Some(
        "A durable database belongs to a thread, not to an execution node. A node is branch-bound and ephemeral; state that must outlive it belongs on the thread that owns the work (`cairn://p/{project}/{thread}/db`) or in the issue itself. To query the app's own database read-only, use `cairn://db`."
            .to_string(),
    )
}

/// The refusal for a `cairn://` address the grammar does not accept: a retired
/// address's named replacement when there is one, otherwise the grammar's own
/// account of whether the address is garbled or names something this runner
/// does not have.
pub fn unparsed_uri_refusal(uri: &str, refusal: &cairn_uri::UriRefusal) -> String {
    resource_uri_hint(uri)
        .unwrap_or_else(|| cairn_common::uri_refusal::refusal_message(uri, refusal))
}

pub(crate) fn resource_uri_hint(uri: &str) -> Option<String> {
    thread_db_hint(uri)
        .or_else(|| task_terminal_hint(uri))
        .or_else(|| inference_recipes_hint(uri))
        .or_else(|| cairn_uri::removed_executor_verb_refusal(uri))
        .or_else(|| cairn_uri::task_home_refusal(uri))
}

/// Name the address inference recipes moved to when they became profiles, so
/// the retired `cairn://inference/recipes` is refused with its replacement
/// rather than as an unknown URI. Workflow recipes keep `cairn://recipes`.
fn inference_recipes_hint(uri: &str) -> Option<String> {
    let identity = split_target_query(uri)
        .map(|split| split.identity)
        .unwrap_or_else(|_| uri.to_string());
    let rest = identity.strip_prefix("cairn://inference/recipes")?;
    if !(rest.is_empty() || rest.starts_with('/')) {
        return None;
    }
    Some(format!(
        "Inference recipes are now called profiles: use cairn://inference/profiles{rest}. \
         Workflow recipes are at cairn://recipes."
    ))
}

/// Payload for read_resource request. Terminal-specific params (`new`, `full`,
/// `annotations`) ride in the URI query string and are parsed there; any extra
/// JSON fields are ignored, so an older client sending `full` still deserializes.
#[derive(Debug, Clone, Deserialize)]
pub struct ReadResourcePayload {
    uri: String,
}

/// Handle read_resource request - returns terminal output for a given URI.
///
/// Reads are idempotent by default: a plain read returns the full buffer and
/// does NOT advance the per-terminal cursor, so repeated reads are stable.
/// `?new=true` switches to incremental mode, returning only the bytes appended
/// since the last `new=true` read and advancing the cursor.
pub(crate) async fn handle_read_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> String {
    read_terminal_resource(orch, request, false).await
}

pub(super) async fn read_terminal_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    read_transcript: bool,
) -> String {
    let payload: ReadResourcePayload = match super::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };

    log::info!("read_resource: uri={}", payload.uri);

    let parsed = match parse_terminal_uri(&payload.uri) {
        Ok(parsed) => parsed,
        Err(message) => return terminal_error_json(message),
    };

    let consume = parsed.new;

    if let Some(output_id) = parsed.output.clone() {
        return read_retained_output(orch, &parsed, &output_id).await;
    }

    let info = match lookup_terminal_info(&orch.db.local, &parsed).await {
        Ok(Some(info)) => info,
        Ok(None) => {
            // A dormant thread has no session job, so listing its slugs would
            // report an empty scope rather than the reason it is empty. Every
            // other owner keeps the terminal-shaped answer below.
            if let Some(reason) = thread_without_session_reason(&orch.db.local, &parsed).await {
                return terminal_error_json(reason);
            }
            let slugs = list_terminal_slugs_in_scope(&orch.db.local, &parsed)
                .await
                .unwrap_or_default();
            return terminal_error_json(not_found_message(&parsed.slug, &slugs));
        }
        Err(error) => {
            return terminal_error_json(format!(
                "Failed to look up terminal '{}': {error}",
                parsed.slug
            ))
        }
    };

    // Every terminal tees its output into a retained capture. Post-exit reads
    // serve it over the truncated `output_tail`, and the banner names its
    // retained URI, which stays readable after this terminal is replaced or
    // released. A terminal from before retained capture has its scratch log
    // instead, whose path the banner shows while it exists.
    let record = cairn_core::terminal_output::load_for_terminal(&orch.db.local, &info.terminal_id)
        .await
        .ok()
        .flatten();
    let (log_path, banner_log_path) = match record.as_ref() {
        Some(record) => (
            Some(cairn_core::terminal_output::output_log_path(&record.id)),
            None,
        ),
        None => {
            let legacy = info
                .job_id
                .as_deref()
                .map(|job_id| cairn_core::scratch::legacy_terminal_log_path(job_id, &parsed.slug));
            (legacy.clone(), legacy)
        }
    };

    let (mut output, mut new_bytes, mut total_bytes, idle_secs, mut dropped) = get_buffer_content(
        orch,
        &info.session_id,
        &info.status,
        consume,
        info.output_tail.as_deref(),
        log_path.as_deref(),
    );

    let wants_transcript = read_transcript && !consume && info.status == "running";
    if wants_transcript {
        if let Some(transcript) = log_path.as_deref().and_then(read_terminal_log) {
            new_bytes = transcript.len();
            total_bytes = new_bytes;
            output = transcript;
            dropped = 0;
        }
    }

    let now = unix_now();
    let runtime_secs = Some(
        cairn_core::internal::execution::terminal_refs::terminal_runtime_secs(
            info.created_at,
            info.exited_at,
            info.lost_at,
            now,
        ),
    );
    let settles_at = (info.status == "recovering")
        .then(|| {
            cairn_core::internal::execution::terminal_recovery_clock::terminal_recovery_settles_at(
                now,
            )
        })
        .flatten();
    let lifecycle = BannerLifecycle {
        lost_at: info.lost_at,
        settles_at,
        restart_never: info.restart_policy == "never",
        retained: record.as_ref().map(retained_clause),
        output_gap: (dropped > 0).then(|| {
            // If this was already a transcript read, the attempt above failed.
            let remedy = if !wants_transcript
                && log_path
                    .as_ref()
                    .and_then(|path| path.metadata().ok())
                    .is_some_and(|meta| meta.is_file() && meta.len() > 0)
            {
                format!(
                    "read {}?offset=0&limit=50 or use grep to search the retained transcript",
                    parsed.anchor_uri
                )
            } else {
                "no retained transcript is available".to_string()
            };
            format!("{dropped} bytes of earlier output are not in the live buffer; {remedy}")
        }),
    };

    let machine = (info.status == "running")
        .then(|| {
            cairn_core::internal::execution::terminal_refs::terminal_machine_name(
                orch,
                &info.session_id,
            )
        })
        .flatten();
    let banner = format_status_banner(
        &parsed.slug,
        &info.status,
        info.exit_code,
        info.exit_reason.as_deref(),
        runtime_secs,
        idle_secs,
        total_bytes,
        banner_log_path.as_deref(),
        machine.as_deref(),
        &lifecycle,
    );
    let mut body = format!("{banner}\n\n{output}");

    if !parsed.annotations_suppressed {
        append_inline_annotations(orch, &mut body, &parsed.anchor_uri).await;
    }

    serde_json::to_string(&TerminalReadResult {
        output: body,
        status: info.status,
        exit_code: info.exit_code,
        exit_reason: info.exit_reason,
        new_bytes,
        total_bytes,
        runtime_secs,
        idle_secs,
        settles_at,
        lost_at: info.lost_at,
    })
    .unwrap_or_else(|_| "{}".to_string())
}

/// Why a THREAD's terminal lookup found nothing, when the reason is that the
/// thread has never run rather than that the slug is unknown.
///
/// Scoped to threads deliberately. For a node, "Terminal 'ci' not found" plus
/// the slugs in scope is the established and more useful answer even when the
/// node job itself is missing — a terminal read should report about terminals.
/// A dormant thread is the case that answer cannot serve: it has no session job,
/// so the slug list is empty and says nothing about why.
///
/// `None` means the URI is not thread-owned, or the thread has a session.
async fn thread_without_session_reason(db: &LocalDb, parsed: &ParsedTerminalUri) -> Option<String> {
    let (number, exec_seq, node_id) = (
        parsed.issue_number?,
        parsed.exec_seq?,
        parsed.node_id.as_deref()?,
    );
    if !matches!(
        cairn_uri::NodeAddress::new(number, exec_seq, node_id),
        cairn_uri::NodeAddress::Thread { .. }
    ) {
        return None;
    }
    let session = cairn_core::internal::jobs::queries::job_id_for_node_coordinate(
        db,
        &parsed.project_key,
        number,
        exec_seq,
        node_id,
        None,
    )
    .await
    .ok()
    .flatten();
    session.is_none().then(|| {
        cairn_core::internal::resource_support::node_owner::node_job_not_found_message(
            &parsed.project_key,
            number,
            exec_seq,
            node_id,
        )
    })
}

/// How a banner names a terminal's retained record.
fn retained_clause(record: &cairn_core::terminal_output::OutputRecord) -> String {
    let mut clause = format!(
        "retained output: {} ({})",
        record.retained_uri(),
        record.retention_clause()
    );
    if let Some(disclosure) = record.disclosure() {
        clause.push_str(&format!(", {disclosure}"));
    }
    clause
}

/// Whether two terminal URIs name the same terminal once normalized, so a
/// thread terminal matches whichever of its spellings each side used.
fn same_terminal(a: &str, b: &str) -> bool {
    let canonical = |uri: &str| {
        cairn_core::internal::execution::terminal_refs::terminal_resource(uri)
            .map(|resource| resource.to_uri())
            .unwrap_or_else(|| uri.to_string())
    };
    canonical(a) == canonical(b)
}

/// Read one retained capture, `<terminal URI>?output=<id>`.
///
/// The id answers only under the terminal it was captured for: a record whose
/// owner is another terminal is reported as absent, exactly as an expired one
/// is, and the read never falls back to whatever terminal holds the slug now.
/// Nothing live is needed: no session, executor, job or scratch.
async fn read_retained_output(
    orch: &Orchestrator,
    parsed: &ParsedTerminalUri,
    output_id: &str,
) -> String {
    if parsed.new {
        return terminal_error_json(
            "`new` reads a live terminal incrementally and does not combine with `output`; \
             read the retained output whole, with `offset`/`limit` or `grep` to narrow it."
                .to_string(),
        );
    }
    let record = match cairn_core::terminal_output::load(&orch.db.local, output_id).await {
        Ok(record) => record,
        Err(error) => {
            return terminal_error_json(format!(
                "Failed to look up retained output {output_id}: {error}"
            ))
        }
    };
    let Some(record) =
        record.filter(|record| same_terminal(&record.terminal_uri, &parsed.anchor_uri))
    else {
        return terminal_error_json(format!(
            "No retained output {output_id} for {}. Retained output is kept for 7 days after \
             the later of its terminal's exit and its issue's resolution, so it may have \
             expired; an id is only readable under the terminal it was captured for.",
            parsed.anchor_uri
        ));
    };
    let (output, total_bytes) = match cairn_core::terminal_output::read_capture(&record.id) {
        Some(raw) => {
            let text = strip_ansi_sequences(&String::from_utf8_lossy(&raw));
            let len = text.len();
            (text, len)
        }
        None => ("(no output was captured)".to_string(), 0),
    };
    let runtime_secs = record
        .exited_at
        .map(|exited| (exited - record.created_at).max(0));
    let status = if record.is_capturing() {
        "running"
    } else {
        "exited"
    };
    let mut parts = vec![format!("retained output {}", record.id)];
    if record.is_capturing() {
        parts.push("still capturing".to_string());
    } else {
        match (record.exit_code, record.exit_reason.as_deref()) {
            (Some(code), _) => parts.push(format!("exited code {code}")),
            (None, Some(reason)) => parts.push(format!("ended: {reason}")),
            (None, None) => parts.push("exit code unknown".to_string()),
        }
    }
    if let Some(runtime) = runtime_secs {
        parts.push(format!("ran {}", fmt_duration(runtime)));
    }
    parts.push(record.retention_clause());
    match (record.capture.as_str(), record.disclosure()) {
        ("complete", None) => parts.push("capture complete".to_string()),
        (_, Some(disclosure)) => parts.push(disclosure),
        _ => {}
    }
    let banner = format!("[terminal {}: {}]", record.slug, parts.join(", "));
    serde_json::to_string(&TerminalReadResult {
        output: format!("{banner}\n\n{output}"),
        status: status.to_string(),
        exit_code: record.exit_code,
        exit_reason: record.exit_reason.clone(),
        new_bytes: total_bytes,
        total_bytes,
        runtime_secs,
        idle_secs: None,
        settles_at: None,
        lost_at: None,
    })
    .unwrap_or_else(|_| "{}".to_string())
}

fn terminal_error_json(message: String) -> String {
    serde_json::to_string(&TerminalReadResult {
        output: message,
        status: "error".to_string(),
        exit_code: None,
        exit_reason: None,
        new_bytes: 0,
        total_bytes: 0,
        runtime_secs: None,
        idle_secs: None,
        settles_at: None,
        lost_at: None,
    })
    .unwrap_or_else(|_| "{}".to_string())
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// What a banner says about a terminal's place in recovery.
#[derive(Debug, Default)]
struct BannerLifecycle {
    /// When Cairn lost sight of the process (Unix seconds).
    lost_at: Option<i64>,
    /// When a recovering terminal settles as lost (Unix seconds).
    settles_at: Option<i64>,
    /// The terminal carries `restart: never`. The default is not shown.
    restart_never: bool,
    /// How the terminal's retained record is named, when it has one.
    retained: Option<String>,
    /// Bytes omitted by the live ring, with the way to recover them.
    output_gap: Option<String>,
}

fn describe_unix_clock(unix_secs: i64) -> String {
    cairn_common::executor_protocol::describe_clock((unix_secs.max(0) as u64) * 1000)
}

/// Human-readable status banner shown as the first line of a terminal read.
/// Distinguishes "running but quiet" (running + age of last output) from "dead"
/// (exited + code, or the reason Cairn recorded when no code exists) so a
/// polling agent has something actionable. A recovering terminal names the
/// moment it settles, and its clock stops where Cairn lost it.
#[allow(clippy::too_many_arguments)]
fn format_status_banner(
    slug: &str,
    status: &str,
    exit_code: Option<i32>,
    exit_reason: Option<&str>,
    runtime_secs: Option<i64>,
    idle_secs: Option<i64>,
    total_bytes: usize,
    log_path: Option<&std::path::Path>,
    machine: Option<&str>,
    lifecycle: &BannerLifecycle,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    let ran = |runtime: i64| match lifecycle.lost_at {
        Some(lost_at) => format!(
            "ran {} until lost at {}",
            fmt_duration(runtime),
            describe_unix_clock(lost_at)
        ),
        None => format!("ran {}", fmt_duration(runtime)),
    };
    if status == "recovering" {
        parts.push(match lifecycle.settles_at {
            Some(settles_at) => format!(
                "recovering; {}",
                cairn_core::internal::execution::terminal_recovery_clock::recovery_deadline_clause(
                    settles_at
                )
            ),
            None => "recovering".to_string(),
        });
        if let Some(rt) = runtime_secs {
            parts.push(ran(rt));
        }
    } else if status == "running" {
        parts.push(match machine {
            Some(machine) => format!("running on {machine}"),
            None => "running".to_string(),
        });
        if let Some(rt) = runtime_secs {
            parts.push(format!("{} elapsed", fmt_duration(rt)));
        }
        if total_bytes == 0 {
            parts.push("no output yet".to_string());
        } else if let Some(idle) = idle_secs {
            parts.push(format!("last output {} ago", fmt_duration(idle)));
        }
    } else {
        match exit_code {
            Some(code) => parts.push(format!("exited code {code}")),
            None => parts.push(status.to_string()),
        }
        if let Some(reason) = exit_reason {
            parts.push(reason.to_string());
        }
        if let Some(rt) = runtime_secs {
            parts.push(ran(rt));
        }
    }
    if lifecycle.restart_never {
        parts.push("restart: never".to_string());
    }
    if let Some(retained) = lifecycle.retained.as_deref() {
        parts.push(retained.to_string());
    }
    if let Some(gap) = lifecycle.output_gap.as_deref() {
        parts.push(gap.to_string());
    }
    // A terminal from before retained capture names its scratch log, only
    // while the file actually exists.
    if let Some(path) = log_path.filter(|p| p.exists()) {
        parts.push(format!("log: {}", path.display()));
    }
    format!("[terminal {slug}: {}]", parts.join(", "))
}

/// Compact duration: `45s`, `2m05s`, `1h03m`.
fn fmt_duration(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    }
}

fn not_found_message(slug: &str, slugs: &[String]) -> String {
    if slugs.is_empty() {
        format!(
            "Terminal '{slug}' not found; no terminals exist in this scope. \
             Create one with a write (mode=create) on this URI."
        )
    } else {
        format!(
            "Terminal '{slug}' not found. Existing terminals in this scope: {}.",
            slugs.join(", ")
        )
    }
}

#[derive(Debug, Clone)]
struct TerminalInfo {
    /// The row's id, which its retained capture record is found by.
    terminal_id: String,
    session_id: String,
    status: String,
    exit_code: Option<i32>,
    created_at: i64,
    exited_at: Option<i64>,
    /// Retained tail of the buffer for an exited terminal whose live PTY session
    /// is gone, so a post-exit read still returns its final output.
    output_tail: Option<String>,
    /// Owning job id, used to locate the persisted scratch log for a job-scoped
    /// agent terminal. `None` for a project terminal (no log file).
    job_id: Option<String>,
    exit_reason: Option<String>,
    lost_at: Option<i64>,
    restart_policy: String,
}

async fn lookup_terminal_info(
    db: &LocalDb,
    parsed: &ParsedTerminalUri,
) -> DbResult<Option<TerminalInfo>> {
    let resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&parsed.anchor_uri)
            .ok_or_else(|| {
                cairn_core::internal::storage::DbError::Row(terminal_shape_error(
                    &parsed.anchor_uri,
                ))
            })?;
    let Some(owner) =
        cairn_core::internal::execution::terminal_refs::terminal_owner(db, &resource).await?
    else {
        return Ok(None);
    };
    let slug = parsed.slug.clone();
    db.read(|conn| {
        let owner = owner.clone();
        let slug = slug.clone();
        Box::pin(async move {
            let (scope, id) = match &owner {
                cairn_core::internal::execution::terminal_refs::TerminalOwner::Job { job_id } => {
                    ("job_id = ?1", job_id)
                }
                cairn_core::internal::execution::terminal_refs::TerminalOwner::Project {
                    project_id,
                } => ("project_id = ?1 AND job_id IS NULL", project_id),
            };
            let mut rows = conn
                .query(
                    format!(
                        "SELECT session_id, status, exit_code, created_at, exited_at, output_tail,
                                job_id, exit_reason, lost_at, restart_policy, id
                         FROM job_terminals WHERE {scope} AND slug = ?2 LIMIT 1"
                    ),
                    params![id.as_str(), slug.as_str()],
                )
                .await?;
            let row = rows.next().await?;
            row.map(|row| {
                Ok(TerminalInfo {
                    terminal_id: row.text(10)?,
                    session_id: row.text(0)?,
                    status: row.text(1)?,
                    exit_code: row.opt_i64(2)?.map(|value| value as i32),
                    created_at: row.i64(3)?,
                    exited_at: row.opt_i64(4)?,
                    output_tail: row.opt_text(5)?,
                    job_id: row.opt_text(6)?,
                    exit_reason: row.opt_text(7)?,
                    lost_at: row.opt_i64(8)?,
                    restart_policy: row.text(9)?,
                })
            })
            .transpose()
        })
    })
    .await
}

/// List the terminal slugs that exist in the same scope as `parsed`, for a
/// helpful "not found" message. Project scope lists project-level terminals;
/// node scope lists the node job's terminals.
async fn list_terminal_slugs_in_scope(
    db: &LocalDb,
    parsed: &ParsedTerminalUri,
) -> DbResult<Vec<String>> {
    let resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&parsed.anchor_uri)
            .ok_or_else(|| {
                cairn_core::internal::storage::DbError::Row(terminal_shape_error(
                    &parsed.anchor_uri,
                ))
            })?;
    let Some(owner) =
        cairn_core::internal::execution::terminal_refs::terminal_owner(db, &resource).await?
    else {
        return Ok(Vec::new());
    };
    cairn_core::internal::execution::terminal_refs::owner_slugs(db, &owner).await
}

/// Parsed terminal URI components
#[derive(Debug)]
struct ParsedTerminalUri {
    project_key: String,
    issue_number: Option<i32>,
    exec_seq: Option<i32>,
    node_id: Option<String>,
    slug: String,
    /// `?new=true`: incremental cursor read instead of the idempotent full buffer.
    new: bool,
    /// `?output=<id>`: read that retained capture of this terminal instead of
    /// the terminal's current state.
    output: Option<String>,
    annotations_suppressed: bool,
    anchor_uri: String,
}

/// Query keys owned by the batch view layer (line windowing + universal grep).
/// They legitimately ride on a terminal target, so the terminal parser ignores
/// them instead of rejecting them; the batch layer strips and applies them.
const VIEW_GRAMMAR_KEYS: &[&str] = &[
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
    "only_matching",
    "output_mode",
];

/// Detect malformed task terminal-like shapes and return a targeted hint.
pub(crate) fn task_terminal_hint(uri: &str) -> Option<String> {
    let identity = split_target_query(uri)
        .map(|split| split.identity)
        .unwrap_or_else(|_| uri.to_string());
    let path = identity.strip_prefix("cairn://")?;
    let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let n = segments.len();
    if n >= 3 && segments[n - 1] == "terminal" && segments[n - 3] == "task" {
        return Some(
            "Task terminal URI is missing a slug. Expected \
             `cairn://p/PROJECT/NUMBER/EXEC/NODE/task/TASK/terminal/SLUG`."
                .to_string(),
        );
    }
    None
}

fn terminal_shape_error(identity: &str) -> String {
    if let Some(hint) = task_terminal_hint(identity) {
        return hint;
    }
    format!(
        "Not a terminal URI: '{identity}'. Expected `cairn://p/PROJECT/terminal/SLUG`, \
         `cairn://p/PROJECT/NUMBER/EXEC/NODE/terminal/SLUG`, or \
         `cairn://p/PROJECT/NUMBER/EXEC/NODE/task/TASK/terminal/SLUG`."
    )
}

/// Parse a terminal URI into components, applying the terminal-specific query
/// params (`new`, `full`, `annotations`) and ignoring the universal read grammar
/// (`offset`/`limit`/`grep`...), which the batch view layer owns. Any other param
/// is an error that names the offending key; a non-terminal URI shape returns an
/// error that names the expected shape.
fn parse_terminal_uri(uri: &str) -> Result<ParsedTerminalUri, String> {
    let split =
        split_target_query(uri).map_err(|error| format!("Malformed URI '{uri}': {error}"))?;
    let mut new = false;
    let mut output = None;
    let mut annotations_suppressed = false;
    for param in &split.params {
        match param.key.as_str() {
            "output" => {
                if !cairn_core::terminal_output::is_output_id(&param.value) {
                    return Err(format!(
                        "Invalid value '{}' for `output` (expected the retained output id an \
                         exit notification or a terminal read gave).",
                        param.value
                    ));
                }
                output = Some(param.value.clone());
            }
            "full" => match param.value.as_str() {
                "true" | "1" | "false" | "0" | "" => {}
                other => {
                    return Err(format!(
                        "Invalid value '{other}' for `full` (expected true or false)."
                    ))
                }
            },
            "new" => match param.value.as_str() {
                "true" | "1" => new = true,
                "false" | "0" | "" => {}
                other => {
                    return Err(format!(
                        "Invalid value '{other}' for `new` (expected true or false)."
                    ))
                }
            },
            "annotations" => match param.value.as_str() {
                "none" => annotations_suppressed = true,
                "" => {}
                other => {
                    return Err(format!(
                        "Invalid value '{other}' for `annotations` (expected `none`)."
                    ))
                }
            },
            key if VIEW_GRAMMAR_KEYS.contains(&key) => {}
            key => {
                return Err(format!(
                    "Unsupported query parameter `{key}` for terminal reads. Supported: `new`, \
                     `full`, `annotations`, `output`, plus the universal `offset`/`limit`/`grep` grammar."
                ))
            }
        }
    }

    // Normalize a thread descendant onto its node family FIRST, so this surface
    // reads the same map the read and write dispatchers do. Without it the
    // terminal route carried its own thread-path interpreter, which knew only
    // the session-level `terminal/<slug>` shape — so a thread TASK could create
    // a terminal (the write path resolves it) and then not read it back.
    let resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&split.identity)
            .ok_or_else(|| terminal_shape_error(&split.identity))?;
    let anchor_uri = resource.to_uri();
    match resource {
        CairnResource::NodeTerminal {
            project,
            number,
            exec_seq,
            node_id,
            slug,
        } => Ok(ParsedTerminalUri {
            project_key: project,
            issue_number: Some(number),
            exec_seq: Some(exec_seq),
            node_id: Some(node_id),
            slug,
            new,
            output: output.clone(),
            annotations_suppressed,
            anchor_uri,
        }),
        CairnResource::TaskTerminal {
            project,
            number,
            exec_seq,
            node_id,
            slug,
            ..
        } => Ok(ParsedTerminalUri {
            project_key: project,
            issue_number: Some(number),
            exec_seq: Some(exec_seq),
            node_id: Some(node_id),
            slug,
            new,
            output: output.clone(),
            annotations_suppressed,
            anchor_uri,
        }),
        CairnResource::ProjectTerminal { project, slug } => Ok(ParsedTerminalUri {
            project_key: project,
            issue_number: None,
            exec_seq: None,
            node_id: None,
            slug,
            new,
            output: output.clone(),
            annotations_suppressed,
            anchor_uri,
        }),
        _ => Err(terminal_shape_error(&split.identity)),
    }
}

async fn append_inline_annotations(_orch: &Orchestrator, _output: &mut String, _anchor_uri: &str) {}

/// Read the live buffer for `session_id` and render it via the cursor model.
/// Returns (output, new_bytes, total_bytes, idle_secs, dropped_bytes). Idempotent reads
/// (`consume == false`) return the whole buffer and leave the cursor untouched;
/// incremental reads (`consume == true`) return bytes since the cursor and
/// advance it. The cursor is the terminal's own (see `OutputRing`), shared by
/// every reader and gone with the session. Plain reads count all bytes the
/// ring has overwritten; incremental reads count only those since the cursor.
#[allow(clippy::too_many_arguments)]
fn get_buffer_content(
    orch: &Orchestrator,
    session_id: &str,
    status: &str,
    consume: bool,
    fallback_tail: Option<&str>,
    log_path: Option<&std::path::Path>,
) -> (String, usize, usize, Option<i64>, u64) {
    let snapshot = (|| {
        let sessions = orch.pty_state.sessions.lock().ok()?;
        let session_arc = sessions.get(session_id)?;
        let session = session_arc.lock().ok()?;
        let buffer = session.output_buffer.as_ref()?;
        // Snapshot and claim under one acquisition, so two concurrent
        // `?new=true` reads of one terminal claim disjoint ranges.
        let (bytes, start, dropped) = {
            let mut ring = buffer.lock().ok()?;
            let bytes = ring.to_vec();
            let (start, dropped) = if consume {
                let claim = ring.claim_new();
                (claim.offset, claim.dropped)
            } else {
                (0, ring.written() - bytes.len() as u64)
            };
            (bytes, start, dropped)
        };
        let idle = session
            .last_output_at
            .as_ref()
            .and_then(|ts| ts.lock().ok().map(|t| *t))
            .and_then(|t| std::time::SystemTime::now().duration_since(t).ok())
            .map(|d| d.as_secs() as i64);
        Some((bytes, start, dropped, idle))
    })();

    let (bytes, start, dropped, idle) = match snapshot {
        Some(value) => value,
        None => {
            // No live PTY session. For an exited terminal, serve the full
            // persisted log if present; the retained `output_tail` is only the
            // last-resort fallback for when the scratch file is gone (e.g. a
            // reboot reaped the OS temp root).
            if status != "running" {
                if let Some(rendered) = log_path.and_then(read_terminal_log) {
                    let len = rendered.len();
                    return (rendered, len, len, None, 0);
                }
                if let Some(tail) = fallback_tail.filter(|t| !t.is_empty()) {
                    let len = tail.len();
                    return (tail.to_string(), len, len, None, 0);
                }
            }
            let msg = if status == "running" {
                "(no output yet)"
            } else {
                "(terminal ended - no buffered output)"
            };
            return (msg.to_string(), 0, 0, None, 0);
        }
    };

    let (output, new_bytes, total_bytes) = render_buffer_slice(&bytes, start);
    let idle_secs = if total_bytes == 0 { None } else { idle };
    (output, new_bytes, total_bytes, idle_secs, dropped)
}

/// Read a terminal's persisted scratch log and render it the same way a live
/// read does (strip raw ANSI). Returns `None` when the file is absent or empty,
/// so the caller falls back to the retained `output_tail`.
fn read_terminal_log(path: &std::path::Path) -> Option<String> {
    let raw = std::fs::read(path).ok()?;
    if raw.is_empty() {
        return None;
    }
    Some(strip_ansi_sequences(&String::from_utf8_lossy(&raw)))
}

/// Render `bytes[start..]`. Returns (output, new_bytes, total_bytes).
fn render_buffer_slice(bytes: &[u8], start: usize) -> (String, usize, usize) {
    let total = bytes.len();
    let start = start.min(total);
    let new_bytes = total.saturating_sub(start);
    let output = if total == 0 {
        "(no output yet)".to_string()
    } else if start < total {
        strip_ansi_sequences(&String::from_utf8_lossy(&bytes[start..]))
    } else {
        "(no new output)".to_string()
    };
    (output, new_bytes, total)
}

/// Strip ANSI escape sequences from terminal output for cleaner agent consumption.
/// Removes color codes, cursor movement, and other control sequences.
/// Process raw PTY output into clean text by emulating basic terminal semantics.
///
/// Handles: ANSI escape sequences, carriage return (line overwrite),
/// backspace, and other control characters. Produces the "screen content"
/// an interactive terminal would display, not the raw byte stream.
fn strip_ansi_sequences(input: &str) -> String {
    // We emulate a simple terminal: a list of completed lines plus a current line buffer.
    let mut lines: Vec<String> = Vec::new();
    let mut line: Vec<char> = Vec::new();
    let mut cursor: usize = 0; // cursor position within current line
    let mut chars = input.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            '\x1b' => {
                // ESC - start of escape sequence
                if let Some(&next) = chars.peek() {
                    match next {
                        '[' => {
                            // CSI sequence: ESC [ (params) final_byte
                            chars.next(); // consume '['
                                          // Collect parameter bytes
                            let mut params = String::new();
                            while let Some(&ch) = chars.peek() {
                                if ch.is_ascii_alphabetic() || ch == '@' || ch == '`' {
                                    break;
                                }
                                params.push(ch);
                                chars.next();
                            }
                            // Consume final byte
                            let final_byte = chars.next();
                            // Handle cursor movement CSI sequences
                            match final_byte {
                                Some('K') => {
                                    // Erase in Line
                                    let n: usize = params.parse().unwrap_or(0);
                                    match n {
                                        0 => line.truncate(cursor), // erase to end
                                        1 => {
                                            // erase to start
                                            for i in 0..cursor.min(line.len()) {
                                                line[i] = ' ';
                                            }
                                        }
                                        2 => {
                                            line.clear();
                                            cursor = 0;
                                        }
                                        _ => {}
                                    }
                                }
                                Some('C') => {
                                    // Cursor Forward
                                    let n: usize = params.parse().unwrap_or(1).max(1);
                                    cursor = (cursor + n).min(line.len());
                                }
                                Some('D') => {
                                    // Cursor Back
                                    let n: usize = params.parse().unwrap_or(1).max(1);
                                    cursor = cursor.saturating_sub(n);
                                }
                                _ => {
                                    // Other CSI sequences (colors, etc.) — skip
                                }
                            }
                        }
                        ']' => {
                            // OSC sequence: ESC ] ... (ST or BEL)
                            chars.next();
                            while let Some(ch) = chars.next() {
                                if ch == '\x07' {
                                    break;
                                }
                                if ch == '\x1b' && chars.peek() == Some(&'\\') {
                                    chars.next();
                                    break;
                                }
                            }
                        }
                        '(' | ')' | '*' | '+' => {
                            chars.next();
                            chars.next();
                        }
                        _ => {
                            chars.next();
                        }
                    }
                }
            }
            '\n' => {
                // Newline — commit current line and start fresh
                lines.push(line.iter().collect());
                line.clear();
                cursor = 0;
            }
            '\r' => {
                // Carriage return: if followed by \n it's a line ending (cursor to 0,
                // \n will commit). Otherwise it's a line rewrite — clear the old content
                // so only the new text remains (matches user intent for progress bars,
                // prompt rewrites, etc.)
                if chars.peek() == Some(&'\n') {
                    cursor = 0;
                } else {
                    line.clear();
                    cursor = 0;
                }
            }
            '\x08' => {
                // Backspace — move cursor back one position
                cursor = cursor.saturating_sub(1);
            }
            '\x7f' => {
                // DEL — backspace + delete character
                if cursor > 0 {
                    cursor -= 1;
                    if cursor < line.len() {
                        line.remove(cursor);
                    }
                }
            }
            _ if c.is_control() && c != '\t' => {
                // Skip other control characters (except tab)
            }
            _ => {
                // Printable character — write at cursor position
                if cursor < line.len() {
                    line[cursor] = c;
                } else {
                    // Extend line to cursor position if needed
                    while line.len() < cursor {
                        line.push(' ');
                    }
                    line.push(c);
                }
                cursor += 1;
            }
        }
    }

    // Don't forget the last line if non-empty
    if !line.is_empty() {
        lines.push(line.iter().collect());
    }

    // Clean up: trim trailing whitespace per line, collapse consecutive blank lines
    let cleaned: Vec<&str> = lines.iter().map(|l| l.trim_end()).collect();

    // Collapse runs of blank lines into a single blank line
    let mut result = String::new();
    let mut prev_blank = false;
    for line in &cleaned {
        if line.is_empty() {
            if !prev_blank && !result.is_empty() {
                result.push('\n');
            }
            prev_blank = true;
        } else {
            if !result.is_empty() {
                result.push('\n');
            }
            result.push_str(line);
            prev_blank = false;
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_accepts_universal_grammar_and_terminal_params() {
        // The CAIRN-1489 repro set: bare, the universal grammar, and the
        // terminal-specific params — all must parse instead of being rejected.
        for uri in [
            "cairn://p/cairn/terminal/ci?head_limit=10&grep=foo",
            "cairn://p/cairn/terminal/ci?full=true",
            "cairn://p/cairn/terminal/ci?annotations=none",
            "cairn://p/cairn/42/2/builder/terminal/dev?limit=5",
            "cairn://p/cairn/42/2/builder/task/Explore/terminal/ci?limit=5",
        ] {
            assert!(parse_terminal_uri(uri).is_ok(), "expected Ok for {uri}");
        }
        assert!(
            parse_terminal_uri("cairn://p/cairn/terminal/ci?new=true")
                .unwrap()
                .new
        );
        assert!(
            !parse_terminal_uri("cairn://p/cairn/terminal/ci")
                .unwrap()
                .new
        );
    }

    #[test]
    fn parse_rejects_unknown_param_naming_it() {
        parse_terminal_uri("cairn://p/cairn/terminal/ci?bogus=1").unwrap_err();
    }

    #[test]
    fn parse_non_terminal_uri_explains_shape() {
        parse_terminal_uri("cairn://p/cairn/1").unwrap_err();
    }

    #[test]
    fn parse_accepts_task_terminal_shape() {
        parse_terminal_uri("cairn://p/cairn/1/1/builder/task/Explore/terminal/ci")
            .expect("task terminal URI should parse");
        parse_terminal_uri("cairn://p/cairn/1/1/builder/task/Explore/terminal").unwrap_err();
    }

    /// A plain read is repeatable and leaves the cursor alone; `?new=true`
    /// takes everything once, then reports nothing new.
    #[tokio::test]
    async fn plain_reads_are_idempotent_and_new_reads_consume() {
        let orch = seeded_orch().await;
        cairn_core::internal::services::testing::transcript_session_for_test(&orch, "s-idem");
        cairn_core::terminal_output::announce_in_terminal(&orch, "s-idem", "hello\nworld\n");
        let read = |consume| get_buffer_content(&orch, "s-idem", "running", consume, None, None);
        let (plain, ..) = read(false);
        assert_eq!(plain, "hello\nworld");
        assert_eq!(read(false).0, plain);
        let (first, new_bytes, total, _, _) = read(true);
        assert_eq!((first.as_str(), new_bytes, total), ("hello\nworld", 12, 12));
        assert_eq!(read(true).0, "(no new output)");
        assert_eq!(read(false).0, plain);
    }

    /// A piece of terminal output `len` bytes long, made of newline-ended lines
    /// that each name the piece, so a read that returns the wrong range says
    /// which piece it came from.
    fn output_piece(piece: usize, len: usize) -> String {
        let mut text = String::new();
        let mut line = 0;
        while text.len() < len {
            let mut row = format!("piece-{piece}-line-{line}-");
            row.extend(std::iter::repeat_n('x', 99 - row.len()));
            row.push('\n');
            text.push_str(&row);
            line += 1;
        }
        text.truncate(len - 1);
        text.push('\n');
        text
    }

    /// Following a terminal with `?new=true` past the 64 KB ring: every read
    /// returns exactly the bytes written since the previous one, however much
    /// the terminal wrote before it.
    #[tokio::test]
    async fn incremental_reads_keep_following_past_the_ring() {
        let orch = seeded_orch().await;
        cairn_core::internal::services::testing::transcript_session_for_test(&orch, "s-follow");
        for piece in 0..12 {
            let text = output_piece(piece, 10_000);
            assert!(cairn_core::terminal_output::announce_in_terminal(
                &orch, "s-follow", &text
            ));
            let (output, new_bytes, ..) =
                get_buffer_content(&orch, "s-follow", "running", true, None, None);
            assert_eq!(new_bytes, text.len(), "piece {piece}: {output:.200}");
            assert_eq!(output, text.trim_end(), "piece {piece}");
        }
    }

    /// More than a ring's worth arriving between two `?new=true` reads: the
    /// read returns the surviving tail under one line counting what was lost,
    /// and following resumes normally after it.
    #[tokio::test]
    async fn a_read_the_ring_overtook_returns_the_tail_and_counts_the_loss() {
        let orch = seeded_orch().await;
        cairn_core::internal::services::testing::transcript_session_for_test(&orch, "s-clamp");
        let announce = |text: &str| {
            assert!(cairn_core::terminal_output::announce_in_terminal(
                &orch, "s-clamp", text
            ));
        };
        let read = || get_buffer_content(&orch, "s-clamp", "running", true, None, None);

        announce(&output_piece(0, 30_000));
        read();
        let burst = output_piece(1, 100_000);
        announce(&burst);
        let (output, new_bytes, _, _, dropped) = read();
        let lost = burst.len() - cairn_core::internal::services::MAX_BUFFER_SIZE;
        assert_eq!(dropped, lost as u64);
        assert_eq!(output, burst[lost..].trim_end());
        assert_eq!(new_bytes, cairn_core::internal::services::MAX_BUFFER_SIZE);

        assert_eq!(read().0, "(no new output)");
        announce("after the burst\n");
        assert_eq!(read().0, "after the burst");
    }

    /// The cursor belongs to the terminal's session, so a terminal that ends
    /// takes its cursor with it: the next session under the same id starts
    /// reading from its own first byte.
    #[tokio::test]
    async fn a_cursor_goes_away_with_its_terminal() {
        let orch = seeded_orch().await;
        let terminal = cairn_core::internal::services::testing::transcript_session_for_test;
        terminal(&orch, "s-gone");
        cairn_core::terminal_output::announce_in_terminal(&orch, "s-gone", &output_piece(0, 1_000));
        get_buffer_content(&orch, "s-gone", "running", true, None, None);

        orch.pty_state.sessions.lock().unwrap().remove("s-gone");
        terminal(&orch, "s-gone");
        cairn_core::terminal_output::announce_in_terminal(&orch, "s-gone", "restarted\n");
        let (output, ..) = get_buffer_content(&orch, "s-gone", "running", true, None, None);
        assert_eq!(output, "restarted");
    }

    #[tokio::test]
    async fn post_exit_read_prefers_full_log_over_tail() {
        let orch = seeded_orch().await;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("dev.log");
        // More than the 64KB ring window, with a marker only the full log holds.
        let mut content = "A".repeat(70_000);
        content.push_str("UNIQUE_TAIL_MARKER\n");
        std::fs::write(&log, content.as_bytes()).unwrap();

        let (output, new_bytes, total_bytes, ..) = get_buffer_content(
            &orch,
            "no-such-session",
            "exited",
            false,
            Some("short-retained-tail"),
            Some(log.as_path()),
        );
        assert!(output.contains("UNIQUE_TAIL_MARKER"), "{output}");
        assert!(!output.contains("short-retained-tail"));
        assert!(
            total_bytes > 64_000,
            "served beyond the ring window: {total_bytes}"
        );
        assert_eq!(new_bytes, total_bytes);
    }

    #[tokio::test]
    async fn post_exit_read_falls_back_to_tail_when_log_missing() {
        let orch = seeded_orch().await;
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("never-written.log");

        let (output, ..) = get_buffer_content(
            &orch,
            "no-such-session",
            "exited",
            false,
            Some("retained-tail"),
            Some(missing.as_path()),
        );
        assert!(output.contains("retained-tail"), "{output}");
    }

    // ---- integration: real orchestrator + seeded job_terminals row ----

    async fn seeded_orch() -> Orchestrator {
        use cairn_core::internal::db::DbState;
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core::internal::services::testing::TestServicesBuilder;
        use cairn_core::internal::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn exec(orch: &Orchestrator, sql: &'static str) {
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn read_terminal(orch: &Orchestrator, uri: &str) -> TerminalReadResult {
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: None,
            tool: "read_resource".to_string(),
            payload: serde_json::json!({ "uri": uri }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        };
        let raw = handle_read_resource(orch, &request).await;
        serde_json::from_str(&raw).unwrap()
    }

    const RETAINED_URI_OWNER: &str = "cairn://p/nt/42/2/builder/terminal/ci";

    /// A capture of the parent node's `ci` terminal row `terminal_id`, holding
    /// `content`, finalized with `exit_code` at `exited_at`.
    async fn retained_capture(
        orch: &Orchestrator,
        terminal_id: &str,
        content: &[u8],
        exit_code: i32,
        exited_at: i64,
    ) -> cairn_core::terminal_output::OutputRecord {
        use cairn_core::terminal_output as out;
        let capture = out::NewCapture {
            terminal_uri: RETAINED_URI_OWNER.to_string(),
            slug: "ci".to_string(),
            job_id: Some("parent-nt".to_string()),
            project_id: "proj-nt".to_string(),
            basis: out::ExpiryBasis::Resolution,
        };
        let id = out::attach(&orch.db.local, terminal_id, &capture)
            .await
            .unwrap();
        let mut log = out::TerminalLog::open(&id);
        log.append(content);
        let end = out::CaptureEnd {
            exit_code: Some(exit_code),
            exit_reason: None,
            summary: Some(log.summary()),
        };
        drop(log);
        out::finalize(&orch.db.local, &id, end, exited_at)
            .await
            .unwrap()
            .unwrap()
    }

    /// bug sink #544: a test terminal stopped by a merge must stay readable at
    /// the URI its exit notification gave, after its row and its job's scratch
    /// are gone, beyond the 64 KB ring, and only under the terminal it belongs
    /// to.
    #[tokio::test]
    async fn retained_output_outlives_its_terminal_and_answers_only_its_owner() {
        let orch = seeded_orch().await;
        seed_node_and_task_terminals(&orch).await;
        let mut content = b"EARLY_SENTINEL\n".to_vec();
        content.extend(std::iter::repeat_n(b'.', 100_000));
        content.extend(b"\nFINAL_SENTINEL test result: FAILED\n");
        let record = retained_capture(&orch, "term-parent-nt", &content, 100, 1_000).await;

        // Resolution, then teardown releases the rows and the scratch.
        cairn_core::terminal_output::record_resolution(
            &orch.db.local,
            &["parent-nt".to_string()],
            2_000,
        )
        .await
        .unwrap();
        exec(
            &orch,
            "DELETE FROM job_terminals WHERE job_id = 'parent-nt'",
        )
        .await;
        cairn_core::scratch::remove_job_scratch_dir("parent-nt");

        let read = read_terminal(&orch, &record.retained_uri()).await;
        assert_eq!(read.status, "exited", "{}", read.output);
        assert_eq!(read.exit_code, Some(100));
        assert!(
            read.output.contains("EARLY_SENTINEL"),
            "{}",
            &read.output[..200]
        );
        assert!(read.output.contains("FINAL_SENTINEL"));
        assert!(read.total_bytes > 64 * 1024);

        // The same id under another terminal reads nothing.
        let foreign = read_terminal(
            &orch,
            &format!(
                "cairn://p/nt/42/2/builder/task/Explore/terminal/ci?output={}",
                record.id
            ),
        )
        .await;
        assert_eq!(foreign.status, "error");
        assert!(!foreign.output.contains("FINAL_SENTINEL"));

        let malformed = read_terminal(&orch, &format!("{RETAINED_URI_OWNER}?output=../x")).await;
        assert_eq!(malformed.status, "error");
    }

    /// Re-creating a slug gives the new terminal its own record. The older
    /// notification's URI keeps reading the older run, never the newer one,
    /// and an ordinary read of the terminal links the newer record.
    #[tokio::test]
    async fn a_same_slug_terminal_never_answers_an_older_retained_uri() {
        let orch = seeded_orch().await;
        seed_node_and_task_terminals(&orch).await;
        let older = retained_capture(&orch, "term-parent-nt", b"OLDER_RUN\n", 1, 1_000).await;

        exec(
            &orch,
            "DELETE FROM job_terminals WHERE id = 'term-parent-nt'",
        )
        .await;
        exec(
            &orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-parent-nt-2', 'parent-nt', NULL, NULL, 'sess-parent-nt-2', 'ci', 'exited', 2, 'ci', 'newer-tail')",
        )
        .await;
        let newer = retained_capture(&orch, "term-parent-nt-2", b"NEWER_RUN\n", 0, 2_000).await;

        let old_read = read_terminal(&orch, &older.retained_uri()).await;
        assert!(old_read.output.contains("OLDER_RUN"), "{}", old_read.output);
        assert!(
            !old_read.output.contains("NEWER_RUN"),
            "{}",
            old_read.output
        );
        assert_eq!(old_read.exit_code, Some(1));

        let current = read_terminal(&orch, RETAINED_URI_OWNER).await;
        assert!(current.output.contains("NEWER_RUN"), "{}", current.output);
        assert!(
            current
                .output
                .contains(&format!("retained output: {}", newer.retained_uri())),
            "{}",
            current.output
        );
    }

    async fn seed_node_and_task_terminals(orch: &Orchestrator) {
        exec(
            orch,
            "INSERT INTO workspaces (id, name, created_at, updated_at)
             VALUES ('ws-nt', 'WS', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-nt', 'ws-nt', 'NT', 'nt', '/tmp/repo', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at)
             VALUES ('issue-nt', 'proj-nt', 42, 'I', 'active', 'active', 'none', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-nt', 'recipe', 'issue-nt', 'proj-nt', 'running', 1, 2)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO jobs (id, project_id, issue_id, execution_id, uri_segment, status, created_at, updated_at)
             VALUES ('parent-nt', 'proj-nt', 'issue-nt', 'exec-nt', 'builder', 'running', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO jobs (id, project_id, issue_id, execution_id, parent_job_id, uri_segment, status, created_at, updated_at)
             VALUES ('task-nt', 'proj-nt', 'issue-nt', 'exec-nt', 'parent-nt', 'Explore', 'running', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-parent-nt', 'parent-nt', NULL, NULL, 'sess-parent-nt', 'ci', 'exited', 1, 'ci', 'parent-output')",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-task-nt', 'task-nt', NULL, NULL, 'sess-task-nt', 'ci', 'exited', 1, 'ci', 'task-output')",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-task-other-nt', 'task-nt', NULL, NULL, 'sess-task-other-nt', 'other', 'exited', 1, 'task-only', 'task-only-output')",
        )
        .await;
    }

    async fn seed_project_terminal(orch: &Orchestrator) {
        exec(
            orch,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-t', 'default', 'TM', 'tm', '/tmp/repo', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug)
             VALUES ('term-1', NULL, 'proj-t', NULL, 'sess-1', 'sleep 1', 'running', 1, 'ci')",
        )
        .await;
    }

    /// A thread with a live session owning a terminal at each level, plus a
    /// second, dormant thread that has never run.
    async fn seed_thread_terminals(orch: &Orchestrator) {
        exec(
            orch,
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj-th', 'default', 'th', 'th', '/tmp/repo', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('thr-ux', 'proj-th', 'thread-ux', 'active', 'none', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
             VALUES ('thr-quiet', 'proj-th', 'dormant', 'active', 'none', 1, 1)",
        )
        .await;
        // The session job's shape is what makes it a session: no parent, the
        // reserved 'thread' segment, and no issue at all.
        exec(
            orch,
            "INSERT INTO jobs (id, project_id, thread_id, uri_segment, status, created_at, updated_at)
             VALUES ('sess-th', 'proj-th', 'thr-ux', 'thread', 'running', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO jobs (id, project_id, parent_job_id, uri_segment, status, created_at, updated_at)
             VALUES ('task-th', 'proj-th', 'sess-th', 'probe', 'running', 1, 1)",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-sess-th', 'sess-th', NULL, NULL, 'sess-id-th', 'echo ok', 'exited', 1, 'smoke2', 'thread-output')",
        )
        .await;
        exec(
            orch,
            "INSERT INTO job_terminals
               (id, job_id, project_id, run_id, session_id, command, status, created_at, slug, output_tail)
             VALUES ('term-task-th', 'task-th', NULL, NULL, 'task-id-th', 'echo ok', 'exited', 1, 'build', 'task-output')",
        )
        .await;
    }

    /// Regression for CAIRN-3805: a terminal a thread session creates read back
    /// as not-found, because this surface resolved the coordinate with its own
    /// issue-shaped copy of the resolver and the reserved thread coordinate
    /// `(0, 0, name)` has no issue row to walk. Creation used the shared
    /// owner-aware resolver all along, so write and read disagreed.
    #[tokio::test]
    async fn a_threads_terminal_reads_back_at_both_levels() {
        let orch = seeded_orch().await;
        seed_thread_terminals(&orch).await;

        let session = read_terminal(&orch, "cairn://p/th/thread-ux/terminal/smoke2").await;
        assert_eq!(session.status, "exited", "{}", session.output);
        assert!(
            session.output.contains("thread-output"),
            "{}",
            session.output
        );

        let task = read_terminal(&orch, "cairn://p/th/thread-ux/task/probe/terminal/build").await;
        assert_eq!(task.status, "exited", "{}", task.output);
        assert!(task.output.contains("task-output"), "{}", task.output);
        assert!(!task.output.contains("thread-output"), "{}", task.output);
    }

    #[tokio::test]
    async fn task_terminal_read_is_scoped_to_child_job() {
        let orch = seeded_orch().await;
        seed_node_and_task_terminals(&orch).await;

        let parent = read_terminal(&orch, "cairn://p/NT/42/2/builder/terminal/ci").await;
        assert_eq!(parent.status, "exited", "{}", parent.output);
        assert!(parent.output.contains("parent-output"), "{}", parent.output);
        assert!(!parent.output.contains("task-output"), "{}", parent.output);

        let task = read_terminal(&orch, "cairn://p/NT/42/2/builder/task/Explore/terminal/ci").await;
        assert_eq!(task.status, "exited", "{}", task.output);
        assert!(task.output.contains("task-output"), "{}", task.output);
        assert!(!task.output.contains("parent-output"), "{}", task.output);

        let missing = read_terminal(&orch, "cairn://p/NT/42/2/builder/terminal/task-only").await;
        assert_eq!(missing.status, "error");
        assert!(
            missing
                .output
                .contains("Existing terminals in this scope: ci."),
            "{}",
            missing.output
        );
        assert!(
            !missing.output.contains("task-only-output"),
            "{}",
            missing.output
        );
    }

    #[tokio::test]
    async fn created_terminal_is_readable_with_universal_grammar() {
        let orch = seeded_orch().await;
        seed_project_terminal(&orch).await;

        // Bare, the universal grammar, the canonical form, and `new=true` all
        // resolve — never the old "Invalid terminal URI" rejection.
        for uri in [
            "cairn://p/TM/terminal/ci",
            "cairn://p/TM/terminal/ci?limit=50",
            "cairn://p/TM/terminal/ci?grep=foo",
            "cairn://p/TM/terminal/ci?offset=-20",
            "cairn://p/TM/terminal/ci?new=true",
        ] {
            let result = read_terminal(&orch, uri).await;
            assert_ne!(
                result.status, "error",
                "unexpected error for {uri}: {}",
                result.output
            );
        }
    }
}

#[cfg(test)]
mod task_home_coverage_tests {
    use super::resource_uri_hint;
    use cairn_core::internal::resource_support::home::resolve_home_relative_against;
    use cairn_uri::{delegate_thread_descendant, parse_uri, CairnResource, ResourceKind};
    use std::collections::BTreeSet;

    #[test]
    fn root_and_descendant_shorthand_queries_resolve_from_every_home() {
        for home in [
            "cairn://p/cairn/harness",
            "cairn://p/cairn/42/1/builder",
            "cairn://p/cairn/42/1/builder/task/probe",
        ] {
            for (target, expected) in [
                ("cairn:~", home.to_string()),
                ("cairn:~/", home.to_string()),
                ("cairn:~?grep=x", format!("{home}?grep=x")),
                ("cairn:~/?grep=x", format!("{home}?grep=x")),
                ("cairn:~/db?sql=SELECT 1", format!("{home}/db?sql=SELECT 1")),
                (
                    "cairn:@?status=active",
                    "cairn://p/cairn?status=active".to_string(),
                ),
                (
                    "cairn:@/search?q=a b",
                    "cairn://p/cairn/search?q=a b".to_string(),
                ),
            ] {
                assert_eq!(
                    resolve_home_relative_against(home, target),
                    Some(expected),
                    "{home}: {target}"
                );
            }
            assert_eq!(resolve_home_relative_against(home, "cairn:~other"), None);
            assert_eq!(resolve_home_relative_against(home, "not-a-target"), None);
        }
    }

    /// The node every resource sample is minted under (`samples.rs`).
    const SAMPLE_NODE: &str = "cairn://p/cairn/42/2/builder";

    /// Every sub-resource a node home answers for, as the `cairn:~/` suffix that
    /// reaches it: the node-level resource samples, which are exhaustive over
    /// `CairnResource` by construction, plus each reserved segment that parses
    /// bare under a node.
    fn node_suffixes() -> BTreeSet<String> {
        let prefix = format!("{SAMPLE_NODE}/");
        let mut suffixes: BTreeSet<String> = cairn_uri::samples::every_resource_variant()
            .into_iter()
            .filter_map(|sample| {
                let uri = sample.resource.to_uri();
                uri.strip_prefix(&prefix).map(str::to_string)
            })
            .filter(|suffix| !suffix.starts_with("task/"))
            .collect();
        suffixes.extend(
            cairn_uri::RESERVED_NODE_SEGMENTS
                .iter()
                .filter(|segment| parse_uri(&format!("{SAMPLE_NODE}/{segment}")).is_some())
                .map(|segment| (*segment).to_string()),
        );
        suffixes
    }

    /// What a task home makes of one node sub-resource: `Ok` when it names a
    /// real resource or is refused on purpose, `Err` with why when it is neither.
    fn answer(home: &str, suffix: &str) -> Result<(), String> {
        let resolved = resolve_home_relative_against(home, &format!("cairn:~/{suffix}"))
            .expect("a task home is a canonical home URI");
        let Some(resource) = parse_uri(&resolved) else {
            return match resource_uri_hint(&resolved) {
                Some(_) => Ok(()),
                None => Err(format!("{resolved} is refused as a malformed address")),
            };
        };
        let node_kind = parse_uri(&format!("{SAMPLE_NODE}/{suffix}")).map(|r| r.kind());
        match delegate_thread_descendant(resource) {
            // A thread path the one thread reader does not name.
            Ok(CairnResource::Thread { path, .. }) if !path.is_empty() => {
                Err(format!("{resolved} names nothing under the thread"))
            }
            // The artifact catch-all swallowing a node collection: a type-name
            // only stands for an artifact when it did under the node too.
            Ok(resource)
                if resource.kind() == ResourceKind::TaskArtifact
                    && node_kind != Some(ResourceKind::NodeArtifact) =>
            {
                Err(format!("{resolved} silently reads as a task artifact"))
            }
            // A real resource, or a thread's deliberate refusal.
            Ok(_) | Err(_) => Ok(()),
        }
    }

    /// `cairn:~/<segment>` is advertised as resolving against the caller's own
    /// home, and a sub-agent task's home is a task. Every node sub-resource must
    /// therefore either have a task form or be refused from a task with what to
    /// do instead (`cairn_uri::task_home_refusal`). A node collection added
    /// without either fails here, which is how task questions (cairn/4772),
    /// task `tasks` (cairn/8063) and task wakes (cairn/8462) were each found by
    /// an agent hitting them instead.
    #[test]
    fn every_node_sub_resource_answers_from_a_task_home() {
        let suffixes = node_suffixes();
        assert!(
            suffixes.contains("wakes") && suffixes.contains("todos") && suffixes.len() >= 25,
            "the node sub-resource census is too small to mean anything: {suffixes:?}"
        );
        let homes = [
            format!("{SAMPLE_NODE}/task/probe"),
            format!("{SAMPLE_NODE}/task/probe/task/inner"),
            "cairn://p/cairn/design-review/task/probe".to_string(),
        ];
        let failures: Vec<String> = homes
            .iter()
            .flat_map(|home| suffixes.iter().map(move |suffix| answer(home, suffix)))
            .filter_map(Result::err)
            .collect();
        assert!(
            failures.is_empty(),
            "node sub-resources with neither a task form nor a deliberate refusal:\n{}",
            failures.join("\n")
        );
    }

    #[test]
    fn a_task_reaching_for_wakes_is_told_what_to_do_instead() {
        let resolved = resolve_home_relative_against(
            "cairn://p/cairn/8430/1/builder/task/implement-project",
            "cairn:~/wakes?limit=20",
        )
        .unwrap();
        let refusal = super::unparsed_uri_refusal(
            &resolved,
            &cairn_uri::classify_uri(&resolved).unwrap_err(),
        );
        assert!(!refusal.starts_with("Malformed"), "{refusal}");
        assert!(refusal.contains("run waitFor"), "{refusal}");
        // The node's own wakes are untouched.
        assert_eq!(
            parse_uri("cairn://p/cairn/8430/1/builder/wakes").map(|r| r.kind()),
            Some(ResourceKind::NodeWakes)
        );
    }

    #[test]
    fn a_task_reads_symbols_from_its_owning_nodes_worktree() {
        for home in [
            "cairn://p/cairn/1/1/builder/task/probe",
            "cairn://p/cairn/1/1/builder/task/probe/task/inner",
        ] {
            assert_eq!(
                resolve_home_relative_against(home, "cairn:~/symbols/build_widget?op=callers")
                    .as_deref(),
                Some("cairn://p/cairn/1/1/builder/symbols/build_widget?op=callers")
            );
        }
    }
}
