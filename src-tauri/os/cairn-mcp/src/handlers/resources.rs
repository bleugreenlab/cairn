use serde::{Deserialize, Serialize};

use cairn_core::internal::callback::types::McpCallbackRequest;

use cairn_common::query::split_target_query;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TerminalReadResult {
    output: String,
    status: String,
    exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exit_reason: Option<String>,
    new_bytes: usize,
    total_bytes: usize,
    #[serde(default)]
    runtime_secs: Option<i64>,
    #[serde(default)]
    idle_secs: Option<i64>,
    #[serde(default, rename = "settlesAt", skip_serializing_if = "Option::is_none")]
    settles_at: Option<i64>,
    #[serde(default, rename = "lostAt", skip_serializing_if = "Option::is_none")]
    lost_at: Option<i64>,
}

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
        "A durable database belongs to a thread, not to an execution node. A node is branch-bound and ephemeral; state that must outlive it belongs on the thread that owns the work (`cairn://p/{project}/t/{thread}/db`) or in the issue itself. To query the app's own database read-only, use `cairn://db`."
            .to_string(),
    )
}

pub fn unparsed_uri_refusal(uri: &str, refusal: &cairn_uri::UriRefusal) -> String {
    resource_uri_hint(uri)
        .unwrap_or_else(|| cairn_common::uri_refusal::refusal_message(uri, refusal))
}

pub(crate) fn resource_uri_hint(uri: &str) -> Option<String> {
    thread_db_hint(uri)
        .or_else(|| node_buckets_hint(uri))
        .or_else(|| task_terminal_hint(uri))
        .or_else(|| inference_recipes_hint(uri))
        .or_else(|| cairn_uri::removed_executor_verb_refusal(uri))
        .or_else(|| cairn_uri::task_home_refusal(uri))
}

fn node_buckets_hint(uri: &str) -> Option<String> {
    let identity = split_target_query(uri)
        .map(|split| split.identity)
        .unwrap_or_else(|_| uri.to_string());
    let rest = identity.strip_prefix("cairn://p/")?;
    let parts: Vec<&str> = rest.split('/').collect();
    let (project, number) = (parts.first()?, parts.get(1)?);
    if number.parse::<u32>().is_err() || !parts.iter().skip(2).any(|part| *part == "buckets") {
        return None;
    }
    Some(format!(
        "Buckets belong to threads, not issue nodes. This issue's attached buckets are listed in \
         your orientation and at cairn://p/{project}/{number}; read and write them at the \
         addresses listed there (cairn://p/{project}/t/<thread>/buckets/<name>/...)."
    ))
}

fn inference_recipes_hint(uri: &str) -> Option<String> {
    let identity = split_target_query(uri)
        .map(|split| split.identity)
        .unwrap_or_else(|_| uri.to_string());
    let rest = identity.strip_prefix("cairn://inference/recipes")?;
    if !(rest.is_empty() || rest.starts_with('/')) {
        return None;
    }
    Some(format!(
        "Inference recipes are now called profiles: use cairn://inference/profiles{rest}."
    ))
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReadResourcePayload {
    uri: String,
}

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

    let info = match lookup_terminal_info(&orch.db.local, &parsed).await {
        Ok(Some(info)) => info,
        Ok(None) => {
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

    let record =
        cairn_core_base::execution_outputs::load_for_terminal(&orch.db.local, &info.terminal_id)
            .await
            .ok()
            .flatten();
    let (log_path, banner_log_path) = match record.as_ref() {
        Some(record) => (
            cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir)
                .record_path(record)
                .ok(),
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
    let session = cairn_core_base::jobs::queries::job_id_for_node_coordinate(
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

fn retained_clause(record: &cairn_core_base::execution_outputs::OutputRecord) -> String {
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

#[derive(Debug, Default)]
struct BannerLifecycle {
    lost_at: Option<i64>,
    settles_at: Option<i64>,
    restart_never: bool,
    retained: Option<String>,
    output_gap: Option<String>,
}

fn describe_unix_clock(unix_secs: i64) -> String {
    cairn_common::executor_protocol::describe_clock((unix_secs.max(0) as u64) * 1000)
}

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
    if let Some(path) = log_path.filter(|p| p.exists()) {
        parts.push(format!("log: {}", path.display()));
    }
    format!("[terminal {slug}: {}]", parts.join(", "))
}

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
    terminal_id: String,
    session_id: String,
    status: String,
    exit_code: Option<i32>,
    created_at: i64,
    exited_at: Option<i64>,
    output_tail: Option<String>,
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
                cairn_core_base::storage::DbError::Row(terminal_shape_error(&parsed.anchor_uri))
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

async fn list_terminal_slugs_in_scope(
    db: &LocalDb,
    parsed: &ParsedTerminalUri,
) -> DbResult<Vec<String>> {
    let resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&parsed.anchor_uri)
            .ok_or_else(|| {
                cairn_core_base::storage::DbError::Row(terminal_shape_error(&parsed.anchor_uri))
            })?;
    let Some(owner) =
        cairn_core::internal::execution::terminal_refs::terminal_owner(db, &resource).await?
    else {
        return Ok(Vec::new());
    };
    cairn_core::internal::execution::terminal_refs::owner_slugs(db, &owner).await
}

#[derive(Debug)]
struct ParsedTerminalUri {
    project_key: String,
    issue_number: Option<i32>,
    exec_seq: Option<i32>,
    node_id: Option<String>,
    slug: String,
    new: bool,
    annotations_suppressed: bool,
    anchor_uri: String,
}

const VIEW_GRAMMAR_KEYS: &[&str] = &["offset", "limit", "char_offset"];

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

fn parse_terminal_uri(uri: &str) -> Result<ParsedTerminalUri, String> {
    let split =
        split_target_query(uri).map_err(|error| format!("Malformed URI '{uri}': {error}"))?;
    let mut new = false;
    let mut output_id = false;
    let mut annotations_suppressed = false;
    for param in &split.params {
        match param.key.as_str() {
            "output" => output_id = true,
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
            key if VIEW_GRAMMAR_KEYS.contains(&key)
                || cairn_common::query::GREP_MODIFIER_KEYS.contains(&key) => {}
            key => {
                return Err(format!(
                    "Unsupported query parameter `{key}` for terminal reads. Supported: `new`, \
                     `full`, `annotations`, plus the universal `offset`/`limit`/`grep` grammar."
                ))
            }
        }
    }

    let resource =
        cairn_core::internal::execution::terminal_refs::terminal_resource(&split.identity)
            .ok_or_else(|| terminal_shape_error(&split.identity))?;
    let anchor_uri = resource.to_uri();
    if output_id {
        return Err(format!(
            "Terminal output is read at {anchor_uri}/output, not by an `output` id."
        ));
    }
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
            annotations_suppressed,
            anchor_uri,
        }),
        _ => Err(terminal_shape_error(&split.identity)),
    }
}

async fn append_inline_annotations(_orch: &Orchestrator, _output: &mut String, _anchor_uri: &str) {}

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

fn read_terminal_log(path: &std::path::Path) -> Option<String> {
    let raw = std::fs::read(path).ok()?;
    if raw.is_empty() {
        return None;
    }
    Some(strip_ansi_sequences(&String::from_utf8_lossy(&raw)))
}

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

pub fn strip_ansi_sequences(input: &str) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mut line: Vec<char> = Vec::new();
    let mut cursor: usize = 0;
    let mut chars = input.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            '\x1b' => {
                if let Some(&next) = chars.peek() {
                    match next {
                        '[' => {
                            chars.next();
                            let mut params = String::new();
                            while let Some(&ch) = chars.peek() {
                                if ch.is_ascii_alphabetic() || ch == '@' || ch == '`' {
                                    break;
                                }
                                params.push(ch);
                                chars.next();
                            }
                            let final_byte = chars.next();
                            match final_byte {
                                Some('K') => {
                                    let n: usize = params.parse().unwrap_or(0);
                                    match n {
                                        0 => line.truncate(cursor),
                                        1 => {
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
                                    let n: usize = params.parse().unwrap_or(1).max(1);
                                    cursor = (cursor + n).min(line.len());
                                }
                                Some('D') => {
                                    let n: usize = params.parse().unwrap_or(1).max(1);
                                    cursor = cursor.saturating_sub(n);
                                }
                                _ => {}
                            }
                        }
                        ']' => {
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
                lines.push(line.iter().collect());
                line.clear();
                cursor = 0;
            }
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    cursor = 0;
                } else {
                    line.clear();
                    cursor = 0;
                }
            }
            '\x08' => {
                cursor = cursor.saturating_sub(1);
            }
            '\x7f' => {
                if cursor > 0 {
                    cursor -= 1;
                    if cursor < line.len() {
                        line.remove(cursor);
                    }
                }
            }
            _ if c.is_control() && c != '\t' => {}
            _ => {
                if cursor < line.len() {
                    line[cursor] = c;
                } else {
                    while line.len() < cursor {
                        line.push(' ');
                    }
                    line.push(c);
                }
                cursor += 1;
            }
        }
    }

    if !line.is_empty() {
        lines.push(line.iter().collect());
    }

    let cleaned: Vec<&str> = lines.iter().map(|l| l.trim_end()).collect();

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

    #[tokio::test]
    async fn plain_reads_are_idempotent_and_new_reads_consume() {
        let orch = seeded_orch().await;
        cairn_core_base::services::testing::transcript_session_for_test(&orch.pty_state, "s-idem");
        cairn_core_base::execution_outputs::announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            "s-idem",
            "hello\nworld\n",
        );
        let read = |consume| get_buffer_content(&orch, "s-idem", "running", consume, None, None);
        let (plain, ..) = read(false);
        assert_eq!(plain, "hello\nworld");
        assert_eq!(read(false).0, plain);
        let (first, new_bytes, total, _, _) = read(true);
        assert_eq!((first.as_str(), new_bytes, total), ("hello\nworld", 12, 12));
        assert_eq!(read(true).0, "(no new output)");
        assert_eq!(read(false).0, plain);
    }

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

    #[tokio::test]
    async fn incremental_reads_keep_following_past_the_ring() {
        let orch = seeded_orch().await;
        cairn_core_base::services::testing::transcript_session_for_test(
            &orch.pty_state,
            "s-follow",
        );
        for piece in 0..12 {
            let text = output_piece(piece, 10_000);
            assert!(cairn_core_base::execution_outputs::announce_in_terminal(
                &orch.pty_state,
                &*orch.services.emitter,
                "s-follow",
                &text
            ));
            let (output, new_bytes, ..) =
                get_buffer_content(&orch, "s-follow", "running", true, None, None);
            assert_eq!(new_bytes, text.len(), "piece {piece}: {output:.200}");
            assert_eq!(output, text.trim_end(), "piece {piece}");
        }
    }

    #[tokio::test]
    async fn a_read_the_ring_overtook_returns_the_tail_and_counts_the_loss() {
        let orch = seeded_orch().await;
        cairn_core_base::services::testing::transcript_session_for_test(&orch.pty_state, "s-clamp");
        let announce = |text: &str| {
            assert!(cairn_core_base::execution_outputs::announce_in_terminal(
                &orch.pty_state,
                &*orch.services.emitter,
                "s-clamp",
                text
            ));
        };
        let read = || get_buffer_content(&orch, "s-clamp", "running", true, None, None);

        announce(&output_piece(0, 30_000));
        read();
        let burst = output_piece(1, 100_000);
        announce(&burst);
        let (output, new_bytes, _, _, dropped) = read();
        let lost = burst.len() - cairn_core_base::services::MAX_BUFFER_SIZE;
        assert_eq!(dropped, lost as u64);
        assert_eq!(output, burst[lost..].trim_end());
        assert_eq!(new_bytes, cairn_core_base::services::MAX_BUFFER_SIZE);

        assert_eq!(read().0, "(no new output)");
        announce("after the burst\n");
        assert_eq!(read().0, "after the burst");
    }

    #[tokio::test]
    async fn a_cursor_goes_away_with_its_terminal() {
        let orch = seeded_orch().await;
        let terminal = cairn_core_base::services::testing::transcript_session_for_test;
        terminal(&orch.pty_state, "s-gone");
        cairn_core_base::execution_outputs::announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            "s-gone",
            &output_piece(0, 1_000),
        );
        get_buffer_content(&orch, "s-gone", "running", true, None, None);

        orch.pty_state.sessions.lock().unwrap().remove("s-gone");
        terminal(&orch.pty_state, "s-gone");
        cairn_core_base::execution_outputs::announce_in_terminal(
            &orch.pty_state,
            &*orch.services.emitter,
            "s-gone",
            "restarted\n",
        );
        let (output, ..) = get_buffer_content(&orch, "s-gone", "running", true, None, None);
        assert_eq!(output, "restarted");
    }

    #[tokio::test]
    async fn post_exit_read_prefers_full_log_over_tail() {
        let orch = seeded_orch().await;
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("dev.log");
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

    async fn seeded_orch() -> Orchestrator {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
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

    #[tokio::test]
    async fn a_threads_terminal_reads_back_at_both_levels() {
        let orch = seeded_orch().await;
        seed_thread_terminals(&orch).await;

        let session = read_terminal(&orch, "cairn://p/th/t/thread-ux/terminal/smoke2").await;
        assert_eq!(session.status, "exited", "{}", session.output);
        assert!(
            session.output.contains("thread-output"),
            "{}",
            session.output
        );

        let task = read_terminal(&orch, "cairn://p/th/t/thread-ux/task/probe/terminal/build").await;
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
            "cairn://p/cairn/t/harness",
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

    const SAMPLE_NODE: &str = "cairn://p/cairn/42/2/builder";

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
            Ok(CairnResource::Thread { path, .. }) if !path.is_empty() => {
                Err(format!("{resolved} names nothing under the thread"))
            }
            Ok(resource)
                if resource.kind() == ResourceKind::TaskArtifact
                    && node_kind != Some(ResourceKind::NodeArtifact) =>
            {
                Err(format!("{resolved} silently reads as a task artifact"))
            }
            Ok(_) | Err(_) => Ok(()),
        }
    }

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
            "cairn://p/cairn/t/design-review/task/probe".to_string(),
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
    fn thread_only_resources_asked_of_a_node_name_the_thread_address() {
        for (uri, address) in [
            (
                "cairn://p/cairn/42/1/builder/buckets/data",
                "cairn://p/cairn/t/<thread>/buckets/<name>",
            ),
            (
                "cairn://p/cairn/42/1/builder/db",
                "cairn://p/{project}/t/{thread}/db",
            ),
        ] {
            let hint = resource_uri_hint(uri).expect(uri);
            assert!(hint.contains(address), "{uri}: {hint}");
        }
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
