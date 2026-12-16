//! Transcript loading and compact resource formatting.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use cairn_db::turso::params;
use cairn_models::continuation::{
    self, cleaned_tool_name, count_prefixed_diff_lines, figure_for_read_result,
    figure_for_run_result, first_nonempty_line, first_result_line, js_call_label,
    json_value_to_display, run_item_label, single_line_preview, summarize_scalar,
    summarize_tool_input, DigestOptions, DigestRow, Entry, Marker, RowContext, ToolCall,
    ToolOutcome, ToolRenderers, Transcript, Turn, ERROR_LINE_PREVIEW, ROW_LABEL_PREVIEW,
};
use serde::Serialize;

use cairn_core::internal::storage::events::history::{
    gather_hot_page, EventFilter, HistoryReader, HistoryRow, HotPage, HotRow,
};
use cairn_core::internal::storage::RowExt;

/// A loaded transcript event with the turn and timestamp coordinates the digest
/// renderer groups by. The verbose `raw`/`turn` formatters consume the legacy
/// `(run_id, sequence, event_type, data)` tuple via [`EventRow::to_transcript_row`].
#[derive(Debug, Clone)]
pub(super) struct EventRow {
    pub run_id: String,
    pub sequence: i32,
    pub event_type: String,
    pub data: String,
    pub turn_id: Option<String>,
    pub created_at: i64,
}

/// Load the raw transcript content for one immutable era span.
///
/// The summary model benefits from the event payloads rather than the compact
/// UI projection: user and assistant prose remain intact, while tool events
/// retain the target and outcome that made the turn meaningful.
pub(crate) async fn era_source_digest(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
    start_block: i64,
    end_block: i64,
) -> Result<String, String> {
    let events = load_job_events_ordered(db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let blocks = group_turn_blocks(&events);
    let start = start_block.max(0) as usize;
    let end = (end_block.max(start_block).max(0) as usize).min(blocks.len().saturating_sub(1));
    let mut digest = String::new();
    for (index, block) in blocks
        .iter()
        .enumerate()
        .take(end.saturating_add(1))
        .skip(start)
    {
        digest.push_str(&format!("\n## Turn {}\n", index + 1));
        for event in &block.events {
            digest.push_str(&event.event_type);
            digest.push_str(": ");
            digest.push_str(&event.data);
            digest.push('\n');
        }
    }
    // An era is normally bounded by fold policy. This is a final guard for
    // legacy first-pass spans and pathological tool output.
    digest.truncate(digest.floor_char_boundary(96_000));
    Ok(digest)
}

impl From<cairn_core::models::Event> for EventRow {
    fn from(event: cairn_core::models::Event) -> Self {
        EventRow {
            run_id: event.run_id,
            sequence: event.sequence,
            event_type: event.event_type,
            data: event.data,
            turn_id: event.turn_id,
            created_at: event.created_at,
        }
    }
}

impl EventRow {
    pub(super) fn to_transcript_row(&self) -> cairn_core::transcripts::TranscriptRow {
        (
            self.run_id.clone(),
            self.sequence,
            self.event_type.clone(),
            self.data.clone(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RawTranscriptFormat {
    Markdown,
    Json,
}

pub(super) fn parse_raw_transcript_format(
    params: &[cairn_common::query::QueryParam],
) -> Result<RawTranscriptFormat, String> {
    let unexpected: Vec<&str> = params
        .iter()
        .filter(|param| param.key != "format")
        .map(|param| param.key.as_str())
        .collect();
    if !unexpected.is_empty() {
        return Err(format!(
            "Query parameters are not supported on raw transcript resources: {}",
            unexpected.join(", ")
        ));
    }

    match params.iter().rev().find(|param| param.key == "format") {
        None => Ok(RawTranscriptFormat::Markdown),
        Some(param) if param.value == "json" => Ok(RawTranscriptFormat::Json),
        Some(param) => Err(format!(
            "Unsupported raw transcript format '{}'; expected json",
            param.value
        )),
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StructuredTranscriptEvent<'a> {
    run_id: &'a str,
    sequence: i32,
    turn_id: Option<&'a str>,
    event_type: &'a str,
    created_at: i64,
    payload: serde_json::Value,
}

/// Render reconstructed transcript rows for the raw resource. JSON mode is
/// JSONL: one complete event value per line, so the shared line window pages by
/// events and never applies digest preview/truncation rules to event payloads.
pub(super) fn format_raw_transcript(events: &[EventRow], format: RawTranscriptFormat) -> String {
    match format {
        RawTranscriptFormat::Markdown => {
            let rows: Vec<cairn_core::transcripts::TranscriptRow> =
                events.iter().map(EventRow::to_transcript_row).collect();
            cairn_core::transcripts::format_transcript_full(&rows)
        }
        RawTranscriptFormat::Json => events
            .iter()
            .map(|event| {
                let payload = serde_json::from_str(&event.data)
                    .unwrap_or_else(|_| serde_json::Value::String(event.data.clone()));
                serde_json::to_string(&StructuredTranscriptEvent {
                    run_id: &event.run_id,
                    sequence: event.sequence,
                    turn_id: event.turn_id.as_deref(),
                    event_type: &event.event_type,
                    created_at: event.created_at,
                    payload,
                })
                .expect("structured transcript event serialization cannot fail")
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// Load events for a job in correct temporal order, reconstructed.
///
/// Runs are ordered by `runs.created_at`, and each run's events by
/// `(created_at, rowid)`:
///
/// - run position fixes cross-run ordering (UUID v4 alphabetical != temporal)
/// - `created_at` separates events across seconds
/// - `rowid` (insertion order) is the stable intra-second tiebreaker, because
///   `sequence` is unreliable on cold resume
///
/// The caller must not hold a connection of its own across this call. It reads
/// in pages of [`cairn_core::internal::storage::RECONSTRUCT_BATCH_ROWS`], each in its own
/// short pooled read and reconstructed before the next is fetched, so no
/// transaction stays open across a whole job's history. A digest preview of a
/// long session used to hold one for up to fifteen minutes, which blocked the
/// logical-log checkpoint and let the orchestrator's heap grow with the log
/// (tenet 1260).
///
/// A read that fails partway fails the whole load rather than returning the
/// pages before it. Paging turned one statement into many, each a chance for a
/// transient error, and a seed composed from a silently shortened history
/// would rotate a session onto it: a truncated digest is worse than none. A
/// row that reads but does not parse is still skipped, as it always was.
pub(super) async fn load_job_events_ordered(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
) -> cairn_core::internal::storage::DbResult<Vec<EventRow>> {
    load_job_events_with_mode(
        db,
        job_id,
        cairn_core::transcripts::history::HistoryMode::Active,
    )
    .await
}

pub(super) async fn load_job_events_with_mode(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
    mode: cairn_core::transcripts::history::HistoryMode,
) -> cairn_core::internal::storage::DbResult<Vec<EventRow>> {
    Ok(
        cairn_core::transcripts::history::load_job_history(db, job_id, mode)
            .await?
            .into_iter()
            .map(EventRow::from)
            .collect(),
    )
}

fn turn_rows_sql() -> String {
    format!(
        "SELECT {} FROM events WHERE turn_id = ?1 ORDER BY sequence ASC, rowid ASC",
        HotRow::columns(None)
    )
}

/// What a turn read takes from its resolving read's snapshot.
pub(super) enum TurnGather {
    /// No installed edit: the turn's stored rows are its active rows. `None`
    /// leaves source selection to the reader after release (a packed database).
    Stored(Option<HotPage>),
    /// The job has an installed edit, so only the canonical projection of the
    /// whole job can say which of the turn's rows are active.
    Edited,
}

/// Gather inside an existing resolving read, never reconstruct under its hold.
pub(super) async fn gather_turn_rows(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
    hot_only: bool,
) -> Result<TurnGather, String> {
    let edited = !cairn_db::storage::message_replacements::installed_history_conn(conn, job_id)
        .await
        .map_err(|error| error.to_string())?
        .is_empty();
    if edited {
        return Ok(TurnGather::Edited);
    }
    if !hot_only {
        return Ok(TurnGather::Stored(None));
    }
    gather_hot_page(conn, &turn_rows_sql(), vec![turn_id.to_string().into()])
        .await
        .map(|page| TurnGather::Stored(Some(page)))
        .map_err(|error| error.to_string())
}

/// A focused turn's active rows. A job with an installed edit selects them from
/// canonical active history, never from raw turn storage: a retained turn may
/// also hold an abandoned response suffix, and the correction and its notices
/// belong to the new turn. That load rechecks the journal, so an edit installed
/// after the resolving read fails it rather than showing a stale turn.
pub(super) async fn finish_turn_rows(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
    turn_id: &str,
    gathered: TurnGather,
) -> Result<Vec<EventRow>, String> {
    match gathered {
        TurnGather::Stored(Some(page)) => Ok(page
            .reconstruct(db, EventFilter::default())
            .await
            .rows
            .into_iter()
            .map(|row| EventRow::from(row.event))
            .collect()),
        TurnGather::Stored(None) => turn_event_rows(db, turn_id).await,
        TurnGather::Edited => Ok(load_job_events_ordered(db, job_id)
            .await
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|event| event.turn_id.as_deref() == Some(turn_id))
            .collect()),
    }
}

pub(super) async fn gather_single_event(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    event_seq: i32,
    hot_only: bool,
) -> Result<Option<HotPage>, String> {
    if !hot_only {
        return Ok(None);
    }
    gather_hot_page(
        conn,
        &cairn_core::internal::storage::events::history::statements::run_sequence(),
        vec![run_id.to_string().into(), i64::from(event_seq).into()],
    )
    .await
    .map(Some)
    .map_err(|error| error.to_string())
}

/// A turn's events in sequence order, reconstructed. Takes `db` rather than a
/// connection because the read takes its own short reads and may fetch from the
/// content store, neither of which may happen inside the caller's read.
async fn turn_event_rows(
    db: &cairn_core::internal::storage::LocalDb,
    turn_id: &str,
) -> Result<Vec<EventRow>, String> {
    let page = HistoryReader::new(db)
        .turn_events(turn_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(page
        .rows
        .into_iter()
        .map(|row| EventRow::from(row.event))
        .collect())
}

/// Get the Nth run for a job (1-indexed), numbered by `created_at` with `rowid`
/// breaking same-second ties — the numbering the transcript window's run
/// ordinals use, so a row's URI and its position agree.
pub(super) async fn get_nth_run_id(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    run_seq: i32,
) -> Option<String> {
    if run_seq < 1 {
        return None;
    }

    cairn_db::storage::address_lookup::RUN_BY_SEQ
        .fetch_one(conn, (job_id, i64::from(run_seq)))
        .await
        .ok()
        .flatten()?
        .text(0)
        .ok()
}

/// Render the event at `event_seq` in a run, with full content, or the message
/// for one that cannot be read. A tool result that does not carry its tool's
/// name then reads the run's assistant events to find it, since the name lives
/// on their reconstructed bodies. Call once the caller's read has released.
pub(super) async fn render_single_event(
    db: &cairn_core::internal::storage::LocalDb,
    run_id: &str,
    event_seq: i32,
    hot: Result<Option<HotPage>, String>,
) -> Result<String, String> {
    let mut reader = HistoryReader::new(db);
    let selected = match hot {
        Ok(Some(page)) => Ok(page
            .reconstruct(db, EventFilter::default())
            .await
            .rows
            .into_iter()
            .next()),
        Ok(None) => {
            reader
                .run_event_by_sequence(run_id, i64::from(event_seq))
                .await
        }
        Err(error) => return Err(error),
    };
    let row = match selected {
        Ok(Some(row)) => row,
        Ok(None) => return Err(format!("Event with sequence {} not found", event_seq)),
        Err(error) => return Err(error.to_string()),
    };
    let HistoryRow { event, extras, .. } = row;
    let resolved_tool_name = match unresolved_tool_use_id(&event.event_type, &event.data) {
        Some(tool_use_id) => resolve_tool_name(&mut reader, run_id, &tool_use_id).await,
        None => None,
    };
    let mut rendered = format_single_event(
        &event.event_type,
        &event.data,
        extras.change_preview_status,
        extras.change_applied_at,
        resolved_tool_name.as_deref(),
    );
    if event.event_type == "assistant" {
        append_recorded_write_reports(db, run_id, &event.data, &mut rendered).await;
    }
    Ok(format!(
        "Audit transcript event (immutable history; may include superseded content).\n\n{rendered}"
    ))
}

/// The report each `write` call in an assistant event recorded in the write
/// replay ledger, after the call itself: the whole report even when the result
/// its client delivered was cut to fit, which is where that result's
/// `continue:` leads. A report shows only when its row was recorded for this
/// call's own input; one recorded by a different input under the same id, or
/// one that cannot be verified, is left out rather than shown under this call.
async fn append_recorded_write_reports(
    db: &cairn_core::internal::storage::LocalDb,
    run_id: &str,
    data: &str,
    rendered: &mut String,
) {
    let Ok(event_data) = serde_json::from_str::<serde_json::Value>(data) else {
        return;
    };
    let Some(tool_uses) = event_data
        .get("toolUses")
        .and_then(|tools| tools.as_array())
    else {
        return;
    };
    for tool in tool_uses {
        let is_write = tool
            .get("name")
            .and_then(|name| name.as_str())
            .is_some_and(cairn_core::internal::callback::types::is_change_tool_name);
        let id = tool
            .get("id")
            .or_else(|| tool.get("toolUseId"))
            .and_then(|id| id.as_str());
        let (true, Some(id), Some(input)) = (is_write, id, tool.get("input")) else {
            continue;
        };
        if let Some(report) = cairn_core::internal::callback::write_replay::recorded_write_report(
            db, run_id, id, input,
        )
        .await
        {
            rendered.push_str(&format!("**Recorded result ({id}):**\n{report}\n\n"));
        }
    }
}

/// The tool-use id of a tool result whose body does not name its tool, which is
/// the one case the single-event render has to look the name up for.
fn unresolved_tool_use_id(event_type: &str, data: &str) -> Option<String> {
    if !matches!(event_type, "result" | "tool_result") {
        return None;
    }

    let event_data: serde_json::Value = serde_json::from_str(data).ok()?;
    if event_data
        .get("toolName")
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty())
        .is_some()
    {
        return None;
    }

    tool_use_id_from_event(&event_data).map(str::to_owned)
}

fn tool_use_id_from_event(event_data: &serde_json::Value) -> Option<&str> {
    event_data
        .get("toolUseId")
        .or_else(|| event_data.get("tool_use_id"))
        .and_then(|value| value.as_str())
}

async fn resolve_tool_name(
    reader: &mut HistoryReader<'_>,
    run_id: &str,
    tool_use_id: &str,
) -> Option<String> {
    let row = reader
        .find_run_event(run_id, EventFilter::types(&["assistant"]), |row| {
            matching_tool_name(&row.event.data, tool_use_id).is_some()
        })
        .await
        .ok()??;
    matching_tool_name(&row.event.data, tool_use_id).flatten()
}

/// Distinguish an unmatched id from a matching tool with no usable name:
/// either matching shape terminates the search, as the original cursor did.
fn matching_tool_name(data: &str, tool_use_id: &str) -> Option<Option<String>> {
    let data: serde_json::Value = serde_json::from_str(data).ok()?;
    let tools = data.get("toolUses")?.as_array()?;
    tools
        .iter()
        .find(|tool| tool.get("id").and_then(serde_json::Value::as_str) == Some(tool_use_id))
        .map(|tool| {
            tool.get("name")
                .and_then(serde_json::Value::as_str)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
        })
}

/// Format a single event with full content (no truncation)
fn format_single_event(
    event_type: &str,
    data: &str,
    change_preview_status: Option<String>,
    change_applied_at: Option<i64>,
    resolved_tool_name: Option<&str>,
) -> String {
    let event_data: serde_json::Value = match serde_json::from_str(data) {
        Ok(v) => v,
        Err(_) => return "Error parsing event data".to_string(),
    };

    let mut output = String::new();

    match event_type {
        "assistant" => {
            if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                if !content.is_empty() {
                    output.push_str("**Assistant:** ");
                    output.push_str(content);
                    output.push_str("\n\n");
                }
            }

            // Handle tool_uses (tool calls)
            if let Some(tool_uses) = event_data.get("toolUses").and_then(|t| t.as_array()) {
                for tool in tool_uses {
                    let name = tool
                        .get("name")
                        .and_then(|n| n.as_str())
                        .unwrap_or("unknown");
                    let input = tool
                        .get("input")
                        .map(|i| {
                            if i.is_string() {
                                i.as_str().unwrap_or("").to_string()
                            } else {
                                serde_json::to_string_pretty(i).unwrap_or_default()
                            }
                        })
                        .unwrap_or_default();

                    output.push_str(&format!("**Tool Call ({}):**\n", name));
                    output.push_str(&input);
                    output.push_str("\n\n");
                }
            }
        }
        "user" => {
            if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                if !content.is_empty() {
                    output.push_str("**User:** ");
                    output.push_str(content);
                    output.push_str("\n\n");
                }
            }
        }
        cairn_core::transcripts::CONTINUATION_EVENT_TYPE => {
            output.push_str(cairn_core::transcripts::CONTINUATION_MARKER_LINE);
            output.push_str("\n\n");
        }
        cairn_core::transcripts::LAUNCH_EVENT_TYPE => {
            // Addressing one event by id is a deliberate request for that exact
            // event, so this projection keeps the body and corrects only the
            // speaker (CAIRN-3408).
            if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                if !content.is_empty() {
                    output.push_str(cairn_core::transcripts::LAUNCH_LABEL);
                    output.push_str(content);
                    output.push_str("\n\n");
                }
            }
        }
        "result" | "tool_result" => {
            if let Some(result) = event_data.get("toolResult") {
                let tool_name = event_data
                    .get("toolName")
                    .and_then(|t| t.as_str())
                    .filter(|value| !value.is_empty())
                    .or(resolved_tool_name);
                let is_error = event_data
                    .get("isError")
                    .and_then(|value| value.as_bool())
                    .unwrap_or(false);

                match (is_error, tool_name) {
                    (true, Some(name)) => {
                        output.push_str(&format!("**Tool Result error ({}):**\n", name))
                    }
                    (true, None) => output.push_str("**Tool Result error:**\n"),
                    (false, Some(name)) => {
                        output.push_str(&format!("**Tool Result ({}):**\n", name))
                    }
                    (false, None) => output.push_str("**Tool Result:**\n"),
                }

                let result_text = json_value_to_display(result);
                if result_text.trim().is_empty() {
                    output.push_str("(empty result)");
                } else {
                    output.push_str(&result_text);
                }
                output.push_str("\n\n");
            }
        }
        // A delivered notice addressed by its own event, often by a reminder
        // that pointed here instead of carrying it, reads as its original text
        // whole: the message as delivered or, for an attention briefing whose
        // content is its card, the resolved text the agent received.
        "system:message" | "attention:briefing" | "attention:delivery"
            if event_data
                .get("content")
                .and_then(|c| c.as_str())
                .is_some_and(|content| !content.is_empty()) =>
        {
            let content = event_data["content"].as_str().unwrap_or_default();
            let resolved = serde_json::from_str::<serde_json::Value>(content)
                .ok()
                .and_then(|card| card.get("resolved")?.as_str().map(str::to_owned));
            output.push_str("**System:** ");
            output.push_str(resolved.as_deref().unwrap_or(content));
            output.push_str("\n\n");
        }
        _ => {
            // Return raw JSON for other event types
            output.push_str(&format!("**Event ({}):**\n", event_type));
            output.push_str(
                &serde_json::to_string_pretty(&event_data).unwrap_or_else(|_| data.to_string()),
            );
        }
    }

    if let Some(status) = change_preview_status {
        output.push_str("**Change Preview:**\n");
        output.push_str(&format!("- Status: `{}`\n", status));
        if let Some(applied_at) = change_applied_at {
            output.push_str(&format!(
                "- Applied: {}\n",
                cairn_core::internal::clock::age(applied_at)
            ));
        }
        if status == "pending" {
            output.push_str(
                "- Action: use `write` with this event URI as `target` and `mode: \"apply\"`\n",
            );
        }
        output.push('\n');
    }

    if output.is_empty() {
        "No content in this event.".to_string()
    } else {
        output
    }
}

// Inline write-diff body (opt-in `diffs=true`): the per-write body cap with an
// explicit truncation marker, and the create/replace/append content preview
// window before a `[+K more lines]` marker so a large new file can't flood the
// digest.
const WRITE_BODY_MAX_LINES: usize = 40;
const WRITE_CONTENT_PREVIEW_LINES: usize = 20;

// ============================================================================
// Digest renderer — the default `/chat` projection
// ============================================================================
//
// The digest is the text projection of the frontend's flat-row tool model
// (docs/tool-call-presentation.md): turn-structured, one row per target, a
// right-pinned count figure, no inline JSON bodies. Drill-down is `chat/turn/N`
// (advertised in the header and each turn heading); the verbose stream is at
// `chat/raw`.
//
// The turn renderer itself is `cairn_models::continuation::render_digest`. What is
// Cairn's lives here: the header line, the mapping from stored events onto the
// facet's neutral transcript, and the row builders for Cairn's own tools.

pub(super) struct DigestMeta<'a> {
    pub label: &'a str,
    pub project: &'a str,
    pub coordinate: DigestCoordinate<'a>,
    pub status: &'a str,
}

/// How a transcript header names the work it belongs to.
///
/// The coordinate is the reader's way back to the surrounding work, so it has
/// to be an address they can actually follow. Threads have no issue number or
/// execution seq; rendering them through the issue shape produced the literal
/// `CAIRN-0/0`, which names nothing and reads as a real coordinate.
#[derive(Clone, Copy)]
pub(super) enum DigestCoordinate<'a> {
    /// An issue node or one of its tasks: `CAIRN-3744/2`.
    Issue { number: i32, exec_seq: i32 },
    /// A thread session or one of its tasks: `CAIRN/thread-ux`.
    Thread { name: &'a str },
    /// No addressable coordinate. The cold-resume seed holds only the job, and
    /// its header is explicitly cosmetic.
    Unaddressed,
}

fn plural(n: usize) -> &'static str {
    if n == 1 {
        ""
    } else {
        "s"
    }
}

fn short_sha(sha: &str) -> String {
    sha.chars().take(7).collect()
}

fn shorten_target(target: &str) -> String {
    if let Some(rest) = target.strip_prefix("cairn:~/") {
        rest.to_string()
    } else if let Some(rest) = target.strip_prefix("file:") {
        if rest.is_empty() {
            "(worktree root)".to_string()
        } else {
            rest.to_string()
        }
    } else {
        target.to_string()
    }
}

/// Render a read target as `path ?facets`, splitting the query string and
/// re-emitting its facets in canonical order (offset/limit → grep+modifiers →
/// glob → other), mirroring the frontend's facet tokens.
fn render_read_target(raw: &str) -> String {
    let (path, query) = match raw.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (raw, None),
    };
    let path = path.strip_prefix("file:").unwrap_or(path);
    let mut out = if path.is_empty() {
        "(worktree root)".to_string()
    } else {
        path.to_string()
    };
    if let Some(query) = query {
        let facets = render_query_facets(query);
        if !facets.is_empty() {
            out.push(' ');
            out.push_str(&facets);
        }
    }
    out
}

fn render_query_facets(query: &str) -> String {
    let mut offset = None;
    let mut limit = None;
    let mut grep = None;
    let mut grep_mods: Vec<String> = Vec::new();
    let mut glob = None;
    let mut others: Vec<String> = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (pair, None),
        };
        let token = match value {
            Some(value) => format!("{}={}", key, value),
            None => key.to_string(),
        };
        match key {
            "offset" => offset = Some(token),
            "limit" => limit = Some(token),
            "grep" => grep = Some(token),
            "-i" | "-A" | "-B" | "-C" | "context" | "head_limit" | "output_mode" => {
                grep_mods.push(token)
            }
            "glob" => glob = Some(token),
            _ => others.push(token),
        }
    }
    let mut tokens: Vec<String> = Vec::new();
    tokens.extend(offset);
    tokens.extend(limit);
    if let Some(grep) = grep {
        tokens.push(grep);
        tokens.extend(grep_mods);
    }
    tokens.extend(glob);
    tokens.extend(others);
    if tokens.is_empty() {
        String::new()
    } else {
        format!("?{}", tokens.join(" "))
    }
}

/// Split a multi-target read/run result into `(header_inner, body)` sections,
/// keyed by the `=== <uri> [suffix] ===` headers the read tool emits.
fn read_sections(text: &str) -> Vec<(String, String)> {
    let mut sections: Vec<(String, String)> = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.len() >= 8 && trimmed.starts_with("=== ") && trimmed.ends_with(" ===") {
            let inner = trimmed[4..trimmed.len() - 4].to_string();
            sections.push((inner, String::new()));
        } else if let Some(last) = sections.last_mut() {
            if !last.1.is_empty() {
                last.1.push('\n');
            }
            last.1.push_str(line);
        }
    }
    sections
}

/// Derive a count figure for one read section, preferring the header suffix
/// (`[lines A–B of T]` → `[T lines]`, `[N matches…]` → `[N matches]`) and
/// falling back to a body line count.
fn metric_from_section(header_inner: &str, body: &str) -> Option<String> {
    if header_inner.ends_with(']') {
        if let Some(start) = header_inner.rfind('[') {
            let raw = &header_inner[start + 1..header_inner.len() - 1];
            if let Some(rest) = raw.strip_prefix("lines ") {
                if let Some((_, total)) = rest.rsplit_once(" of ") {
                    return Some(format!("[{} lines]", total.trim()));
                }
            }
            if raw.contains("matches") {
                let count = raw.split_whitespace().next().unwrap_or("0");
                return Some(format!("[{} matches]", count));
            }
            return Some(format!("[{}]", raw));
        }
    }
    figure_for_read_result(body)
}

/// Each call's result. A settlement's synthetic answer (`raw.synthetic`) never
/// replaces a real result, whichever arrived first.
fn collect_results(events: &[EventRow]) -> HashMap<String, ToolOutcome> {
    let mut map: HashMap<String, ToolOutcome> = HashMap::new();
    let mut real: HashSet<String> = HashSet::new();
    for event in events {
        if !matches!(event.event_type.as_str(), "result" | "tool_result") {
            continue;
        }
        let Ok(data) = serde_json::from_str::<serde_json::Value>(&event.data) else {
            continue;
        };
        let Some(id) = tool_use_id_from_event(&data).map(str::to_string) else {
            continue;
        };
        let is_error = data
            .get("isError")
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        let content = data
            .get("toolResult")
            .map(json_value_to_display)
            .unwrap_or_default();
        let synthetic = data.pointer("/raw/synthetic").and_then(|v| v.as_bool()) == Some(true);
        if synthetic && real.contains(&id) {
            continue;
        }
        if !synthetic {
            real.insert(id.clone());
        }
        map.insert(id, ToolOutcome { content, is_error });
    }
    map
}

fn read_rows(call: &ToolCall, _ctx: &RowContext) -> Vec<DigestRow> {
    let input = &call.input;
    let result = call.outcome.as_ref();
    let is_error = result.map(|r| r.is_error).unwrap_or(false);
    let error_detail = result
        .filter(|r| r.is_error)
        .map(|r| first_result_line(&r.content));
    let obj = input.as_object();

    if let Some(label) = js_call_label(input) {
        return vec![DigestRow {
            error: is_error,
            text: format!(
                "read js — {}",
                single_line_preview(&label, ROW_LABEL_PREVIEW)
            ),
            metric: result
                .filter(|r| !r.is_error)
                .and_then(|r| figure_for_read_result(&r.content)),
            detail: error_detail,
            trailer: None,
            body: None,
        }];
    }

    if let Some(paths) = obj
        .and_then(|o| o.get("paths"))
        .and_then(|value| value.as_array())
    {
        let sections = result
            .filter(|r| !r.is_error)
            .map(|r| read_sections(&r.content))
            .unwrap_or_default();
        let mut rows = Vec::new();
        for (index, path) in paths.iter().enumerate() {
            let Some(path) = path.as_str() else { continue };
            let metric = sections
                .get(index)
                .and_then(|(header, body)| metric_from_section(header, body));
            rows.push(DigestRow {
                error: is_error && index == 0,
                text: format!("read {}", render_read_target(path)),
                metric: if is_error { None } else { metric },
                detail: if is_error && index == 0 {
                    error_detail.clone()
                } else {
                    None
                },
                trailer: None,
                body: None,
            });
        }
        if !rows.is_empty() {
            return rows;
        }
    }

    let path = obj
        .and_then(|o| o.get("path").or_else(|| o.get("file_path")))
        .and_then(|value| value.as_str())
        .unwrap_or("");
    let metric = result
        .filter(|r| !r.is_error)
        .and_then(|r| figure_for_read_result(&r.content));
    vec![DigestRow {
        error: is_error,
        text: format!("read {}", render_read_target(path)),
        metric,
        detail: error_detail,
        trailer: None,
        body: None,
    }]
}

fn write_rows(call: &ToolCall, ctx: &RowContext) -> Vec<DigestRow> {
    let input = &call.input;
    let result = call.outcome.as_ref();
    let inline_diffs = ctx.inline_diffs;
    let is_error = result.map(|r| r.is_error).unwrap_or(false);
    let report = result.and_then(|r| serde_json::from_str::<serde_json::Value>(&r.content).ok());

    let applied: HashMap<u64, (String, String)> = report
        .as_ref()
        .and_then(|report| report.get("applied"))
        .and_then(|value| value.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let index = item.get("index").and_then(|value| value.as_u64())?;
                    let summary = item
                        .get("summary")
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                        .to_string();
                    let kind = item
                        .get("kind")
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                        .to_string();
                    Some((index, (summary, kind)))
                })
                .collect()
        })
        .unwrap_or_default();

    let failures: HashMap<u64, String> = report
        .as_ref()
        .and_then(|report| report.get("failures"))
        .and_then(|value| value.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let index = item.get("index").and_then(|value| value.as_u64())?;
                    let error = item
                        .get("error")
                        .and_then(|value| value.as_str())
                        .unwrap_or("")
                        .to_string();
                    Some((index, error))
                })
                .collect()
        })
        .unwrap_or_default();

    let commit_trailer = report
        .as_ref()
        .and_then(|report| report.get("commit"))
        .and_then(|commit| commit.get("sha"))
        .and_then(|value| value.as_str())
        .filter(|sha| !sha.is_empty())
        .map(|sha| format!("[committed {}]", short_sha(sha)));

    let changes = input
        .as_object()
        .and_then(|o| o.get("changes"))
        .and_then(|value| value.as_array());

    let Some(changes) = changes else {
        return vec![DigestRow {
            error: is_error,
            text: "write".to_string(),
            metric: None,
            detail: result
                .filter(|r| r.is_error)
                .map(|r| first_result_line(&r.content)),
            trailer: commit_trailer,
            body: None,
        }];
    };

    let mut rows: Vec<DigestRow> = Vec::new();
    for (index, change) in changes.iter().enumerate() {
        let key = index as u64;
        let target = change
            .get("target")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        let mode = change
            .get("mode")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        let short = shorten_target(target);

        if let Some(error) = failures.get(&key) {
            rows.push(DigestRow {
                error: true,
                text: format!("write {}", short),
                metric: None,
                detail: Some(single_line_preview(error, ERROR_LINE_PREVIEW)),
                trailer: None,
                body: None,
            });
            continue;
        }

        let (summary, kind) = applied.get(&key).cloned().unwrap_or_default();
        let is_file = kind == "file" || (kind.is_empty() && target.starts_with("file:"));
        let metric = if is_file {
            diffstat_for_change(mode, change.get("payload"))
        } else {
            None
        };
        // File rows carry the diffstat metric; the applied summary just echoes
        // the marker+path, so only resource rows get a summary blurb.
        let detail = if is_file {
            None
        } else {
            first_nonempty_line(&summary).map(|line| single_line_preview(&line, ERROR_LINE_PREVIEW))
        };
        // Under `diffs=true` a file write also renders its change body beneath
        // the row so a reseed reader can reconstruct the edit; resource writes
        // keep their summary-only rendering.
        let body = if is_file && inline_diffs {
            write_body_for_change(mode, change.get("payload"))
        } else {
            None
        };
        rows.push(DigestRow {
            error: false,
            text: format!("write {}", short),
            metric,
            detail,
            trailer: None,
            body,
        });
    }

    if let Some(trailer) = commit_trailer {
        if let Some(last) = rows.iter_mut().rev().find(|row| !row.error) {
            last.trailer = Some(trailer);
        } else {
            rows.push(DigestRow {
                error: false,
                text: "write".to_string(),
                metric: None,
                detail: None,
                trailer: Some(trailer),
                body: None,
            });
        }
    }

    if rows.is_empty() {
        rows.push(DigestRow {
            error: is_error,
            text: "write".to_string(),
            metric: None,
            detail: None,
            trailer: None,
            body: None,
        });
    }

    rows
}

fn diffstat_for_change(mode: &str, payload: Option<&serde_json::Value>) -> Option<String> {
    let payload = payload?;
    if let Some(diff) = payload.get("diff").and_then(|value| value.as_str()) {
        return count_prefixed_diff_lines(diff);
    }
    if let Some(patch) = payload.get("patch").and_then(|value| value.as_str()) {
        return count_prefixed_diff_lines(patch);
    }
    if let (Some(old), Some(new)) = (
        payload.get("old_string").and_then(|value| value.as_str()),
        payload.get("new_string").and_then(|value| value.as_str()),
    ) {
        return Some(format!(
            "(+{} −{})",
            new.lines().count(),
            old.lines().count()
        ));
    }
    if matches!(mode, "create" | "replace" | "append") {
        if let Some(content) = payload.get("content").and_then(|value| value.as_str()) {
            return Some(format!("(+{} −0)", content.lines().count()));
        }
    }
    None
}

/// Build the inline change body for a file-target write row under `diffs=true`:
/// a capped, reconstructable rendering of the edit. `diff`/`patch` payloads
/// render as-is; `old_string`/`new_string` render as a `-`/`+` block;
/// create/replace/append `content` renders as a `+`-prefixed preview. Returns
/// `None` for a payload shape with nothing to render.
fn write_body_for_change(mode: &str, payload: Option<&serde_json::Value>) -> Option<String> {
    let payload = payload?;
    if let Some(diff) = payload.get("diff").and_then(|value| value.as_str()) {
        return Some(cap_body_lines(
            diff.trim_end_matches('\n'),
            WRITE_BODY_MAX_LINES,
        ));
    }
    if let Some(patch) = payload.get("patch").and_then(|value| value.as_str()) {
        return Some(cap_body_lines(
            patch.trim_end_matches('\n'),
            WRITE_BODY_MAX_LINES,
        ));
    }
    if let (Some(old), Some(new)) = (
        payload.get("old_string").and_then(|value| value.as_str()),
        payload.get("new_string").and_then(|value| value.as_str()),
    ) {
        let mut block = String::new();
        for line in old.lines() {
            block.push_str("- ");
            block.push_str(line);
            block.push('\n');
        }
        for line in new.lines() {
            block.push_str("+ ");
            block.push_str(line);
            block.push('\n');
        }
        return Some(cap_body_lines(
            block.trim_end_matches('\n'),
            WRITE_BODY_MAX_LINES,
        ));
    }
    if matches!(mode, "create" | "replace" | "append") {
        if let Some(content) = payload.get("content").and_then(|value| value.as_str()) {
            return Some(preview_added_content(content));
        }
    }
    None
}

/// Preview added content (create/replace/append) as the first
/// `WRITE_CONTENT_PREVIEW_LINES` lines prefixed `+`, then a `[+K more lines]`
/// marker so a large new file can't flood the digest.
fn preview_added_content(content: &str) -> String {
    let total = content.lines().count();
    let mut out = String::new();
    for line in content.lines().take(WRITE_CONTENT_PREVIEW_LINES) {
        out.push_str("+ ");
        out.push_str(line);
        out.push('\n');
    }
    let remaining = total.saturating_sub(total.min(WRITE_CONTENT_PREVIEW_LINES));
    if remaining > 0 {
        out.push_str(&format!("[+{} more lines]", remaining));
    }
    out.trim_end_matches('\n').to_string()
}

/// Cap a rendered body to `max` lines, appending an explicit `[+K more lines]`
/// truncation marker when it overflows.
fn cap_body_lines(body: &str, max: usize) -> String {
    let total = body.lines().count();
    if total <= max {
        return body.to_string();
    }
    let mut out = body.lines().take(max).collect::<Vec<_>>().join("\n");
    let remaining = total.saturating_sub(max);
    out.push('\n');
    out.push_str(&format!("[+{} more lines]", remaining));
    out
}

fn run_rows(call: &ToolCall, _ctx: &RowContext) -> Vec<DigestRow> {
    let input = &call.input;
    let result = call.outcome.as_ref();
    let is_error = result.map(|r| r.is_error).unwrap_or(false);
    let error_detail = result
        .filter(|r| r.is_error)
        .map(|r| first_result_line(&r.content));
    // A failed call fails per item: its opening line names which. A failure
    // with no such line (a malformed call, a lost batch) is the call's own,
    // shown once on the first row.
    let failed_items: Vec<usize> = result
        .filter(|r| r.is_error)
        .map(|r| cairn_common::read::failed_run_items(&r.content).unwrap_or_else(|| vec![0]))
        .unwrap_or_default();
    let first_failed = failed_items.iter().min().copied();

    // A JavaScript cell or a re-run is one call with one unframed result.
    let whole_call = js_call_label(input)
        .map(|label| format!("js — {}", single_line_preview(&label, ROW_LABEL_PREVIEW)))
        .or_else(|| {
            input
                .get("from")
                .and_then(|value| value.as_str())
                .map(|from| format!("from {}", shorten_target(from)))
        });
    if let Some(label) = whole_call {
        return vec![DigestRow {
            error: is_error,
            text: format!("run {label}"),
            metric: result
                .filter(|r| !r.is_error)
                .and_then(|r| figure_for_run_result(&r.content)),
            detail: error_detail,
            trailer: None,
            body: None,
        }];
    }

    if let Some(commands) = input
        .as_object()
        .and_then(|o| o.get("commands"))
        .and_then(|value| value.as_array())
    {
        let sections = result
            .map(|r| read_sections(&r.content))
            .unwrap_or_default();
        let single = commands.len() == 1;
        let mut rows = Vec::new();
        for (index, command) in commands.iter().enumerate() {
            let failed = failed_items.contains(&index);
            let metric = if failed {
                None
            } else if let Some((_, body)) = sections.get(index) {
                figure_for_run_result(body)
            } else if single {
                result.and_then(|r| figure_for_run_result(&r.content))
            } else {
                None
            };
            rows.push(DigestRow {
                error: failed,
                text: format!(
                    "run {}",
                    single_line_preview(&run_item_label(command), ROW_LABEL_PREVIEW)
                ),
                metric,
                detail: if first_failed == Some(index) {
                    error_detail.clone()
                } else {
                    None
                },
                trailer: None,
                body: None,
            });
        }
        if !rows.is_empty() {
            return rows;
        }
    }

    let label = run_item_label(input);
    let metric = result
        .filter(|r| !r.is_error)
        .and_then(|r| figure_for_run_result(&r.content));
    vec![DigestRow {
        error: is_error,
        text: format!("run {}", single_line_preview(&label, ROW_LABEL_PREVIEW)),
        metric,
        detail: error_detail,
        trailer: None,
        body: None,
    }]
}

fn task_rows(call: &ToolCall, _ctx: &RowContext) -> Vec<DigestRow> {
    let input = &call.input;
    let result = call.outcome.as_ref();
    let is_error = result.map(|r| r.is_error).unwrap_or(false);
    let description = input
        .as_object()
        .and_then(|o| o.get("description").or_else(|| o.get("prompt")))
        .and_then(|value| value.as_str())
        .unwrap_or("");
    vec![DigestRow {
        error: is_error,
        text: format!(
            "task {}",
            single_line_preview(description, ROW_LABEL_PREVIEW)
        ),
        metric: None,
        detail: result
            .filter(|r| r.is_error)
            .map(|r| first_result_line(&r.content)),
        trailer: None,
        body: None,
    }]
}

/// `→ <target> <content>`, how a `message` call reads in a row. Only the exact
/// `message` name gets it; any other spelling keeps the fallback summary.
fn message_summary(name: &str, input: &serde_json::Value) -> Option<String> {
    let obj = input.as_object()?;
    if cleaned_tool_name(name) != "message" {
        return summarize_tool_input(name, input);
    }
    obj.get("content").and_then(|value| {
        summarize_scalar(value).map(|content| match obj.get("to").and_then(|v| v.as_str()) {
            Some(target) if !target.is_empty() => format!("→ {} {}", target, content),
            _ => format!("→ project {}", content),
        })
    })
}

fn message_rows(call: &ToolCall, _ctx: &RowContext) -> Vec<DigestRow> {
    let result = call.outcome.as_ref();
    let is_error = result.map(|r| r.is_error).unwrap_or(false);
    let summary = message_summary(&call.name, &call.input).unwrap_or_default();
    vec![DigestRow {
        error: is_error,
        text: if summary.is_empty() {
            "message".to_string()
        } else {
            format!("message {}", summary)
        },
        metric: None,
        detail: result
            .filter(|r| r.is_error)
            .map(|r| first_result_line(&r.content)),
        trailer: None,
        body: None,
    }]
}

/// The row builders for Cairn's own tools, keyed the way
/// [`ToolRenderers`] folds names (`mcp__cairn__read`, `Read`, and `read` all
/// reach `read`). Every other tool renders through the facet's generic
/// fallback.
fn cairn_tool_renderers() -> &'static ToolRenderers {
    static RENDERERS: LazyLock<ToolRenderers> = LazyLock::new(|| {
        let mut tools = ToolRenderers::new();
        tools.register("read", read_rows);
        for name in ["write", "change", "filechange"] {
            tools.register(name, write_rows);
        }
        for name in ["run", "bash"] {
            tools.register(name, run_rows);
        }
        tools.register("task", task_rows);
        tools.register("message", message_rows);
        tools
    });
    &RENDERERS
}

/// Default-options entry retained only for the `digest_*` unit tests, which
/// assert the no-fidelity-flags output is byte-identical. Production reads call
/// [`format_transcript_digest_with`] directly with parsed options.
#[cfg(test)]
fn format_transcript_digest(
    events: &[EventRow],
    base_uri: &str,
    meta: &DigestMeta,
    turn_sequences: &HashMap<String, i32>,
    latest: bool,
    turn_offset: Option<i64>,
    turn_limit: Option<usize>,
) -> String {
    format_transcript_digest_with(
        events,
        base_uri,
        meta,
        turn_sequences,
        cairn_core::internal::clock::host(),
        &DigestOptions {
            latest,
            turn_offset,
            turn_limit,
            unabridged: false,
            inline_diffs: false,
            ..DigestOptions::default()
        },
    )
}

/// One rendered turn of a transcript: the events sharing a `turn_id`, with any
/// turn-less events folded into the block they follow. A turn-less
/// `system:error` is the exception: it is the host's record of a failure that
/// belonged to no turn (a warm run failing to admit its next one), so it opens
/// a turn-less block rather than reading as the finished turn's own failure.
///
/// This grouping is the job's single chronological turn sequence, and a block's
/// index in it is the coordinate the `/chat?offset=&limit=` re-read address
/// pages by. Thread compaction addresses its dropped chapters that way, so the
/// grouping has exactly one definition rather than one per consumer.
pub(super) struct TurnBlock<'a> {
    pub turn_id: Option<&'a str>,
    pub events: Vec<&'a EventRow>,
}

pub(super) fn group_turn_blocks(events: &[EventRow]) -> Vec<TurnBlock<'_>> {
    let mut blocks: Vec<TurnBlock> = Vec::new();
    for event in events {
        let key = event.turn_id.as_deref();
        let outside_a_turn = key.is_none() && event.event_type == "system:error";
        match blocks.last_mut() {
            Some(block) if outside_a_turn && block.turn_id.is_some() => blocks.push(TurnBlock {
                turn_id: None,
                events: vec![event],
            }),
            Some(block) if key.is_none() || block.turn_id == key => block.events.push(event),
            _ => blocks.push(TurnBlock {
                turn_id: key,
                events: vec![event],
            }),
        }
    }
    blocks
}

pub(super) fn format_transcript_digest_with(
    events: &[EventRow],
    base_uri: &str,
    meta: &DigestMeta,
    turn_sequences: &HashMap<String, i32>,
    clock: &cairn_core::internal::clock::HostClock,
    opts: &DigestOptions,
) -> String {
    if events.is_empty() {
        return "No runs found for this node.".to_string();
    }

    let transcript = transcript_from_rows(events, base_uri, turn_sequences);

    let run_count = {
        let mut seen: Vec<&str> = Vec::new();
        for event in events {
            if !seen.contains(&event.run_id.as_str()) {
                seen.push(event.run_id.as_str());
            }
        }
        seen.len()
    };
    // The heading is dated by the first event's local day, which is also the
    // day `render_digest` seeds its per-turn rollover from: a turn on a
    // different local day than this heading states its own date rather than
    // silently inheriting one that no longer applies.
    let date = clock
        .local_date(events[0].created_at)
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_default();

    let coordinate = match meta.coordinate {
        DigestCoordinate::Issue { number, exec_seq } => {
            format!(" — {}/{}/{}", meta.project, number, exec_seq)
        }
        DigestCoordinate::Thread { name } => format!(" — {}/{}", meta.project, name),
        DigestCoordinate::Unaddressed => String::new(),
    };
    let turns = transcript.turns.len();
    let mut out = format!(
        "# {}{} · {} run{} · {} turn{} · {} event{} · {} · {}\n",
        meta.label,
        coordinate,
        run_count,
        plural(run_count),
        turns,
        plural(turns),
        events.len(),
        plural(events.len()),
        meta.status,
        date,
    );
    out.push_str(&format!(
        "Full turn: {base}/turn/N · raw stream: {base}/raw\n",
        base = base_uri
    ));
    let body = continuation::render_digest(&transcript, cairn_tool_renderers(), clock, opts);
    if body.is_empty() && opts.is_time_bounded() {
        let selected = continuation::turn_window(&transcript.turns, opts).selected;
        if selected > 0 {
            out.push_str(&format!(
                "\nThe since/until range holds {selected} turn{}; paging skipped all of them.\n",
                plural(selected)
            ));
        } else {
            let span = |at: i64| clock.stamp(at).unwrap_or_else(|| at.to_string());
            out.push_str(&format!(
            "\nNo turn started within the since/until range; this transcript's turns run from {} to {}.\n",
            span(events[0].created_at),
            span(events[events.len() - 1].created_at),
        ));
        }
    }
    out.push_str(&body);
    out
}

/// Grep a transcript over everything its events carry: message text, each tool
/// call's whole input, and each tool result — not over the digest's rows, which
/// summarize a call (a `run` item renders as its description) and so cannot
/// answer what a transcript contains. A matching entry renders as its digest row
/// with the matching lines of each field beneath it, labelled `message:`,
/// `input:`, or `result:`; context applies within that field.
///
/// The matcher, its flags, and `head_limit` are the universal grep's own, and
/// the counts are over the whole transcript, so the header reports every match
/// even when the cap shows fewer. `opts` chooses which turns are searched and in
/// what order. A zero-match names what was not searched and where it is.
pub(super) fn grep_transcript_content(
    events: &[EventRow],
    turn_sequences: &HashMap<String, i32>,
    clock: &cairn_core::internal::clock::HostClock,
    opts: &DigestOptions,
    payload: &cairn_mcp::handlers::search::GrepPayload,
    raw_uri: &str,
) -> Result<cairn_core::internal::resource_support::values::GrepWindow, String> {
    use cairn_core::internal::resource_support::values::GrepWindow;
    use cairn_mcp::handlers::search::{grep_materialized_body, grep_no_matches_body};

    // An unusable pattern is a failed search even when no field reaches the
    // matcher; it must not come back as a zero-match.
    grep_materialized_body("", payload)?;
    let transcript = transcript_from_rows(events, "", turn_sequences);
    let found = continuation::render_digest_matches(
        &transcript,
        cairn_tool_renderers(),
        clock,
        opts,
        payload.offset.unwrap_or(0) as usize,
        payload.head_limit.map(|limit| limit as usize),
        |text, skip, remaining| -> Result<continuation::FieldMatches, String> {
            let mut field = payload.clone();
            // A field's line numbers count within that field, not the read.
            field.lines_unaddressable = true;
            field.offset = Some(u32::try_from(skip).unwrap_or(u32::MAX));
            field.head_limit = remaining.map(|left| u32::try_from(left).unwrap_or(u32::MAX));
            let window = grep_materialized_body(text, &field)?;
            let matches = window.match_count.unwrap_or(0);
            if matches == 0 {
                return Ok(continuation::FieldMatches::default());
            }
            Ok(continuation::FieldMatches {
                shown: window.shown.unwrap_or(matches),
                matches,
                rendered: window.body,
                unit_ends: window.unit_ends,
            })
        },
    )?;
    // The body loses its leading newlines below, and every unit end moves up
    // with it.
    let trimmed = found.body.len() - found.body.trim_start_matches('\n').len();
    let unit_ends = found
        .unit_ends
        .iter()
        .map(|end| end.saturating_sub(trimmed))
        .collect();
    let body = if found.matches == 0 {
        format!(
            "{} in message text, tool inputs, tool results, or errors.\n\
             Not searched: other system events (status, prompts, notices) and the bodies \
             of prior-context seeds; {raw_uri}?format=json carries every event.",
            grep_no_matches_body(&payload.pattern)
        )
    } else {
        found.body.trim_start_matches('\n').to_string()
    };
    Ok(GrepWindow {
        body,
        match_count: Some(found.matches),
        file_count: 0,
        shown: (found.shown < found.matches).then_some(found.shown),
        unit_noun: "matches",
        total_units: found.matches,
        unit_ends,
    })
}

/// An exclusive source coordinate, not a rendered turn or timestamp window.
/// Queued messages have individual events (item zero). Attention deliveries
/// retain ordered individual payloads in `raw.delivery_items`; their ordinal
/// addresses that array without splitting or inspecting joined message text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventItemBoundary<'a> {
    pub event_id: &'a str,
    pub item_ordinal: usize,
}

/// Reconstruct only the source strictly before `boundary`.
///
/// The caller supplies complete, reconstructed active history in canonical
/// source order, including the boundary event. Preserve that order across
/// session rotations and tied timestamps; sorting by turn sequence or time
/// here would change the delivery coordinate. Never pass a cached digest or a
/// seed in place of its source history. The reconstruction map must come from
/// the canonical history reader's typed reporting path, not inferred from
/// payload text; missing archives can otherwise appear as successful stubs.
///
/// Selection precedes both grouping and result collection, so a later result
/// cannot leak backward into a retained tool call. The returned transcript can
/// use the normal full-fidelity reseed renderer and framing. The corrected
/// message is deliberately absent and must be delivered separately.
///
/// Missing/duplicate identities, unavailable source payloads, and unsupported
/// item coordinates fail rather than falling back to contaminated tip history.
pub fn transcript_prefix_before(
    events: &[cairn_core::models::Event],
    reconstruction: &HashMap<String, cairn_db::storage::events::Reconstruction>,
    boundary: EventItemBoundary<'_>,
    base_uri: &str,
    turn_sequences: &HashMap<String, i32>,
) -> Result<Transcript, String> {
    let rows = prefix_rows_before(events, reconstruction, boundary)?;
    Ok(transcript_from_rows(&rows, base_uri, turn_sequences))
}

/// The canonical exclusive source cut, shared by node and thread reseeding.
/// Returns only independently sourced retained items, before grouping/pairing.
pub(crate) fn prefix_rows_before(
    events: &[cairn_core::models::Event],
    reconstruction: &HashMap<String, cairn_db::storage::events::Reconstruction>,
    boundary: EventItemBoundary<'_>,
) -> Result<Vec<EventRow>, String> {
    source_rows(events, reconstruction, Some(boundary))
}

/// Every row of complete source history, under the same identity,
/// reconstruction and item-sourcing proofs as [`prefix_rows_before`].
pub(crate) fn source_rows_through_end(
    events: &[cairn_core::models::Event],
    reconstruction: &HashMap<String, cairn_db::storage::events::Reconstruction>,
) -> Result<Vec<EventRow>, String> {
    source_rows(events, reconstruction, None)
}

fn source_rows(
    events: &[cairn_core::models::Event],
    reconstruction: &HashMap<String, cairn_db::storage::events::Reconstruction>,
    boundary: Option<EventItemBoundary<'_>>,
) -> Result<Vec<EventRow>, String> {
    let mut seen = HashSet::new();
    let mut cut = None;
    for (index, event) in events.iter().enumerate() {
        if event.id.is_empty() || !seen.insert(event.id.as_str()) {
            return Err(
                "exact prefix source contains missing or ambiguous event identities".into(),
            );
        }
        if boundary.is_some_and(|boundary| event.id == boundary.event_id) {
            cut = Some(index);
        }
    }
    let (cut, item_ordinal) = match boundary {
        Some(boundary) => (
            cut.ok_or("exact prefix boundary event is absent from source history")?,
            boundary.item_ordinal,
        ),
        None => (events.len(), 0),
    };
    for event in events.iter().take(cut + usize::from(item_ordinal > 0)) {
        use cairn_db::storage::events::Reconstruction;
        if !matches!(
            reconstruction.get(&event.id),
            Some(
                Reconstruction::Stored | Reconstruction::Restored | Reconstruction::RestoredLegacy
            )
        ) {
            return Err("exact prefix source lacks verified complete reconstruction".into());
        }
    }
    let mut rows = Vec::with_capacity(cut);
    for event in &events[..cut] {
        rows.extend(prefix_source_rows(event, None)?);
    }
    if item_ordinal > 0 {
        rows.extend(prefix_source_rows(&events[cut], Some(item_ordinal))?);
    }
    Ok(rows)
}

/// Expand only independently persisted source items. Never retain the joined
/// carrier content when selecting part of a delivery: it includes the suffix.
fn prefix_source_rows(
    event: &cairn_core::models::Event,
    before_item: Option<usize>,
) -> Result<Vec<EventRow>, String> {
    let data: serde_json::Value = serde_json::from_str(&event.data)
        .map_err(|_| "exact prefix source payload could not be decoded")?;
    if !data.is_object() || data.get("_archived").is_some() {
        return Err("exact prefix source payload has not been reconstructed".into());
    }
    let items = data.pointer("/raw/delivery_items");
    let Some(items) = items else {
        if before_item.is_some() {
            return Err("exact prefix item boundary lacks individually sourced payloads".into());
        }
        let mut row = EventRow::from(event.clone());
        // Older complete carriers are safe before the cut; preserve their full
        // payload, but never try to split their joined resolved text.
        if matches!(
            row.event_type.as_str(),
            "attention:briefing" | "attention:delivery" | "system:message"
        ) {
            row.event_type = "source:message".into();
        }
        return Ok(vec![row]);
    };
    let items = items
        .as_array()
        .ok_or("exact prefix delivery items are malformed")?;
    if items.is_empty() || before_item.is_some_and(|cut| cut >= items.len()) {
        return Err("exact prefix item boundary is absent from delivery source".into());
    }
    if let Some(ids) = data.pointer("/raw/attention_push_ids") {
        if ids.as_array().is_none_or(|ids| ids.len() != items.len()) {
            return Err("exact prefix delivery item coordinates are ambiguous".into());
        }
    }
    items
        .iter()
        .take(before_item.unwrap_or(items.len()))
        .map(|item| {
            let kind = item
                .get("event_type")
                .and_then(|value| value.as_str())
                .filter(|kind| matches!(*kind, "user" | "system:message"))
                .ok_or("exact prefix delivery item has no source kind")?;
            let content = item
                .get("content")
                .and_then(|value| value.as_str())
                .ok_or("exact prefix delivery item has no source content")?;
            let mut row = EventRow::from(event.clone());
            row.event_type = if kind == "system:message" {
                "source:message"
            } else {
                kind
            }
            .into();
            row.data = serde_json::json!({"content": content}).to_string();
            Ok(row)
        })
        .collect()
}

/// Cairn's stored events as the facet's neutral [`Transcript`]: one turn per
/// [`group_turn_blocks`] block, including a block whose events all render
/// nothing, so a turn's position stays the `/chat?offset=` coordinate.
///
/// A turn is numbered and linked (`{base_uri}/turn/{seq}`) only when its
/// `turn_id` is in `turn_sequences`. Tool results join their calls from one
/// pass over the whole slice, so a result stored in a later block still pairs.
/// A result that pairs with no call stays where it occurred, as a marker the
/// digest does not render and the verbatim measure counts: native resume
/// re-sends it all the same.
pub(super) fn transcript_from_rows(
    events: &[EventRow],
    base_uri: &str,
    turn_sequences: &HashMap<String, i32>,
) -> Transcript {
    let results = collect_results(events);
    let call_ids = tool_call_ids(events);
    let turns = group_turn_blocks(events)
        .iter()
        .map(|block| {
            let number = block
                .turn_id
                .and_then(|id| turn_sequences.get(id))
                .map(|seq| i64::from(*seq));
            Turn {
                number,
                link: number.map(|seq| format!("{base_uri}/turn/{seq}")),
                started_at: block.events.first().map(|event| event.created_at),
                entries: block
                    .events
                    .iter()
                    .flat_map(|event| entries_for_event(event, &results, &call_ids))
                    .collect(),
            }
        })
        .collect();
    Transcript { turns }
}

fn tool_call_ids(events: &[EventRow]) -> HashSet<String> {
    events
        .iter()
        .filter(|event| event.event_type == "assistant")
        .filter_map(|event| serde_json::from_str::<serde_json::Value>(&event.data).ok())
        .flat_map(|data| {
            data.get("toolUses")
                .and_then(|value| value.as_array())
                .cloned()
                .unwrap_or_default()
        })
        .filter_map(|tool| {
            tool.get("id")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .collect()
}

fn entries_for_event(
    event: &EventRow,
    results: &HashMap<String, ToolOutcome>,
    call_ids: &HashSet<String>,
) -> Vec<Entry> {
    let Ok(data) = serde_json::from_str::<serde_json::Value>(&event.data) else {
        return Vec::new();
    };
    let marker = |skim: Option<&str>, full: Option<String>, verbatim: Option<String>| {
        vec![Entry::Marker(Marker {
            skim: skim.map(str::to_string),
            full,
            verbatim,
        })]
    };
    match event.event_type.as_str() {
        "source:message" => {
            let content = content_of(&data);
            marker(None, Some(content.to_string()), Some(content.to_string()))
        }
        "user" => match content_of(&data) {
            "" => Vec::new(),
            content => vec![Entry::User(content.to_string())],
        },
        "assistant" => {
            let mut entries = Vec::new();
            let content = content_of(&data);
            if !content.is_empty() {
                entries.push(Entry::Assistant(content.to_string()));
            }
            if let Some(tool_uses) = data.get("toolUses").and_then(|value| value.as_array()) {
                for tool in tool_uses {
                    let id = tool.get("id").and_then(|value| value.as_str());
                    entries.push(Entry::Tool(ToolCall {
                        id: id.unwrap_or_default().to_string(),
                        name: tool
                            .get("name")
                            .and_then(|value| value.as_str())
                            .unwrap_or("unknown")
                            .to_string(),
                        input: tool
                            .get("input")
                            .cloned()
                            .unwrap_or(serde_json::Value::Null),
                        outcome: id.and_then(|id| results.get(id)).cloned(),
                    }));
                }
            }
            entries
        }
        // A seed marker (CAIRN-2534): one line at every fidelity, so
        // `messages=full` never re-expands the embedded prior context and a
        // chain of reseeds stays bounded. The label is deliberately neutral
        // about what produced the seed — a stale session's digest, or a thread
        // compaction that may have fired while the session was still warm. The
        // verbatim measure has never counted it.
        "user:seed" => marker(Some("· [prior context compacted]"), None, None),
        // Cairn's own resume nudge (CAIRN-3175). A marker at every fidelity,
        // `messages=full` included, because there is no operator message here to
        // render faithfully, and a turn that opened this way must never read as
        // one the operator started.
        cairn_core::transcripts::CONTINUATION_EVENT_TYPE => marker(
            Some(cairn_core::transcripts::CONTINUATION_MARKER_LINE),
            None,
            Some(cairn_core::transcripts::CONTINUATION_MARKER_LINE.to_string()),
        ),
        // The prompt the job was launched on (CAIRN-3408). Unlike a seed, its
        // body is not recursive, so the fidelity knob decides.
        //
        // The skim digest collapses it. That is the projection a watching parent
        // receives inlined in its catch-up ride-along, and turn 1 there is the
        // issue description that same parent wrote when it filed the child — its
        // own words quoted back at it, once per turn, forever under a long-lived
        // thread.
        //
        // `messages=full` expands it verbatim, which is what a session rebuilt
        // from a reseed or thread-compaction digest reads to recover the task it
        // was given. The marker stands even for an empty prompt: the launch turn
        // happened either way, and a silently absent turn would misreport the
        // transcript's shape.
        cairn_core::transcripts::LAUNCH_EVENT_TYPE => {
            let content = content_of(&data);
            let body = !content.is_empty();
            marker(
                Some(cairn_core::transcripts::LAUNCH_MARKER_LINE),
                body.then(|| {
                    format!(
                        "{}{}",
                        cairn_core::transcripts::LAUNCH_LABEL,
                        content.trim_end()
                    )
                }),
                body.then(|| format!("{}{content}", cairn_core::transcripts::LAUNCH_LABEL)),
            )
        }
        // Why a turn failed, often the only thing a failed-to-start turn holds
        // beyond its prompt. Turn-less errors fold into the block they follow
        // (or open one), so they render in sequence position either way.
        "system:error" => match content_of(&data) {
            "" => Vec::new(),
            content => vec![Entry::Error(content.to_string())],
        },
        kind @ ("system:session_boundary" | "system:compact_boundary") => marker(
            None,
            None,
            cairn_core::transcripts::system_boundary_line(kind, &data),
        ),
        "result" | "tool_result" => {
            let paired = tool_use_id_from_event(&data).is_some_and(|id| call_ids.contains(id));
            match data.get("toolResult") {
                Some(result) if !paired => {
                    let name = data
                        .get("toolName")
                        .and_then(|value| value.as_str())
                        .unwrap_or("tool");
                    marker(
                        None,
                        None,
                        Some(format!(
                            "**Tool Result ({name}):**\n{}",
                            json_value_to_display(result)
                        )),
                    )
                }
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    }
}

/// The `content` string of a user-slot event payload, or empty when absent.
fn content_of(data: &serde_json::Value) -> &str {
    data.get("content")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
}

/// Canonical session/turn addressing shared by resource reads and navigation.
pub(super) enum ChatTurnTarget {
    NoSession,
    Ambiguous,
    Missing,
    Turn(String),
}

const TASK_RUN_SESSIONS: &str =
    "SELECT DISTINCT session_id FROM runs WHERE job_id = ?1 AND session_id IS NOT NULL LIMIT 2";

pub(super) async fn chat_turn_target(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    turn_seq: i32,
    task: bool,
) -> Result<ChatTurnTarget, String> {
    if turn_seq < 1 {
        return Ok(ChatTurnTarget::Missing);
    }
    // A node's turns number within its first run's session (run 1). A task's
    // runs must share one session, which the distinct-session read refuses
    // otherwise.
    let session = if task {
        let mut sessions = conn
            .query(TASK_RUN_SESSIONS, (job_id,))
            .await
            .map_err(|e| e.to_string())?;
        let first = match sessions.next().await.map_err(|e| e.to_string())? {
            Some(row) => row.opt_text(0).map_err(|e| e.to_string())?,
            None => None,
        };
        if first.is_some() && sessions.next().await.map_err(|e| e.to_string())?.is_some() {
            return Ok(ChatTurnTarget::Ambiguous);
        }
        first
    } else {
        cairn_db::storage::address_lookup::RUN_BY_SEQ
            .fetch_one(conn, (job_id, 1i64))
            .await
            .map_err(|e| e.to_string())?
            .map(|row| row.opt_text(1))
            .transpose()
            .map_err(|e| e.to_string())?
            .flatten()
    };
    let Some(session) = session else {
        return Ok(ChatTurnTarget::NoSession);
    };
    let turn = cairn_db::storage::address_lookup::TURN_BY_SEQUENCE
        .fetch_one(conn, (session.as_str(), i64::from(turn_seq)))
        .await
        .map_err(|e| e.to_string())?;
    Ok(match turn {
        Some(row) => ChatTurnTarget::Turn(row.text(0).map_err(|e| e.to_string())?),
        None => ChatTurnTarget::Missing,
    })
}

/// IDs only: archives retain these coordinates even when bodies are offloaded.
pub(crate) async fn navigation_passage_event_id(
    db: &cairn_core::internal::storage::LocalDb,
    job_id: &str,
    turn: Option<i32>,
    event: Option<(i32, i32)>,
    task: bool,
) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    super::common::read_resource(db, move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = if let Some(turn) = turn {
                let target = chat_turn_target(conn, &job_id, turn, task).await?;
                let turn_id = match target {
                    ChatTurnTarget::Turn(id) => id,
                    ChatTurnTarget::Ambiguous => return Err("Task turn URI spans multiple sessions".into()),
                    _ => return Ok(None),
                };
                conn.query("SELECT id FROM events WHERE turn_id = ?1 ORDER BY sequence ASC, id ASC LIMIT 1",
                    (turn_id,)).await.map_err(|e| e.to_string())?
            } else if let Some((run_seq, event_seq)) = event {
                let Some(run_id) = get_nth_run_id(conn, &job_id, run_seq).await else { return Ok(None); };
                conn.query("SELECT id FROM events WHERE run_id = ?1 AND sequence = ?2 LIMIT 1",
                    params![run_id, event_seq as i64]).await.map_err(|e| e.to_string())?
            } else { return Ok(None); };
            rows.next().await.map_err(|e| e.to_string())?
                .map(|row| row.text(0).map_err(|e| e.to_string())).transpose()
        })
    }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::query::QueryParam;
    use cairn_core::internal::storage::LocalDb;

    /// A failed run call marks the items its opening line names, not item 0;
    /// a failure with no such line is shown once, on the first row.
    #[test]
    fn a_failed_run_marks_the_items_that_failed() {
        let call = |content: &str| ToolCall {
            id: "t".into(),
            name: "run".into(),
            input: serde_json::json!({"commands":[{"command":"a"},{"command":"b"},{"command":"c"}]}),
            outcome: Some(ToolOutcome {
                content: content.into(),
                is_error: true,
            }),
        };
        let ctx = RowContext {
            inline_diffs: false,
        };
        let rows = run_rows(
            &call("1 of 3 items failed: item 2 exited 1.\n\n=== a ===\nok\n=== b ===\nboom\n=== c ===\nok"),
            &ctx,
        );
        let errors: Vec<bool> = rows.iter().map(|row| row.error).collect();
        assert_eq!(errors, [false, true, false]);
        assert!(rows[1]
            .detail
            .as_deref()
            .unwrap()
            .starts_with("1 of 3 items failed"));
        assert_eq!(rows[0].detail, None);

        let lost = run_rows(&call("This run's outcome is unknown: lost."), &ctx);
        let errors: Vec<bool> = lost.iter().map(|row| row.error).collect();
        assert_eq!(errors, [true, false, false]);
    }

    /// A JavaScript cell names its summary or its first line of code, and a
    /// re-run names the batch it repeats, never `(worktree root)` or nothing.
    #[test]
    fn js_cells_and_reruns_name_what_they_ran() {
        let call = |name: &str, input: serde_json::Value, content: &str, is_error: bool| ToolCall {
            id: "t".into(),
            name: name.into(),
            input,
            outcome: Some(ToolOutcome {
                content: content.into(),
                is_error,
            }),
        };
        let ctx = RowContext {
            inline_diffs: false,
        };
        let summarized = serde_json::json!({"js": "return 1;", "toolSummary": "Compute a value"});
        let rows = read_rows(&call("read", summarized.clone(), "a\nb\nc", false), &ctx);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].text, "read js — Compute a value");
        assert_eq!(rows[0].metric.as_deref(), Some("[3 lines]"));

        let bare = serde_json::json!({"js": "// list files\nconst r = await cairn.read('file:');\nreturn r;"});
        let rows = read_rows(&call("read", bare.clone(), "x", false), &ctx);
        assert_eq!(
            rows[0].text,
            "read js — const r = await cairn.read('file:'); +1 line"
        );

        let failed = read_rows(
            &call("read", bare, "TypeError: boom\n  at cell", true),
            &ctx,
        );
        assert!(failed[0].error);
        assert_eq!(failed[0].metric, None);
        assert_eq!(failed[0].detail.as_deref(), Some("TypeError: boom"));

        let rows = run_rows(&call("run", summarized, "done", false), &ctx);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].text, "run js — Compute a value");

        let rows = run_rows(
            &call(
                "run",
                serde_json::json!({"from": "cairn:~/batches/5"}),
                "ok",
                false,
            ),
            &ctx,
        );
        assert_eq!(rows[0].text, "run from batches/5");
    }

    fn param(key: &str, value: &str) -> QueryParam {
        QueryParam {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn briefing_receipt_reads_the_agent_text_without_card_json() {
        let resolved = "proj/42: queued 4";
        let data = serde_json::json!({
            "content": serde_json::json!({
                "active": [], "catchup": [], "resolved": resolved
            }).to_string()
        })
        .to_string();
        for kind in ["system:message", "attention:briefing", "attention:delivery"] {
            let rendered = format_single_event(kind, &data, None, None, None);
            assert_eq!(rendered.trim(), format!("**System:** {resolved}"));
        }
    }

    #[test]
    fn format_single_event_renders_structured_error_and_empty_results() {
        let structured = serde_json::json!({
            "toolResult": { "message": "bad", "code": 7 },
            "toolName": "read",
            "isError": true
        })
        .to_string();
        let rendered = format_single_event("tool_result", &structured, None, None, None);
        assert!(rendered.contains("\"message\": \"bad\""));
    }

    fn raw_event(
        sequence: i32,
        turn_id: &str,
        event_type: &str,
        payload: serde_json::Value,
    ) -> EventRow {
        EventRow {
            run_id: "run-1".to_string(),
            sequence,
            event_type: event_type.to_string(),
            data: payload.to_string(),
            turn_id: Some(turn_id.to_string()),
            created_at: 1_700_000_000 + i64::from(sequence),
        }
    }

    #[test]
    fn structured_raw_transcript_preserves_original_tool_input() {
        let input = serde_json::json!({
            "commands": [{
                "command": "cargo test -p cairn-core resources::transcript::tests",
                "description": "Run transcript tests"
            }],
            "sequential": true
        });
        let events = vec![raw_event(
            7,
            "turn-2",
            "assistant",
            serde_json::json!({
                "content": "running tests",
                "toolUses": [{ "id": "toolu_1", "name": "run", "input": input.clone() }]
            }),
        )];

        let rendered = format_raw_transcript(&events, RawTranscriptFormat::Json);
        let event: serde_json::Value = serde_json::from_str(&rendered).unwrap();

        assert_eq!(event["runId"], "run-1");
        assert_eq!(event["sequence"], 7);
        assert_eq!(event["turnId"], "turn-2");
        assert_eq!(event["eventType"], "assistant");
        assert_eq!(event["createdAt"], 1_700_000_007i64);
        assert_eq!(event["payload"]["toolUses"][0]["id"], "toolu_1");
        assert_eq!(event["payload"]["toolUses"][0]["name"], "run");
        assert_eq!(event["payload"]["toolUses"][0]["input"], input);
    }

    #[test]
    fn raw_transcript_format_param_is_opt_in_and_rejects_unknown_values() {
        assert_eq!(
            parse_raw_transcript_format(&[param("format", "json")]).unwrap(),
            RawTranscriptFormat::Json
        );
        assert!(parse_raw_transcript_format(&[param("format", "markdown")])
            .unwrap_err()
            .contains("expected json"));
        assert!(parse_raw_transcript_format(&[param("other", "value")])
            .unwrap_err()
            .contains("other"));
    }

    #[test]
    fn structured_raw_transcript_pages_one_event_per_line_with_truthful_continuation() {
        let events = vec![
            raw_event(
                1,
                "turn-1",
                "user",
                serde_json::json!({ "content": "first" }),
            ),
            raw_event(
                2,
                "turn-2",
                "assistant",
                serde_json::json!({ "content": "second" }),
            ),
        ];
        let jsonl = format_raw_transcript(&events, RawTranscriptFormat::Json);
        assert_eq!(jsonl.lines().count(), 2);
        for line in jsonl.lines() {
            serde_json::from_str::<serde_json::Value>(line).unwrap();
        }
    }

    #[tokio::test]
    async fn load_job_events_reconstructs_archived_and_live_for_structured_output() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.keep().join("structured-transcript-archival.db");
        let db = LocalDb::open_migrated_for_test(path).await.unwrap();

        let tool_input = serde_json::json!({
            "commands": [{ "command": "echo archived" }]
        });
        let archived = serde_json::json!({
            "content": "archived",
            "toolUses": [{ "id": "toolu_archived", "name": "run", "input": tool_input.clone() }]
        })
        .to_string();
        let live = serde_json::json!({ "content": "live" }).to_string();
        let blob = cairn_core::internal::storage::compress(archived.as_bytes()).unwrap();
        db.write(move |conn| {
            let blob = blob.clone();
            let live = live.clone();
            Box::pin(async move {
                for sql in [
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('project-mixed','default','Mixed','MIX','/tmp/mixed',1,1)",
                    "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('issue-mixed','project-mixed',1,'Mixed transcript','active',1,1)",
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('exec-mixed','recipe','issue-mixed','project-mixed','complete',1,1)",
                    "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, created_at, updated_at) VALUES ('job-mixed','exec-mixed','issue-mixed','project-mixed','complete','builder',1,1)",
                    "INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at) VALUES ('run-mixed','job-mixed','issue-mixed','exited',1,1)",
                ] {
                    conn.execute(sql, ()).await?;
                }
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at) VALUES ('turn-a','sess','run-mixed',1,1,1), ('turn-b','sess','run-mixed',2,2,2)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id, storage_mode, data_blob, codec) VALUES ('ev-archived','run-mixed',1,1,'assistant','{\"_archived\":true}',1,'turn-a','zstd',?1,'zstd_v1')",
                    (blob,),
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id) VALUES ('ev-live','run-mixed',2,2,'user',?1,2,'turn-b')",
                    (live,),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let rows = load_job_events_ordered(&db, "job-mixed").await.unwrap();
        let rendered = format_raw_transcript(&rows, RawTranscriptFormat::Json);
        let events = rendered
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["payload"]["content"], "archived");
        assert_eq!(events[0]["payload"]["toolUses"][0]["input"], tool_input);
        assert_eq!(events[1]["payload"]["content"], "live");
        for event in &events {
            assert!(event.get("runId").is_some());
            assert!(event.get("sequence").is_some());
            assert!(event.get("turnId").is_some());
            assert!(event.get("eventType").is_some());
            assert!(event.get("createdAt").is_some());
            assert!(event.get("payload").is_some());
        }
    }

    /// Three runs whose ids sort differently from their creation order, with
    /// timestamps running against insertion order and ties, a git-coordinate
    /// read, a zstd row, and a quarantined row. The fixture's git repositories
    /// live as long as the returned guard.
    async fn canonical_transcript_fixture() -> (
        LocalDb,
        cairn_core::internal::storage::events::reconstruct_fixture::Fixture,
    ) {
        use cairn_core::internal::storage::events::reconstruct_fixture::{
            build_fixture, migrated_db, read_event, seed_chain,
        };
        let fx = build_fixture();
        let db = migrated_db().await;
        db.set_archived_file_renderer(cairn_mcp::CallbackHost.archived_file_renderer());
        seed_chain(
            &db,
            fx.origin.to_str().unwrap(),
            Some((fx.pack.clone(), fx.idx.clone())),
        )
        .await;
        db.execute_script(
            "INSERT INTO runs(id, job_id, status, created_at, updated_at) VALUES ('run-c','job','exited',2,2);
             INSERT INTO runs(id, job_id, status, created_at, updated_at) VALUES ('run-a','job','exited',3,3);",
        )
        .await
        .unwrap();

        let read = read_event(&fx.tip, &["file:a.txt"]);
        let zstd =
            cairn_core::internal::storage::compress(b"{\"content\":\"from the archive\"}").unwrap();
        // (id, run, created_at, data, storage_mode, content_commit, data_blob)
        type FixtureRow<'a> = (
            String,
            &'a str,
            i64,
            String,
            Option<&'a str>,
            Option<String>,
            Option<Vec<u8>>,
        );
        let mut rows: Vec<FixtureRow<'_>> = vec![
            (
                "r-zstd".into(),
                "run",
                5,
                "{\"_archived\":true}".into(),
                Some("zstd"),
                None,
                Some(zstd),
            ),
            (
                "r-read".into(),
                "run",
                4,
                read.data.clone(),
                Some("gitcoord"),
                Some(fx.tip.clone()),
                None,
            ),
            (
                "r-secret".into(),
                "run",
                6,
                "{\"content\":\"sk-paged-secret\"}".into(),
                None,
                None,
                None,
            ),
        ];
        for index in 0..10i64 {
            rows.push((
                format!("c-{index}"),
                "run-c",
                100 - index / 2,
                format!("{{\"content\":\"run-c event {index}\"}}"),
                None,
                None,
                None,
            ));
        }
        for index in 0..2i64 {
            rows.push((
                format!("a-{index}"),
                "run-a",
                200 + index,
                format!("{{\"content\":\"run-a event {index}\"}}"),
                None,
                None,
                None,
            ));
        }
        for (sequence, (id, run_id, created_at, data, mode, commit, blob)) in
            rows.into_iter().enumerate()
        {
            let event_type = if id == "r-read" {
                "tool_result"
            } else {
                "user"
            };
            let codec = blob
                .as_ref()
                .map(|_| cairn_core::internal::storage::CODEC_ZSTD_V1);
            db.execute(
                "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at,
                                    storage_mode, content_commit, data_blob, codec)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?4, ?7, ?8, ?9, ?10)",
                params![
                    id.as_str(),
                    run_id,
                    sequence as i64,
                    created_at,
                    event_type,
                    data.as_str(),
                    mode,
                    commit.as_deref(),
                    blob,
                    codec
                ],
            )
            .await
            .unwrap();
        }
        (db, fx)
    }

    #[tokio::test]
    async fn canonical_job_source_preserves_order_archives_and_quarantine() {
        use cairn_core::internal::storage::quarantine::{
            quarantine, QuarantineSet, TRANSCRIPT_EVENT_SINK,
        };
        let (db, _fx) = canonical_transcript_fixture().await;
        let source = std::path::Path::new("canonical-transcript-quarantine-source");
        quarantine().install_for(
            source,
            QuarantineSet::from_entries([(
                TRANSCRIPT_EVENT_SINK.to_string(),
                "r-secret".to_string(),
                "incident-source".to_string(),
            )]),
        );
        let rows = load_job_events_ordered(&db, "job").await.unwrap();
        quarantine().install_for(source, QuarantineSet::default());
        assert_eq!(rows.len(), 15);
        assert_eq!(db.live_connections(), 0);
        let runs: Vec<&str> = rows.iter().map(|row| row.run_id.as_str()).collect();
        assert_eq!(&runs[..3], ["run"; 3]);
        assert_eq!(&runs[3..13], ["run-c"; 10]);
        assert_eq!(&runs[13..], ["run-a"; 2]);
        assert!(rows[0].data.contains("ALPHA"));
        assert!(!rows[0]
            .data
            .contains(cairn_core::internal::storage::events::reconstruct::STUB_PREFIX));
        assert!(rows[1].data.contains("from the archive"));
        assert!(!rows[2].data.contains("sk-paged-secret"));
        let run_c: Vec<String> = rows[3..13].iter().map(|row| row.data.clone()).collect();
        let expected: Vec<String> = [8, 9, 6, 7, 4, 5, 2, 3, 0, 1]
            .iter()
            .map(|index| format!("{{\"content\":\"run-c event {index}\"}}"))
            .collect();
        assert_eq!(run_c, expected);
    }

    #[tokio::test]
    async fn tool_name_stops_at_first_chronological_matching_page() {
        use cairn_core::internal::storage::history_pack::testing::{
            evict_all, publish_for_test, seed_fixture_execution,
        };
        let db = cairn_core::internal::storage::migrated_test_db("core-tool-early-stop").await;
        seed_fixture_execution(&db, "core-tool-early-stop").await;
        db.write(|conn| Box::pin(async move {
            for n in 0..1200i64 {
                // Reversed timestamps distinguish chat order from insertion order.
                let created = 2000 - n;
                let data = serde_json::json!({"toolUses": [
                    {"id": "needle", "name": format!("tool-{n}")}
                ]}).to_string();
                let blob = cairn_core::internal::storage::compress(data.as_bytes()).unwrap();
                conn.execute("INSERT INTO events(id,run_id,session_id,sequence,timestamp,event_type,data,created_at,storage_mode,data_blob,codec)
                    VALUES(?1,'run-1','sess-1',?2,?3,'assistant','{}',?3,'zstd',?4,'zstd_v1')",
                    params![format!("tool-page-{n}"), n + 100, created, blob]).await?;
            }
            Ok(())
        })).await.unwrap();
        for cataloged in [false, true] {
            if cataloged {
                publish_for_test(&db, "exec-1").await;
            }
            let before = (db.read_statement_count(), db.read_checkout_count());
            let found = resolve_tool_name(&mut HistoryReader::new(&db), "run-1", "needle").await;
            assert_eq!(found.as_deref(), Some("tool-1199"));
            assert_eq!(
                (
                    db.read_statement_count() - before.0,
                    db.read_checkout_count() - before.1
                ),
                (1, 1),
                "later assistant pages must not be read"
            );
            let before = db.read_statement_count();
            assert_eq!(
                resolve_tool_name(&mut HistoryReader::new(&db), "run-1", "absent").await,
                None
            );
            assert_eq!(
                db.read_statement_count() - before,
                3,
                "missing names scan all three bounded pages"
            );
        }
        evict_all(&db).await;
        assert_eq!(
            resolve_tool_name(&mut HistoryReader::new(&db), "run-1", "needle")
                .await
                .as_deref(),
            Some("tool-1199")
        );
    }

    #[tokio::test]
    async fn core_transcript_runlist_plans_stay_job_indexed() {
        let db = cairn_core::internal::storage::migrated_test_db("core-runlist-plans").await;
        for (sql, binds) in [
            (
                cairn_db::storage::address_lookup::RUN_BY_SEQ.sql,
                vec!["job".into(), 255i64.into()],
            ),
            (TASK_RUN_SESSIONS, vec!["job".into()]),
        ] {
            let plan = cairn_core::internal::storage::query_plan(&db, sql, binds).await;
            assert!(
                plan.contains("SEARCH runs") && plan.contains("job_id"),
                "{sql}: {plan}"
            );
            assert!(!plan.contains("SCAN runs"), "{sql}: {plan}");
        }
    }

    #[tokio::test]
    async fn chat_turn_target_preserves_session_semantics_and_tracks_every_statement() {
        use cairn_core::internal::storage::history_pack::testing::seed_fixture_execution;
        let db = cairn_core::internal::storage::migrated_test_db("chat-turn-target-tracked").await;
        seed_fixture_execution(&db, "chat-turn-target-tracked").await;

        async fn check(
            db: &LocalDb,
            job: &str,
            ordinal: i32,
            task: bool,
            expected: &str,
            queries: usize,
        ) {
            let statements = db.statement_count();
            let checkouts = db.read_checkout_count();
            let job = job.to_owned();
            let target = super::super::common::read_resource(db, move |conn| {
                Box::pin(async move { chat_turn_target(conn, &job, ordinal, task).await })
            })
            .await
            .unwrap();
            let actual = match target {
                ChatTurnTarget::NoSession => "no-session".to_string(),
                ChatTurnTarget::Ambiguous => "ambiguous".to_string(),
                ChatTurnTarget::Missing => "missing".to_string(),
                ChatTurnTarget::Turn(id) => id,
            };
            assert_eq!(actual, expected);
            assert_eq!(db.statement_count() - statements, queries);
            assert_eq!(db.read_checkout_count() - checkouts, 1);
        }

        check(&db, "job-1", 0, true, "missing", 0).await;
        check(&db, "absent-job", 1, true, "no-session", 1).await;
        check(&db, "job-1", 1, true, "ambiguous", 1).await;
        check(&db, "job-1", 1, false, "turn-1", 2).await;
        check(&db, "job-1", 2, false, "missing", 2).await;

        db.execute("UPDATE runs SET session_id='sess-1' WHERE id='run-2'", ())
            .await
            .unwrap();
        check(&db, "job-1", 1, true, "turn-1", 2).await;
        db.execute("UPDATE runs SET session_id=NULL WHERE id='run-2'", ())
            .await
            .unwrap();
        check(&db, "job-1", 1, true, "turn-1", 2).await;
        db.execute("UPDATE runs SET session_id=NULL WHERE id='run-1'", ())
            .await
            .unwrap();
        check(&db, "job-1", 1, true, "no-session", 1).await;

        let plan = cairn_core::internal::storage::query_plan(
            &db,
            cairn_db::storage::address_lookup::TURN_BY_SEQUENCE.sql,
            vec!["sess-1".into(), 1i64.into()],
        )
        .await;
        assert!(
            plan.contains("SEARCH turns") && plan.contains("idx_turns_session_sequence"),
            "{plan}"
        );
        assert!(!plan.contains("SCAN turns"), "{plan}");
    }

    #[tokio::test]
    async fn load_turn_events_reconstructs_archived_zstd() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.keep().join("transcript-archival.db");
        let db = LocalDb::open_migrated_for_test(path).await.unwrap();

        let original = "{\"eventType\":\"user\",\"content\":\"archived turn content\"}";
        let blob = cairn_core::internal::storage::compress(original.as_bytes()).unwrap();
        db.write(move |conn| {
            let blob = blob.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('run','exited',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, sequence, created_at, updated_at)
                     VALUES ('turn-1','sess','run',1,1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO events(id, run_id, sequence, timestamp, event_type, data, created_at, turn_id, storage_mode, data_blob, codec)
                     VALUES ('ev','run',1,1,'user','{\"_archived\":true}',1,'turn-1','zstd',?1,'zstd_v1')",
                    (blob,),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();

        let rows = turn_event_rows(&db, "turn-1").await.unwrap();
        assert_eq!(db.live_connections(), 0);
        assert_eq!(rows.len(), 1);
        // The stub `data` was reconstructed back to the original event JSON.
        assert_eq!(rows[0].data, original);
        assert_eq!(rows[0].turn_id.as_deref(), Some("turn-1"));
    }

    #[tokio::test]
    async fn get_single_event_resolves_tool_result_name() {
        let db = LocalDb::open_migrated_for_test(
            tempfile::tempdir().unwrap().keep().join("transcript.db"),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs (id, created_at, updated_at) VALUES ('run-1', 1, 1)",
            (),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('event-1', 'run-1', 1, 1, 'assistant', ?1, 1)",
            (serde_json::json!({
                "toolUses": [{ "id": "toolu_1", "name": "read", "input": { "path": "src/lib.rs" } }]
            })
            .to_string(),),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('event-2', 'run-1', 2, 2, 'tool_result', ?1, 2)",
            (serde_json::json!({ "toolUseId": "toolu_1", "toolResult": "body" }).to_string(),),
        )
        .await
        .unwrap();

        let rendered = render_single_event(&db, "run-1", 2, Ok(None))
            .await
            .unwrap();
        assert_eq!(db.live_connections(), 0);

        assert!(rendered.contains("body"));
    }

    /// An assistant event renders the recorded report of each of its `write`
    /// calls only when the ledger row was recorded for that call's own input:
    /// a row a different (here cross-kind) input recorded under a call's id
    /// stays out of the transcript instead of showing as that call's result.
    #[tokio::test]
    async fn single_event_shows_only_reports_recorded_for_its_own_input() {
        use cairn_core::internal::callback::write_replay::record_write_report_for_test;
        let db = LocalDb::open_migrated_for_test(
            tempfile::tempdir().unwrap().keep().join("transcript.db"),
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','default','P','PRJ','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',1,'I','active',1,1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, created_at, updated_at) VALUES ('j','e','i','p','running','builder',1,1);
             INSERT INTO runs(id, job_id, issue_id, status, created_at, updated_at) VALUES ('run-1','j','i','running',1,1);",
        )
        .await
        .unwrap();
        let file_write = serde_json::json!({
            "changes": [{ "target": "file:a.txt", "mode": "create", "payload": { "content": "a" } }],
            "commit_msg": "add a"
        });
        let resource_write = serde_json::json!({
            "changes": [{ "target": "cairn:~/todos", "mode": "append", "payload": { "content": "t" } }]
        });
        db.execute(
            "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('event-1', 'run-1', 1, 1, 'assistant', ?1, 1)",
            (serde_json::json!({ "toolUses": [
                { "id": "toolu_own", "name": "mcp__cairn__write", "input": file_write.clone() },
                { "id": "toolu_cross", "name": "write", "input": file_write.clone() }
            ]})
            .to_string(),),
        )
        .await
        .unwrap();
        record_write_report_for_test(&db, "run-1", "toolu_own", &file_write, "OWN-INPUT REPORT")
            .await;
        record_write_report_for_test(
            &db,
            "run-1",
            "toolu_cross",
            &resource_write,
            "CROSS-KIND REPORT",
        )
        .await;

        let rendered = render_single_event(&db, "run-1", 1, Ok(None))
            .await
            .unwrap();
        assert_eq!(db.live_connections(), 0);

        assert!(
            rendered.contains("**Recorded result (toolu_own):**\nOWN-INPUT REPORT"),
            "{rendered}"
        );
        assert!(!rendered.contains("CROSS-KIND REPORT"), "{rendered}");
        assert!(
            !rendered.contains("Recorded result (toolu_cross)"),
            "{rendered}"
        );
    }

    fn digest_ev(seq: i32, turn: &str, kind: &str, data: serde_json::Value) -> EventRow {
        EventRow {
            run_id: "run-1".to_string(),
            sequence: seq,
            event_type: kind.to_string(),
            data: data.to_string(),
            turn_id: Some(turn.to_string()),
            created_at: 1_700_000_000 + seq as i64,
        }
    }

    async fn assert_turn_view_does_not_restore_abandoned_suffix(
        db: &LocalDb,
        fixture: &cairn_core::internal::storage::history_pack::testing::FixtureEvents,
    ) {
        use cairn_core::transcripts::history::{load_job_history, HistoryMode};
        db.execute_script(
            "INSERT INTO sessions(id,job_id,status,parent_session_id,created_at,updated_at)
             VALUES ('sess-3','job-1','active','sess-2',30,30);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
             VALUES ('run-3','p','job-1','sess-3','exited',30,30);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,created_at,updated_at)
             VALUES ('turn-3','sess-3','run-3','job-1',1,'complete',30,30);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES ('corrected','run-3','sess-3','turn-3',1,30,'user','{\"content\":\"corrected\"}',30);"
        ).await.unwrap();
        let audit = load_job_history(db, "job-1", HistoryMode::Audit)
            .await
            .unwrap();
        // The same-second restored row displays after the cut but reserved
        // its sequence before it, so it is not part of the abandoned suffix.
        let suffix = [
            &fixture.tied,
            &fixture.read_result,
            &fixture.degraded,
            &fixture.undecodable,
            &fixture.second_run,
            &fixture.second_session,
        ];
        db.execute(
            "INSERT INTO message_replacements
             (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
              target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
              cut_event_id,cut_item_ordinal,abandoned_event_ids,stage,new_session_id,new_turn_id,
              replacement_event_id,installed_revision,created_at,continuation,new_run_id)
             VALUES ('op','job-1','key','{}',0,0,'delivery',0,'turn-1','sess-1','{}',
                     ?1,0,?2,'installed','sess-3','turn-3','corrected',1,30,?3,'run-3')",
            params![
                fixture.tied.as_str(),
                serde_json::to_string(&suffix).unwrap(),
                serde_json::json!({"kind":"cold","reason":"fixture","seed":""}).to_string(),
            ],
        ).await.unwrap();
        let gathered = db
            .read(|conn| {
                Box::pin(async move { Ok(gather_turn_rows(conn, "job-1", "turn-1", true).await) })
            })
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(gathered, TurnGather::Edited));
        let rows = finish_turn_rows(db, "job-1", "turn-1", gathered)
            .await
            .unwrap();
        let retained: Vec<_> = rows.iter().map(|event| event.sequence).collect();
        assert_eq!(retained, [1, 2]);
        assert!(turn_event_rows(db, "turn-1").await.unwrap().len() > rows.len());
        // Single-event detail stays the labelled audit view of the physical row.
        let abandoned = audit.iter().find(|event| event.id == fixture.tied).unwrap();
        let detail = render_single_event(db, &abandoned.run_id, abandoned.sequence, Ok(None))
            .await
            .unwrap();
        assert!(detail.starts_with("Audit transcript event"), "{detail}");
    }

    #[tokio::test]
    async fn exact_prefix_excludes_spanning_stream_with_archived_rowid_parity() {
        use cairn_core::internal::storage::history_pack::testing::{
            evict_all, publish_for_test, seed_fixture_execution,
        };
        use cairn_core::transcripts::history::{load_job_history_reporting, HistoryMode};
        let db = cairn_core::internal::storage::migrated_test_db("stream-prefix-parity").await;
        let fixture = seed_fixture_execution(&db, "other-job-history").await;
        assert_turn_view_does_not_restore_abandoned_suffix(&db, &fixture).await;
        db.execute_script(
            "INSERT INTO jobs(id,execution_id,project_id,status,current_session_id,created_at,updated_at)
             VALUES ('stream-job','exec-1','p','complete','stream-session',30,30);
             INSERT INTO sessions(id,job_id,status,created_at,updated_at)
             VALUES ('stream-session','stream-job','active',30,30);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at)
             VALUES ('stream-run','p','stream-job','stream-session','exited',30,30);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,created_at,updated_at)
             VALUES ('stream-turn','stream-session','stream-run','stream-job',1,'complete',30,30);"
        ).await.unwrap();
        // Physical insertion follows delivery, while the stream retains its
        // earlier reservation and creation time. No timestamps decide the cut.
        for (id, sequence, created_at, kind, body) in [
            (
                "safe-user",
                0,
                30,
                "user",
                serde_json::json!({"content":"SAFE_PREFIX"}),
            ),
            (
                "safe-call",
                1,
                30,
                "assistant",
                serde_json::json!({
                    "toolUses":[{"id":"pending","name":"read","input":{"paths":["file:safe"]}}]
                }),
            ),
            (
                "stream-target",
                3,
                32,
                "user",
                serde_json::json!({"content":"TARGET_CANARY"}),
            ),
            (
                "spanning",
                2,
                31,
                "assistant",
                serde_json::json!({
                    "content":"PRE_STEER_CANARY POST_STEER_CANARY",
                    "toolUses":[{"id":"abandoned","name":"run","input":{"commands":[{"command":"effect"}]}}]
                }),
            ),
            (
                "post-result",
                4,
                32,
                "tool_result",
                serde_json::json!({
                    "toolUseId":"pending","toolResult":"POST_RESULT_CANARY"
                }),
            ),
        ] {
            db.execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                 VALUES (?1,'stream-run','stream-session','stream-turn',?2,?3,?4,?5,?3)",
                params![id, sequence, created_at, kind, body.to_string()],
            ).await.unwrap();
        }
        let hot = load_job_history_reporting(&db, "stream-job", HistoryMode::Active)
            .await
            .unwrap();
        assert!(hot.source_rowids["spanning"] > hot.source_rowids["stream-target"]);
        let boundary = hot
            .conservative_context_boundary("stream-target", 0)
            .unwrap();
        assert_eq!(boundary, ("spanning".into(), 0));
        // A completed earlier call is not mistaken for a crossing aggregate.
        assert_eq!(
            hot.conservative_context_boundary("safe-user", 0).unwrap(),
            ("safe-user".into(), 0)
        );
        let seed = |history: &cairn_core::transcripts::history::LoadedJobHistory| {
            let (id, ordinal) = history
                .conservative_context_boundary("stream-target", 0)
                .unwrap();
            let transcript = transcript_prefix_before(
                &history.events,
                &history.reconstruction,
                EventItemBoundary {
                    event_id: &id,
                    item_ordinal: ordinal as usize,
                },
                "cairn:~/chat",
                &HashMap::new(),
            )
            .unwrap();
            let pending = transcript
                .turns
                .iter()
                .flat_map(|turn| &turn.entries)
                .find_map(|entry| match entry {
                    Entry::Tool(call) => Some(call),
                    _ => None,
                })
                .unwrap();
            assert_eq!(pending.id, "pending");
            assert!(pending.outcome.is_none());
            continuation::render_digest(
                &transcript,
                cairn_tool_renderers(),
                cairn_core::internal::clock::host(),
                &DigestOptions {
                    unabridged: true,
                    inline_diffs: true,
                    ..DigestOptions::default()
                },
            )
        };
        let hot_seed = seed(&hot);
        assert!(hot_seed.contains("SAFE_PREFIX"));
        for canary in [
            "PRE_STEER_CANARY",
            "POST_STEER_CANARY",
            "TARGET_CANARY",
            "POST_RESULT_CANARY",
            "effect",
        ] {
            assert!(!hot_seed.contains(canary), "{canary} entered the seed");
        }
        publish_for_test(&db, "exec-1").await;
        evict_all(&db).await;
        let archived = load_job_history_reporting(&db, "stream-job", HistoryMode::Active)
            .await
            .unwrap();
        assert_eq!(archived.source_rowids, hot.source_rowids);
        assert_eq!(
            archived
                .conservative_context_boundary("stream-target", 0)
                .unwrap(),
            boundary
        );
        assert_eq!(seed(&archived), hot_seed);
        // Fail visibly rather than assuming missing provenance means pre-cut.
        let mut missing = archived;
        missing.source_rowids.remove("safe-call");
        assert!(missing
            .conservative_context_boundary("stream-target", 0)
            .is_err());
        assert!(missing.conservative_context_boundary("absent", 0).is_err());
        assert!(missing
            .conservative_context_boundary("stream-target", -1)
            .is_err());
        missing.events.push(missing.events[0].clone());
        assert!(missing
            .conservative_context_boundary("stream-target", 0)
            .is_err());
    }

    fn prefix_from_stored(
        events: &[cairn_core::models::Event],
        boundary: EventItemBoundary<'_>,
        base_uri: &str,
        turns: &HashMap<String, i32>,
    ) -> Result<Transcript, String> {
        let status = events
            .iter()
            .map(|event| {
                (
                    event.id.clone(),
                    cairn_db::storage::events::Reconstruction::Stored,
                )
            })
            .collect();
        transcript_prefix_before(events, &status, boundary, base_uri, turns)
    }

    #[test]
    fn exact_prefix_requires_complete_typed_reconstruction() {
        use cairn_db::storage::events::Reconstruction;
        let events = vec![
            prefix_event(
                "prefix",
                "user",
                serde_json::json!({"content":"valid-looking stub"}),
            ),
            prefix_event("cut", "user", serde_json::json!({"content":"excluded"})),
        ];
        let boundary = EventItemBoundary {
            event_id: "cut",
            item_ordinal: 0,
        };
        assert!(
            transcript_prefix_before(&events, &HashMap::new(), boundary, "", &HashMap::new())
                .is_err()
        );
        for status in [
            Reconstruction::Unverified,
            Reconstruction::Degraded,
            Reconstruction::Undecodable,
            Reconstruction::Withheld,
        ] {
            let statuses = HashMap::from([("prefix".into(), status)]);
            assert!(
                transcript_prefix_before(&events, &statuses, boundary, "", &HashMap::new())
                    .is_err()
            );
        }
        for status in [
            Reconstruction::Stored,
            Reconstruction::Restored,
            Reconstruction::RestoredLegacy,
        ] {
            let statuses = HashMap::from([("prefix".into(), status)]);
            assert!(
                transcript_prefix_before(&events, &statuses, boundary, "", &HashMap::new()).is_ok()
            );
        }
    }

    fn prefix_event(id: &str, kind: &str, data: serde_json::Value) -> cairn_core::models::Event {
        serde_json::from_value(serde_json::json!({
            "id": id, "runId": "run-z", "sequence": 1, "timestamp": 7,
            "eventType": kind, "data": data.to_string(), "createdAt": 7,
            "turnId": "same-turn"
        }))
        .unwrap()
    }

    #[test]
    fn exact_prefix_cuts_before_pairing_and_preserves_same_turn_context() {
        let events = vec![
            prefix_event(
                "earlier-user",
                "user",
                serde_json::json!({"content":"earlier"}),
            ),
            prefix_event(
                "calls",
                "assistant",
                serde_json::json!({
                    "content":"preceding assistant text",
                    "toolUses":[
                        {"id":"done","name":"read","input":{"paths":["file:kept"]}},
                        {"id":"pending","name":"run","input":{"commands":[{"command":"work"}]}}
                    ]
                }),
            ),
            prefix_event(
                "done-result",
                "tool_result",
                serde_json::json!({
                    "toolUseId":"done","toolResult":"retained result"
                }),
            ),
            prefix_event(
                "edit-target",
                "user",
                serde_json::json!({"content":"excluded instruction"}),
            ),
            prefix_event(
                "late-result",
                "tool_result",
                serde_json::json!({
                    "toolUseId":"pending","toolResult":"excluded result"
                }),
            ),
        ];
        let transcript = prefix_from_stored(
            &events,
            EventItemBoundary {
                event_id: "edit-target",
                item_ordinal: 0,
            },
            "base",
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(transcript.turns.len(), 1);
        let entries = &transcript.turns[0].entries;
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0], Entry::User("earlier".into()));
        assert_eq!(
            entries[1],
            Entry::Assistant("preceding assistant text".into())
        );
        let Entry::Tool(done) = &entries[2] else {
            panic!("retained call")
        };
        assert_eq!(done.outcome.as_ref().unwrap().content, "retained result");
        let Entry::Tool(pending) = &entries[3] else {
            panic!("unresolved call")
        };
        assert_eq!(pending.id, "pending");
        assert!(pending.outcome.is_none());
        // The same full slice would pair the late result backward.
        let full = transcript_from_rows(
            &events.into_iter().map(EventRow::from).collect::<Vec<_>>(),
            "base",
            &HashMap::new(),
        );
        let Entry::Tool(paired) = &full.turns[0].entries[3] else {
            panic!("paired call")
        };
        assert_eq!(paired.outcome.as_ref().unwrap().content, "excluded result");
    }

    #[test]
    fn exact_prefix_uses_source_order_across_rotations_and_allows_empty_prefix() {
        let mut events = vec![
            prefix_event("z", "user", serde_json::json!({"content":"first"})),
            prefix_event("a", "user", serde_json::json!({"content":"second"})),
            prefix_event("cut", "user", serde_json::json!({"content":"excluded"})),
        ];
        events[1].run_id = "run-a".into();
        events[1].session_id = Some("new-session".into());
        events[1].turn_id = Some("reset-turn".into());
        // All timestamps and local sequences tie; neither establishes source order.
        let prefix = prefix_from_stored(
            &events,
            EventItemBoundary {
                event_id: "cut",
                item_ordinal: 0,
            },
            "",
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(prefix.turns[0].entries, vec![Entry::User("first".into())]);
        assert_eq!(prefix.turns[1].entries, vec![Entry::User("second".into())]);
        assert!(prefix_from_stored(
            &events,
            EventItemBoundary {
                event_id: "z",
                item_ordinal: 0
            },
            "",
            &HashMap::new(),
        )
        .unwrap()
        .turns
        .is_empty());
    }

    #[test]
    fn exact_prefix_retains_individual_items_without_joined_carrier_suffix() {
        let events = vec![
            prefix_event(
                "bundle",
                "attention:briefing",
                serde_json::json!({
                    "content": "contaminated joined carrier",
                    "raw": {
                        "attention_push_ids": ["generated", "first", "target", "later"],
                        "delivery_items": [
                            {"event_type":"system:message","content":"safe generated context"},
                            {"event_type":"user","content":"retained operator"},
                            {"event_type":"user","content":"excluded target"},
                            {"event_type":"user","content":"excluded later"}
                        ]
                    }
                }),
            ),
            prefix_event(
                "after",
                "assistant",
                serde_json::json!({"content":"excluded answer"}),
            ),
        ];
        let prefix = prefix_from_stored(
            &events,
            EventItemBoundary {
                event_id: "bundle",
                item_ordinal: 2,
            },
            "",
            &HashMap::new(),
        )
        .unwrap();
        let entries = &prefix.turns[0].entries;
        assert_eq!(entries.len(), 2);
        let Entry::Marker(marker) = &entries[0] else {
            panic!("generated context")
        };
        assert_eq!(marker.full.as_deref(), Some("safe generated context"));
        assert_eq!(entries[1], Entry::User("retained operator".into()));
        // Complete earlier bundles use the same item expansion.
        let complete = prefix_from_stored(
            &events,
            EventItemBoundary {
                event_id: "after",
                item_ordinal: 0,
            },
            "",
            &HashMap::new(),
        )
        .unwrap();
        assert_eq!(complete.turns[0].entries.len(), 4);
        for ordinal in [4, 5] {
            assert!(prefix_from_stored(
                &events,
                EventItemBoundary {
                    event_id: "bundle",
                    item_ordinal: ordinal
                },
                "",
                &HashMap::new(),
            )
            .is_err());
        }
        let mut ambiguous = events.clone();
        let mut payload: serde_json::Value = serde_json::from_str(&ambiguous[0].data).unwrap();
        payload["raw"]["attention_push_ids"] = serde_json::json!(["only-one"]);
        ambiguous[0].data = payload.to_string();
        assert!(prefix_from_stored(
            &ambiguous,
            EventItemBoundary {
                event_id: "bundle",
                item_ordinal: 2
            },
            "",
            &HashMap::new(),
        )
        .is_err());
    }

    #[test]
    fn exact_prefix_preserves_both_complete_legacy_attention_carriers() {
        for kind in ["attention:briefing", "attention:delivery"] {
            for structured in [false, true] {
                let mut payload = serde_json::json!({"content":"safe complete carrier"});
                if structured {
                    payload["raw"] = serde_json::json!({
                        "attention_push_ids":["prior"],
                        "delivery_items":[{"event_type":"user","content":"individual source"}]
                    });
                }
                let events = [
                    prefix_event("prior", kind, payload),
                    prefix_event("cut", "user", serde_json::json!({"content":"excluded"})),
                ];
                let prefix = prefix_from_stored(
                    &events,
                    EventItemBoundary {
                        event_id: "cut",
                        item_ordinal: 0,
                    },
                    "",
                    &HashMap::new(),
                )
                .unwrap();
                let entries = &prefix.turns[0].entries;
                assert_eq!(entries.len(), 1);
                if structured {
                    assert_eq!(entries[0], Entry::User("individual source".into()));
                } else {
                    let Entry::Marker(marker) = &entries[0] else {
                        panic!("complete carrier")
                    };
                    assert_eq!(marker.full.as_deref(), Some("safe complete carrier"));
                }
            }
        }
    }

    #[test]
    fn exact_prefix_rejects_missing_ambiguous_or_unavailable_sources() {
        let event = prefix_event("target", "user", serde_json::json!({"content":"message"}));
        let boundary = EventItemBoundary {
            event_id: "target",
            item_ordinal: 0,
        };
        assert!(prefix_from_stored(&[], boundary, "", &HashMap::new()).is_err());
        assert!(prefix_from_stored(
            &[event.clone(), event.clone()],
            boundary,
            "",
            &HashMap::new(),
        )
        .is_err());
        assert!(prefix_from_stored(
            std::slice::from_ref(&event),
            EventItemBoundary {
                item_ordinal: 1,
                ..boundary
            },
            "",
            &HashMap::new(),
        )
        .is_err());
        for payload in ["not json", r#"{"_archived":true}"#, "null"] {
            let mut unavailable = event.clone();
            unavailable.id = "unavailable".into();
            unavailable.data = payload.into();
            assert!(prefix_from_stored(
                &[unavailable, event.clone()],
                boundary,
                "",
                &HashMap::new(),
            )
            .is_err());
        }
    }

    fn digest_meta() -> DigestMeta<'static> {
        DigestMeta {
            label: "builder",
            project: "cairn",
            coordinate: DigestCoordinate::Issue {
                number: 1666,
                exec_seq: 1,
            },
            status: "complete",
        }
    }

    #[test]
    fn digest_renders_header_turns_and_read_rows() {
        let events = vec![
            digest_ev(
                0,
                "t1",
                "user",
                serde_json::json!({ "content": "do the thing" }),
            ),
            digest_ev(
                1,
                "t1",
                "assistant",
                serde_json::json!({
                    "content": "Working on it",
                    "toolUses": [{
                        "id": "r1", "name": "mcp__cairn__read",
                        "input": { "paths": ["file:src/lib.rs", "file:jobs.rs?grep=foo&-C=30"] }
                    }]
                }),
            ),
            digest_ev(
                2,
                "t1",
                "tool_result",
                serde_json::json!({
                    "toolUseId": "r1",
                    "toolResult": "=== file:src/lib.rs [lines 1–50 of 50] ===\nbody\n=== file:jobs.rs [2 matches] ===\nm1\nm2"
                }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        let out = format_transcript_digest(
            &events,
            "cairn://p/cairn/1666/1/builder/chat",
            &digest_meta(),
            &turns,
            false,
            None,
            None,
        );
        assert!(out.contains("· read src/lib.rs [50 lines]"));
        assert!(out.contains("· read jobs.rs ?grep=foo -C=30 [2 matches]"));
    }

    #[test]
    fn digest_write_rows_show_diffstat_and_commit() {
        let events = vec![
            digest_ev(
                0,
                "t1",
                "assistant",
                serde_json::json!({
                    "toolUses": [{
                        "id": "w1", "name": "mcp__cairn__write",
                        "input": { "changes": [
                            { "target": "file:src/app.rs", "mode": "patch", "payload": { "diff": "@@\n+added one\n+added two\n-removed" } },
                            { "target": "cairn:~/todos", "mode": "replace", "payload": {} }
                        ]}
                    }]
                }),
            ),
            digest_ev(
                1,
                "t1",
                "tool_result",
                serde_json::json!({
                    "toolUseId": "w1",
                    "toolResult": serde_json::json!({
                        "applied": [
                            { "index": 0, "target": "file:src/app.rs", "mode": "patch", "kind": "file", "summary": "~src/app.rs" },
                            { "index": 1, "target": "cairn:~/todos", "mode": "replace", "kind": "resource", "summary": "Replaced 3 todos for builder (0 completed)" }
                        ],
                        "commit": { "status": "committed", "sha": "6102407abcdef" }
                    }).to_string()
                }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        let out =
            format_transcript_digest(&events, "base", &digest_meta(), &turns, false, None, None);
        assert!(out.contains("· write todos — Replaced 3 todos for builder (0 completed)"));
    }

    #[test]
    fn digest_error_row_inlines_first_result_line() {
        let events = vec![
            digest_ev(
                0,
                "t1",
                "assistant",
                serde_json::json!({
                    "toolUses": [{ "id": "c1", "name": "mcp__cairn__run", "input": { "commands": [{ "command": "git rebase origin/main" }] } }]
                }),
            ),
            digest_ev(
                1,
                "t1",
                "tool_result",
                serde_json::json!({ "toolUseId": "c1", "isError": true, "toolResult": "Failed to spawn process: No such file or directory" }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        let out =
            format_transcript_digest(&events, "base", &digest_meta(), &turns, false, None, None);
        assert!(out.contains(
            "✗ run git rebase origin/main — Failed to spawn process: No such file or directory"
        ));
    }

    #[test]
    fn digest_never_attributes_a_synthesized_continuation_to_the_user() {
        // A resume Cairn synthesized for itself is stored as `user:continuation`
        // (CAIRN-3175). At every fidelity the digest must render it as a marker
        // and never under the **User:** label, or an agent reading the transcript
        // — its own, or another node's — sees an instruction nobody gave.
        let events = vec![
            digest_ev(
                0,
                "t1",
                "user:continuation",
                serde_json::json!({ "content": "Automatic resume: Cairn restarted this turn" }),
            ),
            digest_ev(
                1,
                "t1",
                "assistant",
                serde_json::json!({ "content": "picking the work back up" }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        for unabridged in [false, true] {
            let out = format_transcript_digest_with(
                &events,
                "cairn://p/cairn/1666/1/builder/chat",
                &digest_meta(),
                &turns,
                cairn_core::internal::clock::host(),
                &DigestOptions {
                    latest: false,
                    turn_offset: None,
                    turn_limit: None,
                    unabridged,
                    inline_diffs: false,
                    ..DigestOptions::default()
                },
            );
            assert!(
                out.contains(cairn_core::transcripts::CONTINUATION_MARKER_LINE),
                "continuation marker missing (unabridged={unabridged}): {out}"
            );
            assert!(
                !out.contains("Automatic resume: Cairn restarted this turn"),
                "Cairn's own wake text is not conversation (unabridged={unabridged}): {out}"
            );
        }
    }

    #[test]
    fn digest_collapses_the_launch_prompt_but_keeps_the_operator_message() {
        // The CAIRN-3408 specimen, in the shape the live DB holds it: turn 1 is
        // the child's launch prompt (the issue description the PARENT wrote when
        // it filed the child) and a later turn carries the one message an
        // operator actually typed. The default digest is what a watching parent
        // receives inlined in its catch-up ride-along, so the launch body must
        // collapse — quoting a parent's own words back at it, once per turn, is
        // the whole defect — while the operator's message survives untouched.
        let authored_by_the_parent =
            "# Catch-up ride-along echoes the recipient's own authored launch prompt";
        let typed_by_the_operator = "u dont need to cd prefix";
        let events = vec![
            digest_ev(
                0,
                "t1",
                cairn_core::transcripts::LAUNCH_EVENT_TYPE,
                serde_json::json!({ "content": authored_by_the_parent }),
            ),
            digest_ev(
                1,
                "t2",
                "user",
                serde_json::json!({ "content": typed_by_the_operator }),
            ),
        ];
        let turns =
            std::collections::HashMap::from([("t1".to_string(), 1i32), ("t2".to_string(), 2i32)]);

        let ride_along = format_transcript_digest_with(
            &events,
            "cairn://p/cairn/3405/1/builder/chat",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &DigestOptions {
                latest: false,
                turn_offset: Some(0),
                turn_limit: None,
                unabridged: false,
                inline_diffs: false,
                ..DigestOptions::default()
            },
        );
        assert!(
            !ride_along.contains(authored_by_the_parent),
            "the recipient's own launch prompt must not ride along: {ride_along}"
        );
        assert!(
            ride_along.contains(typed_by_the_operator),
            "the genuine operator message must survive: {ride_along}"
        );

        // `messages=full` is what a reseed or thread-compaction digest reads, and
        // a session rebuilt from one needs the task it was given. There the body
        // returns — under an honest speaker, never as **User:**.
        let reseed = format_transcript_digest_with(
            &events,
            "cairn://p/cairn/3405/1/builder/chat",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &DigestOptions {
                latest: false,
                turn_offset: None,
                turn_limit: None,
                unabridged: true,
                inline_diffs: false,
                ..DigestOptions::default()
            },
        );
        assert!(
            reseed.contains(&format!(
                "{}{authored_by_the_parent}",
                cairn_core::transcripts::LAUNCH_LABEL
            )),
            "a rebuilt session must keep its task statement: {reseed}"
        );
    }

    #[test]
    fn digest_collapses_seed_and_keeps_trigger_verbatim_in_both_modes() {
        // A `user:seed` event (carrying a large embedded prior digest) followed
        // by the trigger's own `user` event. In BOTH default and unabridged
        // modes the seed must collapse to exactly one marker line — its embedded
        // body never resurfacing — while the trigger user message renders
        // verbatim (CAIRN-2534).
        let embedded = "EMBEDDED_PRIOR_DIGEST_BODY_THAT_MUST_NOT_APPEAR";
        let seed_body = format!("Reseed header\n\n# builder — prior\n{embedded}");
        let events = vec![
            digest_ev(
                0,
                "t1",
                "user:seed",
                serde_json::json!({ "content": seed_body }),
            ),
            digest_ev(
                1,
                "t1",
                "user",
                serde_json::json!({ "content": "please continue the plan" }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        for unabridged in [false, true] {
            let out = format_transcript_digest_with(
                &events,
                "cairn://p/cairn/1666/1/builder/chat",
                &digest_meta(),
                &turns,
                cairn_core::internal::clock::host(),
                &DigestOptions {
                    latest: false,
                    turn_offset: None,
                    turn_limit: None,
                    unabridged,
                    inline_diffs: false,
                    ..DigestOptions::default()
                },
            );
            assert!(
                !out.contains(embedded),
                "embedded prior digest leaked (unabridged={unabridged}): {out}"
            );
            assert!(
                out.contains("**User:** please continue the plan"),
                "trigger not verbatim (unabridged={unabridged}): {out}"
            );
        }
    }

    #[test]
    fn digest_offset_and_limit_page_whole_turns() {
        let events = vec![
            digest_ev(0, "t1", "user", serde_json::json!({ "content": "first" })),
            digest_ev(1, "t2", "user", serde_json::json!({ "content": "second" })),
            digest_ev(2, "t3", "user", serde_json::json!({ "content": "third" })),
        ];
        let turns = std::collections::HashMap::from([
            ("t1".to_string(), 1i32),
            ("t2".to_string(), 2i32),
            ("t3".to_string(), 3i32),
        ]);

        let out = format_transcript_digest(
            &events,
            "base",
            &digest_meta(),
            &turns,
            false,
            Some(1),
            Some(1),
        );

        assert!(!out.contains("## Turn 1"));
        assert!(out.contains("## Turn 2"));
        assert!(!out.contains("## Turn 3"));
        assert!(out.contains("3 turns"));
    }

    fn digest_opts(latest: bool, unabridged: bool, inline_diffs: bool) -> DigestOptions {
        DigestOptions {
            latest,
            turn_offset: None,
            turn_limit: None,
            unabridged,
            inline_diffs,
            ..DigestOptions::default()
        }
    }

    #[test]
    fn digest_messages_full_renders_assistant_message_unabridged() {
        let big = (1..=400)
            .map(|i| format!("assistant reasoning step {i} preserved across the reseed"))
            .collect::<Vec<_>>()
            .join("\n");
        let events = vec![digest_ev(
            0,
            "t1",
            "assistant",
            serde_json::json!({ "content": big }),
        )];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);

        let full = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &digest_opts(false, true, false),
        );
        assert!(full.contains("assistant reasoning step 400 preserved across the reseed"));
    }

    #[test]
    fn digest_diffs_inlines_file_write_bodies() {
        let events = vec![
            digest_ev(
                0,
                "t1",
                "assistant",
                serde_json::json!({
                    "toolUses": [{
                        "id": "w1", "name": "mcp__cairn__write",
                        "input": { "changes": [
                            { "target": "file:a.rs", "mode": "patch", "payload": { "diff": "@@\n+alpha\n-beta" } },
                            { "target": "file:b.rs", "mode": "patch", "payload": { "old_string": "old one\nold two", "new_string": "new one" } },
                            { "target": "file:c.rs", "mode": "create", "payload": { "content": "l1\nl2\nl3" } },
                            { "target": "cairn:~/todos", "mode": "replace", "payload": {} }
                        ]}
                    }]
                }),
            ),
            digest_ev(
                1,
                "t1",
                "tool_result",
                serde_json::json!({
                    "toolUseId": "w1",
                    "toolResult": serde_json::json!({
                        "applied": [
                            { "index": 0, "target": "file:a.rs", "mode": "patch", "kind": "file", "summary": "~a.rs" },
                            { "index": 1, "target": "file:b.rs", "mode": "patch", "kind": "file", "summary": "~b.rs" },
                            { "index": 2, "target": "file:c.rs", "mode": "create", "kind": "file", "summary": "+c.rs" },
                            { "index": 3, "target": "cairn:~/todos", "mode": "replace", "kind": "resource", "summary": "Replaced 2 todos" }
                        ]
                    }).to_string()
                }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);

        // Default: diffstat only, no inlined bodies.
        let plain = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &digest_opts(false, false, false),
        );
        assert!(plain.contains("· write a.rs (+1 −1)"));
        assert!(!plain.contains("    +alpha"));

        // diffs=true: each file write renders its indented body; resource write
        // keeps summary-only rendering.
        let full = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &digest_opts(false, false, true),
        );
        assert!(full.contains("    +alpha"));
        assert!(full.contains("    - old one"));
        assert!(full.contains("    + l1"));
    }

    #[test]
    fn digest_diffs_caps_large_create_content() {
        let content = (1..=360)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let events = vec![
            digest_ev(
                0,
                "t1",
                "assistant",
                serde_json::json!({
                    "toolUses": [{
                        "id": "w1", "name": "mcp__cairn__write",
                        "input": { "changes": [
                            { "target": "file:big.rs", "mode": "create", "payload": { "content": content } }
                        ]}
                    }]
                }),
            ),
            digest_ev(
                1,
                "t1",
                "tool_result",
                serde_json::json!({
                    "toolUseId": "w1",
                    "toolResult": serde_json::json!({
                        "applied": [
                            { "index": 0, "target": "file:big.rs", "mode": "create", "kind": "file", "summary": "+big.rs" }
                        ]
                    }).to_string()
                }),
            ),
        ];
        let turns = std::collections::HashMap::from([("t1".to_string(), 1i32)]);
        let full = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &digest_opts(false, false, true),
        );
        assert!(full.contains("    + line 20"));
        assert!(!full.contains("    + line 21"));
    }

    #[test]
    fn digest_fidelity_params_compose_with_latest_and_paging() {
        let big1 = (1..=300)
            .map(|i| format!("turn one line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let big2 = (1..=300)
            .map(|i| format!("turn two line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let events = vec![
            digest_ev(0, "t1", "user", serde_json::json!({ "content": big1 })),
            digest_ev(1, "t2", "user", serde_json::json!({ "content": big2 })),
        ];
        let turns =
            std::collections::HashMap::from([("t1".to_string(), 1i32), ("t2".to_string(), 2i32)]);

        // latest reverses to [t2, t1]; the turn window (offset 0, limit 1) keeps
        // only the newest turn, and messages=full renders it unabridged.
        let opts = DigestOptions {
            latest: true,
            turn_offset: Some(0),
            turn_limit: Some(1),
            unabridged: true,
            inline_diffs: false,
            ..DigestOptions::default()
        };
        let out = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &opts,
        );
        assert!(out.contains("## Turn 2"));
        assert!(!out.contains("## Turn 1"));
        assert!(out.contains("turn two line 300"));
        assert!(!out.contains("turn one line"));
    }

    /// Three turns on 2026-12-01, -02 and -03 (UTC), each saying `needle`.
    fn dated_turns() -> (Vec<EventRow>, HashMap<String, i32>) {
        // 2026-12-02T00:00:00Z
        const DAY: i64 = 1_796_169_600;
        let events = [
            ("t1", DAY - 43_200),
            ("t2", DAY + 32_400),
            ("t3", DAY + 86_400 + 32_400),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (turn, at))| EventRow {
            created_at: at,
            ..digest_ev(
                index as i32,
                turn,
                "user",
                serde_json::json!({ "content": format!("needle in {turn}") }),
            )
        })
        .collect();
        let turns = HashMap::from([
            ("t1".to_string(), 1i32),
            ("t2".to_string(), 2i32),
            ("t3".to_string(), 3i32),
        ]);
        (events, turns)
    }

    fn time_bounds(since: Option<&str>, until: Option<&str>) -> DigestOptions {
        DigestOptions {
            since: since.map(|raw| {
                cairn_core::internal::clock::parse_time_bound(
                    &cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles"),
                    "since",
                    raw,
                    false,
                )
                .unwrap()
            }),
            until: until.map(|raw| {
                cairn_core::internal::clock::parse_time_bound(
                    &cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles"),
                    "until",
                    raw,
                    true,
                )
                .unwrap()
            }),
            ..DigestOptions::default()
        }
    }

    fn rendered_turns(opts: &DigestOptions) -> Vec<String> {
        let (events, turns) = dated_turns();
        let out = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            opts,
        );
        out.lines()
            .filter_map(|line| line.strip_prefix("## "))
            .map(|heading| heading.split(" · ").next().unwrap_or(heading).to_string())
            .collect()
    }

    #[test]
    fn since_and_until_select_turns_by_start_before_latest_and_paging() {
        assert_eq!(
            rendered_turns(&time_bounds(Some("2026-12-02"), None)),
            ["Turn 2", "Turn 3"]
        );
        assert_eq!(
            rendered_turns(&time_bounds(None, Some("2026-12-02"))),
            ["Turn 1", "Turn 2"]
        );
        assert_eq!(
            rendered_turns(&time_bounds(Some("2026-12-02"), Some("2026-12-02"))),
            ["Turn 2"]
        );
        // latest reverses the selected turns, and offset/limit page them.
        assert_eq!(
            rendered_turns(&DigestOptions {
                latest: true,
                ..time_bounds(Some("2026-12-02"), None)
            }),
            ["Turn 3", "Turn 2"]
        );
        assert_eq!(
            rendered_turns(&DigestOptions {
                latest: true,
                turn_offset: Some(1),
                turn_limit: Some(1),
                ..time_bounds(None, Some("2026-12-02"))
            }),
            ["Turn 1"]
        );

        let (events, turns) = dated_turns();
        let paged = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            &cairn_core::internal::clock::HostClock::fixed("America/Los_Angeles"),
            &DigestOptions {
                turn_offset: Some(5),
                ..time_bounds(Some("2026-12-01"), Some("2026-12-03"))
            },
        );
        assert!(!paged.contains("No turn started"), "{paged}");
        assert!(paged.contains("range holds 3 turns"), "{paged}");
        let empty = format_transcript_digest_with(
            &events,
            "base",
            &digest_meta(),
            &turns,
            cairn_core::internal::clock::host(),
            &time_bounds(Some("2026-12-05"), None),
        );
        assert!(
            empty.contains("No turn started within the since/until range")
                && !empty.contains("## Turn"),
            "{empty}"
        );
    }

    #[test]
    fn grep_searches_only_the_turns_since_and_until_select() {
        let (events, turns) = dated_turns();
        let payload: cairn_mcp::handlers::search::GrepPayload =
            serde_json::from_value(serde_json::json!({ "pattern": "needle" })).unwrap();
        let grep = |opts: &DigestOptions| {
            grep_transcript_content(
                &events,
                &turns,
                cairn_core::internal::clock::host(),
                opts,
                &payload,
                "base/raw",
            )
            .unwrap()
        };

        let all = grep(&DigestOptions::default());
        assert_eq!(all.match_count, Some(3));

        let since = grep(&time_bounds(Some("2026-12-02"), None));
        assert_eq!(since.match_count, Some(2), "{}", since.body);
        assert!(!since.body.contains("needle in t1"), "{}", since.body);

        let newest = grep(&DigestOptions {
            latest: true,
            turn_limit: Some(1),
            ..time_bounds(None, Some("2026-12-02"))
        });
        assert_eq!(newest.match_count, Some(1), "{}", newest.body);
        assert!(newest.body.contains("needle in t2"), "{}", newest.body);
    }
}
