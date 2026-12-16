//! `…/output` reads: the retained output of a terminal or of one process item
//! in a run batch, as the rolling execution-output store keeps it.
//!
//! One typed view serves both projections. The Markdown read's body is the
//! captured text and nothing else, so the universal `offset`/`limit`/`grep`
//! grammar pages and searches output alone; state, exit and capture health
//! ride above it as segment notes. `format=json` returns one flat object for
//! programs, and `tail=true` adds a bounded tail of text to it.
//!
//! Offsets are logical byte offsets into the stream the process wrote:
//! compaction drops leading bytes but never renumbers the bytes it keeps.

use cairn_common::query::QueryParam;
use cairn_common::read::{Affordance, BodyFormat};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::RenderedResource;
use cairn_uri::OutputOwner;
use serde::Serialize;

/// The most text a `tail=true` read carries, in bytes and in lines.
pub(crate) const TAIL_BYTES: usize = 64 * 1024;
pub(crate) const TAIL_LINES: usize = 400;

/// What one read asked for, once its query parameters are validated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputRequest {
    pub json: bool,
    pub tail: bool,
}

/// Where a capture stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutputState {
    /// Registered before execution; the process has written nothing yet.
    Pending,
    Live,
    Settled,
    /// The bytes are gone; metadata remains. `at_secs` is the recorded
    /// eviction, absent when the file went missing without one.
    Evicted {
        at_secs: Option<i64>,
    },
    /// The capture lives on a root that is not mounted or not verified now.
    VolumeUnavailable {
        root: String,
    },
}

impl OutputState {
    fn slug(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Live => "live",
            Self::Settled => "settled",
            Self::Evicted { .. } => "evicted",
            Self::VolumeUnavailable { .. } => "volumeUnavailable",
        }
    }

    /// Whether the store can hand back bytes in this state.
    fn readable(&self) -> bool {
        matches!(self, Self::Pending | Self::Live | Self::Settled)
    }
}

/// The store's answer for one owner, as this read projects it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutputView {
    pub state: OutputState,
    /// Opaque: distinguishes successive captures behind one terminal slug.
    pub generation: String,
    /// Logical bytes written so far, compacted bytes included.
    pub committed_offset: u64,
    /// Leading bytes compaction removed.
    pub dropped_bytes: u64,
    /// Logical offset of `bytes[0]`.
    pub start_offset: u64,
    pub bytes: Vec<u8>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
    /// Capture completeness as the store records it, apart from the process
    /// verdict: a stream that ended early is not a successful empty one.
    pub capture: String,
    pub capture_note: Option<String>,
}

impl OutputView {
    fn retained_bytes(&self) -> u64 {
        match self.state {
            OutputState::Evicted { .. } => 0,
            _ => self.committed_offset.saturating_sub(self.dropped_bytes),
        }
    }

    /// `capturing` and `complete` are the healthy values; anything else
    /// (`incomplete`, `unreported`) is worth a line of its own.
    fn capture_healthy(&self) -> bool {
        matches!(self.capture.as_str(), "capturing" | "complete")
    }
}

/// Validate the query: `format=json`, `tail` (JSON only), and the universal
/// grep and window keys (text only).
pub(crate) fn parse_request(
    params: &[QueryParam],
    view_keys: &[&str],
) -> Result<OutputRequest, String> {
    let mut request = OutputRequest {
        json: false,
        tail: false,
    };
    let mut view_key = None;
    for param in params {
        match param.key.as_str() {
            "format" => match param.value.as_str() {
                "json" => request.json = true,
                other => {
                    return Err(format!(
                    "Invalid value '{other}' for `format` (expected json; absent reads the text)."
                ))
                }
            },
            "tail" => match param.value.as_str() {
                "true" | "1" | "" => request.tail = true,
                "false" | "0" => {}
                other => {
                    return Err(format!(
                        "Invalid value '{other}' for `tail` (expected true or false)."
                    ))
                }
            },
            key if view_keys.contains(&key) => view_key = Some(key.to_string()),
            key => {
                return Err(format!(
                    "Unsupported query parameter `{key}` for execution output reads. Supported: \
                     `format`, `tail`, plus the universal `offset`/`limit`/`grep` grammar."
                ))
            }
        }
    }
    if request.tail && !request.json {
        return Err(
            "`tail` applies to format=json; to read the end of the text, use offset=-N.".into(),
        );
    }
    if let (true, Some(key)) = (request.json, view_key) {
        return Err(format!(
            "`{key}` pages or searches the text form; format=json returns one object (add tail=true for its text)."
        ));
    }
    Ok(request)
}

/// How many leading bytes are UTF-8 continuation bytes of a character that
/// began before the slice (at most three).
fn leading_continuations(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .take(3)
        .take_while(|byte| (**byte & 0xC0) == 0x80)
        .count()
}

/// How many trailing bytes begin a character the writer has not finished.
fn incomplete_trailing(bytes: &[u8]) -> usize {
    let scan = bytes.len().min(3);
    for back in 1..=scan {
        let byte = bytes[bytes.len() - back];
        if (byte & 0xC0) == 0x80 {
            continue;
        }
        let width = match byte {
            0xC0..=0xDF => 2,
            0xE0..=0xEF => 3,
            0xF0..=0xF7 => 4,
            _ => 1,
        };
        return if width > back { back } else { 0 };
    }
    0
}

/// Text decoded from `bytes` (which begin at logical `start`), with its
/// logical bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Decoded {
    pub text: String,
    pub start: u64,
    pub end: u64,
}

/// Decode on whole characters: skip the tail of a character cut at the front,
/// and on a live capture hold back a character the writer is mid-way through,
/// which a later read returns whole. Invalid bytes elsewhere decode to U+FFFD.
pub(crate) fn decode(bytes: &[u8], start: u64, live: bool) -> Decoded {
    let head = leading_continuations(bytes);
    let rest = &bytes[head..];
    let held = if live { incomplete_trailing(rest) } else { 0 };
    let kept = &rest[..rest.len() - held];
    Decoded {
        text: String::from_utf8_lossy(kept).into_owned(),
        start: start + head as u64,
        end: start + (head + kept.len()) as u64,
    }
}

/// The last `max_bytes`/`max_lines` of `bytes` (logical `start`), beginning at
/// a whole line whenever the window cut one. A window holding a single line
/// longer than the byte cap keeps that line's end. Returns the kept slice, its
/// logical start and whether anything was cut.
pub(crate) fn tail_window(
    bytes: &[u8],
    start: u64,
    max_bytes: usize,
    max_lines: usize,
) -> (&[u8], u64, bool) {
    let mut cut = bytes.len().saturating_sub(max_bytes);
    // The final newline closes the last line rather than opening another.
    let body_end = match bytes.last() {
        Some(b'\n') => bytes.len() - 1,
        _ => bytes.len(),
    };
    let mut seen = 0;
    for (index, byte) in bytes[..body_end].iter().enumerate().rev() {
        if index < cut {
            break;
        }
        if *byte == b'\n' {
            seen += 1;
            if seen == max_lines {
                cut = index + 1;
                break;
            }
        }
    }
    if cut > 0 && bytes[cut - 1] != b'\n' {
        if let Some(newline) = bytes[cut..body_end].iter().position(|byte| *byte == b'\n') {
            cut += newline + 1;
        }
    }
    (&bytes[cut..], start + cut as u64, cut > 0)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OutputJson<'a> {
    uri: &'a str,
    state: &'static str,
    generation: &'a str,
    committed_offset: u64,
    dropped_bytes: u64,
    retained_bytes: u64,
    exit_code: Option<i32>,
    exit_reason: Option<&'a str>,
    capture: &'a str,
    capture_note: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    evicted_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    root: Option<&'a str>,
    #[serde(flatten)]
    tail: Option<TailJson>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TailJson {
    text: String,
    start_offset: u64,
    end_offset: u64,
    truncated: bool,
}

fn rfc3339(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| secs.to_string())
}

/// The flat JSON object. Its tail fields appear only with `tail` and only in a
/// state that has bytes to show; an evicted or unmounted capture carries its
/// state and no text, never an empty text that reads as silence.
pub(crate) fn render_json(uri: &str, view: &OutputView, tail: bool) -> String {
    let tail = (tail && view.state.readable()).then(|| {
        let (window, start, truncated) =
            tail_window(&view.bytes, view.start_offset, TAIL_BYTES, TAIL_LINES);
        let decoded = decode(window, start, view.state == OutputState::Live);
        TailJson {
            text: decoded.text,
            start_offset: decoded.start,
            end_offset: decoded.end,
            truncated: truncated || decoded.start > 0,
        }
    });
    let body = OutputJson {
        uri,
        state: view.state.slug(),
        generation: &view.generation,
        committed_offset: view.committed_offset,
        dropped_bytes: view.dropped_bytes,
        retained_bytes: view.retained_bytes(),
        exit_code: view.exit_code,
        exit_reason: view.exit_reason.as_deref(),
        capture: &view.capture,
        capture_note: view.capture_note.as_deref(),
        evicted_at: match view.state {
            OutputState::Evicted { at_secs } => at_secs.map(rfc3339),
            _ => None,
        },
        root: match &view.state {
            OutputState::VolumeUnavailable { root } => Some(root),
            _ => None,
        },
        tail,
    };
    serde_json::to_string(&body)
        .unwrap_or_else(|error| serde_json::json!({ "error": error.to_string() }).to_string())
}

fn exit_phrase(view: &OutputView) -> String {
    match (view.exit_code, view.exit_reason.as_deref()) {
        (Some(code), Some(reason)) => format!("exit code {code} ({reason})"),
        (Some(code), None) => format!("exit code {code}"),
        (None, Some(reason)) => format!("ended: {reason}"),
        (None, None) => "no exit status recorded".to_string(),
    }
}

/// The lines a text read shows above its body, never inside it.
pub(crate) fn notes(view: &OutputView, shown_start: u64) -> Vec<String> {
    let committed = view.committed_offset;
    let mut notes = vec![match &view.state {
        OutputState::Pending => "Output: pending; the process has not written yet.".to_string(),
        OutputState::Live => format!("Output: live; {committed} bytes committed so far."),
        OutputState::Settled => format!("Output: settled, {}; {committed} bytes.", exit_phrase(view)),
        OutputState::Evicted { at_secs: Some(at) } => format!(
            "Output: evicted at {}, {}; its bytes were removed to keep execution output within its storage budget. The batch or terminal's own result is unchanged.",
            rfc3339(*at),
            exit_phrase(view)
        ),
        OutputState::Evicted { at_secs: None } => format!(
            "Output: evicted, {}; its bytes are no longer on disk. The batch or terminal's own result is unchanged.",
            exit_phrase(view)
        ),
        OutputState::VolumeUnavailable { root } => format!(
            "Output: unavailable; it is stored under {root}, which is not mounted or not verified. Reattach that volume to read it."
        ),
    }];
    if !view.capture_healthy() {
        notes.push(match view.capture_note.as_deref() {
            Some(note) => format!("Capture: {}: {note}", view.capture),
            None => format!("Capture: {}.", view.capture),
        });
    }
    if view.state.readable() && shown_start > 0 {
        notes.push(format!(
            "The first {shown_start} bytes were compacted away; the text begins at byte {shown_start}."
        ));
    }
    notes
}

/// Owner fields this read authorizes against.
fn owner_project(owner: &OutputOwner) -> &str {
    match owner {
        OutputOwner::ProjectTerminal { project, .. }
        | OutputOwner::NodeTerminal { project, .. }
        | OutputOwner::TaskTerminal { project, .. }
        | OutputOwner::NodeBatchItem { project, .. }
        | OutputOwner::TaskBatchItem { project, .. } => project,
    }
}

/// A run reads output only inside its own authenticated project, the same
/// boundary attachments hold; the desktop's own reads route by project key.
async fn authorize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owner: &OutputOwner,
) -> Result<(), String> {
    if request.run_id.is_none() {
        return Ok(());
    }
    let (run, _) =
        cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request).await?;
    if run.project_key.eq_ignore_ascii_case(owner_project(owner)) {
        Ok(())
    } else {
        Err("Execution output URI does not belong to the authenticated run's project.".into())
    }
}

async fn load(
    orch: &Orchestrator,
    owner: &OutputOwner,
    tail_bytes: Option<usize>,
) -> Result<Option<OutputView>, String> {
    let snapshot = cairn_core::execution_outputs::read_owner(orch, owner, tail_bytes)
        .await
        .map_err(|error| format!("Could not read execution output: {error}"))?;
    Ok(snapshot.map(view_of))
}

fn view_of(snapshot: cairn_core::execution_outputs::OutputSnapshot) -> OutputView {
    use cairn_core::execution_outputs::OutputState as Stored;
    OutputView {
        state: match snapshot.state {
            Stored::Pending => OutputState::Pending,
            Stored::Live => OutputState::Live,
            Stored::Settled => OutputState::Settled,
            Stored::Evicted { at } => OutputState::Evicted { at_secs: at },
            Stored::VolumeUnavailable { root } => OutputState::VolumeUnavailable { root },
        },
        generation: snapshot.generation,
        committed_offset: snapshot.committed_offset,
        dropped_bytes: snapshot.dropped_bytes,
        start_offset: snapshot.start_offset,
        bytes: snapshot.bytes,
        exit_code: snapshot.exit_code,
        exit_reason: snapshot.exit_reason,
        capture: snapshot.capture,
        capture_note: snapshot.capture_note,
    }
}

/// A text read's body and notes: the whole retained text, which the caller's
/// view window or grep then projects.
pub(crate) fn text_projection(view: &OutputView) -> (String, Vec<String>) {
    if !view.state.readable() {
        return (String::new(), notes(view, 0));
    }
    let decoded = decode(
        &view.bytes,
        view.start_offset,
        view.state == OutputState::Live,
    );
    let notes = notes(view, decoded.start);
    (decoded.text, notes)
}

/// The output read the resource dispatcher hands an `ExecutionOutput` to.
/// `grep` searches the body produced here and never the notes.
pub(crate) async fn produce(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owner: &OutputOwner,
    params: &[QueryParam],
    view_keys: &[&str],
    affordance: Option<Affordance>,
    window: impl FnOnce(String) -> Result<RenderedResource, String>,
) -> RenderedResource {
    let asked = match parse_request(params, view_keys) {
        Ok(asked) => asked,
        Err(error) => return RenderedResource::failed(error, affordance),
    };
    if let Err(error) = authorize(orch, request, owner).await {
        return RenderedResource::failed(error, affordance);
    }
    let uri = owner.uri();
    // One byte past the tail cap shows whether the window opens on a line.
    let tail_bytes = asked.json.then_some(TAIL_BYTES + 1);
    let view = match load(orch, owner, tail_bytes).await {
        Ok(Some(view)) => view,
        Ok(None) => {
            return RenderedResource::failed(
                format!(
                    "No execution output is registered at {uri}. A terminal registers its output when it starts and a batch item when its batch is admitted; read the terminal or batch itself for its state."
                ),
                affordance,
            )
        }
        Err(error) => return RenderedResource::failed(error, affordance),
    };
    if asked.json {
        return RenderedResource::line(
            BodyFormat::Text,
            render_json(&uri, &view, asked.tail),
            None,
            None,
            None,
        );
    }
    // A reader of the text wants the screen the bytes drew: escape sequences,
    // carriage-return redraws and backspaces applied. JSON tails stay raw.
    let (body, notes) = text_projection(&view);
    let body = cairn_mcp::handlers::resources::strip_ansi_sequences(&body);
    match window(body) {
        Ok(mut rendered) => {
            rendered.affordance = affordance;
            rendered.notes = notes;
            rendered
        }
        Err(error) => RenderedResource::failed(error, affordance),
    }
}

#[cfg(test)]
#[path = "execution_output_tests.rs"]
mod tests;
