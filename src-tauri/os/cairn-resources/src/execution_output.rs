// WHY: Offsets are logical byte offsets into the stream the process wrote: compaction drops leading
// bytes but never renumbers the bytes it keeps.

use cairn_common::query::QueryParam;
use cairn_common::read::{Affordance, BodyFormat};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_uri::OutputOwner;
use serde::{Deserialize, Serialize};

pub(crate) const TAIL_BYTES: usize = 64 * 1024;
pub(crate) const TAIL_LINES: usize = 400;
pub(crate) const RANGE_MAX_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputRequest {
    pub json: bool,
    pub tail: bool,
    pub range: Option<ByteRange>,
    pub series: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ByteRange {
    pub from: u64,
    pub max: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutputState {
    Pending,
    Live,
    Settled,
    Evicted { at_secs: Option<i64> },
    VolumeUnavailable { root: String },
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

    fn readable(&self) -> bool {
        matches!(self, Self::Pending | Self::Live | Self::Settled)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutputView {
    pub state: OutputState,
    pub generation: String,
    pub committed_offset: u64,
    pub dropped_bytes: u64,
    pub start_offset: u64,
    pub bytes: Vec<u8>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<String>,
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

    fn capture_healthy(&self) -> bool {
        matches!(self.capture.as_str(), "capturing" | "complete")
    }
}

pub(crate) fn parse_request(
    params: &[QueryParam],
    view_keys: &[&str],
) -> Result<OutputRequest, String> {
    let mut request = OutputRequest {
        json: false,
        tail: false,
        range: None,
        series: false,
    };
    let mut view_key = None;
    let mut from = None;
    let mut max = None;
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
            "series" => match param.value.as_str() {
                "true" | "1" | "" => request.series = true,
                "false" | "0" => {}
                other => {
                    return Err(format!(
                        "Invalid value '{other}' for `series` (expected true or false)."
                    ))
                }
            },
            "from" => match param.value.parse::<u64>() {
                Ok(value) => from = Some(value),
                Err(_) => {
                    return Err(format!(
                        "Invalid value '{}' for `from` (expected a logical byte offset, such as a previous read's endOffset).",
                        param.value
                    ))
                }
            },
            "max" => match param.value.parse::<usize>() {
                Ok(value) if (1..=RANGE_MAX_BYTES).contains(&value) => max = Some(value),
                _ => {
                    return Err(format!(
                        "Invalid value '{}' for `max` (expected 1 to {RANGE_MAX_BYTES} bytes).",
                        param.value
                    ))
                }
            },
            key if view_keys.contains(&key) => view_key = Some(key.to_string()),
            key => {
                return Err(format!(
                    "Unsupported query parameter `{key}` for execution output reads. Supported: \
                     `format`, `tail`, `from`, `max`, `series`, plus the universal `offset`/`limit`/`grep` grammar."
                ))
            }
        }
    }
    if request.tail && !request.json {
        return Err(
            "`tail` applies to format=json; to read the end of the text, use offset=-N.".into(),
        );
    }
    if request.series && !request.json {
        return Err(
            "`series` applies to format=json; a batch item's metric series is a JSON field.".into(),
        );
    }
    match (from, max) {
        (None, Some(_)) => return Err("`max` sizes a `from` range; add from=<byte offset>.".into()),
        (Some(_), _) if !request.json => {
            return Err("`from` applies to format=json; to page the text, use offset/limit.".into())
        }
        (Some(_), _) if request.tail => {
            return Err("`from` and `tail` each choose the text a read returns; use one.".into())
        }
        (Some(from), max) => {
            request.range = Some(ByteRange {
                from,
                max: max.unwrap_or(RANGE_MAX_BYTES),
            })
        }
        (None, None) => {}
    }
    if let (true, Some(key)) = (request.json, view_key) {
        return Err(format!(
            "`{key}` pages or searches the text form; format=json returns one object (add tail=true for its text)."
        ));
    }
    Ok(request)
}

fn leading_continuations(bytes: &[u8]) -> usize {
    bytes
        .iter()
        .take(3)
        .take_while(|byte| (**byte & 0xC0) == 0x80)
        .count()
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Decoded {
    pub text: String,
    pub start: u64,
    pub end: u64,
}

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

pub(crate) fn tail_window(
    bytes: &[u8],
    start: u64,
    max_bytes: usize,
    max_lines: usize,
) -> (&[u8], u64, bool) {
    let mut cut = bytes.len().saturating_sub(max_bytes);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonText {
    None,
    Tail,
    Range,
}

pub(crate) fn render_json(uri: &str, view: &OutputView, text: JsonText) -> String {
    let live = view.state == OutputState::Live;
    let tail = match text {
        _ if !view.state.readable() => None,
        JsonText::None => None,
        JsonText::Tail => {
            let (window, start, truncated) =
                tail_window(&view.bytes, view.start_offset, TAIL_BYTES, TAIL_LINES);
            let decoded = decode(window, start, live);
            Some(TailJson {
                text: decoded.text,
                start_offset: decoded.start,
                end_offset: decoded.end,
                truncated: truncated || decoded.start > 0,
            })
        }
        JsonText::Range => {
            let window_end = view.start_offset + view.bytes.len() as u64;
            let more = window_end < view.committed_offset;
            let decoded = decode(&view.bytes, view.start_offset, live || more);
            Some(TailJson {
                text: decoded.text,
                start_offset: decoded.start,
                end_offset: decoded.end,
                truncated: decoded.end < view.committed_offset,
            })
        }
    };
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

async fn batch_item(orch: &Orchestrator, owner: &OutputOwner) -> Option<(String, u32)> {
    use cairn_core_base::storage::RowExt;
    match owner {
        OutputOwner::NodeBatchItem {
            request_id, item, ..
        }
        | OutputOwner::TaskBatchItem {
            request_id, item, ..
        } => Some((request_id.clone(), *item)),
        OutputOwner::NodeCallItem { item, .. } | OutputOwner::TaskCallItem { item, .. } => orch
            .db
            .for_project(owner_project(owner))
            .await
            .query_opt(
                "SELECT request_id FROM execution_outputs WHERE owner_uri=?1 ORDER BY generation DESC LIMIT 1",
                (owner.uri(),),
                |row| row.opt_text(0),
            )
            .await
            .ok()
            .flatten()
            .flatten()
            .map(|request_id| (request_id, *item)),
        OutputOwner::ProjectTerminal { .. }
        | OutputOwner::NodeTerminal { .. }
        | OutputOwner::TaskTerminal { .. } => None,
    }
}

// WHY: a batch captured before runs were addressed by their call keeps the output address it was
// given, though its call now has a number.
async fn stored_elsewhere(orch: &Orchestrator, owner: &OutputOwner) -> Option<String> {
    let (project, number, exec_seq, node_id, task_name, call, item) = match owner {
        OutputOwner::NodeCallItem {
            project,
            number,
            exec_seq,
            node_id,
            call,
            item,
        } => (project, *number, *exec_seq, node_id, None, *call, *item),
        OutputOwner::TaskCallItem {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            call,
            item,
        } => (
            project,
            *number,
            *exec_seq,
            node_id,
            Some(task_name.as_str()),
            *call,
            *item,
        ),
        _ => return None,
    };
    let db = orch.db.for_project(project).await;
    let job_id =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
            &db, project, number, exec_seq, node_id, task_name,
        )
        .await
        .ok()?;
    let request_id = cairn_db::storage::tool_calls::batch_of_call(&db, &job_id, i64::from(call))
        .await
        .ok()??;
    let suffix = format!("/items/{item}/output");
    crate::request_lifecycle::stored_outputs(&db, &request_id)
        .await
        .ok()?
        .into_iter()
        .find(|uri| uri.ends_with(&suffix))
}

async fn live_item_progress(
    orch: &Orchestrator,
    owner: &OutputOwner,
) -> Option<cairn_common::batch_progress::ProgressView> {
    let (request_id, item) = batch_item(orch, owner).await?;
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    cairn_core::internal::runs::batches::progress::live(&request_id)?
        .into_iter()
        .find(|held| held.item == item && held.live)
        .map(|held| held.view(now_ms))
}

type ItemSeries = cairn_core::internal::runs::batches::progress::SeriesView;

async fn item_chart_snapshot(
    orch: &Orchestrator,
    request_id: &str,
    item: u32,
) -> (Option<ItemSeries>, Option<Vec<String>>) {
    use cairn_core_base::storage::RowExt;
    let (progress, pins) = orch
        .db
        .local
        .query_opt(
            "SELECT progress_json, pinned_metrics_json FROM run_batch_requests WHERE request_id=?1",
            (request_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .ok()
        .flatten()
        .unwrap_or_default();
    let pins = pins
        .and_then(|json| {
            serde_json::from_str::<std::collections::BTreeMap<u32, Vec<String>>>(&json).ok()
        })
        .and_then(|mut items| items.remove(&item));
    let series = cairn_core::internal::runs::batches::progress::item_series(
        request_id,
        item,
        progress.as_deref(),
    );
    (series, pins)
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "camelCase", deny_unknown_fields)]
enum PinEdit {
    Toggle { key: String },
    Replace { slot: usize, key: String },
}

pub async fn patch_pins_as_operator(
    orch: &Orchestrator,
    uri: &str,
    payload: serde_json::Value,
) -> Result<serde_json::Value, String> {
    use cairn_common::contract::ChangeItem;
    use cairn_core::internal::callback::types::ChangeMode;
    let Some(cairn_uri::CairnResource::ExecutionOutput { .. }) = cairn_uri::parse_uri(uri)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
    else {
        return Err("Expected an execution output URI".into());
    };
    let change = ChangeItem {
        target: uri.to_owned(),
        mode: ChangeMode::Patch,
        payload: Some(payload),
    };
    let result = crate::mutations::dispatch_resource_change(
        orch,
        &McpCallbackRequest::default(),
        0,
        &change,
        false,
    )
    .await
    .map_err(|failure| failure.error)?;
    result
        .data
        .ok_or_else(|| "Missing chart pin readback".into())
}

pub(crate) async fn patch_pins(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owner: &OutputOwner,
    payload: serde_json::Value,
    dry_run: bool,
) -> Result<serde_json::Value, String> {
    use cairn_common::batch_progress::validate_pinned_metrics;
    use cairn_core_base::storage::RowExt;
    use std::collections::BTreeMap;

    authorize(orch, request, owner).await?;
    let (request_id, item) = batch_item(orch, owner)
        .await
        .ok_or("Only batch items with registered output have chart pins")?;
    let request_id = request_id.as_str();
    if cairn_core_base::execution_outputs::read_owner(orch.output_access(), owner, Some(0))
        .await
        .map_err(|error| error.to_string())?
        .is_none()
    {
        return Err("No execution output is registered for this item".into());
    }
    let edit: PinEdit = serde_json::from_value(payload).map_err(|error| error.to_string())?;
    let (key, slot) = match edit {
        PinEdit::Toggle { key } => (key, None),
        PinEdit::Replace { slot, key } => (key, Some(slot)),
    };
    let key = validate_pinned_metrics(&[key])?.remove(0);
    let db = &orch.db.local;
    for _ in 0..8 {
        let (progress, before) = db
            .query_opt(
                "SELECT progress_json, pinned_metrics_json FROM run_batch_requests WHERE request_id=?1",
                (request_id.to_owned(),),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or("The batch receipt is no longer available")?;
        let series = cairn_core::internal::runs::batches::progress::item_series(
            request_id,
            item,
            progress.as_deref(),
        );
        let mut items: BTreeMap<u32, Vec<String>> = before
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|error| error.to_string())?
            .unwrap_or_default();
        let mut pins = items.remove(&item).unwrap_or_else(|| {
            series
                .iter()
                .flat_map(|series| series.metrics.keys())
                .take(2)
                .cloned()
                .collect()
        });
        let reported = series
            .as_ref()
            .is_some_and(|series| series.metrics.contains_key(&key));
        let existing = pins.iter().position(|pin| pin == &key);
        if let Some(slot) = slot {
            if !reported || existing.is_some() {
                return Err("Choose a reported metric that is not already pinned".into());
            }
            *pins
                .get_mut(slot)
                .ok_or("The chart pin slot no longer exists")? = key.clone();
        } else if let Some(index) = existing {
            pins.remove(index);
        } else {
            if !reported {
                return Err("Only reported metrics can be pinned from Output".into());
            }
            pins.push(key.clone());
            validate_pinned_metrics(&pins)?;
        }
        let uri = owner.uri();
        if dry_run {
            return Ok(serde_json::json!({ "uri": uri, "series": series, "pinnedMetrics": pins }));
        }
        items.insert(item, pins);
        let after = serde_json::to_string(&items).map_err(|error| error.to_string())?;
        let changed = db
            .execute(
                "UPDATE run_batch_requests SET pinned_metrics_json=?1 \
                 WHERE request_id=?2 AND pinned_metrics_json IS ?3",
                (after, request_id.to_owned(), before),
            )
            .await
            .map_err(|error| error.to_string())?;
        if changed != 0 {
            let _ = orch.services.emitter.emit(
                "execution-output-pins-changed",
                serde_json::json!({ "uri": uri }),
            );
            let (series, pins) = item_chart_snapshot(orch, request_id, item).await;
            return Ok(serde_json::json!({ "uri": uri, "series": series, "pinnedMetrics": pins }));
        }
    }
    Err("Chart pins changed concurrently; try again".into())
}

pub(crate) fn with_field(body: String, key: &str, value: Option<impl Serialize>) -> String {
    let Some(value) = value else {
        return body;
    };
    match serde_json::from_str::<serde_json::Value>(&body) {
        Ok(serde_json::Value::Object(mut object)) => {
            object.insert(key.into(), serde_json::to_value(value).unwrap_or_default());
            serde_json::Value::Object(object).to_string()
        }
        _ => body,
    }
}

fn exit_phrase(view: &OutputView) -> String {
    match (view.exit_code, view.exit_reason.as_deref()) {
        (Some(code), Some(reason)) => format!("exit code {code} ({reason})"),
        (Some(code), None) => format!("exit code {code}"),
        (None, Some(reason)) => format!("ended: {reason}"),
        (None, None) => "no exit status recorded".to_string(),
    }
}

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

fn owner_project(owner: &OutputOwner) -> &str {
    match owner {
        OutputOwner::ProjectTerminal { project, .. }
        | OutputOwner::NodeTerminal { project, .. }
        | OutputOwner::TaskTerminal { project, .. }
        | OutputOwner::NodeBatchItem { project, .. }
        | OutputOwner::TaskBatchItem { project, .. }
        | OutputOwner::NodeCallItem { project, .. }
        | OutputOwner::TaskCallItem { project, .. } => project,
    }
}

// WHY: A run reads output only inside its own authenticated project, the same boundary attachments
// hold; the desktop's own reads route by project key.
async fn authorize(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    owner: &OutputOwner,
) -> Result<(), String> {
    if request.run_id.is_none() {
        return Ok(());
    }
    let (run, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    if run.project_key.eq_ignore_ascii_case(owner_project(owner)) {
        Ok(())
    } else {
        Err("Execution output URI does not belong to the authenticated run's project.".into())
    }
}

async fn load(
    orch: &Orchestrator,
    owner: &OutputOwner,
    asked: OutputRequest,
) -> Result<Option<OutputView>, String> {
    use cairn_core_base::execution_outputs::{read_owner, read_owner_range};
    let snapshot = match asked.range {
        Some(range) => read_owner_range(orch.output_access(), owner, range.from, range.max).await,
        None => {
            read_owner(
                orch.output_access(),
                owner,
                asked
                    .json
                    .then_some(if asked.tail { TAIL_BYTES + 1 } else { 0 }),
            )
            .await
        }
    }
    .map_err(|error| format!("Could not read execution output: {error}"))?;
    Ok(snapshot.map(view_of))
}

fn view_of(snapshot: cairn_core_base::execution_outputs::OutputSnapshot) -> OutputView {
    use cairn_core_base::execution_outputs::OutputState as Stored;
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
    let view = match load(orch, owner, asked).await {
        Ok(Some(view)) => view,
        Ok(None) => {
            if let Some(stored) = stored_elsewhere(orch, owner).await {
                return RenderedResource::failed(
                    format!("This run's output was captured under its earlier address. Read it at `{stored}`."),
                    affordance,
                );
            }
            return RenderedResource::failed(
                format!(
                    "No execution output is registered at {uri}. A terminal registers its output when it starts and a batch item when its batch is admitted; read the terminal or batch itself for its state."
                ),
                affordance,
            );
        }
        Err(error) => return RenderedResource::failed(error, affordance),
    };
    if asked.json {
        let body = render_json(
            &uri,
            &view,
            match (asked.range, asked.tail) {
                (Some(_), _) => JsonText::Range,
                (None, true) => JsonText::Tail,
                (None, false) => JsonText::None,
            },
        );
        let progress = match view.state {
            OutputState::Pending | OutputState::Live => live_item_progress(orch, owner).await,
            _ => None,
        };
        let mut body = with_field(body, "progress", progress);
        if asked.series {
            if let Some((request_id, item)) = batch_item(orch, owner).await {
                let (series, pins) = item_chart_snapshot(orch, &request_id, item).await;
                body = with_field(body, "series", series);
                body = with_field(body, "pinnedMetrics", Some(pins));
            } else {
                body = with_field(body, "series", None::<ItemSeries>);
            }
        }
        return RenderedResource::line(BodyFormat::Text, body, None, None, None);
    }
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
