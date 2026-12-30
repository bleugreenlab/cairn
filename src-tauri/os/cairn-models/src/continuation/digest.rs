use std::collections::HashMap;
use std::fmt;

use cairn_platform::clock::HostClock;
use serde_json::Value;

use super::transcript::{Entry, ToolCall, Transcript, Turn};

const TOOL_SUMMARY_PREVIEW: usize = 80;

// WHY: a first user turn often replays the whole plan, and assistant prose is the narrative once tool noise is gone, so both truncate late.
const USER_CONTENT_THRESHOLD: usize = 3000;
const USER_CONTENT_PREVIEW: usize = 1200;
const DIGEST_ASSISTANT_THRESHOLD: usize = 6000;
const DIGEST_ASSISTANT_PREVIEW: usize = 2000;
pub const ERROR_LINE_PREVIEW: usize = 200;
pub const ROW_LABEL_PREVIEW: usize = 120;

#[derive(Debug, Clone, Default)]
pub struct DigestOptions {
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub latest: bool,
    pub turn_offset: Option<i64>,
    pub turn_limit: Option<usize>,
    pub unabridged: bool,
    pub inline_diffs: bool,
}

impl DigestOptions {
    pub fn is_time_bounded(&self) -> bool {
        self.since.is_some() || self.until.is_some()
    }

    fn admits(&self, started_at: Option<i64>) -> bool {
        if !self.is_time_bounded() {
            return true;
        }
        started_at.is_some_and(|at| {
            self.since.is_none_or(|since| at >= since) && self.until.is_none_or(|until| at <= until)
        })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RowContext {
    pub inline_diffs: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct DigestRow {
    pub error: bool,
    pub text: String,
    pub metric: Option<String>,
    pub detail: Option<String>,
    pub trailer: Option<String>,
    pub body: Option<String>,
}

impl DigestRow {
    pub fn render(&self) -> String {
        let bullet = if self.error { "✗" } else { "·" };
        let mut line = format!("{} {}", bullet, self.text.trim_end());
        if let Some(metric) = self.metric.as_deref().filter(|m| !m.is_empty()) {
            line.push(' ');
            line.push_str(metric);
        }
        if let Some(detail) = self.detail.as_deref().filter(|d| !d.is_empty()) {
            line.push_str(" — ");
            line.push_str(detail);
        }
        if let Some(trailer) = self.trailer.as_deref().filter(|t| !t.is_empty()) {
            line.push(' ');
            line.push_str(trailer);
        }
        if let Some(body) = self.body.as_deref().filter(|b| !b.is_empty()) {
            for body_line in body.lines() {
                line.push('\n');
                line.push_str("    ");
                line.push_str(body_line);
            }
        }
        line
    }
}

type RenderRows = dyn Fn(&ToolCall, &RowContext) -> Vec<DigestRow> + Send + Sync;

#[derive(Default)]
pub struct ToolRenderers {
    renderers: HashMap<String, Box<RenderRows>>,
}

impl fmt::Debug for ToolRenderers {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<&str> = self.renderers.keys().map(String::as_str).collect();
        names.sort_unstable();
        formatter
            .debug_struct("ToolRenderers")
            .field("registered", &names)
            .finish()
    }
}

impl ToolRenderers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        name: &str,
        render: impl Fn(&ToolCall, &RowContext) -> Vec<DigestRow> + Send + Sync + 'static,
    ) -> &mut Self {
        self.renderers.insert(registry_key(name), Box::new(render));
        self
    }

    pub fn rows(&self, call: &ToolCall, ctx: &RowContext) -> Vec<DigestRow> {
        let mut rows = match self.renderers.get(&registry_key(&call.name)) {
            Some(render) => render(call, ctx),
            None => generic_rows(call),
        };
        if call.outcome.is_none() {
            for row in &mut rows {
                if !row.error && row.metric.is_none() {
                    row.metric = Some("[pending]".to_string());
                }
            }
        }
        rows
    }
}

fn registry_key(name: &str) -> String {
    cleaned_tool_name(name).to_ascii_lowercase()
}

pub fn generic_rows(call: &ToolCall) -> Vec<DigestRow> {
    let verb = cleaned_tool_name(&call.name);
    let outcome = call.outcome.as_ref();
    let is_error = outcome.is_some_and(|o| o.is_error);
    let summary = summarize_tool_input(&call.name, &call.input).unwrap_or_default();
    let text = if summary.is_empty() {
        verb.to_string()
    } else {
        format!("{} {}", verb, summary)
    };
    let metric = outcome
        .filter(|o| !o.is_error)
        .and_then(|o| figure_for_tool_io(Some(&call.name), &o.content));
    vec![DigestRow {
        error: is_error,
        text,
        metric,
        detail: outcome
            .filter(|o| o.is_error)
            .map(|o| first_result_line(&o.content)),
        trailer: None,
        body: None,
    }]
}

pub fn render_digest(
    transcript: &Transcript,
    tools: &ToolRenderers,
    clock: &HostClock,
    opts: &DigestOptions,
) -> String {
    let mut out = String::new();
    let mut previous_local_date = first_local_date(transcript, clock);
    let numbered = host_numbers_turns(transcript);
    for index in turn_window(&transcript.turns, opts).indices {
        let turn = &transcript.turns[index];
        out.push_str(&turn_heading(
            turn,
            index,
            numbered,
            clock,
            &mut previous_local_date,
        ));
        render_turn(&mut out, turn, tools, opts);
    }
    out
}

pub struct TurnWindow {
    pub indices: Vec<usize>,
    pub selected: usize,
}

pub fn turn_window(turns: &[Turn], opts: &DigestOptions) -> TurnWindow {
    let mut order: Vec<usize> = (0..turns.len())
        .filter(|&index| opts.admits(turns[index].started_at))
        .collect();
    if opts.latest {
        order.reverse();
    }
    let len = order.len();
    let start = match opts.turn_offset.unwrap_or(0) {
        raw if raw < 0 => len.saturating_sub(raw.unsigned_abs() as usize),
        raw => (raw as usize).min(len),
    };
    let end = opts
        .turn_limit
        .map(|limit| (start + limit).min(len))
        .unwrap_or(len);
    TurnWindow {
        indices: order[start..end].to_vec(),
        selected: len,
    }
}

fn first_local_date(transcript: &Transcript, clock: &HostClock) -> Option<chrono::NaiveDate> {
    transcript
        .turns
        .first()
        .and_then(|turn| turn.started_at)
        .and_then(|at| clock.local_date(at))
}

fn host_numbers_turns(transcript: &Transcript) -> bool {
    transcript.turns.iter().any(|turn| turn.number.is_some())
}

fn turn_heading(
    turn: &Turn,
    index: usize,
    numbered: bool,
    clock: &HostClock,
    previous_local_date: &mut Option<chrono::NaiveDate>,
) -> String {
    let label = match turn.number {
        Some(number) => format!("Turn {number}"),
        None if numbered => "Outside a turn".to_string(),
        None => format!("Turn {}", index + 1),
    };
    match turn.started_at {
        Some(at) => {
            let time = clock
                .turn_stamp(at, *previous_local_date)
                .map(|(stamp, date)| {
                    *previous_local_date = Some(date);
                    stamp
                })
                .unwrap_or_default();
            format!("\n## {} · {}\n", label, time)
        }
        None => format!("\n## {}\n", label),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FieldMatches {
    pub rendered: String,
    pub matches: usize,
    pub shown: usize,
    pub unit_ends: Vec<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DigestMatches {
    pub body: String,
    pub matches: usize,
    pub shown: usize,
    pub unit_ends: Vec<usize>,
}

pub fn render_digest_matches<E>(
    transcript: &Transcript,
    tools: &ToolRenderers,
    clock: &HostClock,
    opts: &DigestOptions,
    head_offset: usize,
    head_limit: Option<usize>,
    mut search: impl FnMut(&str, usize, Option<usize>) -> Result<FieldMatches, E>,
) -> Result<DigestMatches, E> {
    let mut result = DigestMatches::default();
    let mut previous_local_date = first_local_date(transcript, clock);
    let numbered = host_numbers_turns(transcript);
    for index in turn_window(&transcript.turns, opts).indices {
        let turn = &transcript.turns[index];
        let mut section = String::new();
        let mut section_ends: Vec<usize> = Vec::new();
        let mut seen_user = false;
        for entry in &turn.entries {
            let injection = match entry {
                Entry::User(content) if !content.is_empty() => {
                    let injection = seen_user || content.contains("<system-reminder>");
                    seen_user |= !injection;
                    injection
                }
                _ => false,
            };
            let mut blocks = String::new();
            let mut block_ends: Vec<usize> = Vec::new();
            for (label, text) in searchable_fields(entry) {
                if text.is_empty() {
                    continue;
                }
                let skip = head_offset.saturating_sub(result.matches);
                let remaining = head_limit.map(|limit| limit.saturating_sub(result.shown));
                let found = search(&text, skip, remaining)?;
                result.matches += found.matches;
                result.shown += found.shown;
                if found.shown == 0 {
                    continue;
                }
                blocks.push_str(&format!("  {label}:\n"));
                let before = blocks.matches('\n').count();
                block_ends.extend(found.unit_ends.iter().map(|end| before + end));
                for line in found.rendered.lines() {
                    blocks.push_str("    ");
                    blocks.push_str(line);
                    blocks.push('\n');
                }
            }
            if blocks.is_empty() {
                continue;
            }
            section.push_str(&entry_summary(entry, injection, tools));
            let before = section.matches('\n').count();
            section_ends.extend(block_ends.iter().map(|end| before + end));
            section.push_str(&blocks);
        }
        if !section.is_empty() {
            result.body.push_str(&turn_heading(
                turn,
                index,
                numbered,
                clock,
                &mut previous_local_date,
            ));
            let before = result.body.matches('\n').count();
            result
                .unit_ends
                .extend(section_ends.iter().map(|end| before + end));
            result.body.push_str(&section);
        }
    }
    Ok(result)
}

fn searchable_fields(entry: &Entry) -> Vec<(&'static str, String)> {
    match entry {
        Entry::User(content) | Entry::Assistant(content) => vec![("message", content.clone())],
        Entry::Tool(call) => {
            let mut fields = vec![("input", searchable_tool_input(&call.input))];
            if let Some(outcome) = &call.outcome {
                fields.push(("result", outcome.content.clone()));
            }
            fields
        }
        Entry::Error(message) => vec![("error", message.clone())],
        Entry::Marker(marker) => marker
            .full
            .as_ref()
            .or(marker.verbatim.as_ref())
            .or(marker.skim.as_ref())
            .map(|text| vec![("text", text.clone())])
            .unwrap_or_default(),
        Entry::Thinking(_) => Vec::new(),
    }
}

fn entry_summary(entry: &Entry, injection: bool, tools: &ToolRenderers) -> String {
    let preview = |text: &str| single_line_preview(text, ROW_LABEL_PREVIEW);
    let mut out = match entry {
        Entry::User(content) if injection => format!("⚠ {}", preview(content)),
        Entry::User(content) => format!("**User:** {}", preview(content)),
        Entry::Assistant(content) => format!("**Assistant:** {}", preview(content)),
        Entry::Tool(call) => tools
            .rows(call, &RowContext::default())
            .iter()
            .map(DigestRow::render)
            .collect::<Vec<_>>()
            .join("\n"),
        Entry::Error(message) => DigestRow {
            error: true,
            text: "error".to_string(),
            detail: Some(single_line_preview(message, ERROR_LINE_PREVIEW)),
            ..DigestRow::default()
        }
        .render(),
        Entry::Marker(marker) => marker
            .skim
            .clone()
            .or_else(|| {
                marker
                    .full
                    .as_deref()
                    .or(marker.verbatim.as_deref())
                    .and_then(first_nonempty_line)
                    .map(|line| preview(&line))
            })
            .unwrap_or_default(),
        Entry::Thinking(_) => String::new(),
    };
    out.push('\n');
    out
}

pub fn searchable_tool_input(input: &Value) -> String {
    fn leaf(out: &mut String, path: &str, text: &str) {
        if !path.is_empty() {
            out.push_str(path);
            out.push_str(": ");
        }
        out.push_str(text);
        out.push('\n');
    }
    fn flatten(out: &mut String, path: &str, value: &Value) {
        match value {
            Value::Object(map) if !map.is_empty() => {
                for (key, child) in map {
                    let child_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    flatten(out, &child_path, child);
                }
            }
            Value::Array(items) if !items.is_empty() => {
                for (index, child) in items.iter().enumerate() {
                    flatten(out, &format!("{path}[{index}]"), child);
                }
            }
            Value::String(text) => leaf(out, path, text),
            other => leaf(out, path, &other.to_string()),
        }
    }
    match input {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        structured => {
            let mut out = String::new();
            flatten(&mut out, "", structured);
            out
        }
    }
}

fn render_turn(out: &mut String, turn: &Turn, tools: &ToolRenderers, opts: &DigestOptions) {
    let link = turn.link.as_deref();
    let ctx = RowContext {
        inline_diffs: opts.inline_diffs,
    };
    let mut seen_user = false;
    for entry in &turn.entries {
        match entry {
            Entry::User(content) if content.is_empty() => {}
            Entry::User(content) => {
                if seen_user || content.contains("<system-reminder>") {
                    out.push_str(&format!(
                        "⚠ {}\n",
                        single_line_preview(content, ERROR_LINE_PREVIEW)
                    ));
                } else {
                    seen_user = true;
                    if opts.unabridged {
                        push_verbatim(out, "**User:** ", content);
                    } else {
                        push_truncated(
                            out,
                            "**User:** ",
                            content,
                            USER_CONTENT_THRESHOLD,
                            USER_CONTENT_PREVIEW,
                            link,
                        );
                    }
                }
            }
            Entry::Assistant(content) if content.is_empty() => {}
            Entry::Assistant(content) => {
                if opts.unabridged {
                    push_verbatim(out, "**Assistant:** ", content);
                } else {
                    push_truncated(
                        out,
                        "**Assistant:** ",
                        content,
                        DIGEST_ASSISTANT_THRESHOLD,
                        DIGEST_ASSISTANT_PREVIEW,
                        link,
                    );
                }
            }
            Entry::Thinking(_) => {}
            Entry::Tool(call) => {
                for row in tools.rows(call, &ctx) {
                    out.push_str(&row.render());
                    out.push('\n');
                }
            }
            Entry::Error(message) => {
                let row = DigestRow {
                    error: true,
                    text: "error".to_string(),
                    detail: Some(single_line_preview(message, ERROR_LINE_PREVIEW)),
                    ..DigestRow::default()
                };
                out.push_str(&row.render());
                out.push('\n');
            }
            Entry::Marker(marker) => {
                let line = if opts.unabridged {
                    marker.full.as_ref().or(marker.skim.as_ref())
                } else {
                    marker.skim.as_ref()
                };
                if let Some(line) = line {
                    out.push_str(line);
                    out.push('\n');
                }
            }
        }
    }
}

pub fn render_verbatim(transcript: &Transcript) -> String {
    let mut out = String::new();
    for entry in transcript.turns.iter().flat_map(|turn| &turn.entries) {
        match entry {
            Entry::User(text) if !text.is_empty() => {
                out.push_str("**User:** ");
                out.push_str(text);
                out.push_str("\n\n");
            }
            Entry::Assistant(text) if !text.is_empty() => {
                out.push_str("**Assistant:** ");
                out.push_str(text);
                out.push_str("\n\n");
            }
            Entry::Tool(call) => {
                out.push_str(&format!("**Tool Call ({}):**\n", call.name));
                match &call.input {
                    Value::String(input) => out.push_str(input),
                    Value::Null => {}
                    input => out.push_str(&serde_json::to_string_pretty(input).unwrap_or_default()),
                }
                out.push_str("\n\n");
                if let Some(outcome) = &call.outcome {
                    out.push_str(&format!("**Tool Result ({}):**\n", call.name));
                    out.push_str(&outcome.content);
                    out.push_str("\n\n");
                }
            }
            Entry::Marker(marker) => {
                if let Some(verbatim) = &marker.verbatim {
                    out.push_str(verbatim);
                    out.push_str("\n\n");
                }
            }
            Entry::User(_) | Entry::Assistant(_) | Entry::Thinking(_) | Entry::Error(_) => {}
        }
    }
    out
}

pub fn verbatim_bytes(transcript: &Transcript) -> i64 {
    render_verbatim(transcript).len() as i64
}

fn push_verbatim(out: &mut String, prefix: &str, content: &str) {
    out.push_str(prefix);
    out.push_str(content.trim_end());
    out.push('\n');
}

fn push_truncated(
    out: &mut String,
    prefix: &str,
    content: &str,
    threshold: usize,
    preview: usize,
    link: Option<&str>,
) {
    let (display, truncated, _original_len) = truncate_with_info(content, threshold, preview);
    out.push_str(prefix);
    out.push_str(display.trim_end());
    out.push('\n');
    if truncated {
        let total = content.lines().count();
        let shown = display.lines().count().max(1);
        let remaining = total.saturating_sub(shown);
        match link {
            Some(link) => out.push_str(&format!("[+{} lines → {}]\n", remaining, link)),
            None => out.push_str(&format!("[+{} lines]\n", remaining)),
        }
    }
}

pub fn json_value_to_display(value: &Value) -> String {
    match value {
        Value::String(text) => text.to_string(),
        _ => serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()),
    }
}

pub fn truncate_with_info(
    text: &str,
    threshold: usize,
    preview_len: usize,
) -> (String, bool, usize) {
    let original_len = text.len();
    if original_len <= threshold {
        (text.to_string(), false, original_len)
    } else {
        let safe_len = text
            .char_indices()
            .take_while(|(i, _)| *i < preview_len)
            .last()
            .map(|(i, c)| i + c.len_utf8())
            .unwrap_or(0);
        (format!("{}...", &text[..safe_len]), true, original_len)
    }
}

pub fn cleaned_tool_name(tool_name: &str) -> &str {
    if tool_name.starts_with("mcp__") {
        tool_name.rsplit("__").next().unwrap_or(tool_name)
    } else {
        tool_name
    }
}

pub fn single_line_preview(text: &str, max_len: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim();
    if trimmed.is_empty() {
        return String::new();
    }

    let safe_len = trimmed
        .char_indices()
        .take_while(|(i, _)| *i < max_len)
        .last()
        .map(|(i, c)| i + c.len_utf8())
        .unwrap_or(trimmed.len());

    if trimmed.len() > safe_len {
        format!("{}...", &trimmed[..safe_len])
    } else {
        trimmed.to_string()
    }
}

pub fn summarize_scalar(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => {
            let preview = single_line_preview(text, TOOL_SUMMARY_PREVIEW);
            if preview.is_empty() {
                None
            } else {
                Some(preview)
            }
        }
        Value::Number(number) => Some(number.to_string()),
        Value::Bool(boolean) => Some(boolean.to_string()),
        _ => None,
    }
}

pub fn summarize_tool_input(tool_name: &str, input: &Value) -> Option<String> {
    let obj = input.as_object()?;
    let cleaned = cleaned_tool_name(tool_name);

    match cleaned {
        "Bash" | "bash" => obj
            .get("description")
            .or_else(|| obj.get("command"))
            .and_then(summarize_scalar),
        "Read" | "read" => obj
            .get("file_path")
            .or_else(|| obj.get("path"))
            .and_then(summarize_scalar),
        "Edit" | "edit" | "filechange" => {
            if let Some(changes) = obj.get("changes").and_then(|v| v.as_array()) {
                let count = changes.len();
                Some(format!(
                    "{} file{}",
                    count,
                    if count == 1 { "" } else { "s" }
                ))
            } else {
                obj.get("file_path").and_then(summarize_scalar)
            }
        }
        "Write" | "write" => obj.get("file_path").and_then(summarize_scalar),
        "Grep" | "grep" => obj
            .get("pattern")
            .and_then(summarize_scalar)
            .map(|pattern| format!("\"{}\"", pattern)),
        "Glob" | "glob" => obj.get("pattern").and_then(summarize_scalar),
        "task" | "Task" => obj.get("description").and_then(summarize_scalar),
        _ => obj
            .get("command")
            .or_else(|| obj.get("file_path"))
            .or_else(|| obj.get("path"))
            .or_else(|| obj.get("pattern"))
            .or_else(|| obj.get("query"))
            .or_else(|| obj.get("url"))
            .or_else(|| obj.get("title"))
            .or_else(|| obj.get("description"))
            .and_then(summarize_scalar),
    }
}

pub fn run_item_label(item: &Value) -> String {
    let text = |key: &str| {
        item.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|text| !text.is_empty())
    };
    if let Some(label) = text("description")
        .or_else(|| text("command"))
        .or_else(|| text("target"))
    {
        return label.to_string();
    }
    if let Some(wait) = item.get("waitFor") {
        let field = |key: &str| {
            wait.get(key)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
        };
        return match (field("duration"), field("ref")) {
            (Some(duration), _) => format!("waiting {duration}"),
            (None, Some(target)) => format!("waiting on {target}"),
            (None, None) => "waiting".to_string(),
        };
    }
    text("interpreter")
        .map(|interpreter| format!("{interpreter} code"))
        .unwrap_or_default()
}

// WHY: codeSummaryLine in src/components/toolFormatters/jsCall.ts is this function's twin; change both together.
pub fn code_summary_line(code: &str) -> String {
    let lines: Vec<&str> = code
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    let shown_index = lines
        .iter()
        .position(|line| !(line.starts_with('#') || line.starts_with("//")))
        .unwrap_or(0);
    let shown = lines[shown_index];
    match lines.len() - 1 - shown_index {
        0 => shown.to_string(),
        1 => format!("{shown} +1 line"),
        remaining => format!("{shown} +{remaining} lines"),
    }
}

pub fn js_call_label(input: &Value) -> Option<String> {
    let js = input
        .get("js")
        .and_then(Value::as_str)
        .filter(|js| !js.trim().is_empty())?;
    let summary = input
        .get("toolSummary")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|summary| !summary.is_empty());
    Some(summary.map_or_else(|| code_summary_line(js), str::to_string))
}

pub fn tool_call_summary(tool_name: &str, input: &Value) -> String {
    let input = &*cairn_common::call_shape::shaped(tool_name, input);
    let items = |key: &str| {
        input
            .get(key)
            .and_then(Value::as_array)
            .filter(|items| !items.is_empty())
    };
    let string_at = |item: &Value, key: &str| {
        item.get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    let key = registry_key(tool_name);
    let call = match key.as_str() {
        "read" | "run" => js_call_label(input),
        _ => None,
    }
    .or_else(|| {
        (key == "run")
            .then(|| input.get("from").and_then(Value::as_str))
            .flatten()
            .map(|from| format!("from {from}"))
    });
    let batch = call.or_else(|| match key.as_str() {
        "read" => items("paths")
            .map(|paths| batch_summary(paths, |path| path.as_str().unwrap_or("").to_string())),
        "write" => items("changes")
            .map(|changes| batch_summary(changes, |change| string_at(change, "target"))),
        "run" => items("commands").map(|commands| batch_summary(commands, run_item_label)),
        _ => None,
    });
    let summary = batch
        .filter(|summary| !summary.is_empty())
        .or_else(|| summarize_tool_input(tool_name, input))
        .or_else(|| {
            input
                .as_object()?
                .values()
                .filter(|value| value.is_string())
                .find_map(summarize_scalar)
        })
        .unwrap_or_default();
    summary.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn batch_summary(items: &[Value], label: impl Fn(&Value) -> String) -> String {
    let first = label(&items[0]);
    let first = first.trim();
    match (first.is_empty(), items.len()) {
        (true, _) => String::new(),
        (false, 1) => first.to_string(),
        (false, len) => format!("{first} +{}", len - 1),
    }
}

pub fn line_count(text: &str) -> usize {
    text.lines()
        .count()
        .max(if text.is_empty() { 0 } else { 1 })
}

pub fn figure_for_read_result(text: &str) -> Option<String> {
    let count = line_count(text);
    (count > 0).then(|| format!("[{} lines]", count))
}

pub fn figure_for_run_result(text: &str) -> Option<String> {
    let patterns = ["Exit code:", "exit code", "exit status", "status:"];
    for line in text.lines().rev().take(20) {
        let lower = line.to_ascii_lowercase();
        if patterns.iter().any(|pattern| lower.contains(pattern)) {
            if let Some(code) = lower
                .split(|ch: char| !ch.is_ascii_digit())
                .find(|part| !part.is_empty())
            {
                return Some(format!("[exit {}]", code));
            }
        }
    }

    serde_json::from_str::<Value>(text).ok().and_then(|value| {
        value
            .get("exit_code")
            .or_else(|| value.get("exitCode"))
            .or_else(|| value.get("code"))
            .and_then(|code| code.as_i64())
            .map(|code| format!("[exit {}]", code))
    })
}

pub fn count_prefixed_diff_lines(text: &str) -> Option<String> {
    let mut adds = 0usize;
    let mut dels = 0usize;
    for line in text.lines() {
        if line.starts_with("+++") || line.starts_with("---") {
            continue;
        }
        if line.starts_with('+') {
            adds += 1;
        } else if line.starts_with('-') {
            dels += 1;
        }
    }
    (adds > 0 || dels > 0).then(|| format!("(+{} −{})", adds, dels))
}

fn figure_for_tool_io(tool_name: Option<&str>, text: &str) -> Option<String> {
    match tool_name.map(cleaned_tool_name) {
        Some("Read" | "read") => figure_for_read_result(text),
        Some("Bash" | "bash" | "run" | "Run") => figure_for_run_result(text),
        Some("Edit" | "edit" | "Write" | "write" | "change" | "filechange") => {
            count_prefixed_diff_lines(text)
        }
        Some("Grep" | "grep") => {
            let count = line_count(text);
            (count > 0).then(|| format!("[{} matches]", count))
        }
        _ => None,
    }
}

pub fn first_nonempty_line(text: &str) -> Option<String> {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_string)
}

pub fn first_result_line(text: &str) -> String {
    first_nonempty_line(text)
        .map(|line| single_line_preview(&line, ERROR_LINE_PREVIEW))
        .unwrap_or_else(|| "(no output)".to_string())
}

#[cfg(test)]
mod tests {
    use super::super::transcript::{Marker, ToolOutcome, TranscriptBuilder};
    use super::*;
    use crate::session::events::{SessionEvent, TurnStatus};
    use serde_json::json;

    fn clock() -> HostClock {
        HostClock::fixed("America/Los_Angeles")
    }

    fn call(name: &str, input: Value, outcome: Option<(&str, bool)>) -> ToolCall {
        ToolCall {
            id: "id".to_string(),
            name: name.to_string(),
            input,
            outcome: outcome.map(|(content, is_error)| ToolOutcome {
                content: content.to_string(),
                is_error,
            }),
        }
    }

    fn one_turn(entries: Vec<Entry>) -> Transcript {
        Transcript {
            turns: vec![Turn {
                entries,
                ..Turn::default()
            }],
        }
    }

    #[test]
    fn dispatch_ignores_case_and_the_mcp_prefix_and_a_registration_wins() {
        let mut tools = ToolRenderers::new();
        tools.register("Read", |call, _| {
            vec![DigestRow {
                text: format!("custom {}", call.name),
                metric: Some("[1 line]".to_string()),
                ..DigestRow::default()
            }]
        });
        let ctx = RowContext::default();
        for name in ["read", "READ", "Read", "mcp__cairn__read", "mcp__x__ReAd"] {
            let rows = tools.rows(&call(name, json!({}), Some(("ok", false))), &ctx);
            assert_eq!(
                rows[0].text,
                format!("custom {name}"),
                "{name} missed the renderer"
            );
        }
        let rows = tools.rows(
            &call(
                "mcp__x__lookup",
                json!({ "query": "parser" }),
                Some(("hit", false)),
            ),
            &ctx,
        );
        assert_eq!(
            rows,
            generic_rows(&call(
                "mcp__x__lookup",
                json!({ "query": "parser" }),
                Some(("hit", false))
            ))
        );
    }

    #[test]
    fn a_marker_renders_the_field_each_projection_asks_for() {
        let marker = |skim: Option<&str>, full: Option<&str>, verbatim: Option<&str>| {
            Entry::Marker(Marker {
                skim: skim.map(str::to_string),
                full: full.map(str::to_string),
                verbatim: verbatim.map(str::to_string),
            })
        };
        let transcript = one_turn(vec![
            marker(Some("· [skim only]"), None, None),
            marker(Some("· [skim]"), Some("FULL BODY"), Some("VERBATIM BODY")),
            marker(None, None, Some("**System:** boundary")),
        ]);
        let tools = ToolRenderers::new();
        let lean = render_digest(&transcript, &tools, &clock(), &DigestOptions::default());
        assert_eq!(lean, "\n## Turn 1\n· [skim only]\n· [skim]\n");
        let full = render_digest(
            &transcript,
            &tools,
            &clock(),
            &DigestOptions {
                unabridged: true,
                ..DigestOptions::default()
            },
        );
        assert_eq!(full, "\n## Turn 1\n· [skim only]\nFULL BODY\n");
        assert_eq!(
            render_verbatim(&transcript),
            "VERBATIM BODY\n\n**System:** boundary\n\n"
        );
    }

    #[test]
    fn thinking_reaches_neither_projection() {
        let transcript = one_turn(vec![
            Entry::User("q".to_string()),
            Entry::Thinking("PRIVATE REASONING".to_string()),
            Entry::Assistant("a".to_string()),
        ]);
        let tools = ToolRenderers::new();
        for opts in [
            DigestOptions::default(),
            DigestOptions {
                unabridged: true,
                inline_diffs: true,
                ..DigestOptions::default()
            },
        ] {
            assert!(!render_digest(&transcript, &tools, &clock(), &opts).contains("PRIVATE"));
        }
        assert_eq!(
            render_verbatim(&transcript),
            "**User:** q\n\n**Assistant:** a\n\n"
        );
    }

    #[test]
    fn an_empty_transcript_weighs_nothing() {
        assert_eq!(render_verbatim(&Transcript::default()), "");
        assert_eq!(verbatim_bytes(&Transcript::default()), 0);
        assert_eq!(
            render_digest(
                &Transcript::default(),
                &ToolRenderers::new(),
                &clock(),
                &DigestOptions::default()
            ),
            ""
        );
    }

    #[test]
    fn the_verbatim_measure_counts_every_input_and_result_whole() {
        let transcript = one_turn(vec![
            Entry::Tool(call(
                "Bash",
                json!({ "command": "ls" }),
                Some(("a\nb", false)),
            )),
            Entry::Tool(call("raw", json!("string input"), None)),
            Entry::Error("not conversation".to_string()),
        ]);
        assert_eq!(
            render_verbatim(&transcript),
            "**Tool Call (Bash):**\n{\n  \"command\": \"ls\"\n}\n\n**Tool Result (Bash):**\na\nb\n\n**Tool Call (raw):**\nstring input\n\n"
        );
    }

    #[test]
    fn a_session_event_stream_builds_a_transcript_and_digest() {
        let stream = vec![
            SessionEvent::Started {
                backend_session_id: Some("sess-1".to_string()),
                model: Some("opus".to_string()),
            },
            SessionEvent::ThinkingDelta {
                text: "The test is probably ".to_string(),
            },
            SessionEvent::ThinkingDelta {
                text: "order-dependent.".to_string(),
            },
            SessionEvent::TextDelta {
                text: "I'll run ".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::TextDelta {
                text: "the tests.".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::Text {
                text: "I'll run the tests first.".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolCall {
                id: "toolu_1".to_string(),
                name: "Bash".to_string(),
                input: json!({ "command": "cargo test -p parser", "description": "Run the parser tests" }),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolCall {
                id: "item_2".to_string(),
                name: "commandExecution".to_string(),
                input: json!({ "type": "commandExecution", "id": "item_2", "command": "git status --short" }),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolResult {
                tool_use_id: "toolu_1".to_string(),
                content: "test result: FAILED. 1 failed\nExit code: 101".to_string(),
                is_error: false,
            },
            SessionEvent::ToolResult {
                tool_use_id: "item_2".to_string(),
                content: " M src/parser.rs".to_string(),
                is_error: false,
            },
            SessionEvent::ToolCall {
                id: "toolu_3".to_string(),
                name: "Read".to_string(),
                input: json!({ "file_path": "/repo/src/missing.rs" }),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolResult {
                tool_use_id: "toolu_3".to_string(),
                content: "File does not exist.".to_string(),
                is_error: true,
            },
            SessionEvent::Text {
                text: "The parser test fails on trailing commas.".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::TurnComplete {
                status: TurnStatus::Completed,
                text: Some("The parser test fails on trailing commas.".to_string()),
                structured: None,
                usage: None,
                cost_usd: Some(0.12),
                error: None,
                host_interrupted: false,
                prompt_id: None,
            },
        ];
        let second = vec![
            SessionEvent::TextDelta {
                text: "Pushing now".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::Error {
                message: "Overloaded; retrying".to_string(),
                will_retry: true,
            },
            SessionEvent::Error {
                message: "rate limit reached for this account".to_string(),
                will_retry: false,
            },
        ];

        let reread = |events: Vec<SessionEvent>| -> Vec<SessionEvent> {
            events
                .iter()
                .map(|event| {
                    let line = serde_json::to_string(event).unwrap();
                    serde_json::from_str::<SessionEvent>(&line).unwrap()
                })
                .collect()
        };
        let mut builder = TranscriptBuilder::new();
        builder.user("The parser test is flaky. Find out why.", None);
        for event in reread(stream) {
            builder.event(&event, None);
        }
        builder.user("Fix it and push.", None);
        for event in reread(second) {
            builder.event(&event, None);
        }
        let transcript = builder.finish();

        let digest = render_digest(
            &transcript,
            &ToolRenderers::new(),
            &clock(),
            &DigestOptions::default(),
        );
        assert!(verbatim_bytes(&transcript) > digest.len() as i64);
    }

    fn substring_search(
        needle: &'static str,
    ) -> impl FnMut(&str, usize, Option<usize>) -> Result<FieldMatches, ()> {
        move |text, skip, remaining| {
            let hits: Vec<String> = text
                .lines()
                .enumerate()
                .filter(|(_, line)| line.contains(needle))
                .map(|(index, line)| format!("{}:{line}", index + 1))
                .collect();
            let start = skip.min(hits.len());
            let shown = remaining.map_or(hits.len() - start, |left| left.min(hits.len() - start));
            Ok(FieldMatches {
                rendered: hits[start..start + shown].join("\n"),
                matches: hits.len(),
                shown,
                unit_ends: (1..=shown).collect(),
            })
        }
    }

    fn turn(number: i64, entries: Vec<Entry>) -> Turn {
        Turn {
            number: Some(number),
            link: None,
            started_at: None,
            entries,
        }
    }

    fn hidden_command_transcript() -> Transcript {
        Transcript {
            turns: vec![
                turn(1, vec![Entry::User("Look around.".to_string())]),
                turn(
                    2,
                    vec![
                        Entry::User("Run the tests.".to_string()),
                        Entry::Tool(call(
                            "Bash",
                            json!({ "command": "cargo test --features HIDDEN", "description": "Run tests" }),
                            Some(("compiling\nRESULT_ONLY passed", false)),
                        )),
                        Entry::Assistant("Done.".to_string()),
                    ],
                ),
            ],
        }
    }

    #[test]
    fn matches_search_a_calls_full_input_and_result_and_render_under_its_row() {
        let transcript = hidden_command_transcript();
        let tools = ToolRenderers::new();
        let digest = render_digest(&transcript, &tools, &clock(), &DigestOptions::default());
        assert!(
            !digest.contains("HIDDEN"),
            "the row summarizes the call: {digest}"
        );

        let found = render_digest_matches(
            &transcript,
            &tools,
            &clock(),
            &DigestOptions::default(),
            0,
            None,
            substring_search("HIDDEN"),
        )
        .unwrap();
        assert_eq!(
            found.body,
            "\n## Turn 2\n· Bash Run tests\n  input:\n    1:command: cargo test --features HIDDEN\n"
        );
        assert_eq!((found.matches, found.shown), (1, 1));

        let found = render_digest_matches(
            &transcript,
            &tools,
            &clock(),
            &DigestOptions::default(),
            0,
            None,
            substring_search("RESULT_ONLY"),
        )
        .unwrap();
        assert_eq!(
            found.body,
            "\n## Turn 2\n· Bash Run tests\n  result:\n    2:RESULT_ONLY passed\n"
        );
    }

    #[test]
    fn matches_render_messages_under_a_one_line_preview_and_skip_unmatched_turns() {
        let found = render_digest_matches(
            &hidden_command_transcript(),
            &ToolRenderers::new(),
            &clock(),
            &DigestOptions::default(),
            0,
            None,
            substring_search("Run the"),
        )
        .unwrap();
        assert_eq!(
            found.body,
            "\n## Turn 2\n**User:** Run the tests.\n  message:\n    1:Run the tests.\n"
        );
        assert!(!found.body.contains("## Turn 1"));
    }

    #[test]
    fn a_capped_match_projection_shows_the_cap_and_counts_everything() {
        let found = render_digest_matches(
            &hidden_command_transcript(),
            &ToolRenderers::new(),
            &clock(),
            &DigestOptions::default(),
            0,
            Some(1),
            substring_search("e"),
        )
        .unwrap();
        assert_eq!(found.shown, 1);
        assert!(found.matches > 1, "{found:?}");
        assert_eq!(found.body.matches("\n    ").count(), 1, "{}", found.body);
        let first_row = found
            .body
            .lines()
            .position(|l| l.starts_with("    "))
            .unwrap();
        assert_eq!(found.unit_ends, vec![first_row + 1]);

        let next = render_digest_matches(
            &hidden_command_transcript(),
            &ToolRenderers::new(),
            &clock(),
            &DigestOptions::default(),
            1,
            Some(1),
            substring_search("e"),
        )
        .unwrap();
        assert_eq!(next.shown, 1);
        assert_eq!(next.matches, found.matches);
        assert_ne!(next.body, found.body);
    }

    #[test]
    fn code_summary_line_skips_comments_and_counts_what_follows() {
        assert_eq!(code_summary_line(""), "");
        assert_eq!(code_summary_line("return 1"), "return 1");
        assert_eq!(
            code_summary_line("#!/usr/bin/env bun\n\nconst a = 1;\nreturn a;"),
            "const a = 1; +1 line"
        );
        assert_eq!(
            code_summary_line("// header\n// more\nconst a = 1;\nconst b = 2;\nreturn a + b;"),
            "const a = 1; +2 lines"
        );
        assert_eq!(code_summary_line("// only\n// comments"), "// only +1 line");
    }

    #[test]
    fn tool_call_summary_names_js_cells_and_reruns() {
        let summarized =
            json!({ "js": "const x = 1;\nreturn x;", "toolSummary": "  Compute a value " });
        assert_eq!(tool_call_summary("read", &summarized), "Compute a value");
        let bare =
            json!({ "js": "// read two files\nconst a = await cairn.read('file:a');\nreturn a;" });
        assert_eq!(
            tool_call_summary("mcp__cairn__run", &bare),
            "const a = await cairn.read('file:a'); +1 line"
        );
        assert_eq!(
            tool_call_summary("run", &json!({ "from": "cairn:~/batches/5" })),
            "from cairn:~/batches/5"
        );
        let changes = json!([{ "target": "cairn:~/plan", "mode": "create" }]);
        assert_eq!(
            tool_call_summary("write", &json!({ "changes": changes.to_string() })),
            tool_call_summary("write", &json!({ "changes": changes }))
        );
        assert_eq!(js_call_label(&json!({ "js": "  " })), None);
    }

    #[test]
    fn searchable_tool_input_writes_one_line_per_leaf_and_keeps_string_lines() {
        let input = json!({
            "commands": [{ "code": "import os\nprint(os.name)", "timeout": 5 }],
            "atomic": true,
        });
        let text = searchable_tool_input(&input);
        assert!(
            text.contains("commands[0].code: import os\nprint(os.name)\n"),
            "{text}"
        );
        assert!(text.contains("commands[0].timeout: 5\n"), "{text}");
        assert!(text.contains("atomic: true\n"), "{text}");
        assert_eq!(searchable_tool_input(&json!("git status")), "git status");
        assert_eq!(searchable_tool_input(&Value::Null), "");
    }
}
