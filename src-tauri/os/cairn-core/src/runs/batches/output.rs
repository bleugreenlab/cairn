use super::types::ItemOutcome;
use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{relay_wire_len, RELAY_RESPONSE_BYTE_BUDGET};
use cairn_common::read::{
    AnchoredText, ImageBlock, OverCeiling, OverCeilingItem, RunBatchEnvelope, RunItemEnd,
    RunItemStatus,
};
use cairn_core_base::storage::render as view;

#[doc(hidden)]
pub const WHOLE_RUN_BATCH_WIRE_BYTES: usize = 12 << 20;
const _: () = assert!(WHOLE_RUN_BATCH_WIRE_BYTES < RELAY_RESPONSE_BYTE_BUDGET);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutputBudget {
    Context {
        byte_ceiling: usize,
    },
    Whole {
        byte_ceiling: usize,
        batch_wire_ceiling: usize,
    },
}

pub fn run_budget_for(orch: &Orchestrator, request: &McpCallbackRequest) -> RunOutputBudget {
    if request.is_model_facing() {
        RunOutputBudget::Context {
            byte_ceiling: crate::backends::tool_result_delivery_bytes_for_run(
                orch,
                request.run_id.as_deref(),
            )
            .saturating_sub(crate::callback::final_delivery::claimed_final_framing()),
        }
    } else {
        RunOutputBudget::Whole {
            byte_ceiling: view::WHOLE_RUN_ITEM_BYTE_CEILING,
            batch_wire_ceiling: WHOLE_RUN_BATCH_WIRE_BYTES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposedRun {
    pub text: String,
    pub images: Vec<ImageBlock>,
    pub over_ceiling: Option<OverCeiling>,
}

impl ComposedRun {
    fn new(output: AnchoredText, over_ceiling: Option<OverCeiling>) -> Self {
        let (text, images) = output.into_parts();
        Self {
            text,
            images,
            over_ceiling,
        }
    }

    pub fn output(&self) -> AnchoredText {
        AnchoredText::new(self.text.clone(), self.images.clone())
    }
}

const RUN_STRUCTURE_BYTES: usize = 1024;

pub fn run_structure_bytes(outcomes: &[ItemOutcome]) -> usize {
    RUN_STRUCTURE_BYTES
        + outcomes
            .iter()
            .filter(|outcome| outcome.whole)
            .map(|outcome| format!("=== {} ===\n", outcome.header).len() + 1 + outcome.body.len())
            .sum::<usize>()
}

// WHY: sized well above any trailing detached-terminal note, so the tail cap of
// a non-omitted item never elides that note.
const MIN_ITEM_BODY_BUDGET: usize = 512;

const OMISSION_NOTE_RESERVE: usize = 256;

fn render_item_body(outcome: &ItemOutcome, body_budget: usize) -> AnchoredText {
    let mut body = whole_item_body(outcome);
    if !outcome.whole && !outcome.body.is_empty() {
        body.elide_tail_biased(body_budget);
    }
    body
}

fn whole_item_body(outcome: &ItemOutcome) -> AnchoredText {
    let body = if outcome.body.is_empty() {
        "(no output)".to_string()
    } else {
        outcome.body.clone()
    };
    AnchoredText::new(body, outcome.images.clone())
}

fn push_item(batch: &mut AnchoredText, header: &str, mut body: AnchoredText, last: bool) {
    if !last {
        body.pin_trailing();
    }
    body.prepend(&format!("=== {header} ===\n"));
    if !batch.is_empty() {
        batch.push_str("\n");
    }
    batch.append(body);
}

fn ceiling_label(bytes: usize) -> String {
    const MIB: usize = 1 << 20;
    if bytes >= MIB && bytes.is_multiple_of(MIB) {
        format!("{} MiB", bytes / MIB)
    } else {
        format!("{bytes} bytes")
    }
}

#[doc(hidden)]
pub fn water_fill_budgets(natural: &[usize], total: usize) -> Vec<usize> {
    let n = natural.len();
    let mut alloc = vec![0usize; n];
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| natural[i]);
    let mut remaining = total;
    let mut left = n;
    for &i in &order {
        let share = remaining / left.max(1);
        let give = natural[i].min(share);
        alloc[i] = give;
        remaining = remaining.saturating_sub(give);
        left -= 1;
    }
    alloc
}

pub fn run_envelope(text: String, images: Vec<ImageBlock>) -> String {
    encode_envelope(RunBatchEnvelope {
        images,
        ..RunBatchEnvelope::text(text)
    })
}

pub fn run_envelope_with_data(
    text: String,
    images: Vec<ImageBlock>,
    data: Option<Vec<serde_json::Value>>,
    over_ceiling: Option<OverCeiling>,
    items: Vec<RunItemStatus>,
    batch: Option<RunItemStatus>,
) -> String {
    encode_envelope(RunBatchEnvelope {
        text,
        images,
        data,
        invalid_input: false,
        over_ceiling,
        items,
        batch,
        handle: None,
        timeout_summary: None,
    })
}

pub fn run_input_refusal(text: String) -> String {
    encode_envelope(RunBatchEnvelope {
        invalid_input: true,
        ..RunBatchEnvelope::text(text)
    })
}

pub fn failure_envelope(text: String, batch: RunItemStatus) -> String {
    encode_envelope(RunBatchEnvelope {
        batch: Some(batch),
        ..RunBatchEnvelope::text(text)
    })
}

pub fn item_statuses(outcomes: &[ItemOutcome], item_count: usize) -> Vec<RunItemStatus> {
    let mut statuses: Vec<RunItemStatus> = outcomes.iter().map(ItemOutcome::status).collect();
    while statuses.len() < item_count {
        statuses.push(RunItemStatus::failed(RunItemEnd::NotRun));
    }
    statuses
}

fn encode_envelope(envelope: RunBatchEnvelope) -> String {
    serde_json::to_string(&envelope).unwrap_or(envelope.text)
}

pub(crate) fn collect_run_data(outcomes: &mut [ItemOutcome]) -> Option<Vec<serde_json::Value>> {
    if outcomes.iter().all(|outcome| outcome.data.is_none()) {
        return None;
    }
    Some(
        outcomes
            .iter_mut()
            .map(|outcome| outcome.data.take().unwrap_or(serde_json::Value::Null))
            .collect(),
    )
}

pub fn compose_run_output(outcomes: &[ItemOutcome], budget: RunOutputBudget) -> ComposedRun {
    match budget {
        RunOutputBudget::Context { byte_ceiling } => {
            ComposedRun::new(compose_for_context(outcomes, byte_ceiling), None)
        }
        RunOutputBudget::Whole {
            byte_ceiling,
            batch_wire_ceiling,
        } => compose_whole(outcomes, byte_ceiling, batch_wire_ceiling),
    }
}

fn compose_whole(
    outcomes: &[ItemOutcome],
    byte_ceiling: usize,
    batch_wire_ceiling: usize,
) -> ComposedRun {
    let mut refused: Vec<OverCeilingItem> = Vec::new();
    let mut wire_spent = 0usize;
    let bodies: Vec<AnchoredText> = outcomes
        .iter()
        .enumerate()
        .map(|(index, outcome)| {
            let bytes = outcome.body.len();
            let refusal = if !outcome.whole && bytes > byte_ceiling {
                format!(
                    "`{}`: output of {bytes} bytes exceeds the {} ceiling for a result returned to code; write it to a file and read that instead.",
                    outcome.header,
                    ceiling_label(byte_ceiling),
                )
            } else {
                let wire = relay_wire_len(&outcome.body);
                if wire_spent + wire <= batch_wire_ceiling {
                    wire_spent += wire;
                    return whole_item_body(outcome);
                }
                format!(
                    "`{}`: output of {bytes} bytes would carry this batch past the {} a result returned to code may hold, measured as it crosses the wire; write it to a file and read that instead.",
                    outcome.header,
                    ceiling_label(batch_wire_ceiling),
                )
            };
            refused.push(OverCeilingItem {
                index,
                header: outcome.header.clone(),
                bytes,
            });
            let images = outcome
                .images
                .iter()
                .cloned()
                .map(|mut image| {
                    image.at = None;
                    image
                })
                .collect();
            AnchoredText::new(refusal, images)
        })
        .collect();
    let output = if outcomes.len() == 1 {
        bodies.into_iter().next().unwrap_or_default()
    } else {
        let last = outcomes.len() - 1;
        let mut batch = AnchoredText::default();
        for (index, (outcome, body)) in outcomes.iter().zip(bodies).enumerate() {
            push_item(&mut batch, &outcome.header, body, index == last);
        }
        batch
    };
    let over_ceiling = (!refused.is_empty()).then_some(OverCeiling {
        ceiling_bytes: byte_ceiling,
        batch_ceiling_bytes: batch_wire_ceiling,
        items: refused,
    });
    ComposedRun::new(output, over_ceiling)
}

fn compose_for_context(outcomes: &[ItemOutcome], byte_ceiling: usize) -> AnchoredText {
    if outcomes.len() == 1 {
        return render_item_body(&outcomes[0], byte_ceiling);
    }

    let headers: Vec<String> = outcomes
        .iter()
        .map(|o| format!("=== {} ===\n", o.header))
        .collect();
    let overhead: Vec<usize> = headers.iter().map(|h| h.len() + 1).collect();
    let natural: Vec<usize> = outcomes
        .iter()
        .enumerate()
        .map(|(i, o)| {
            let body_len = if o.body.is_empty() {
                "(no output)".len()
            } else {
                o.body.len()
            };
            overhead[i] + body_len
        })
        .collect();

    let capped: Vec<usize> = (0..outcomes.len())
        .filter(|&i| !outcomes[i].whole)
        .collect();
    let whole_cost: usize = (0..outcomes.len())
        .filter(|&i| outcomes[i].whole)
        .map(|i| natural[i])
        .sum();
    let total_budget = byte_ceiling
        .saturating_sub(OMISSION_NOTE_RESERVE)
        .saturating_sub(whole_cost);
    let shares = water_fill_budgets(
        &capped.iter().map(|&i| natural[i]).collect::<Vec<_>>(),
        total_budget,
    );
    let mut alloc = natural.clone();
    for (&i, share) in capped.iter().zip(shares) {
        alloc[i] = share;
    }

    let last = outcomes.len() - 1;
    let mut text = AnchoredText::default();
    let mut omitted: Vec<String> = Vec::new();
    for (i, o) in outcomes.iter().enumerate() {
        let body_budget = alloc[i].saturating_sub(overhead[i]);
        let natural_body = natural[i] - overhead[i];
        if natural_body > body_budget && body_budget < MIN_ITEM_BODY_BUDGET {
            omitted.push(o.header.clone());
            let mut images = AnchoredText::new("", o.images.clone());
            if i != last {
                images.pin_trailing();
            }
            text.append(images);
            continue;
        }
        push_item(
            &mut text,
            &o.header,
            render_item_body(o, body_budget),
            i == last,
        );
    }

    if !omitted.is_empty() {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        text.push_str(&format!(
            "--- {} of {} items omitted (batch {}K char cap); re-run each scoped (grep/tail the command) or open a terminal resource: {} ---",
            omitted.len(),
            outcomes.len(),
            byte_ceiling / 1000,
            omitted.join(", "),
        ));
    }

    text
}

pub struct OutputTail {
    pub lines: usize,
}

impl OutputTail {
    pub fn apply(&self, stdout: &str) -> String {
        if self.lines == 0 {
            return String::new();
        }
        // WHY: the stdout reader joins lines with `\n` and strips the final
        // newline, so lines are separators plus one.
        let total_lines = stdout.bytes().filter(|&b| b == b'\n').count() + 1;
        if total_lines <= self.lines {
            return stdout.to_string();
        }
        let drop = total_lines - self.lines;
        let mut seen = 0usize;
        let mut start = 0usize;
        for (idx, byte) in stdout.bytes().enumerate() {
            if byte == b'\n' {
                seen += 1;
                if seen == drop {
                    start = idx + 1;
                    break;
                }
            }
        }
        stdout[start..].to_string()
    }
}

#[doc(hidden)]
pub const DEFAULT_TAIL_LINES: usize = 10;

pub fn strip_streamable_tail(command: &str) -> Option<(String, OutputTail)> {
    if let Some(stripped) = strip_single_pipeline_tail(command) {
        return Some(stripped);
    }

    let (setup, pipeline) = split_last_top_level_and(command)?;
    if !setup_is_quiet_cd_chain(setup) {
        return None;
    }
    let (stripped_pipeline, tail) = strip_single_pipeline_tail(pipeline.trim_start())?;
    Some((
        format!("{} && {}", setup.trim_end(), stripped_pipeline),
        tail,
    ))
}

fn strip_single_pipeline_tail(command: &str) -> Option<(String, OutputTail)> {
    let (head, tail_segment) = split_last_top_level_pipe(command)?;
    let tail = parse_tail_stage(tail_segment)?;
    let head = head.trim_end();
    if head.is_empty() || !head_is_pure_pipeline(head) {
        return None;
    }
    Some((head.to_string(), tail))
}

fn split_last_top_level_pipe(command: &str) -> Option<(&str, &str)> {
    let mut last_pipe: Option<usize> = None;
    scan_top_level(command, |bytes, i, c| {
        if c != b'|' {
            return ScanAction::Continue;
        }
        let next = bytes.get(i + 1).copied();
        let prev = i.checked_sub(1).map(|p| bytes[p]);
        if next == Some(b'|') {
            return ScanAction::SkipNext;
        }
        // WHY: bash's `|&` also pipes stderr, which the stdout-only re-applied
        // tail never sees, and `>|` is a clobber redirect rather than a pipe.
        if next != Some(b'&') && prev != Some(b'>') {
            last_pipe = Some(i);
        }
        ScanAction::Continue
    });
    let idx = last_pipe?;
    Some((&command[..idx], &command[idx + 1..]))
}

fn split_last_top_level_and(command: &str) -> Option<(&str, &str)> {
    let mut last_and: Option<usize> = None;
    scan_top_level(command, |bytes, i, c| {
        if c == b'&' && bytes.get(i + 1).copied() == Some(b'&') {
            last_and = Some(i);
            return ScanAction::SkipNext;
        }
        ScanAction::Continue
    });
    let idx = last_and?;
    Some((&command[..idx], &command[idx + 2..]))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScanAction {
    Continue,
    SkipNext,
}

fn scan_top_level(command: &str, mut visit: impl FnMut(&[u8], usize, u8) -> ScanAction) {
    let bytes = command.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut depth: usize = 0;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if in_single {
            if c == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            match c {
                b'\\' => {
                    i += 2;
                    continue;
                }
                b'"' => in_double = false,
                _ => {}
            }
            i += 1;
            continue;
        }
        if in_backtick {
            if c == b'`' {
                in_backtick = false;
            }
            i += 1;
            continue;
        }
        match c {
            b'\\' => {
                i += 2;
                continue;
            }
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'`' => in_backtick = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && visit(bytes, i, c) == ScanAction::SkipNext => {
                i += 2;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
}

fn head_is_pure_pipeline(head: &str) -> bool {
    let mut ok = true;
    scan_top_level(head, |bytes, i, c| {
        match c {
            b';' | b'\n' => ok = false,
            b'|' => {
                if bytes.get(i + 1).copied() == Some(b'|') {
                    ok = false;
                    return ScanAction::SkipNext;
                }
            }
            b'&' => {
                let prev = i.checked_sub(1).map(|p| bytes[p]);
                let next = bytes.get(i + 1).copied();
                let is_redirection = prev == Some(b'>') || prev == Some(b'<') || next == Some(b'>');
                if !is_redirection {
                    ok = false;
                    if next == Some(b'&') {
                        return ScanAction::SkipNext;
                    }
                }
            }
            _ => {}
        }
        ScanAction::Continue
    });
    ok
}

fn setup_is_quiet_cd_chain(setup: &str) -> bool {
    let mut start = 0usize;
    let mut segments = Vec::new();
    scan_top_level(setup, |bytes, i, c| {
        if c == b'&' && bytes.get(i + 1).copied() == Some(b'&') {
            segments.push(&setup[start..i]);
            start = i + 2;
            return ScanAction::SkipNext;
        }
        ScanAction::Continue
    });
    segments.push(&setup[start..]);
    !segments.is_empty() && segments.into_iter().all(is_quiet_cd_command)
}

fn is_quiet_cd_command(segment: &str) -> bool {
    let mut toks = segment.split_whitespace();
    if toks.next() != Some("cd") {
        return false;
    }
    let Some(path) = toks.next() else {
        return false;
    };
    if toks.next().is_some() || path == "-" {
        return false;
    }
    !path.bytes().any(|b| {
        matches!(
            b,
            b'|' | b'&'
                | b';'
                | b'<'
                | b'>'
                | b'('
                | b')'
                | b'`'
                | b'$'
                | b'\''
                | b'"'
                | b'*'
                | b'?'
                | b'['
                | b'\\'
                | b'\n'
        )
    })
}

fn parse_tail_stage(segment: &str) -> Option<OutputTail> {
    let segment = segment.trim();
    if segment.bytes().any(|b| {
        matches!(
            b,
            b'|' | b'&'
                | b';'
                | b'<'
                | b'>'
                | b'('
                | b')'
                | b'`'
                | b'$'
                | b'\''
                | b'"'
                | b'*'
                | b'?'
                | b'['
                | b'\\'
        )
    }) {
        return None;
    }
    let mut toks = segment.split_whitespace();
    if toks.next()? != "tail" {
        return None;
    }
    let args: Vec<&str> = toks.collect();
    parse_tail_args(&args)
}

fn parse_tail_args(args: &[&str]) -> Option<OutputTail> {
    if args.is_empty() {
        return Some(OutputTail {
            lines: DEFAULT_TAIL_LINES,
        });
    }
    let mut lines: Option<usize> = None;
    let mut i = 0;
    while i < args.len() {
        let a = args[i];
        if a == "-n" || a == "--lines" {
            lines = Some(parse_line_count(args.get(i + 1)?)?);
            i += 2;
            continue;
        }
        if let Some(v) = a.strip_prefix("--lines=") {
            lines = Some(parse_line_count(v)?);
            i += 1;
            continue;
        }
        if let Some(v) = a.strip_prefix("-n") {
            lines = Some(parse_line_count(v)?);
            i += 1;
            continue;
        }
        if let Some(v) = a.strip_prefix('-') {
            lines = Some(parse_line_count(v)?);
            i += 1;
            continue;
        }
        return None;
    }
    lines.map(|lines| OutputTail { lines })
}

fn parse_line_count(value: &str) -> Option<usize> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    value.parse::<usize>().ok()
}
