use super::types::ItemOutcome;
use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{relay_wire_len, RELAY_RESPONSE_BYTE_BUDGET};
use cairn_common::read::{
    AnchoredText, ImageBlock, OverCeiling, OverCeilingItem, RunBatchEnvelope, RunItemEnd,
    RunItemStatus,
};
use cairn_core_base::storage::render as view;

const WHOLE_RUN_BATCH_WIRE_BYTES: usize = 12 << 20;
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
            .saturating_sub(crate::callback::reminders::claimed_final_framing()),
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
    pub(crate) images: Vec<ImageBlock>,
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

fn water_fill_budgets(natural: &[usize], total: usize) -> Vec<usize> {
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
    lines: usize,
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

const DEFAULT_TAIL_LINES: usize = 10;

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

#[cfg(test)]
mod tests {
    use super::*;

    const CEILING: usize = 50_000;
    const CONTEXT: RunOutputBudget = RunOutputBudget::Context {
        byte_ceiling: CEILING,
    };

    fn context(outcomes: &[ItemOutcome]) -> String {
        let composed = compose_run_output(outcomes, CONTEXT);
        assert_eq!(composed.over_ceiling, None);
        composed.text
    }

    fn outcome(header: &str, body: &str, succeeded: bool) -> ItemOutcome {
        ItemOutcome {
            header: header.to_string(),
            body: body.to_string(),
            succeeded,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: None,
            whole: false,
        }
    }

    #[test]
    fn run_envelope_round_trips_text_and_images() {
        let image = ImageBlock::inline("image/png", "b64");
        let json = run_envelope("=== look ===\nAX tree".to_string(), vec![image.clone()]);
        let parsed: RunBatchEnvelope = serde_json::from_str(&json).expect("valid envelope JSON");
        assert_eq!(parsed.text, "=== look ===\nAX tree");
        assert_eq!(parsed.images, vec![image]);
    }

    fn with_images(header: &str, body: &str, images: Vec<ImageBlock>) -> ItemOutcome {
        ItemOutcome {
            images,
            ..outcome(header, body, true)
        }
    }

    fn image_at(composed: &ComposedRun, data: &str) -> Option<usize> {
        composed
            .images
            .iter()
            .find(|image| image.data == data)
            .unwrap_or_else(|| panic!("image {data} was dropped"))
            .at
    }

    #[test]
    fn images_arrive_in_item_order_each_after_its_own_item() {
        let outcomes = vec![
            with_images("look", "tree", vec![ImageBlock::inline("image/png", "a")]),
            ItemOutcome::failed("echo".to_string(), "out"),
            with_images("look2", "tree2", vec![ImageBlock::inline("image/png", "b")]),
        ];
        for budget in [
            CONTEXT,
            RunOutputBudget::Whole {
                byte_ceiling: view::WHOLE_RUN_ITEM_BYTE_CEILING,
                batch_wire_ceiling: WHOLE_RUN_BATCH_WIRE_BYTES,
            },
        ] {
            let composed = compose_run_output(&outcomes, budget);
            let order: Vec<_> = composed.images.iter().map(|i| i.data.as_str()).collect();
            assert_eq!(order, ["a", "b"], "{budget:?}");
            let a = image_at(&composed, "a").expect("pinned to its item");
            assert_eq!(&composed.text[..a], "=== look ===\ntree", "{budget:?}");
            assert!(composed.text[a..].starts_with("\n=== echo ==="));
            assert_eq!(image_at(&composed, "b"), None, "{budget:?}");
        }
    }

    #[test]
    fn every_composed_placement_joins_back_to_the_composed_text() {
        let png = |data: &str| ImageBlock::inline("image/png", data);
        let lines = |n: usize| {
            (0..n)
                .map(|i| format!("line-{i}"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let big = lines(9_000);
        let at_line = |line: &str| big.find(&format!("{line}\n")).unwrap();
        let batches: Vec<Vec<ItemOutcome>> = vec![
            vec![with_images("look", "caption", vec![png("a").placed_at(0)])],
            vec![with_images(
                "look",
                "before\nafter",
                vec![png("a").placed_at(7)],
            )],
            vec![
                with_images("look", "tree", vec![png("a")]),
                with_images("look2", "caption", vec![png("b").placed_at(0)]),
                with_images("look3", "x\ny", vec![png("c").placed_at(2), png("d")]),
            ],
            vec![
                with_images(
                    "flood",
                    &big,
                    vec![
                        png("head").placed_at(at_line("line-3")),
                        png("middle").placed_at(at_line("line-4000")),
                        png("tail").placed_at(at_line("line-8990")),
                        png("trailing"),
                    ],
                ),
                with_images("after", "done", vec![png("e")]),
            ],
            (0..400)
                .map(|i| {
                    with_images(
                        &format!("cmd-{i}"),
                        &"x".repeat(2_000),
                        vec![png(&format!("o{i}"))],
                    )
                })
                .collect(),
            vec![
                with_images("huge", &"h\n".repeat(1_024), vec![png("r").placed_at(10)]),
                outcome("small", "S", true),
            ],
        ];
        for outcomes in &batches {
            for budget in [
                CONTEXT,
                RunOutputBudget::Whole {
                    byte_ceiling: 1_024,
                    batch_wire_ceiling: 1 << 20,
                },
            ] {
                let composed = compose_run_output(outcomes, budget);
                let images = outcomes.iter().map(|o| o.images.len()).sum::<usize>();
                assert_eq!(
                    composed.images.len(),
                    images,
                    "{budget:?}: no image is dropped"
                );
                let output = composed.output();
                let joined = output
                    .blocks()
                    .into_iter()
                    .filter_map(|block| match block {
                        cairn_common::read::OrderedBlock::Text(text) => Some(text),
                        cairn_common::read::OrderedBlock::Image(_) => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                assert_eq!(joined, composed.text, "{budget:?}");
            }
        }
    }

    #[test]
    fn an_anchored_image_keeps_its_place_under_the_item_header() {
        let composed = compose_run_output(
            &[
                with_images(
                    "cairn://mcp/stub/look",
                    "caption",
                    vec![ImageBlock::inline("image/png", "a").placed_at(0)],
                ),
                outcome("echo after", "after", true),
            ],
            CONTEXT,
        );
        let a = image_at(&composed, "a").unwrap();
        assert_eq!(&composed.text[..a], "=== cairn://mcp/stub/look ===\n");
        assert!(composed.text[a..].starts_with("caption\n=== echo after ==="));
    }

    #[test]
    fn compose_multi_fair_budget_surfaces_both_segments() {
        let huge = format!("HEADLINE-OF-DIFF\n{}\nTAIL-OF-DIFF", "d".repeat(100_000));
        let outcomes = vec![
            outcome("git diff --stat", "1 file changed", true),
            outcome("git diff", &huge, true),
        ];
        let text = context(&outcomes);
        assert!(text.contains("=== git diff --stat ===\n1 file changed"));
        assert!(text.contains("=== git diff ==="));
        assert!(text.contains("TAIL-OF-DIFF"));
        assert!(text.len() <= CEILING);
    }

    #[test]
    fn compose_multi_starved_item_does_not_omit_later_items() {
        let flood = "f".repeat(100_000);
        let outcomes = vec![
            outcome("flood", &flood, true),
            outcome("item-two", "SECOND-OUTPUT", true),
            outcome("item-three", "THIRD-OUTPUT", true),
        ];
        let text = context(&outcomes);
        assert!(text.contains("=== item-two ===\nSECOND-OUTPUT"));
        assert!(text.contains("=== item-three ===\nTHIRD-OUTPUT"));
        assert!(text.len() <= CEILING);
    }

    #[test]
    fn compose_single_tail_biased_keeps_head_and_tail() {
        let body = format!("HEAD-SENTINEL\n{}\nTAIL-SENTINEL", "m".repeat(CEILING * 2));
        let text = context(&[outcome("big", &body, true)]);
        assert!(text.starts_with("HEAD-SENTINEL"));
        assert!(text.ends_with("TAIL-SENTINEL"));
        assert!(text.len() <= CEILING);
    }

    fn whole(header: &str, body: &str) -> ItemOutcome {
        ItemOutcome {
            whole: true,
            ..outcome(header, body, true)
        }
    }

    #[test]
    fn compose_single_whole_item_is_never_capped() {
        let body = format!("[{}]", vec!["0.0123456789"; 20_000].join(","));
        assert!(body.len() > CEILING * 4);
        assert_eq!(context(&[whole("embed", &body)]), body);
    }

    #[test]
    fn compose_multi_whole_item_renders_in_full_outside_the_shared_budget() {
        let reply = "7".repeat(CEILING / 2);
        let flood = format!("HEAD\n{}\nTAIL", "f".repeat(100_000));
        let alone = context(&[outcome("flood", &flood, true), outcome("b", "B", true)]);
        let text = context(&[
            outcome("flood", &flood, true),
            whole("cairn://models/embed", &reply),
            outcome("b", "B", true),
        ]);
        assert!(text.contains(&format!("=== cairn://models/embed ===\n{reply}\n")));
        assert!(text.len() <= CEILING, "{} > {CEILING}", text.len());
        let without_reply = text.replace(&format!("=== cairn://models/embed ===\n{reply}\n"), "");
        assert!(without_reply.len() <= alone.len());
        assert!(without_reply.contains("TAIL") && without_reply.contains("=== b ===\nB"));
    }

    #[test]
    fn compose_multi_omits_only_as_last_resort() {
        let big = "x".repeat(2_000);
        let outcomes: Vec<ItemOutcome> = (0..400)
            .map(|i| outcome(&format!("cmd-{i}"), &big, true))
            .collect();
        let text = context(&outcomes);
        assert!(text.len() <= CEILING);
    }

    #[test]
    fn water_fill_donates_surplus_to_large_item() {
        let natural = vec![100, 100, 100_000];
        let alloc = water_fill_budgets(&natural, CEILING);
        assert_eq!(alloc[0], 100, "small item keeps full size");
        assert_eq!(alloc[1], 100, "small item keeps full size");
        assert!(
            alloc[2] >= CEILING - 1_000,
            "large item absorbs the surplus: {}",
            alloc[2]
        );
        assert!(alloc.iter().sum::<usize>() <= CEILING);
    }

    fn for_code(outcomes: &[ItemOutcome]) -> ComposedRun {
        compose_run_output(
            outcomes,
            RunOutputBudget::Whole {
                byte_ceiling: view::WHOLE_RUN_ITEM_BYTE_CEILING,
                batch_wire_ceiling: WHOLE_RUN_BATCH_WIRE_BYTES,
            },
        )
    }

    #[test]
    fn whole_budget_carries_a_body_past_the_context_cap_unelided() {
        let body = format!("{{\"rows\":[{}]}}", vec!["\"r\""; 15_000].join(","));
        assert!(body.len() > 60_000);
        let composed = for_code(&[outcome("cairn://mcp/cairn-bugs/list_reports", &body, true)]);
        assert_eq!(composed.text, body);
        assert_eq!(composed.over_ceiling, None);
    }

    #[test]
    fn whole_budget_never_water_fills_or_omits_items() {
        let flood = "f".repeat(20_000);
        let outcomes: Vec<ItemOutcome> = (0..8)
            .map(|i| outcome(&format!("c{i}"), &flood, true))
            .chain([outcome("empty", "", true)])
            .collect();
        let composed = for_code(&outcomes);
        assert!(composed.text.len() > CEILING);
        for i in 0..8 {
            assert!(composed.text.contains(&format!("=== c{i} ===\n{flood}")));
        }
        assert_eq!(composed.over_ceiling, None);
    }

    #[test]
    fn whole_budget_refuses_an_item_past_the_ceiling_by_type() {
        let outcomes = vec![
            outcome("small", "S", true),
            outcome("huge", &"h".repeat(2_048), true),
            whole("cairn://models/embed", &"7".repeat(4_096)),
        ];
        let composed = compose_run_output(
            &outcomes,
            RunOutputBudget::Whole {
                byte_ceiling: 1_024,
                batch_wire_ceiling: 1 << 20,
            },
        );
        assert_eq!(
            composed.over_ceiling,
            Some(OverCeiling {
                ceiling_bytes: 1_024,
                batch_ceiling_bytes: 1 << 20,
                items: vec![OverCeilingItem {
                    index: 1,
                    header: "huge".to_string(),
                    bytes: 2_048,
                }],
            })
        );
        assert!(composed.text.contains("=== small ===\nS\n"));
        assert!(!composed.text.contains(&"h".repeat(2_048)));
        assert!(composed.text.ends_with(&"7".repeat(4_096)));
    }

    #[test]
    fn whole_budget_refuses_items_that_would_carry_the_batch_past_its_wire_budget() {
        let outcomes = vec![
            outcome("a", &"a".repeat(900), true),
            outcome("b", &"b".repeat(900), true),
            outcome("c", &"c".repeat(900), true),
            outcome("quotes", &"\"".repeat(100), true),
            whole("cairn://models/embed", &"7".repeat(300)),
            outcome("tiny", "t", true),
        ];
        let composed = compose_run_output(
            &outcomes,
            RunOutputBudget::Whole {
                byte_ceiling: 1_024,
                batch_wire_ceiling: 2_048,
            },
        );
        let refused = |index: usize, header: &str, bytes: usize| OverCeilingItem {
            index,
            header: header.to_string(),
            bytes,
        };
        assert_eq!(
            composed.over_ceiling,
            Some(OverCeiling {
                ceiling_bytes: 1_024,
                batch_ceiling_bytes: 2_048,
                items: vec![
                    refused(2, "c", 900),
                    refused(3, "quotes", 100),
                    refused(4, "cairn://models/embed", 300),
                ],
            })
        );
        assert!(composed
            .text
            .contains(&format!("=== a ===\n{}\n", "a".repeat(900))));
        assert!(composed
            .text
            .contains(&format!("=== b ===\n{}\n", "b".repeat(900))));
        assert!(!composed.text.contains(&"\"".repeat(100)));
        assert!(composed.text.ends_with("=== tiny ===\nt"));
    }

    #[test]
    fn the_batch_wire_budget_fits_one_relay_frame() {
        let quotes = "\"".repeat(3 << 20);
        let outcomes = vec![outcome("one", &quotes, true), outcome("two", &quotes, true)];
        let composed = for_code(&outcomes);
        assert_eq!(
            composed.over_ceiling.as_ref().map(|over| over
                .items
                .iter()
                .map(|item| item.index)
                .collect::<Vec<_>>()),
            Some(vec![1])
        );
        let envelope = run_envelope_with_data(
            composed.text,
            Vec::new(),
            None,
            composed.over_ceiling,
            Vec::new(),
            None,
        );
        let frame = serde_json::to_string(&envelope).unwrap();
        assert!(
            frame.len() < RELAY_RESPONSE_BYTE_BUDGET,
            "{} bytes on the wire",
            frame.len()
        );
    }

    #[test]
    fn strip_streamable_tail_recognizes_last_n_line_forms() {
        let cases = [
            ("cargo build | tail -50", "cargo build", 50),
            ("cargo build | tail -n 50", "cargo build", 50),
            ("cargo build | tail -n50", "cargo build", 50),
            ("cargo build | tail --lines=50", "cargo build", 50),
            ("cargo build | tail --lines 50", "cargo build", 50),
            ("cargo build | tail", "cargo build", DEFAULT_TAIL_LINES),
            ("cargo build 2>&1 | tail -20", "cargo build 2>&1", 20),
            (
                "cd src-tauri && cargo test -p cairn-core --lib 'analytics::tests::' 2>&1 | tail -40",
                "cd src-tauri && cargo test -p cairn-core --lib 'analytics::tests::' 2>&1",
                40,
            ),
            ("cat log | grep err | tail -5", "cat log | grep err", 5),
        ];
        for (command, head, lines) in cases {
            let (stripped, tail) = strip_streamable_tail(command)
                .unwrap_or_else(|| panic!("should strip trailing tail: {command}"));
            assert_eq!(stripped, head, "head mismatch for {command}");
            assert_eq!(tail.lines, lines, "line count mismatch for {command}");
        }
    }

    #[test]
    fn strip_streamable_tail_leaves_unrecognized_or_unsafe_forms_untouched() {
        let untouched = [
            "cargo build",
            "cargo build | tail -f",
            "cargo build | tail -c 100",
            "cargo build | tail -n +50",
            "cargo build | tail -50 log.txt",
            "cargo build | tail -5 | grep x",
            "cargo build | tail -q",
            "cargo build | head -50",
            "cargo build |& tail -5",
            "cargo build || tail -5",
            "(cargo build | tail -5)",
            "echo 'a | tail -5'",
            "echo setup && make | tail -20",
            "cd - && make | tail -20",
            "echo start ; make | tail -5",
            "set -o pipefail; cargo build | tail -5",
            "make | tail -5 & echo done",
        ];
        for command in untouched {
            assert!(
                strip_streamable_tail(command).is_none(),
                "should leave untouched: {command}"
            );
        }
    }

    #[test]
    fn output_tail_keeps_last_n_lines() {
        let tail = OutputTail { lines: 2 };
        assert_eq!(tail.apply("a\nb\nc\nd"), "c\nd");
        assert_eq!(tail.apply("only\none"), "only\none");
        assert_eq!(tail.apply("x\ny"), "x\ny");
        assert_eq!(tail.apply(""), "");
    }

    #[test]
    fn output_tail_zero_lines_is_empty() {
        assert_eq!(OutputTail { lines: 0 }.apply("a\nb\nc"), "");
    }
}
