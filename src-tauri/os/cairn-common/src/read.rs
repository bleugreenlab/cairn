use std::borrow::Cow;

use serde::{Deserialize, Serialize};

use crate::security::Sanitizer;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BodyFormat {
    Markdown,
    Rows,
    Diff,
    Log,
    Matches,
    Text,
    Image,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadSectionFormat {
    pub uri: String,
    pub body_format: BodyFormat,
    pub frame_lines: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NaturalUnit {
    Line,
    Match,
    File,
    Record,
    Turn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SegmentKind {
    File,
    Directory,
    Glob,
    Grep,
    Web,
    Resource,
    Image,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageBlock {
    pub mime_type: String,
    pub data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<usize>,
}

impl ImageBlock {
    pub fn inline(mime_type: impl Into<String>, data: impl Into<String>) -> Self {
        Self {
            mime_type: mime_type.into(),
            data: data.into(),
            uri: None,
            at: None,
        }
    }

    pub fn placed_at(mut self, at: usize) -> Self {
        self.at = Some(at);
        self
    }

    pub fn stored(
        mime_type: impl Into<String>,
        data: impl Into<String>,
        uri: impl Into<String>,
    ) -> Self {
        Self {
            mime_type: mime_type.into(),
            data: data.into(),
            uri: Some(uri.into()),
            at: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderedBlock<'a> {
    Text(&'a str),
    Image(&'a ImageBlock),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnchoredText {
    text: String,
    images: Vec<ImageBlock>,
}

impl AnchoredText {
    pub fn new(text: impl Into<String>, mut images: Vec<ImageBlock>) -> Self {
        let text = text.into();
        for image in &mut images {
            image.at = image.at.map(|at| floor_char_boundary(&text, at));
        }
        Self { text, images }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn images(&self) -> &[ImageBlock] {
        &self.images
    }

    pub fn images_mut(&mut self) -> &mut [ImageBlock] {
        &mut self.images
    }

    pub fn len(&self) -> usize {
        self.text.len()
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    pub fn push_str(&mut self, s: &str) {
        self.text.push_str(s);
    }

    pub fn prepend(&mut self, s: &str) {
        self.insert_str(0, s);
    }

    pub fn insert_str(&mut self, at: usize, s: &str) {
        let at = floor_char_boundary(&self.text, at);
        self.text.insert_str(at, s);
        for image in &mut self.images {
            if let Some(anchor) = image.at.as_mut() {
                if *anchor >= at {
                    *anchor += s.len();
                }
            }
        }
    }

    pub fn insert_before_image(&mut self, index: usize, s: &str) {
        let Some(at) = self.images.get(index).and_then(|image| image.at) else {
            self.push_str(s);
            return;
        };
        self.text.insert_str(at, s);
        for (other, image) in self.images.iter_mut().enumerate() {
            if let Some(anchor) = image.at.as_mut() {
                if *anchor > at || (*anchor == at && other >= index) {
                    *anchor += s.len();
                }
            }
        }
    }

    pub fn truncate(&mut self, len: usize) {
        let len = floor_char_boundary(&self.text, len);
        self.text.truncate(len);
        for image in &mut self.images {
            if let Some(anchor) = image.at.as_mut() {
                *anchor = (*anchor).min(len);
            }
        }
    }

    pub fn pin_trailing(&mut self) {
        let len = self.text.len();
        for image in &mut self.images {
            image.at.get_or_insert(len);
        }
    }

    pub fn append(&mut self, other: AnchoredText) {
        let base = self.text.len();
        self.text.push_str(&other.text);
        self.images
            .extend(other.images.into_iter().map(|mut image| {
                image.at = image.at.map(|at| at + base);
                image
            }));
    }

    pub fn elide_tail_biased(&mut self, budget: usize) {
        let Some(cut) = elision_cut(&self.text, budget) else {
            return;
        };
        let (text, tail_offset) = cut.apply(&self.text);
        for image in &mut self.images {
            if let Some(anchor) = image.at.as_mut() {
                *anchor = if *anchor <= cut.head_end {
                    *anchor
                } else if *anchor >= cut.tail_start {
                    *anchor - cut.tail_start + tail_offset
                } else {
                    tail_offset
                };
            }
        }
        self.text = text;
    }

    pub fn sanitize(&mut self, sanitizer: &mut Sanitizer<'_>) {
        let whole = match sanitizer.text(&self.text) {
            Cow::Borrowed(_) => return,
            Cow::Owned(whole) => whole,
        };
        let mut cuts: Vec<usize> = self
            .images
            .iter()
            .filter_map(|image| image.at)
            .map(|at| floor_char_boundary(&self.text, at))
            .collect();
        cuts.sort_unstable();
        cuts.dedup();
        if !cuts.is_empty() {
            let mut shadow = sanitizer.shadow();
            let mut pieces = String::with_capacity(whole.len());
            let mut moved = Vec::with_capacity(cuts.len());
            let mut start = 0;
            for &cut in &cuts {
                pieces.push_str(&shadow.text(&self.text[start..cut]));
                moved.push(pieces.len());
                start = cut;
            }
            pieces.push_str(&shadow.text(&self.text[start..]));
            let keeps_places = pieces == whole;
            for image in &mut self.images {
                image.at = match image.at {
                    Some(at) if keeps_places => cuts
                        .binary_search(&floor_char_boundary(&self.text, at))
                        .ok()
                        .map(|cut| moved[cut]),
                    _ => None,
                };
            }
        }
        self.text = whole;
    }

    fn placement(&self, image: &ImageBlock) -> Option<usize> {
        image
            .at
            .map(|at| floor_char_boundary(&self.text, at))
            .filter(|&at| at < self.text.len())
    }

    pub fn into_parts(self) -> (String, Vec<ImageBlock>) {
        let Self { text, mut images } = self;
        images.sort_by_key(|image| {
            image
                .at
                .map_or(usize::MAX, |at| floor_char_boundary(&text, at))
        });
        for image in &mut images {
            image.at = image
                .at
                .map(|at| floor_char_boundary(&text, at))
                .filter(|&at| at < text.len());
        }
        (text, images)
    }

    // WHY: model clients join a tool result's text parts with a newline, so each
    // split consumes one newline beside it to keep that join equal to the text.
    pub fn blocks(&self) -> Vec<OrderedBlock<'_>> {
        let len = self.text.len();
        let mut order: Vec<(Option<usize>, &ImageBlock)> = self
            .images
            .iter()
            .map(|image| (self.placement(image), image))
            .collect();
        order.sort_by_key(|(placement, _)| placement.unwrap_or(usize::MAX));
        let split = order.partition_point(|(placement, _)| placement.is_some());
        let (placed, trailing) = order.split_at(split);

        let mut blocks = Vec::with_capacity(2 * placed.len() + trailing.len() + 1);
        if placed.is_empty() {
            blocks.push(OrderedBlock::Text(&self.text));
        } else {
            let mut pieces: Vec<(usize, usize)> = Vec::new();
            let mut groups: Vec<&[(Option<usize>, &ImageBlock)]> = Vec::new();
            let mut start = 0;
            let mut first = 0;
            while first < placed.len() {
                let anchor = placed[first].0;
                let end = first
                    + placed[first..]
                        .iter()
                        .take_while(|(placement, _)| *placement == anchor)
                        .count();
                let at = anchor.unwrap_or(len);
                pieces.push((start, at));
                groups.push(&placed[first..end]);
                start = at;
                first = end;
            }
            pieces.push((start, len));

            let bytes = self.text.as_bytes();
            for split in 0..groups.len() {
                let (before_start, before_end) = pieces[split];
                let (after_start, after_end) = pieces[split + 1];
                if before_start == before_end || after_start == after_end {
                    continue;
                }
                if bytes[before_end - 1] == b'\n' {
                    pieces[split].1 -= 1;
                } else if bytes[after_start] == b'\n' {
                    pieces[split + 1].0 += 1;
                }
            }

            for (index, &(start, end)) in pieces.iter().enumerate() {
                if start < end {
                    blocks.push(OrderedBlock::Text(&self.text[start..end]));
                }
                if let Some(group) = groups.get(index) {
                    blocks.extend(group.iter().map(|(_, image)| OrderedBlock::Image(image)));
                }
            }
        }
        blocks.extend(trailing.iter().map(|(_, image)| OrderedBlock::Image(image)));
        blocks
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Affordance {
    pub kind: SegmentKind,
    pub block: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<AffordanceSpec>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub full_ref: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full_requested: bool,
}

impl Affordance {
    pub fn text(kind: SegmentKind, block: impl Into<String>) -> Self {
        Self {
            kind,
            block: block.into(),
            spec: None,
            full_ref: String::new(),
            full_requested: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AffordanceSpec {
    pub kind: String,
    pub name: String,
    pub links: Vec<LinkSpec>,
    pub filters: Vec<FilterSpec>,
    pub actions: Vec<ActionSpec>,
    #[serde(default, skip_serializing_if = "ActionFacts::is_empty")]
    pub facts: ActionFacts,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposing_thread: Option<String>,
}

impl ActionFacts {
    pub fn is_empty(&self) -> bool {
        self.proposing_thread.is_none()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadCaller {
    pub is_agent: bool,
    pub acting_thread: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ActionAuthority {
    #[default]
    Anyone,
    OperatorApproval {
        when: String,
        after: String,
    },
    OperatorOnly,
    ProposingThread,
}

impl ActionAuthority {
    pub fn is_anyone(&self) -> bool {
        matches!(self, ActionAuthority::Anyone)
    }

    pub fn label_clause(&self) -> String {
        match self {
            ActionAuthority::Anyone => String::new(),
            ActionAuthority::OperatorApproval { when, after } => {
                format!("{when}{}{after}", crate::contract::OPERATOR_WAIT_CLAUSE)
            }
            ActionAuthority::OperatorOnly => " (operator only, in the desktop app)".to_string(),
            ActionAuthority::ProposingThread => " (proposing thread only)".to_string(),
        }
    }

    pub fn tag(&self) -> Option<&'static str> {
        match self {
            ActionAuthority::Anyone => None,
            ActionAuthority::OperatorApproval { .. } => Some("operator approval"),
            ActionAuthority::OperatorOnly => Some("operator"),
            ActionAuthority::ProposingThread => Some("proposing thread"),
        }
    }

    pub fn closed_to(&self, caller: &ReadCaller, facts: &ActionFacts) -> bool {
        match self {
            ActionAuthority::Anyone | ActionAuthority::OperatorApproval { .. } => false,
            ActionAuthority::OperatorOnly => caller.is_agent,
            ActionAuthority::ProposingThread => match &facts.proposing_thread {
                Some(proposer) => {
                    caller.is_agent && caller.acting_thread.as_deref() != Some(proposer.as_str())
                }
                None => false,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkSpec {
    pub label: String,
    pub uri_template: String,
    pub uri: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilterSpec {
    pub key: String,
    pub values: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionSpec {
    pub label: String,
    pub mode: String,
    pub uri_template: String,
    pub uri: Option<String>,
    pub required: Vec<KeyInfo>,
    pub optional: Vec<KeyInfo>,
    pub example: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guidance: Option<String>,
    #[serde(default, skip_serializing_if = "ActionAuthority::is_anyone")]
    pub authority: ActionAuthority,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyInfo {
    pub key: String,
    pub ty: String,
    pub note: String,
    pub aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub body_format: BodyFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frame_lines: Option<usize>,
    pub uri: String,
    pub kind: SegmentKind,
    pub natural_unit: NaturalUnit,
    pub total_units: Option<usize>,
    pub shown_units: usize,
    pub offset: usize,
    pub limit: Option<usize>,
    pub match_count: Option<usize>,
    pub file_count: Option<usize>,
    pub unit_noun: Option<String>,
    #[serde(default)]
    pub grep_shown: Option<usize>,
    #[serde(default)]
    pub record_prelude_lines: Option<usize>,
    #[serde(default)]
    pub more_records: bool,
    #[serde(skip)]
    pub unit_ends: Option<Vec<usize>>,
    #[serde(skip)]
    pub reread_smaller: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continue_at: Option<String>,
    pub truncated: bool,
    pub char_continuation: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub image_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adjustments: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl SegmentMeta {
    pub fn new(
        uri: impl Into<String>,
        kind: SegmentKind,
        natural_unit: NaturalUnit,
        body_format: BodyFormat,
    ) -> Self {
        Self {
            body_format,
            frame_lines: None,
            uri: uri.into(),
            kind,
            natural_unit,
            total_units: None,
            shown_units: 0,
            offset: 0,
            limit: None,
            match_count: None,
            file_count: None,
            unit_noun: None,
            grep_shown: None,
            record_prelude_lines: None,
            more_records: false,
            unit_ends: None,
            reread_smaller: false,
            revision: None,
            continuation: None,
            continue_at: None,
            truncated: false,
            char_continuation: false,
            image_count: 0,
            adjustments: Vec::new(),
            elapsed_ms: None,
            notes: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadSegment {
    pub body: String,
    pub affordance: Option<Affordance>,
    pub images: Vec<ImageBlock>,
    pub history: Option<String>,
    pub meta: SegmentMeta,
}

impl ReadSegment {
    pub fn text(body: impl Into<String>, meta: SegmentMeta) -> Self {
        Self {
            body: body.into(),
            affordance: None,
            images: Vec::new(),
            history: None,
            meta,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadBatchEnvelope {
    pub text: String,
    pub images: Vec<ImageBlock>,
    pub segments: Vec<SegmentMeta>,
    #[serde(default)]
    pub affordances: Vec<Affordance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bodies: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunBatchEnvelope {
    pub text: String,
    pub images: Vec<ImageBlock>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub invalid_input: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Vec<serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub over_ceiling: Option<OverCeiling>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<RunItemStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<RunItemStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<BatchHandle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_summary: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchHandle {
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun_of: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub patches: usize,
}

pub fn append_run_timeout(text: &mut String, timeout: Option<&str>) {
    if let Some(timeout) = timeout {
        text.push_str("\n\n<run-timeout>\n");
        text.push_str(timeout);
        text.push_str("\n</run-timeout>");
    }
}

impl RunBatchEnvelope {
    pub fn text(text: String) -> Self {
        Self {
            text,
            images: Vec::new(),
            invalid_input: false,
            data: None,
            over_ceiling: None,
            items: Vec::new(),
            batch: None,
            handle: None,
            timeout_summary: None,
        }
    }

    pub fn presented(self) -> (String, Vec<ImageBlock>) {
        let mut text = self.text;
        // WHY: a model's reply already ends in its call's address; a script's or a cell's does not.
        let address = self
            .handle
            .and_then(|handle| crate::run_contract::with_batch_address(&text, &handle.uri));
        append_run_timeout(&mut text, self.timeout_summary.as_deref());
        text.push_str(&address.unwrap_or_default());
        AnchoredText::new(text, self.images).into_parts()
    }

    pub fn is_error(&self) -> bool {
        self.invalid_input
            || self.items.iter().any(|item| !item.succeeded)
            || self.batch.as_ref().is_some_and(|batch| !batch.succeeded)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunItemEnd {
    Exited,
    TimedOut,
    Killed,
    Cancelled,
    Lost,
    NotRun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunItemStatus {
    pub exit_code: Option<i32>,
    pub ended: RunItemEnd,
    pub succeeded: bool,
}

impl RunItemStatus {
    pub fn failed(ended: RunItemEnd) -> Self {
        Self {
            exit_code: None,
            ended,
            succeeded: false,
        }
    }
}

pub fn run_failure_summary(items: &[RunItemStatus]) -> Option<String> {
    let failed: Vec<String> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| !item.succeeded && item.ended != RunItemEnd::NotRun)
        .map(|(index, item)| format!("item {} {}", index + 1, ending_phrase(item)))
        .collect();
    let not_run: Vec<String> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.ended == RunItemEnd::NotRun)
        .map(|(index, _)| format!("item {}", index + 1))
        .collect();
    if failed.is_empty() && not_run.is_empty() {
        return None;
    }
    let mut line = format!(
        "{} of {} item{} failed",
        failed.len(),
        items.len(),
        if items.len() == 1 { "" } else { "s" }
    );
    if !failed.is_empty() {
        line.push_str(&format!(": {}", failed.join(", ")));
    }
    if !not_run.is_empty() {
        line.push_str(&format!(
            "{}{} did not run",
            if failed.is_empty() { ": " } else { "; " },
            not_run.join(", ")
        ));
    }
    line.push('.');
    Some(line)
}

fn ending_phrase(item: &RunItemStatus) -> String {
    match (item.ended, item.exit_code) {
        (RunItemEnd::Exited, Some(code)) => format!("exited {code}"),
        (RunItemEnd::Exited, None) => "failed".to_string(),
        (RunItemEnd::TimedOut, _) => "timed out".to_string(),
        (RunItemEnd::Killed, _) => "was killed".to_string(),
        (RunItemEnd::Cancelled, _) => "was cancelled".to_string(),
        (RunItemEnd::Lost, _) => "was lost".to_string(),
        (RunItemEnd::NotRun, _) => "did not run".to_string(),
    }
}

pub fn failed_run_items(text: &str) -> Option<Vec<usize>> {
    let line = text.lines().next()?;
    let (head, rest) = line.split_once(" failed")?;
    let mut words = head.split(' ');
    let (failed, of, total, noun) = (words.next()?, words.next()?, words.next()?, words.next()?);
    let counted = failed.parse::<usize>().is_ok() && total.parse::<usize>().is_ok();
    if !counted || of != "of" || !noun.starts_with("item") || words.next().is_some() {
        return None;
    }
    let mut indices = Vec::new();
    let mut tokens = rest.split([' ', ',', ';', ':']);
    while let Some(token) = tokens.next() {
        if token == "item" {
            if let Some(position) = tokens.next().and_then(|n| n.parse::<usize>().ok()) {
                indices.push(position.saturating_sub(1));
            }
        }
    }
    Some(indices)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverCeiling {
    pub ceiling_bytes: usize,
    pub batch_ceiling_bytes: usize,
    pub items: Vec<OverCeilingItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverCeilingItem {
    pub index: usize,
    pub header: String,
    pub bytes: usize,
}

// WHY: command output is read end-first (error summaries, test failures, exit
// codes), so most of an elided body's budget keeps the tail.
const ELIDED_HEAD_PERCENT: usize = 15;

const ELISION_MARKER_RESERVE: usize = 96;

pub fn elide_tail_biased(body: &str, budget: usize) -> String {
    match elision_cut(body, budget) {
        Some(cut) => cut.apply(body).0,
        None => body.to_string(),
    }
}

pub fn split_tail_biased(body: &str, budget: usize) -> Option<(&str, &str)> {
    elision_cut(body, budget).map(|cut| (&body[..cut.head_end], &body[cut.tail_start..]))
}

struct ElisionCut {
    head_end: usize,
    tail_start: usize,
}

impl ElisionCut {
    fn apply(&self, body: &str) -> (String, usize) {
        let elided = &body[self.head_end..self.tail_start];
        let elided_chars = elided.len();
        let elided_lines = elided.matches('\n').count();
        let head = &body[..self.head_end];
        let tail = &body[self.tail_start..];
        let head_sep = if head.is_empty() || head.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        let text = format!(
            "{head}{head_sep}--- elided {elided_lines} lines / {elided_chars} chars; tail kept below ---\n{tail}"
        );
        let tail_offset = text.len() - tail.len();
        (text, tail_offset)
    }
}

fn elision_cut(body: &str, budget: usize) -> Option<ElisionCut> {
    if body.len() <= budget {
        return None;
    }
    let content_budget = budget.saturating_sub(ELISION_MARKER_RESERVE);
    let head_budget = content_budget * ELIDED_HEAD_PERCENT / 100;
    let tail_budget = content_budget.saturating_sub(head_budget);

    let head_end = floor_char_boundary(body, head_budget);
    let head_end = body[..head_end]
        .rfind('\n')
        .map(|i| i + 1)
        .unwrap_or(head_end);

    let raw_tail_start = body.len().saturating_sub(tail_budget);
    let mut tail_start = ceil_char_boundary(body, raw_tail_start).max(head_end);

    if tail_start > head_end {
        if let Some(rel) = body[tail_start..].find('\n') {
            let line_start = tail_start + rel + 1;
            if line_start < body.len() {
                tail_start = line_start;
            }
        }
    }

    Some(ElisionCut {
        head_end,
        tail_start,
    })
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elision_preserves_a_trailing_note() {
        let note = "Command still running; detached to \
            cairn://p/cairn/1632/1/builder/terminal/run-1 — readable and killable there.";
        let body = format!("{}\n\n{}", "p".repeat(50_000), note);
        let capped = elide_tail_biased(&body, 4_000);
        assert!(capped.len() <= 4_000);
        assert!(
            capped.ends_with(note),
            "the trailing note must survive the cap"
        );
    }

    #[test]
    fn elision_starts_the_tail_on_a_complete_line() {
        let lines: Vec<String> = (0..4_000)
            .map(|i| format!("{}-entry", 90_000 + i * 7))
            .collect();
        let body = lines.join("\n");
        let capped = elide_tail_biased(&body, 2_000);
        let tail = capped
            .split_once("tail kept below ---\n")
            .map(|(_, t)| t)
            .expect("elision marker present");
        let first_tail_line = tail.lines().next().expect("a tail line");
        assert!(
            lines.iter().any(|l| l == first_tail_line),
            "first tail line {first_tail_line:?} is not a complete source line"
        );
    }

    #[test]
    fn elision_is_multibyte_boundary_safe() {
        let body = "é".repeat(40_000);
        let capped = elide_tail_biased(&body, 5_000);
        assert!(capped.len() <= 5_000);
    }

    fn image(data: &str) -> ImageBlock {
        ImageBlock::inline("image/png", data)
    }

    fn shape(anchored: &AnchoredText) -> Vec<String> {
        anchored
            .blocks()
            .into_iter()
            .map(|block| match block {
                OrderedBlock::Text(text) => format!("T:{text}"),
                OrderedBlock::Image(image) => format!("I:{}", image.data),
            })
            .collect()
    }

    fn joined(anchored: &AnchoredText) -> String {
        anchored
            .blocks()
            .into_iter()
            .filter_map(|block| match block {
                OrderedBlock::Text(text) => Some(text),
                OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn a_text_only_result_is_one_text_block_even_when_empty() {
        assert_eq!(shape(&AnchoredText::new("hello", vec![])), ["T:hello"]);
        assert_eq!(shape(&AnchoredText::new("", vec![])), ["T:"]);
    }

    #[test]
    fn trailing_images_keep_the_shape_results_had_before_anchors() {
        let anchored = AnchoredText::new("tree", vec![image("a"), image("b")]);
        assert_eq!(shape(&anchored), ["T:tree", "I:a", "I:b"]);
        let alone = AnchoredText::new("", vec![image("a")]);
        assert_eq!(shape(&alone), ["T:", "I:a"]);
        let pinned = AnchoredText::new("tree", vec![image("a").placed_at(4)]);
        assert_eq!(shape(&pinned), ["T:tree", "I:a"]);
    }

    #[test]
    fn an_image_before_its_text_comes_first() {
        let anchored = AnchoredText::new("caption", vec![image("a").placed_at(0)]);
        assert_eq!(shape(&anchored), ["I:a", "T:caption"]);
        assert_eq!(joined(&anchored), "caption");
    }

    #[test]
    fn an_image_between_texts_splits_them_and_consumes_one_newline() {
        let anchored = AnchoredText::new("before\nafter", vec![image("a").placed_at(7)]);
        assert_eq!(shape(&anchored), ["T:before", "I:a", "T:after"]);
        assert_eq!(joined(&anchored), anchored.text());

        let anchored = AnchoredText::new("before\nafter", vec![image("a").placed_at(6)]);
        assert_eq!(shape(&anchored), ["T:before", "I:a", "T:after"]);
        assert_eq!(joined(&anchored), anchored.text());

        let anchored = AnchoredText::new("before\n\nafter", vec![image("a").placed_at(7)]);
        assert_eq!(shape(&anchored), ["T:before", "I:a", "T:\nafter"]);
        assert_eq!(joined(&anchored), anchored.text());
    }

    #[test]
    fn images_sharing_an_anchor_keep_their_order() {
        let anchored = AnchoredText::new(
            "x\ny",
            vec![image("b").placed_at(2), image("t"), image("c").placed_at(2)],
        );
        assert_eq!(shape(&anchored), ["T:x", "I:b", "I:c", "T:y", "I:t"]);
    }

    #[test]
    fn the_join_is_off_by_one_newline_only_where_the_rule_says() {
        let bare = AnchoredText::new("ab", vec![image("a").placed_at(1)]);
        assert_eq!(shape(&bare), ["T:a", "I:a", "T:b"]);
        assert_eq!(joined(&bare), "a\nb");
        let lone = AnchoredText::new(
            "a\n\nb",
            vec![image("a").placed_at(2), image("b").placed_at(3)],
        );
        assert_eq!(shape(&lone), ["T:a", "I:a", "I:b", "T:b"]);
        assert_eq!(joined(&lone), "a\nb");
    }

    #[test]
    fn anchors_are_clamped_and_floored_to_char_boundaries() {
        let anchored = AnchoredText::new(
            "éx",
            vec![image("a").placed_at(1), image("b").placed_at(99)],
        );
        assert_eq!(anchored.images()[0].at, Some(0));
        assert_eq!(anchored.images()[1].at, Some(3));
        let (text, images) = anchored.into_parts();
        assert_eq!(text, "éx");
        assert_eq!(images[0].at, Some(0));
        assert_eq!(images[1].at, None);
    }

    #[test]
    fn into_parts_orders_images_by_place_with_trailing_last() {
        let anchored = AnchoredText::new(
            "one\ntwo\n",
            vec![image("t"), image("b").placed_at(4), image("a").placed_at(0)],
        );
        let (_, images) = anchored.into_parts();
        let order: Vec<_> = images.iter().map(|image| image.data.as_str()).collect();
        assert_eq!(order, ["a", "b", "t"]);
        assert_eq!(images[2].at, None);
    }

    #[test]
    fn edits_keep_every_anchor_on_the_text_it_named() {
        let mut anchored =
            AnchoredText::new("body\nmore", vec![image("a").placed_at(5), image("t")]);
        anchored.prepend("=== h ===\n");
        assert_eq!(anchored.images()[0].at, Some(15));
        assert!(anchored.text()[15..].starts_with("more"));
        anchored.push_str("\nnote");
        assert_eq!(anchored.images()[0].at, Some(15));
        assert_eq!(anchored.images()[1].at, None);
        anchored.insert_str(15, "X");
        assert!(anchored.text()[16..].starts_with("more"));
        anchored.truncate(12);
        assert_eq!(anchored.images()[0].at, Some(12));

        let mut pinned = AnchoredText::new("out", vec![image("t")]);
        pinned.pin_trailing();
        pinned.push_str("\nnext");
        assert_eq!(shape(&pinned), ["T:out", "I:t", "T:next"]);
    }

    #[test]
    fn append_rebases_the_other_text_and_keeps_its_trailing_images_trailing() {
        let mut batch = AnchoredText::new("first", vec![image("p")]);
        batch.pin_trailing();
        batch.push_str("\n");
        batch.append(AnchoredText::new(
            "x\ny",
            vec![image("a").placed_at(2), image("t")],
        ));
        assert_eq!(batch.text(), "first\nx\ny");
        assert_eq!(
            shape(&batch),
            ["T:first", "I:p", "T:x", "I:a", "T:y", "I:t"]
        );
        assert_eq!(joined(&batch), batch.text());
    }

    #[test]
    fn insert_before_image_lands_between_it_and_what_precedes_it() {
        let mut anchored = AnchoredText::new(
            "x\ny",
            vec![image("a").placed_at(2), image("b").placed_at(2)],
        );
        anchored.insert_before_image(0, "A\n");
        anchored.insert_before_image(1, "B\n");
        assert_eq!(anchored.text(), "x\nA\nB\ny");
        assert_eq!(shape(&anchored), ["T:x\nA", "I:a", "T:B", "I:b", "T:y"]);
        assert_eq!(joined(&anchored), anchored.text());

        let mut trailing = AnchoredText::new("x", vec![image("t")]);
        trailing.insert_before_image(0, "\ncite");
        assert_eq!(trailing.text(), "x\ncite");
    }

    #[test]
    fn elision_keeps_every_image_and_remaps_its_anchor() {
        let lines: Vec<String> = (0..2_000).map(|i| format!("line-{i}")).collect();
        let body = lines.join("\n");
        let head_line = body.find("line-1\n").unwrap();
        let middle_line = body.find("line-1000\n").unwrap();
        let tail_line = body.find("line-1999").unwrap();
        let mut anchored = AnchoredText::new(
            body.clone(),
            vec![
                image("head").placed_at(head_line),
                image("middle").placed_at(middle_line),
                image("tail").placed_at(tail_line),
                image("trailing"),
            ],
        );
        anchored.elide_tail_biased(4_000);
        let text = anchored.text();
        assert_eq!(
            text,
            elide_tail_biased(&body, 4_000),
            "text elides as before"
        );
        let at = |data: &str| {
            anchored
                .images()
                .iter()
                .find(|image| image.data == data)
                .and_then(|image| image.at)
        };
        assert!(text[at("head").unwrap()..].starts_with("line-1\n"));
        let marker_end =
            text.find("tail kept below ---\n").unwrap() + "tail kept below ---\n".len();
        assert_eq!(
            at("middle"),
            Some(marker_end),
            "an elided image moves to the tail's start"
        );
        assert!(text[at("tail").unwrap()..].starts_with("line-1999"));
        assert_eq!(at("trailing"), None);
        assert_eq!(anchored.images().len(), 4);
        assert_eq!(joined(&anchored), anchored.text());
    }

    const SECRET: &str = "sk-live-Qa9Zm2Xp7Lr4Wd3Ty8Uv5Kn0Hb6Jc1";

    fn sanitizer() -> (
        crate::security::registry::SecretRegistry,
        Sanitizer<'static>,
    ) {
        use crate::security::{SecretCategory, SecretId, SecretMaterial};
        let registry = crate::security::registry::SecretRegistry::new();
        registry
            .register(
                SecretId::new("test"),
                SecretCategory::CallbackCredential,
                "unit test",
                SecretMaterial::from_string(SECRET.to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        let sanitizer = Sanitizer::with_snapshot(registry.snapshot(), None);
        (registry, sanitizer)
    }

    #[test]
    fn redaction_keeps_every_image_beside_the_text_it_was_placed_against() {
        let (_registry, mut sanitizer) = sanitizer();
        let text = format!("TOKEN={SECRET}\n=== look ===\ncite\nits description");
        let at = text.find("its description").unwrap();
        let mut anchored = AnchoredText::new(text, vec![image("a").placed_at(at), image("t")]);
        anchored.sanitize(&mut sanitizer);
        assert!(!anchored.text().contains(SECRET));
        assert!(
            sanitizer.detections().has_exact(),
            "the real pass records the match"
        );
        assert_eq!(
            shape(&anchored),
            [
                "T:TOKEN=[REDACTED]\n=== look ===\ncite",
                "I:a",
                "T:its description",
                "I:t"
            ]
        );
        assert_eq!(joined(&anchored), anchored.text());

        let text = format!("cite\nits description {SECRET}");
        let mut anchored = AnchoredText::new(text, vec![image("a").placed_at(5)]);
        anchored.sanitize(&mut sanitizer);
        assert_eq!(anchored.images()[0].at, Some(5));
    }

    #[test]
    fn redaction_with_nothing_to_redact_leaves_everything_alone() {
        let (_registry, mut sanitizer) = sanitizer();
        let before = AnchoredText::new("cite\nits description", vec![image("a").placed_at(5)]);
        let mut after = before.clone();
        after.sanitize(&mut sanitizer);
        assert_eq!(after, before);
        assert!(sanitizer.detections().is_empty());
    }

    #[test]
    fn a_credential_straddling_an_anchor_is_redacted_whole_and_the_image_trails() {
        let (_registry, mut sanitizer) = sanitizer();
        let text = format!("key {SECRET} end");
        let mut anchored = AnchoredText::new(text, vec![image("a").placed_at(10)]);
        anchored.sanitize(&mut sanitizer);
        assert_eq!(anchored.text(), "key [REDACTED] end");
        assert_eq!(anchored.images()[0].at, None);
    }

    #[test]
    fn an_image_without_an_anchor_decodes_as_trailing() {
        let old = r#"{"mime_type":"image/png","data":"b64"}"#;
        let decoded: ImageBlock = serde_json::from_str(old).unwrap();
        assert_eq!(decoded, image("b64"));
        assert_eq!(serde_json::to_string(&decoded).unwrap(), old);
        let placed = serde_json::to_string(&image("b64").placed_at(3)).unwrap();
        assert_eq!(
            serde_json::from_str::<ImageBlock>(&placed).unwrap().at,
            Some(3)
        );
    }
}

#[cfg(test)]
mod run_failure_summary_tests {
    use super::*;

    fn status(exit_code: Option<i32>, ended: RunItemEnd, succeeded: bool) -> RunItemStatus {
        RunItemStatus {
            exit_code,
            ended,
            succeeded,
        }
    }

    #[test]
    fn the_summary_reads_back_as_the_items_it_names() {
        let items = [
            status(Some(0), RunItemEnd::Exited, true),
            status(Some(1), RunItemEnd::Exited, false),
            status(None, RunItemEnd::TimedOut, false),
            status(None, RunItemEnd::NotRun, false),
        ];
        let summary = run_failure_summary(&items).unwrap();
        assert_eq!(
            summary,
            "2 of 4 items failed: item 2 exited 1, item 3 timed out; item 4 did not run."
        );
        let text = format!("{summary}\n\nRan on **bbs** (linux). item 9 of the log");
        assert_eq!(failed_run_items(&text), Some(vec![1, 2, 3]));
    }

    #[test]
    fn a_batch_that_did_not_fail_has_no_summary_to_read() {
        assert_eq!(
            run_failure_summary(&[status(Some(0), RunItemEnd::Exited, true)]),
            None
        );
        assert_eq!(failed_run_items("Ran on **bbs** (linux). Took 1s."), None);
        assert_eq!(failed_run_items("Run cancelled before it finished."), None);
        assert_eq!(failed_run_items("3 tests failed"), None);
    }
}
