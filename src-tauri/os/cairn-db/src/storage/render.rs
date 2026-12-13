//! Shared view/render layer for batch reads, plus the archived-file render seam.
//!
//! Moved down from the mcp read handler into `storage` so `storage` carries no
//! upward edge into the mcp layer (it will later descend into `cairn-db`); the mcp read
//! layer re-exports it under the original `view` name so its consumers compile
//! unchanged. This module is the single source of truth for turning a produced
//! [`ReadSegment`] into its final
//! text block: budget truncation on line boundaries, the single-huge-line
//! character-fallback continuation (the dead-end fix), the always-valid continue
//! footer, and the enriched `=== uri [suffix] ===` header. The per-source line
//! extraction (numbered file text vs plain web/resource markdown) is thin and
//! lives with the producers; everything that was previously duplicated in the
//! cairn-cmd composer lives here.

use cairn_common::query::{encode_query_params, split_target_query, QueryParam};
use cairn_common::token_meter::{Cut, TokenMeter};
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::OnceLock;

use cairn_common::read::{
    Affordance, ImageBlock, NaturalUnit, ReadBatchEnvelope, ReadSegment, SegmentKind, SegmentMeta,
};

/// Build an `Error`-kind segment carrying an inline failure message for one
/// target. A producer error never aborts a batch — it shows in place. Lives here
/// beside the view layer (moved down from the mcp read handler) so `storage`
/// reconstruction can build the same labeled-coordinate stub segments the live
/// read builds, without an upward edge into the mcp layer.
pub fn error_segment(uri: impl Into<String>, message: impl Into<String>) -> ReadSegment {
    ReadSegment::text(
        message.into(),
        SegmentMeta::new(
            uri,
            SegmentKind::Error,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        ),
    )
}

/// The render seam for an archived read's file bytes.
///
/// Archival reconstruction lives in `storage` (it will descend into `cairn-db`),
/// but reproducing a read's rendered [`ReadSegment`] requires the mcp read
/// layer's byte renderers and in-process ast-grep/outline machinery, which sit
/// above `storage`. The mcp layer registers an implementation at `Orchestrator`
/// construction; reconstruction calls it through this registry. All boundary
/// types already live in [`cairn_common::read`], so the seam is clean both ways.
pub trait ArchivedFileRenderer: Send + Sync {
    /// `composition` selects which era's read composition the segment is
    /// produced under; the live read and the archival writer always pass
    /// [`ReadComposition::Current`].
    fn produce_archived_file_segment(
        &self,
        target: &str,
        bytes: &[u8],
        composition: ReadComposition,
    ) -> Result<ReadSegment, String>;

    /// Whether any blob could ever reproduce `target`, decided from the target
    /// alone: no bytes, no object store. `Err` names the refusing shape (a
    /// `?branch` read, an `issue_history` request, a multi-file walk), and
    /// [`Self::produce_archived_file_segment`] refuses exactly these targets,
    /// so a caller that asks first never resolves a coordinate it cannot use.
    fn archived_target_support(&self, target: &str) -> Result<(), String>;
}

/// Which era's read composition an archived read is re-rendered under.
///
/// The archival rewrite recorded `content_render_sha` over the bytes the agent
/// saw, and discarded them only after its own reconstruction reproduced them
/// exactly. A reconstruction that no longer matches therefore means today's
/// composition differs from the one the archiving build ran, not that the data
/// is lost: the older composition is still fully determined and can be run
/// again, with the recorded sha as the oracle.
///
/// This is a frozen decoder for old rows, not a second live renderer: nothing
/// but reconstruction ever asks for an era other than `Current`. Delete
/// `Summer2026` once every gitcoord row has been packed with verified bytes and
/// its hot row evicted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadComposition {
    /// What the live read renders now.
    Current,
    /// The composition of the June and July 2026 builds that archived the first
    /// gitcoord reads, as it stood before `fca088e48` (cairn/6792). A content
    /// grep prints `name:N:text` on every row rather than under a heading,
    /// `head_limit` caps output lines (context included) rather than matches, and
    /// the header counts what the capped body shows with no window footer. The
    /// fair-share estimate is the character formula of that era, with no
    /// reservation for affordance blocks.
    Summer2026,
}

static ARCHIVED_FILE_RENDERER: OnceLock<&'static dyn ArchivedFileRenderer> = OnceLock::new();

/// Register the archived-file renderer. Idempotent (first writer wins); the mcp
/// read layer calls this at every `Orchestrator` construction. A binary that
/// reconstructs archived reads WITHOUT registering a renderer degrades every
/// archived read to a labeled coordinate stub — never a panic.
pub fn set_archived_file_renderer(renderer: &'static dyn ArchivedFileRenderer) {
    let _ = ARCHIVED_FILE_RENDERER.set(renderer);
}

/// The registered archived-file renderer, or `None` when none has been
/// registered (reconstruction then degrades archived reads to stubs).
pub(crate) fn archived_file_renderer() -> Option<&'static dyn ArchivedFileRenderer> {
    ARCHIVED_FILE_RENDERER.get().copied()
}

fn metadata_elision(kind: &str, ceiling: usize) -> String {
    format!(
        "[cairn: {kind} omitted to keep this read below the {ceiling}-byte client delivery limit]"
    )
}

fn bounded_uri_label(uri: &str) -> String {
    const MAX_URI_BYTES: usize = 512;
    if uri.len() <= MAX_URI_BYTES {
        return uri.to_string();
    }
    let end = safe_char_boundary(uri, MAX_URI_BYTES);
    format!("{}…", &uri[..end])
}

/// How much of each target a composed read may carry, chosen by whoever the
/// read is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadBudget {
    /// The calling backend's declared client delivery limit, shared fairly
    /// across targets, with a continue footer for whatever did not fit.
    /// Tokens guide water-filling, not a separate context-saving cap.
    Context { byte_ceiling: usize },
    /// [`Self::Context`] for a caller that frames the composed segments with
    /// up to `frame_bytes` of its own text: a `run` item served as a read,
    /// whose result carries item headers and labels the read did not. The
    /// composed text keeps that much under the client byte ceiling, so the
    /// framed result still lands below it.
    FramedContext {
        byte_ceiling: usize,
        frame_bytes: usize,
    },
    /// The read lands in code that parses it, with no context window to protect.
    /// The caller's explicit window is the only content bound.
    Whole,
}

/// The per-item ceiling for command output returned to code. Reads do not
/// share this bound: a read names content, rather than a process's output.
pub const WHOLE_RUN_ITEM_BYTE_CEILING: usize = 8 << 20;

/// Counts bytes as tokens. The whole-read composer's meter, where nothing is
/// cut and counting only has to be cheap, and the tests' deterministic one.
pub(crate) struct ByteMeter;

impl TokenMeter for ByteMeter {
    fn count(&self, text: &str) -> u32 {
        text.len().try_into().unwrap_or(u32::MAX)
    }

    fn cut(&self, text: &str, budget: u32) -> Cut {
        let byte_offset = safe_char_boundary(text, (budget as usize).min(text.len()));
        Cut {
            byte_offset,
            tokens: byte_offset.try_into().unwrap_or(u32::MAX),
        }
    }
}

/// Bytes a windowed cut reads past the expected cut point, on top of a quarter
/// of the expected span.
const CUT_WINDOW_SLACK: u64 = 1024;

/// One composition's meter: the caller's [`TokenMeter`], plus a memo of what it
/// has measured of the segment bodies the composition borrows.
///
/// A composition renders each body many times over: once per probe of the
/// byte-ceiling search, and once per pass of [`render_with`]'s shrinking loop.
/// Without the memo every pass recounts the whole body, and without
/// [`Self::body_cut`]'s window every cut tokenizes the whole body as well, which
/// on a large read is seconds of metering before anything renders.
///
/// Entries are keyed by a text's address and length. That is sound because
/// every keyed text is borrowed for `'t`, which is invariant, so no other text
/// can occupy that address while the memo can still be asked about it.
/// Transient texts such as headers and candidates go through [`Self::count`]
/// unmemoized.
struct Metering<'t, 'm> {
    meter: &'m dyn TokenMeter,
    counts: RefCell<HashMap<(usize, usize), u32>>,
    cuts: RefCell<HashMap<(usize, usize, u32), Cut>>,
    borrowed: PhantomData<Cell<&'t str>>,
}

fn text_key(text: &str) -> (usize, usize) {
    (text.as_ptr() as usize, text.len())
}

impl<'t, 'm> Metering<'t, 'm> {
    fn new(meter: &'m dyn TokenMeter) -> Self {
        Self {
            meter,
            counts: RefCell::default(),
            cuts: RefCell::default(),
            borrowed: PhantomData,
        }
    }

    /// Count a text that lives only for this call.
    fn count(&self, text: &str) -> u32 {
        self.meter.count(text)
    }

    /// Count a borrowed body text, once per composition.
    fn body_tokens(&self, text: &'t str) -> u32 {
        let key = text_key(text);
        if let Some(tokens) = self.counts.borrow().get(&key) {
            return *tokens;
        }
        let tokens = self.meter.count(text);
        self.counts.borrow_mut().insert(key, tokens);
        tokens
    }

    /// The meter's cut of a borrowed body text, taken over a prefix window of
    /// it rather than the whole text.
    ///
    /// A meter's `cut` costs time in proportion to the text it is handed, not
    /// to the budget, so cutting a megabyte body to a few thousand tokens would
    /// otherwise pay for the megabyte. The window is sized from the text's mean
    /// density and doubled until the cut lands with an eighth of the window
    /// still ahead of it, far enough that where the window ends does not decide
    /// the cut for ordinary text. Either way a prefix of the window is the same
    /// string as that prefix of the text, so the cut keeps the meter's contract.
    fn body_cut(&self, text: &'t str, budget: u32) -> Cut {
        let tokens = u64::from(self.body_tokens(text).max(1));
        let expected = (u64::from(budget) + 1).saturating_mul(text.len() as u64) / tokens;
        let mut window = expected
            .saturating_add(expected / 4)
            .saturating_add(CUT_WINDOW_SLACK);
        loop {
            let end =
                usize::try_from(window).map_or(text.len(), |end| ceil_char_boundary(text, end));
            if end >= text.len() {
                return self.memo_cut(text, budget);
            }
            let cut = self.memo_cut(&text[..end], budget);
            if cut.byte_offset + end / 8 < end {
                return cut;
            }
            window = window.saturating_mul(2);
        }
    }

    fn memo_cut(&self, text: &'t str, budget: u32) -> Cut {
        let (address, len) = text_key(text);
        let key = (address, len, budget);
        if let Some(cut) = self.cuts.borrow().get(&key) {
            return *cut;
        }
        let cut = self.meter.cut(text, budget);
        self.cuts.borrow_mut().insert(key, cut);
        cut
    }
}

/// Resolve a possibly-negative offset against a total count (negative = tail).
fn resolve_offset(offset: Option<i64>, total: usize) -> usize {
    match offset.unwrap_or(0) {
        raw if raw < 0 => total.saturating_sub(raw.unsigned_abs() as usize),
        raw => (raw as usize).min(total),
    }
}

/// A plain (un-numbered) line window over `raw`, used by the web and resource
/// producers. The file producer windows + numbers in [`super`]'s renderer.
pub struct LineWindow {
    pub body: String,
    pub total: usize,
    pub offset: usize,
    pub shown: usize,
}

/// Window `raw` by lines (offset/limit, negative offset = tail), without
/// numbering. Shared by web and resource segments.
pub fn window_text_lines(raw: &str, offset: Option<i64>, limit: Option<usize>) -> LineWindow {
    // Generated resource and web markdown often ends with one or more formatting
    // newlines. They should not create a phantom final page after the whole
    // meaningful body has already been shown; internal blank lines remain real
    // lines because only the tail is normalized.
    let normalized = raw.trim_end_matches(['\r', '\n']);
    let lines: Vec<&str> = normalized.lines().collect();
    let total = lines.len();
    let start = resolve_offset(offset, total);
    if start >= total {
        return LineWindow {
            body: String::new(),
            total,
            offset: start,
            shown: 0,
        };
    }
    let end = match limit {
        Some(n) => (start + n).min(total),
        None => total,
    };
    let slice = &lines[start..end];
    LineWindow {
        body: slice.join("\n"),
        total,
        offset: start,
        shown: slice.len(),
    }
}

/// Water-filling fair share of `total_budget` across segment lengths: short
/// segments take exactly what they need and donate the remainder to longer ones.
fn fair_share_budgets(lengths: &[u32], total_budget: u32) -> Vec<u32> {
    if lengths.is_empty() {
        return Vec::new();
    }
    let mut budgets = vec![0; lengths.len()];
    let mut remaining_budget = total_budget;
    let mut remaining_count = lengths.len();
    let mut by_length: Vec<(usize, u32)> = lengths.iter().copied().enumerate().collect();
    by_length.sort_by_key(|(_, length)| *length);

    let mut index = 0;
    while index < by_length.len() && remaining_count > 0 {
        let divisor = u32::try_from(remaining_count).unwrap_or(u32::MAX);
        let floor = remaining_budget / divisor;
        let (original_index, length) = by_length[index];
        if length > floor {
            break;
        }
        budgets[original_index] = length;
        remaining_budget = remaining_budget.saturating_sub(length);
        remaining_count -= 1;
        index += 1;
    }
    let divisor = u32::try_from(remaining_count).unwrap_or(u32::MAX);
    if let Some(floor) = remaining_budget.checked_div(divisor) {
        let extra = remaining_budget % divisor;
        for (extra_index, (original_index, _)) in by_length[index..].iter().enumerate() {
            budgets[*original_index] = floor + u32::from((extra_index as u32) < extra);
        }
    }
    budgets
}

// ---------------------------------------------------------------------------
// Continue-URI helpers (ported from the cairn-cmd composer).
// ---------------------------------------------------------------------------

fn target_with_query_param(uri: &str, key: &str, value: usize) -> String {
    let split = match split_target_query(uri) {
        Ok(split) => split,
        Err(_) => return format!("{uri}?{key}={value}"),
    };
    let mut params: Vec<QueryParam> = split
        .params
        .into_iter()
        .filter(|param| param.key != key)
        .collect();
    params.push(QueryParam {
        key: key.to_string(),
        value: value.to_string(),
    });
    format!("{}?{}", split.identity, encode_query_params(&params))
}

fn target_without_query_param(uri: &str, key: &str) -> String {
    let split = match split_target_query(uri) {
        Ok(split) => split,
        Err(_) => return uri.to_string(),
    };
    let params: Vec<QueryParam> = split
        .params
        .into_iter()
        .filter(|param| param.key != key)
        .collect();
    if params.is_empty() {
        split.identity
    } else {
        format!("{}?{}", split.identity, encode_query_params(&params))
    }
}

fn target_query_usize(uri: &str, key: &str) -> Option<usize> {
    split_target_query(uri).ok().and_then(|split| {
        split
            .params
            .iter()
            .rev()
            .find(|param| param.key == key)
            .and_then(|param| param.value.parse::<usize>().ok())
    })
}

/// The prefix of `text` holding its first `lines` lines.
fn through_line(text: &str, lines: usize) -> &str {
    match text.match_indices('\n').nth(lines.saturating_sub(1)) {
        Some((newline, _)) if lines > 0 => &text[..newline],
        _ if lines == 0 => "",
        _ => text,
    }
}

/// How many whole units a body cut keeps, from the ends its producer declared
/// (`SegmentMeta::unit_ends`). A character-fallback cut keeps only a prefix
/// of the first line, which completes no unit.
fn units_kept(ends: &[usize], cut: &BodyCut<'_>) -> usize {
    if cut.char_offset.is_some() {
        return 0;
    }
    ends.partition_point(|end| *end <= cut.shown_lines)
}

/// Continue URI for a line/file-unit window. When `char_offset` is set, the
/// single-huge-line fallback fired: resume at the *same* line and skip the shown
/// characters, so the continue strictly advances within the line.
fn line_continue_target(
    uri: &str,
    offset: usize,
    shown_lines: usize,
    original_limit: Option<usize>,
    char_offset: Option<usize>,
) -> String {
    if let Some(chars) = char_offset {
        let target = target_with_query_param(uri, "offset", offset);
        let prior_chars = split_target_query(uri)
            .ok()
            .and_then(|split| {
                split
                    .params
                    .iter()
                    .rev()
                    .find(|param| param.key == "char_offset")
                    .and_then(|param| param.value.parse::<usize>().ok())
            })
            .unwrap_or(0);
        return target_with_query_param(&target, "char_offset", prior_chars + chars);
    }
    let target = target_without_query_param(uri, "char_offset");
    let target = target_with_query_param(&target, "offset", offset + shown_lines);
    match original_limit {
        None => target_without_query_param(&target, "limit"),
        Some(limit) if shown_lines < limit => {
            target_with_query_param(&target, "limit", limit - shown_lines)
        }
        Some(limit) => target_with_query_param(&target, "limit", limit),
    }
}

/// A rendered footer and the URI its `continue:` names, built from one
/// computed target so [`SegmentMeta::continuation`] and the text a reader sees
/// can never disagree.
///
/// Every footer this module builds keeps one invariant: starting from any
/// first page and following each `continue:` until a page names none delivers
/// every unit of the target (a line, a record, a turn, a grep match or file)
/// exactly once, in order, with nothing skipped. A continuation therefore
/// names the NEXT page, never a wider window over what was already shown
/// and never the same start under a smaller limit; a page the budget cuts is
/// recounted in whole units (`SegmentMeta::unit_ends`,
/// `record_prelude_lines`) so its continuation resumes at the first unit it
/// did not deliver. A cut that keeps no whole unit names no continuation and
/// says how to narrow the read instead, because re-reading it would loop.
/// The walk tests at the bottom of this file pin the invariant for grep,
/// records and line windows.
struct Footer {
    text: String,
    continuation: Option<String>,
}

impl Footer {
    /// A footer whose text ends `continue: {target}]`.
    fn continuing(prose: String, target: String) -> Self {
        Self {
            text: format!("{prose}continue: {target}]"),
            continuation: Some(target),
        }
    }
}

fn line_footer(
    uri: &str,
    offset: usize,
    shown_lines: usize,
    total_lines: usize,
    original_limit: Option<usize>,
    budget_truncated: bool,
    char_offset: Option<usize>,
) -> Footer {
    let start_line = offset + 1;
    let end_line = offset + shown_lines;
    let reason = if budget_truncated {
        "output truncated to fit budget; "
    } else {
        ""
    };
    Footer::continuing(
        format!("[lines {start_line}\u{2013}{end_line} of {total_lines} — {reason}"),
        line_continue_target(uri, offset, shown_lines, original_limit, char_offset),
    )
}

/// Continue footer for a `Record` page: advance `offset` by the items already
/// emitted, in the resource's own unit. Only called when a further page exists;
/// `total` is omitted when the producer cannot count the collection.
fn record_footer(
    uri: &str,
    offset: usize,
    shown: usize,
    total: Option<usize>,
    noun: &str,
) -> Footer {
    let of_total = total
        .map(|total| format!(" of {total}"))
        .unwrap_or_default();
    Footer::continuing(
        format!(
            "[{noun} {}\u{2013}{}{of_total} — ",
            offset + 1,
            offset + shown
        ),
        target_with_query_param(uri, "offset", offset + shown),
    )
}

/// The footer of a grep body, when it carries less than the whole result.
/// Shaped like the line-window footer because it answers the same question:
/// what did I see, out of what, and how do I get the rest. A grep pages its
/// results with `head_offset` (results skipped) beside `head_limit` (results
/// shown), so the continuation advances `head_offset` past the results this
/// page delivered and keeps `head_limit`: the next page holds the next
/// results and none of these. A page the budget cut is recounted through the
/// producer's `unit_ends`.
fn grep_footer(meta: &SegmentMeta, cut: &BodyCut<'_>) -> Option<Footer> {
    let noun = meta.unit_noun.as_deref().unwrap_or("matches");
    let total = meta.total_units?;
    let skipped = target_query_usize(&meta.uri, "head_offset").unwrap_or(0);
    // The window's own size: `grep_shown` when it elided anything, otherwise
    // the body is the whole result.
    let produced = meta.grep_shown.unwrap_or(total);
    let (shown, reason) = if cut.budget_truncated {
        let kept = meta
            .unit_ends
            .as_deref()
            .map_or(0, |ends| units_kept(ends, cut))
            .min(produced);
        if kept == 0 {
            return Some(Footer {
                text: format!(
                    "[output truncated to fit budget before a single one of these {noun} fit whole; narrow the pattern, drop context, or add `only_matching`]"
                ),
                continuation: None,
            });
        }
        (kept, "output truncated to fit budget; ")
    } else if meta.grep_shown.is_some() {
        (produced, "")
    } else {
        return None;
    };
    let next = skipped + shown;
    if shown == 0 {
        return Some(Footer {
            text: format!("[no {noun} past the first {skipped} of {total}]"),
            continuation: None,
        });
    }
    let range = format!("[{noun} {}\u{2013}{next} of {total}", skipped + 1);
    Some(if next < total {
        Footer::continuing(
            format!("{range} — {reason}"),
            target_with_query_param(&meta.uri, "head_offset", next),
        )
    } else {
        Footer {
            text: format!("{range}; none follow]"),
            continuation: None,
        }
    })
}

// ---------------------------------------------------------------------------
// Enriched header suffix grammar.
// ---------------------------------------------------------------------------

fn line_unit(meta: &SegmentMeta) -> bool {
    matches!(meta.natural_unit, NaturalUnit::Line | NaturalUnit::File)
}

/// The offset a line window asked for, when it starts past the end of a
/// non-empty body and so shows nothing. The window clamps its start to the
/// body's end, so the offset the reader typed is read back from the target.
fn offset_past_end(meta: &SegmentMeta, shown: usize) -> Option<usize> {
    let total = meta.total_units.filter(|total| *total > 0)?;
    (line_unit(meta) && shown == 0 && meta.offset >= total)
        .then(|| target_query_usize(&meta.uri, "offset").unwrap_or(meta.offset))
}

/// The sentence an empty line window carries in place of a body, when its
/// offset is past the end: how long the body is, and how to read it.
fn past_end_sentence(meta: &SegmentMeta, shown: usize) -> Option<String> {
    if !matches!(
        meta.kind,
        SegmentKind::File | SegmentKind::Web | SegmentKind::Resource
    ) {
        return None;
    }
    let offset = offset_past_end(meta, shown)?;
    let total = meta.total_units?;
    let noun = if meta.kind == SegmentKind::File {
        "file"
    } else {
        "body"
    };
    let unit = if total == 1 { "line" } else { "lines" };
    Some(format!(
        "The {noun} has {total} {unit}, so offset={offset} is past its end; offset=0 reads from the start and offset=-N the last N lines."
    ))
}

/// The terse suffix projection for a segment, or `None` when no useful count
/// fits (directory, image, non-content state, or an empty body).
fn segment_suffix(meta: &SegmentMeta, shown: usize) -> Option<String> {
    // A pushdown collection reports `N of M issues`/`messages` in its natural
    // unit. When the total is not cheaply knowable (messages), the suffix is
    // omitted and the header stays bare.
    if matches!(meta.natural_unit, NaturalUnit::Record | NaturalUnit::Turn) {
        let noun = meta.unit_noun.as_deref()?;
        return match meta.total_units {
            Some(total) => Some(format!("{shown} of {total} {noun}")),
            None if meta.more_records => Some(format!("{shown} {noun}; more follow")),
            None => None,
        };
    }
    match meta.kind {
        SegmentKind::File | SegmentKind::Web | SegmentKind::Resource => {
            let total = meta.total_units?;
            if total == 0 {
                return None;
            }
            if let Some(offset) = offset_past_end(meta, shown) {
                let unit = if total == 1 { "line" } else { "lines" };
                return Some(format!("{total} {unit}; offset {offset} is past the end"));
            }
            Some(format!(
                "lines {}\u{2013}{} of {}",
                meta.offset + 1,
                meta.offset + shown,
                total
            ))
        }
        SegmentKind::Grep => {
            // The counts describe the COMPLETE result, so the header answers
            // "how many are there".
            let counts = match (meta.match_count, meta.file_count) {
                (Some(matches), Some(files)) => format!("{matches} matches in {files} files"),
                (Some(matches), None) => format!("{matches} matches"),
                // A `files_with_matches` grep has no match dimension: its body is
                // the list of files that matched, so the file count is the honest
                // count. Without it the header falls silent and a hit reads like a
                // miss.
                (None, Some(files)) => format!("{files} files"),
                (None, None) => return None,
            };
            // A `head_limit` window makes the body a sample of that result, and
            // saying so here is the whole difference between a partial
            // enumeration and a wrong one.
            match (meta.grep_shown, meta.total_units, meta.unit_noun.as_deref()) {
                (Some(shown), Some(total), Some(noun)) => {
                    Some(format!("{counts}; {shown} of {total} {noun} shown"))
                }
                _ => Some(counts),
            }
        }
        SegmentKind::Glob => Some(format!("{} files", meta.file_count?)),
        SegmentKind::Directory | SegmentKind::Image | SegmentKind::Error => None,
    }
}

/// The display label for an image read's durable reference: the target's final
/// path segment (`file:plots/fig.png` -> `fig.png`, `cairn:~/browser?screenshot`
/// -> `browser`), falling back to the whole identity when there is nothing
/// shorter to say.
fn image_label(uri: &str) -> &str {
    let identity = uri.split('?').next().unwrap_or(uri);
    let tail = identity
        .rsplit('/')
        .next()
        .filter(|segment| !segment.is_empty())
        .unwrap_or(identity);
    // A legacy hash-addressed image would otherwise be labeled with its own
    // 64-character content hash, which says nothing. Friendly image URIs need no
    // substitute: their own tail is a short ordinal.
    if tail.len() == 64 && tail.bytes().all(|b| b.is_ascii_hexdigit()) {
        return "image";
    }
    tail.strip_prefix("file:").unwrap_or(tail)
}

/// The durable-reference trailer for a segment's promoted images: one markdown
/// reference per stored image, appended after the body and any continue footer.
///
/// This trailer is the *only* part of an image read that survives into the
/// transcript. The base64 [`ImageBlock`] rides beside the text as a native
/// content block and reaches the agent alone; a recorded tool result keeps text.
/// Composing the reference here — in the one composer both the live batch and
/// archival reconstruction run — keeps the two byte-identical and means no
/// producer has to know about durable storage. A block with no `uri` (nothing was
/// promoted, or a legacy archived read reconstructed from bytes alone) renders
/// nothing, exactly as before.
///
/// Each image's place in the segment is just after its own reference line, so
/// the reference and the bytes arrive together; an un-promoted image sits
/// where its line would have been.
fn image_reference_trailer(images: &[ImageBlock], target: &str) -> ImageTrailer {
    let label = image_label(target);
    let mut trailer = ImageTrailer::default();
    for image in images {
        if let Some(uri) = image.uri.as_deref() {
            trailer.text.push_str(&format!("\n![{label}]({uri})"));
        }
        trailer.ends.push(trailer.text.len());
    }
    trailer
}

/// A segment's image-reference trailer, and where in it each image sits.
#[derive(Default)]
struct ImageTrailer {
    text: String,
    /// Per image, in order: the offset into `text` just after its reference.
    ends: Vec<usize>,
}

impl ImageTrailer {
    /// Append the trailer to `text` and return `images` placed in it.
    fn push_onto(&self, text: &mut String, images: &[ImageBlock]) -> Vec<ImageBlock> {
        let start = text.len();
        text.push_str(&self.text);
        images
            .iter()
            .zip(&self.ends)
            .map(|(image, end)| image.clone().placed_at(start + end))
            .collect()
    }
}

/// The segment's `=== uri [suffix] ===` fence, followed by the adjustments
/// the read made to carry the request out and then the producer's notes, one
/// per line. They ride the header rather than the body, so line counts and
/// continuation offsets are the body's own.
fn header(meta: &SegmentMeta, shown: usize, truncated: bool) -> String {
    let mut fence = header_with_suffix(
        meta,
        segment_suffix(meta, shown).or_else(|| truncated.then(|| "truncated".into())),
    );
    for line in meta.adjustments.iter().chain(&meta.notes) {
        fence.push('\n');
        fence.push_str(line);
    }
    fence
}

/// A producer's stated time as the header suffix carries it: milliseconds,
/// or seconds to one decimal past ten of them.
fn elapsed_label(ms: u64) -> String {
    if ms < 10_000 {
        format!("{ms} ms")
    } else {
        format!("{:.1} s", ms as f64 / 1000.0)
    }
}

/// The label a composed read frames a rendered segment with: its URI and
/// bracketed suffix, without the `=== … ===` fence. `meta` is the rendered
/// segment's final metadata (an envelope's `segments`), whose `shown_units` and
/// `truncated` are what the frame was rendered from, so this reproduces that
/// frame's label exactly. For a caller that frames segments its own way.
pub fn segment_label(meta: &SegmentMeta) -> String {
    label_with_suffix(
        meta,
        segment_suffix(meta, meta.shown_units)
            .or_else(|| meta.truncated.then(|| "truncated".into())),
    )
}

fn header_with_suffix(meta: &SegmentMeta, suffix: Option<String>) -> String {
    format!("=== {} ===", label_with_suffix(meta, suffix))
}

fn label_with_suffix(meta: &SegmentMeta, suffix: Option<String>) -> String {
    if matches!(meta.kind, SegmentKind::Error) {
        return format!("{} [error]", meta.uri);
    }
    // The revision leads: which tree answered comes before how much of it is
    // shown, so a stale or mid-sync read cannot pass as a current one.
    let suffix = match (meta.revision.as_deref(), suffix) {
        (Some(revision), Some(suffix)) => Some(format!("{revision}; {suffix}")),
        (Some(revision), None) => Some(revision.to_string()),
        (None, suffix) => suffix,
    };
    let suffix = match (suffix, meta.elapsed_ms.map(elapsed_label)) {
        (Some(suffix), Some(elapsed)) => Some(format!("{suffix} · {elapsed}")),
        (suffix, elapsed) => suffix.or(elapsed),
    };
    match suffix {
        Some(suffix) => format!("{} [{}]", meta.uri, suffix),
        None => meta.uri.clone(),
    }
}

// ---------------------------------------------------------------------------
// Segment rendering.
// ---------------------------------------------------------------------------

/// A segment rendered to its final composed text block plus finalized metadata.
pub struct RenderedSegment {
    pub text: String,
    meta: SegmentMeta,
    /// The segment's images, each placed in `text` after its reference line.
    images: Vec<ImageBlock>,
}

fn safe_char_boundary(text: &str, mut byte: usize) -> usize {
    if byte >= text.len() {
        return text.len();
    }
    while byte > 0 && !text.is_char_boundary(byte) {
        byte -= 1;
    }
    byte
}

fn ceil_char_boundary(text: &str, mut byte: usize) -> usize {
    if byte >= text.len() {
        return text.len();
    }
    while !text.is_char_boundary(byte) {
        byte += 1;
    }
    byte
}

/// The numbering prefix length of a file-text line (`"{:>6}\t"` and wider), or 0
/// for un-numbered bodies. Used to derive a text-relative `char_offset`.
fn numbering_prefix_len(line: &str) -> usize {
    line.find('\t').map(|tab| tab + 1).unwrap_or(0)
}

struct BodyCut<'t> {
    body: &'t str,
    shown_lines: usize,
    budget_truncated: bool,
    char_offset: Option<usize>,
    /// For a cut on a line boundary, the length of the body prefix through the
    /// newline it stopped before. For a meter whose prefix counts never shrink
    /// as the prefix grows and whose cut is the longest prefix in budget, every
    /// smaller budget that still covers this prefix cuts at the same newline.
    through_newline: Option<usize>,
}

/// Cut `body` to `budget` tokens on a line boundary. When even the first line
/// alone exceeds the budget, fall back to a token-truncated prefix of that
/// line and report a text-relative `char_offset` so the continue URI advances.
fn cut_body<'t>(
    body: &'t str,
    budget: u32,
    numbered: bool,
    logical_lines: Option<usize>,
    meter: &Metering<'t, '_>,
) -> BodyCut<'t> {
    if budget == u32::MAX || meter.body_tokens(body) <= budget {
        return BodyCut {
            body,
            shown_lines: logical_lines.unwrap_or_else(|| body.lines().count()),
            budget_truncated: false,
            char_offset: None,
            through_newline: None,
        };
    }
    // Keep only whole lines that fit. When at least one newline precedes the
    // budget, cut there; the first line then fits and no char fallback is needed.
    let safe_end = safe_char_boundary(body, meter.body_cut(body, budget).byte_offset);
    if let Some(newline) = body[..safe_end].rfind('\n') {
        let cut = &body[..newline];
        return BodyCut {
            body: cut,
            shown_lines: cut.lines().count().max(1),
            budget_truncated: true,
            char_offset: None,
            through_newline: Some(newline + 1),
        };
    }
    // No complete line fits: the first line alone exceeds the budget. Character
    // fallback — show a prefix and report a text-relative char_offset.
    let first_line = body.lines().next().unwrap_or(body);
    let prefix_len = if numbered {
        numbering_prefix_len(first_line)
    } else {
        0
    };
    // Keep at least one text character so the continue URI strictly advances.
    let min_end = ceil_char_boundary(first_line, (prefix_len + 1).min(first_line.len()));
    let mut end = safe_char_boundary(first_line, meter.body_cut(first_line, budget).byte_offset);
    if end < min_end {
        end = min_end;
    }
    let shown = &first_line[..end];
    let char_offset = shown
        .get(prefix_len..)
        .map(|t| t.chars().count())
        .unwrap_or(0);
    BodyCut {
        body: shown,
        shown_lines: 1,
        budget_truncated: true,
        char_offset: Some(char_offset.max(1)),
        through_newline: None,
    }
}

/// Render one produced segment to its final text block under `budget` tokens,
/// emitting the enriched header, body, an always-valid continue footer, and any
/// issue history. Updates `meta.shown_units`, `truncated`, and `char_continuation`.
pub fn render_segment(seg: ReadSegment, budget: u32, meter: &dyn TokenMeter) -> RenderedSegment {
    render_with(&seg, seg.history.as_deref(), budget, &Metering::new(meter))
}

/// [`render_segment`] of a borrowed segment, carrying `history` in place of the
/// segment's own (a fitting pass sheds it) and metering through one
/// composition's memo.
fn render_with<'t>(
    seg: &'t ReadSegment,
    history: Option<&str>,
    budget: u32,
    meter: &Metering<'t, '_>,
) -> RenderedSegment {
    if matches!(
        seg.meta.natural_unit,
        NaturalUnit::Record | NaturalUnit::Turn
    ) {
        return render_record_segment(seg, history, budget, meter);
    }
    let body = seg.body.as_str();
    let mut meta = seg.meta.clone();

    let numbered = matches!(meta.kind, SegmentKind::File);
    let history_suffix = history
        .filter(|h| !h.is_empty())
        .map(|h| format!("\n\n{h}"))
        .unwrap_or_default();
    let image_trailer = image_reference_trailer(&seg.images, &meta.uri);

    let logical_full_lines = (meta.shown_units > 0).then_some(meta.shown_units);
    let full_lines = logical_full_lines.unwrap_or_else(|| body.lines().count());
    // A line/file window that ends before EOF needs a footer even when the
    // budget was not the limiting factor.
    let window_short = line_unit(&meta)
        && meta
            .total_units
            .is_some_and(|total| meta.offset + full_lines < total);

    let fixed_tokens = meter.count(&format!(
        "{}\n{}{}",
        header(&meta, full_lines, true),
        image_trailer.text,
        history_suffix
    ));
    let mut content_budget = budget;
    loop {
        let body_budget = if budget == u32::MAX {
            u32::MAX
        } else {
            content_budget.saturating_sub(fixed_tokens)
        };
        let cut = cut_body(body, body_budget, numbered, logical_full_lines, meter);
        // A grep window that elided matches is a truncated read like any other:
        // a structured consumer must be able to see that without re-deriving it.
        let truncated = cut.budget_truncated
            || window_short
            || cut.char_offset.is_some()
            || meta.grep_shown.is_some();

        let head = header(&meta, cut.shown_lines, truncated);
        let mut candidate = if cut.body.is_empty() {
            match past_end_sentence(&meta, cut.shown_lines) {
                Some(sentence) => format!("{head}\n{sentence}"),
                None => head.clone(),
            }
        } else {
            format!("{head}\n{}", cut.body)
        };

        let footer = match meta.natural_unit {
            NaturalUnit::Match => grep_footer(&meta, &cut),
            // Record/turn pages are rendered by render_record_segment, never here.
            NaturalUnit::Record | NaturalUnit::Turn => None,
            NaturalUnit::Line | NaturalUnit::File => {
                let total = meta.total_units.unwrap_or(meta.offset + cut.shown_lines);
                if cut.budget_truncated
                    || cut.char_offset.is_some()
                    || meta.offset + cut.shown_lines < total
                {
                    Some(line_footer(
                        &meta.uri,
                        meta.offset,
                        cut.shown_lines,
                        total,
                        meta.limit,
                        cut.budget_truncated,
                        cut.char_offset,
                    ))
                } else {
                    None
                }
            }
        };
        if let Some(footer) = &footer {
            candidate.push('\n');
            candidate.push_str(&footer.text);
        }
        let images = image_trailer.push_onto(&mut candidate, &seg.images);
        candidate.push_str(&history_suffix);

        let candidate_tokens = meter.count(&candidate);
        if candidate_tokens <= budget || content_budget == 0 || cut.shown_lines == 0 {
            meta.shown_units = cut.shown_lines;
            meta.truncated = truncated;
            meta.char_continuation = cut.char_offset.is_some();
            meta.continuation = footer.and_then(|footer| footer.continuation);
            return RenderedSegment {
                text: candidate,
                meta,
                images,
            };
        }
        let step = (candidate_tokens - budget).saturating_add(1);
        content_budget = content_budget.saturating_sub(step);
        if let Some(through) = cut.through_newline {
            let keeps_lines_from = fixed_tokens.saturating_add(meter.body_tokens(&body[..through]));
            content_budget = skip_passes_keeping_lines(content_budget, step, keeps_lines_from);
        }
    }
}

/// The content budget of the shrinking loop's next pass that can cut
/// differently. Every pass at or above `keeps_lines_from` cuts the same lines
/// as the pass that just missed, so it rebuilds the same candidate, misses by
/// the same `step` and shrinks again; the answer is the first budget of that
/// sequence (`budget`, `budget - step`, ...) below `keeps_lines_from`.
fn skip_passes_keeping_lines(budget: u32, step: u32, keeps_lines_from: u32) -> u32 {
    if budget < keeps_lines_from {
        return budget;
    }
    let passes = u64::from(budget - keeps_lines_from) / u64::from(step) + 1;
    // At most `budget`, since the subtraction saturates.
    u64::from(budget).saturating_sub(passes * u64::from(step)) as u32
}

/// Render one segment's standalone section text (header + body + footer) — the
/// exact bytes it contributes between separators in a composed batch. The budget
/// is effectively unbounded, so a section that was not truncated in its original
/// batch renders byte-identically here. Shared by archival's write side (the
/// needle it searches for in the stored composed result) and reconstruction (the
/// fill it splices back into a hybrid-read skeleton placeholder), exactly as
/// [`assemble`] is shared between the live and reconstructed composition.
pub(crate) fn render_section_text(seg: ReadSegment, meter: &dyn TokenMeter) -> String {
    render_segment(seg, u32::MAX, meter).text
}

/// The records a budget-cut body still carries. An uncut body carries the
/// producer's whole window. A cut body can be counted only when the producer
/// declared its line framing (`record_prelude_lines` leading lines, then one
/// line per record); without it the count is unknown, and reporting the
/// producer's window instead would hand out a continuation that skips every
/// record the cut dropped.
fn retained_records(meta: &SegmentMeta, cut: &BodyCut<'_>, produced_shown: usize) -> Option<usize> {
    if !cut.budget_truncated {
        return Some(produced_shown);
    }
    if let Some(ends) = meta.unit_ends.as_deref() {
        return Some(units_kept(ends, cut).min(produced_shown));
    }
    let prelude_lines = meta.record_prelude_lines?;
    // A character-fallback cut keeps only a prefix of the first line, which
    // is never a complete record.
    let complete_lines = if cut.char_offset.is_some() {
        0
    } else {
        cut.shown_lines
    };
    Some(
        complete_lines
            .saturating_sub(prelude_lines)
            .min(produced_shown),
    )
}

/// The `limit` a re-read of an uncounted cut page should ask for: the window
/// scaled by the fraction of the body that fit, always strictly smaller than
/// the window so repeated re-reads converge on a page that fits whole. `None`
/// when the window is already a single record.
fn smaller_record_limit(
    meta: &SegmentMeta,
    produced_shown: usize,
    body: &str,
    kept: &str,
) -> Option<usize> {
    let window = meta
        .limit
        .map_or(produced_shown, |limit| limit.min(produced_shown));
    if window < 2 {
        return None;
    }
    let scaled = window as u128 * kept.len() as u128 / body.len().max(1) as u128;
    Some((scaled as usize).clamp(1, window - 1))
}

/// Footer for a budget-cut page whose records could not be counted (its
/// producer declared no framing, as with a single JSON document). Such a page
/// delivers none of its records, so its continuation keeps the page's start
/// and lowers `limit`: following it delivers each record once, on the first
/// page small enough to fit whole.
/// The address a record page continues at: the one its producer named, else
/// the one that was read.
fn continuation_target(meta: &SegmentMeta) -> &str {
    meta.continue_at.as_deref().unwrap_or(&meta.uri)
}

fn uncounted_record_footer(uri: &str, noun: &str, smaller_limit: Option<usize>) -> Footer {
    match smaller_limit {
        Some(limit) => Footer::continuing(
            format!(
                "[this page of {noun} does not fit the read budget and its {noun} cannot be counted apart, so none are shown; continue reads a smaller page from the same start — "
            ),
            target_with_query_param(uri, "limit", limit),
        ),
        None => Footer {
            text: format!(
                "[output truncated to fit budget; this page holds a single one of its {noun}, so no smaller page exists]"
            ),
            continuation: None,
        },
    }
}

/// A framed page whose first unit alone exceeds the read budget: the part of
/// that unit that fits, a footer naming it as partial, and a continuation
/// from the unit after it.
fn oversized_unit_segment(
    mut meta: SegmentMeta,
    kept: &str,
    produced_shown: usize,
    image_trailer: &ImageTrailer,
    seg: &ReadSegment,
    history_suffix: &str,
) -> RenderedSegment {
    let noun = meta.unit_noun.clone().unwrap_or_else(|| "records".into());
    let next = meta.offset + 1;
    let has_next = match meta.total_units {
        Some(total) => next < total,
        None => meta.more_records || produced_shown > 1,
    };
    meta.shown_units = 0;
    meta.truncated = true;
    let mut text = header(&meta, 0, true);
    if !kept.is_empty() {
        text.push('\n');
        text.push_str(kept);
    }
    let position = match meta.total_units {
        Some(total) => format!("{next} of {total}"),
        None => next.to_string(),
    };
    let footer = if has_next {
        Footer::continuing(
            format!(
                "[{noun} {position}: this one alone exceeds the read budget, so it is shown only in part; continue reads from the next — "
            ),
            target_with_query_param(continuation_target(&meta), "offset", next),
        )
    } else {
        Footer {
            text: format!(
                "[{noun} {position}: this one alone exceeds the read budget, so it is shown only in part; none follow]"
            ),
            continuation: None,
        }
    };
    text.push('\n');
    text.push_str(&footer.text);
    meta.continuation = footer.continuation;
    let images = image_trailer.push_onto(&mut text, &seg.images);
    text.push_str(history_suffix);
    RenderedSegment { text, meta, images }
}

/// Render a `Record` collection page. The body is already item-windowed by the
/// producer, so the item counts (`shown`/`total`) come from `meta`, never from
/// body line counts. Budget truncation on line boundaries is only a safety net;
/// the agent's `limit` is what bounds the page. The header, footer, and the
/// continuation's `offset` always describe the records actually rendered: a
/// cut page is recounted through its declared line framing, and a cut page
/// with no framing claims no count and continues from its own start under a
/// smaller `limit` (see [`retained_records`]).
fn render_record_segment<'t>(
    seg: &'t ReadSegment,
    history: Option<&str>,
    budget: u32,
    meter: &Metering<'t, '_>,
) -> RenderedSegment {
    let body = seg.body.as_str();
    let mut meta = seg.meta.clone();

    let history_suffix = history
        .filter(|h| !h.is_empty())
        .map(|h| format!("\n\n{h}"))
        .unwrap_or_default();
    let image_trailer = image_reference_trailer(&seg.images, &meta.uri);

    let produced_shown = meta.shown_units;
    let fixed = format!(
        "{}\n{}{}",
        header(&meta, produced_shown, true),
        image_trailer.text,
        history_suffix
    );
    let body_budget = if budget == u32::MAX {
        u32::MAX
    } else {
        budget.saturating_sub(meter.count(&fixed))
    };
    let cut = cut_body(body, body_budget, false, None, meter);
    let Some(shown) = retained_records(&meta, &cut, produced_shown) else {
        let noun = meta.unit_noun.clone().unwrap_or_else(|| "records".into());
        let suffix = match meta.total_units {
            Some(total) => format!("partial page of {total} {noun}; cut by read budget"),
            None => "truncated".into(),
        };
        let smaller_limit = smaller_record_limit(&meta, produced_shown, body, cut.body);
        // Zero is the only count this page can vouch for; `truncated` says
        // the body holds more than that.
        meta.shown_units = 0;
        meta.truncated = true;
        let mut text = header_with_suffix(&meta, Some(suffix));
        // A prefix of records that cannot be counted would be delivered again
        // by the smaller page that follows; only a single record, which has
        // no smaller page, shows the part of itself that fits.
        if smaller_limit.is_none() && !cut.body.is_empty() {
            text.push('\n');
            text.push_str(cut.body);
        }
        let footer = uncounted_record_footer(continuation_target(&meta), &noun, smaller_limit);
        text.push('\n');
        text.push_str(&footer.text);
        meta.continuation = footer.continuation;
        meta.reread_smaller = smaller_limit.is_some();
        let images = image_trailer.push_onto(&mut text, &seg.images);
        text.push_str(&history_suffix);
        return RenderedSegment { text, meta, images };
    };
    // A multi-line record the cut split is left out whole: the page ends at
    // the last record it delivers entire, which is where its continuation
    // resumes, so no record is shown in part and then again.
    let kept_body = match meta.unit_ends.as_deref() {
        Some(ends) if cut.budget_truncated && shown > 0 => through_line(cut.body, ends[shown - 1]),
        _ => cut.body,
    };
    // A page whose first unit alone outgrows the budget shows what of it fits
    // and says so; its continuation moves past that unit, which no page of
    // this budget could deliver whole.
    if cut.budget_truncated && shown == 0 && produced_shown > 0 && meta.unit_ends.is_some() {
        return oversized_unit_segment(
            meta,
            cut.body,
            produced_shown,
            &image_trailer,
            seg,
            &history_suffix,
        );
    }
    let blocked_oversized_record =
        cut.budget_truncated && shown == 0 && (produced_shown > 0 || cut.char_offset.is_some());
    // A continuation advances `offset` by the units shown under the same
    // `limit`, so a page that showed none (a `limit=0` read) would hand a
    // mechanical follower its own URI back forever.
    let more = !blocked_oversized_record
        && shown > 0
        && match meta.total_units {
            Some(total) => meta.offset + shown < total,
            // An uncounted collection continues when its producer saw records
            // past this page, or when the budget cut records the page carried.
            None => meta.more_records || shown < produced_shown,
        };
    let truncated = cut.budget_truncated || more;

    meta.shown_units = shown;
    let head = header(&meta, shown, truncated);
    let rendered_body = if blocked_oversized_record {
        oversized_record_refusal(&meta, body, body_budget, &|text: &str| meter.count(text))
    } else {
        kept_body.to_string()
    };
    let mut text = if rendered_body.is_empty() {
        head
    } else {
        format!("{head}\n{rendered_body}")
    };

    meta.continuation = None;
    if more {
        if let Some(noun) = meta.unit_noun.as_deref() {
            let footer = record_footer(
                continuation_target(&meta),
                meta.offset,
                shown,
                meta.total_units,
                noun,
            );
            text.push('\n');
            text.push_str(&footer.text);
            meta.continuation = footer.continuation;
        }
    }
    let images = image_trailer.push_onto(&mut text, &seg.images);
    text.push_str(&history_suffix);

    meta.truncated = truncated;
    RenderedSegment { text, meta, images }
}

/// One column of a record too large to read: its name, its size in bytes, and
/// the top-level keys of its value when that value is a JSON object.
struct RecordColumn {
    name: String,
    bytes: usize,
    keys: Vec<String>,
}

/// The columns of the first record of a line-framed SQL page, read from its
/// `columns` line and `row` line (`format=json`) or its TSV header and row.
fn record_columns(prelude: &[&str], record: &str, json: bool) -> Vec<RecordColumn> {
    let object_keys = |text: &str| match serde_json::from_str::<serde_json::Value>(text) {
        Ok(serde_json::Value::Object(map)) => map.keys().take(6).cloned().collect(),
        _ => Vec::new(),
    };
    let (names, cells): (Vec<String>, Vec<(usize, Vec<String>)>) = if json {
        let names = prelude
            .first()
            .and_then(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .and_then(|head| {
                head["columns"].as_array().map(|columns| {
                    columns
                        .iter()
                        .map(|name| name.as_str().unwrap_or_default().to_string())
                        .collect()
                })
            })
            .unwrap_or_default();
        let cells = serde_json::from_str::<serde_json::Value>(record)
            .ok()
            .and_then(|row| row["values"].as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .map(|value| match value {
                serde_json::Value::String(text) => (text.len(), object_keys(&text)),
                other => (other.to_string().len(), Vec::new()),
            })
            .collect();
        (names, cells)
    } else {
        let names = prelude
            .last()
            .map(|header| header.split('\t').map(str::to_string).collect())
            .unwrap_or_default();
        let cells = record
            .split('\t')
            .map(|cell| (cell.len(), object_keys(cell)))
            .collect();
        (names, cells)
    };
    cells
        .into_iter()
        .enumerate()
        .map(|(index, (bytes, keys))| RecordColumn {
            name: names
                .get(index)
                .filter(|name| !name.is_empty())
                .cloned()
                .unwrap_or_else(|| format!("column_{}", index + 1)),
            bytes,
            keys,
        })
        .collect()
}

/// A slice length that fits `bytes` with room to spare, rounded down to a
/// figure a reader can type.
fn round_slice(bytes: usize) -> usize {
    let spare = bytes * 4 / 5;
    match spare {
        0..=199 => 100,
        200..=9_999 => spare / 100 * 100,
        _ => spare / 1_000 * 1_000,
    }
}

/// The home `@cairn/sdk`'s `db(home)` opens for the database root `root`:
/// `cairn://db` itself, or the thread whose `<home>/db` it is.
fn sdk_db_home(root: &str) -> &str {
    if root == "cairn://db" {
        root
    } else {
        root.strip_suffix("/db").unwrap_or(root)
    }
}

/// The reply for a page whose first record alone outgrows the read budget
/// (`budget` tokens for the body): how large the record is against that
/// budget, which columns make it so, and, for a `?sql=` read, the three ways
/// to get it — from code, which is not budgeted; a `substr` slice sized to
/// fit; or `json_extract` of the fields wanted. One JSON error object under
/// `format=json`, one line of text otherwise.
fn oversized_record_refusal(
    meta: &SegmentMeta,
    body: &str,
    budget: u32,
    count: &dyn Fn(&str) -> u32,
) -> String {
    let split = split_target_query(&meta.uri).ok();
    let param = |key: &str| {
        split
            .as_ref()
            .and_then(|split| split.params.iter().find(|param| param.key == key))
            .map(|param| param.value.clone())
    };
    let json = param("format").as_deref() == Some("json");
    let prelude_count = meta.record_prelude_lines.unwrap_or(0);
    let mut lines = body.lines();
    let prelude: Vec<&str> = lines.by_ref().take(prelude_count).collect();
    let record = lines.next().unwrap_or_default();
    let (unit, measured) = if record.is_empty() {
        ("the columns line".to_string(), prelude.join("\n"))
    } else {
        (format!("record {}", meta.offset + 1), record.to_string())
    };
    let bytes = measured.len();
    let tokens = count(&measured);
    let mut columns = if record.is_empty() {
        Vec::new()
    } else {
        record_columns(&prelude, record, json)
    };
    columns.sort_by_key(|column| std::cmp::Reverse(column.bytes));
    let large: Vec<&RecordColumn> = columns
        .iter()
        .enumerate()
        .take_while(|(rank, column)| *rank == 0 || column.bytes * 4 >= bytes)
        .take(3)
        .map(|(_, column)| column)
        .collect();

    let mut message = format!(
        "{unit} is {bytes} bytes (~{tokens} tokens), over this read's {budget}-token budget"
    );
    if !large.is_empty() {
        let named: Vec<String> = large
            .iter()
            .map(|column| format!("`{}` ({} bytes)", column.name, column.bytes))
            .collect();
        message.push_str(&format!("; largest column: {}", named.join(", ")));
    }
    let sql = param("sql");
    let routes = match (&sql, split.as_ref(), large.first()) {
        (Some(sql), Some(split), Some(largest)) => {
            let home = sdk_db_home(&split.identity);
            let code = format!(
                "import {{ db }} from \"@cairn/sdk\"; const {{ rows }} = await db({}).query({}); console.log(JSON.stringify(rows));",
                serde_json::to_string(home).unwrap_or_default(),
                serde_json::to_string(sql.trim()).unwrap_or_default(),
            );
            let bytes_per_token = bytes as f64 / f64::from(tokens.max(1));
            let room = (f64::from(budget) * bytes_per_token) as usize;
            let slice = round_slice(room.saturating_sub(bytes - largest.bytes));
            let mut routes = vec![
                format!(
                    "read it whole from code, which is not budgeted: `run` an inline TypeScript item: {code}"
                ),
                format!(
                    "slice it: select substr({}, 1, {slice}) in its place, then from {} for the next slice",
                    largest.name,
                    slice + 1
                ),
            ];
            if !largest.keys.is_empty() {
                routes.push(format!(
                    "pick fields: json_extract({}, '$.{}') (its keys include {})",
                    largest.name,
                    largest.keys[0],
                    largest.keys.join(", ")
                ));
            }
            routes
        }
        _ => vec!["select fewer columns or shorter values".to_string()],
    };
    message.push_str(&format!(". {}.", routes.join("; or ")));

    if !json {
        return message;
    }
    serde_json::json!({
        "type": "error",
        "error": message,
        "offset": meta.offset,
        "recordBytes": bytes,
        "recordTokens": tokens,
        "budgetTokens": budget,
        "largestColumns": large
            .iter()
            .map(|column| serde_json::json!({ "name": column.name, "bytes": column.bytes }))
            .collect::<Vec<_>>(),
    })
    .to_string()
}

/// Render a standalone segment under the calling backend's client delivery
/// limit. This is the single-target counterpart to [`assemble`].
pub fn render_segment_bounded(
    seg: ReadSegment,
    meter: &dyn TokenMeter,
    byte_ceiling: usize,
) -> RenderedSegment {
    let meter = Metering::new(meter);
    let history = seg.history.as_deref().filter(|history| !history.is_empty());
    if let Some(rendered) = render_segment_fitting(&seg, history, &meter, None, byte_ceiling) {
        return rendered;
    }
    // With no history to shed, a second pass would render the first one's
    // sections plus a marker, which cannot fit where they did not.
    if history.is_some() {
        if let Some(rendered) = render_segment_fitting(
            &seg,
            None,
            &meter,
            Some(&metadata_elision("issue history", byte_ceiling)),
            byte_ceiling,
        ) {
            return rendered;
        }
    }

    let uri = bounded_uri_label(&seg.meta.uri);
    let mut overflow = render_with(&seg, None, 0, &meter);
    overflow.text = format!(
        "Read target {uri} cannot fit below the {byte_ceiling}-byte client delivery limit because its required header exceeds the ceiling."
    );
    overflow.images.clear();
    overflow.meta.truncated = true;
    overflow.meta.continuation = None;
    overflow
}

/// The least a context read of `segments` can carry: every target's frame and
/// `continue:` footer around one unit of its body, so a continuation always
/// moves forward, with the history and affordances a tight read sheds already
/// shed. Measured from this composer's own rendering, as a client joins its
/// text around images. What a model-facing read reserves ahead of the
/// reminders claimed beside it.
pub fn context_structure_bytes(segments: &[ReadSegment], meter: &dyn TokenMeter) -> usize {
    let meter = Metering::new(meter);
    let share = FairShare::new(segments, Carried::NEITHER, &meter, ReadComposition::Current);
    let least = share
        .reserved
        .saturating_add(u32::try_from(segments.len()).unwrap_or(u32::MAX));
    let envelope = compose_at_budget(segments, Carried::NEITHER, &share, false, &meter, least);
    // Shedding metadata leaves a marker in its place; reserve the longest.
    let sheds = segments.iter().any(|segment| {
        segment.affordance.is_some()
            || segment
                .history
                .as_deref()
                .is_some_and(|history| !history.is_empty())
    });
    let marker = if sheds {
        "\n\n".len() + metadata_elision("affordance metadata and issue history", usize::MAX).len()
    } else {
        0
    };
    cairn_common::delivery::delivered_text_bytes(&envelope.text, &envelope.images) + marker
}

fn render_segment_fitting<'t>(
    seg: &'t ReadSegment,
    history: Option<&str>,
    meter: &Metering<'t, '_>,
    marker: Option<&str>,
    ceiling: usize,
) -> Option<RenderedSegment> {
    let finish = |mut rendered: RenderedSegment| {
        if let Some(marker) = marker {
            rendered.text.push_str("\n\n");
            rendered.text.push_str(marker);
        }
        (cairn_common::delivery::delivered_text_bytes(&rendered.text, &rendered.images) <= ceiling)
            .then_some(rendered)
    };

    let full_budget = estimate_len(seg, history, meter, ReadComposition::Current);
    let first = render_with(seg, history, full_budget, meter);
    if let Some(first) = finish(first) {
        return Some(first);
    }

    let mut low = 0;
    let mut high = full_budget.saturating_sub(1);
    let mut best = None;
    while low <= high {
        let budget = low + (high - low) / 2;
        let candidate = render_with(seg, history, budget, meter);
        if let Some(candidate) = finish(candidate) {
            best = Some(candidate);
            low = budget + 1;
        } else {
            if budget == 0 {
                break;
            }
            high = budget.saturating_sub(1);
        }
    }
    best
}

// ---------------------------------------------------------------------------
// Batch assembly.
// ---------------------------------------------------------------------------

/// Which optional parts of its segments a composition pass carries. The
/// fitting passes shed affordances, then history, to get under the client byte
/// ceiling.
#[derive(Clone, Copy)]
struct Carried {
    affordances: bool,
    history: bool,
}

impl Carried {
    const ALL: Self = Self {
        affordances: true,
        history: true,
    };
    const WITHOUT_AFFORDANCES: Self = Self {
        affordances: false,
        history: true,
    };
    const NEITHER: Self = Self {
        affordances: false,
        history: false,
    };

    /// A block the reader asked for whole (`affordance=full`) is carried by
    /// every pass: it is what the read is for, so it is never shed.
    fn affordance(self, segment: &ReadSegment) -> Option<&Affordance> {
        segment
            .affordance
            .as_ref()
            .filter(|affordance| self.affordances || affordance.full_requested)
    }

    fn history(self, segment: &ReadSegment) -> Option<&str> {
        segment.history.as_deref().filter(|_| self.history)
    }
}

/// Estimated untruncated length of a segment's text block, for fair-share
/// budgeting: header (with suffix slack), body, a footer allowance, and history.
fn estimate_len(
    segment: &ReadSegment,
    history: Option<&str>,
    meter: &Metering<'_, '_>,
    composition: ReadComposition,
) -> u32 {
    if composition == ReadComposition::Summer2026 {
        return summer2026_estimate_len(segment, history);
    }
    let images = image_reference_trailer(&segment.images, &segment.meta.uri);
    let estimate = format!(
        "{}\n{}\n{}{}{}",
        header(&segment.meta, segment.meta.shown_units, true),
        segment.body,
        "x".repeat(220),
        images.text,
        history.unwrap_or_default()
    );
    meter.count(&estimate)
}

/// [`estimate_len`] as the [`ReadComposition::Summer2026`] builds computed it,
/// in characters: a bare `=== uri ===` header plus 28 of suffix slack, the body
/// and its separating newline, the 220-character footer allowance, and history
/// with its blank line.
fn summer2026_estimate_len(segment: &ReadSegment, history: Option<&str>) -> u32 {
    let header = format!("=== {} ===", segment.meta.uri).len() + 28;
    let history = history.map_or(0, |history| history.len() + 2);
    let images = image_reference_trailer(&segment.images, &segment.meta.uri)
        .text
        .len();
    let estimate = header
        + usize::from(!segment.body.is_empty())
        + segment.body.len()
        + 220
        + history
        + images;
    u32::try_from(estimate).unwrap_or(u32::MAX)
}

/// One pass's fair-share inputs. None depends on the batch budget, so the
/// byte-ceiling search computes them once per pass rather than once per probe.
struct FairShare {
    lengths: Vec<u32>,
    /// Tokens for the separators between sections and for the affordance
    /// blocks after them, reserved before the remainder is water-filled.
    reserved: u32,
    affordances: Vec<Affordance>,
}

impl FairShare {
    fn new(
        segments: &[ReadSegment],
        carried: Carried,
        meter: &Metering<'_, '_>,
        composition: ReadComposition,
    ) -> Self {
        let lengths = segments
            .iter()
            .map(|segment| estimate_len(segment, carried.history(segment), meter, composition))
            .collect();
        let separators = meter.count(&"\n".repeat(segments.len().saturating_sub(1)));
        let affordances = distinct_affordances(segments, carried);
        // The Summer 2026 composer appended affordance blocks after the
        // budgeted sections without reserving room for them.
        let blocks: u32 = match composition {
            ReadComposition::Current => affordances
                .iter()
                .map(|affordance| meter.count(&format!("\n\n{}", affordance.block)))
                .sum(),
            ReadComposition::Summer2026 => 0,
        };
        Self {
            lengths,
            reserved: separators.saturating_add(blocks),
            affordances,
        }
    }

    /// The batch budget at which every section gets its whole estimate, so no
    /// target is cut for the budget's sake.
    fn full_budget(&self) -> u32 {
        self.lengths
            .iter()
            .copied()
            .fold(self.reserved, u32::saturating_add)
    }
}

/// Whether a context read of `segments` delivers every target's content whole
/// beside every affordance block, within `budget`. When it would not, a caller
/// that can shorten its affordance blocks does so before any content is cut:
/// the blocks are the least load-bearing text in a read. A whole read always
/// composes whole (it refuses an oversized target rather than cutting it).
pub fn composes_whole(
    segments: &[ReadSegment],
    budget: ReadBudget,
    meter: &dyn TokenMeter,
) -> bool {
    let ceiling = match budget {
        ReadBudget::Whole => return true,
        ReadBudget::Context { byte_ceiling } => byte_ceiling,
        ReadBudget::FramedContext {
            byte_ceiling,
            frame_bytes,
        } => byte_ceiling.saturating_sub(frame_bytes),
    };
    let meter = Metering::new(meter);
    let share = FairShare::new(segments, Carried::ALL, &meter, ReadComposition::Current);
    let envelope = compose_at_budget(
        segments,
        Carried::ALL,
        &share,
        false,
        &meter,
        share.full_budget(),
    );
    cairn_common::delivery::delivered_text_bytes(&envelope.text, &envelope.images) <= ceiling
}

/// Compose produced segments into one envelope under a single budget. Affordances
/// are deduped by `(kind, block)` and appended once after all content, so
/// truncation can never cut them.
///
/// Shared by the live `read_batch` dispatch ([`super::batch`]) and archival
/// reconstruction ([`crate::storage::events::reconstruct`]): both feed a `Vec<ReadSegment>`
/// through this one composer so a reconstructed read reproduces the live envelope
/// byte-for-byte.
pub fn assemble(
    segments: Vec<ReadSegment>,
    budget: ReadBudget,
    meter: &dyn TokenMeter,
) -> ReadBatchEnvelope {
    assemble_inner(segments, false, budget, meter)
}

/// Compose a batch while retaining each final, post-budget segment body in the
/// envelope. The bodies exclude the generated `=== uri [suffix] ===` header but
/// include continuation footers and history exactly as rendered in `text`.
pub fn assemble_with_bodies(
    segments: Vec<ReadSegment>,
    budget: ReadBudget,
    meter: &dyn TokenMeter,
) -> ReadBatchEnvelope {
    assemble_inner(segments, true, budget, meter)
}

/// Recompose archived reads written under the former character budget, with
/// the fair-share estimate of `composition`'s era.
pub fn assemble_legacy_chars(
    segments: Vec<ReadSegment>,
    meter: &dyn TokenMeter,
    composition: ReadComposition,
) -> ReadBatchEnvelope {
    // Historical character-budget envelopes must reconstruct byte-for-byte.
    assemble_at_budget(segments, false, meter, 45 * 1000, composition)
}

fn assemble_inner(
    segments: Vec<ReadSegment>,
    include_bodies: bool,
    budget: ReadBudget,
    meter: &dyn TokenMeter,
) -> ReadBatchEnvelope {
    let ceiling = match budget {
        ReadBudget::Whole => return assemble_whole(&segments, include_bodies),
        ReadBudget::Context { byte_ceiling } => byte_ceiling,
        ReadBudget::FramedContext {
            byte_ceiling,
            frame_bytes,
        } => byte_ceiling.saturating_sub(frame_bytes),
    };
    let meter = Metering::new(meter);
    if let Some(envelope) = assemble_fitting(
        &segments,
        Carried::ALL,
        include_bodies,
        &meter,
        None,
        ceiling,
    ) {
        return envelope;
    }

    // Each later pass sheds something more. One with nothing to shed would
    // render the previous pass's sections under a marker no shorter than that
    // pass's, which cannot fit where they did not, so it is not run.
    if segments.iter().any(|segment| segment.affordance.is_some()) {
        if let Some(envelope) = assemble_fitting(
            &segments,
            Carried::WITHOUT_AFFORDANCES,
            include_bodies,
            &meter,
            Some(&metadata_elision("affordance metadata", ceiling)),
            ceiling,
        ) {
            return envelope;
        }
    }
    if segments.iter().any(|segment| {
        segment
            .history
            .as_deref()
            .is_some_and(|history| !history.is_empty())
    }) {
        if let Some(envelope) = assemble_fitting(
            &segments,
            Carried::NEITHER,
            include_bodies,
            &meter,
            Some(&metadata_elision(
                "affordance metadata and issue history",
                ceiling,
            )),
            ceiling,
        ) {
            return envelope;
        }
    }

    let largest_header = segments
        .iter()
        .max_by_key(|segment| header(&segment.meta, 0, true).len())
        .map(|segment| {
            (
                segment.meta.uri.as_str(),
                header(&segment.meta, 0, true).len(),
            )
        });
    let requested = segments.iter().any(|segment| {
        segment
            .affordance
            .as_ref()
            .is_some_and(|a| a.full_requested)
    });
    let refusal = match largest_header {
        Some(_) if requested => format!(
            "Read batch of {} targets cannot fit below the {ceiling}-byte client delivery limit with the full affordance blocks it asked for (`affordance=full`). Read each full block in a call of its own, or without the other targets.",
            segments.len()
        ),
        Some((uri, bytes)) if bytes > ceiling => format!(
            "Read target {} cannot fit below the {ceiling}-byte client delivery limit because its required header exceeds the ceiling.",
            bounded_uri_label(uri)
        ),
        Some((_, _)) => format!(
            "Read batch of {} targets cannot fit below the {ceiling}-byte client delivery limit because the required headers for its targets exceed the ceiling on their own. Split the request into fewer targets.",
            segments.len()
        ),
        None => format!("Empty read batch cannot be rendered below the {ceiling}-byte client delivery limit."),
    };
    let share = FairShare::new(
        &segments,
        Carried::NEITHER,
        &meter,
        ReadComposition::Current,
    );
    let mut overflow = compose_at_budget(
        &segments,
        Carried::NEITHER,
        &share,
        include_bodies,
        &meter,
        0,
    );
    overflow.text = refusal.clone();
    overflow.images.clear();
    for meta in &mut overflow.segments {
        meta.truncated = true;
        meta.continuation = None;
        meta.image_count = 0;
    }
    if let Some(bodies) = &mut overflow.bodies {
        bodies.fill(String::new());
        if let Some(first) = bodies.first_mut() {
            *first = refusal;
        }
    }
    overflow
}

fn assemble_fitting<'t>(
    segments: &'t [ReadSegment],
    carried: Carried,
    include_bodies: bool,
    meter: &Metering<'t, '_>,
    marker: Option<&str>,
    ceiling: usize,
) -> Option<ReadBatchEnvelope> {
    let finish = |mut envelope: ReadBatchEnvelope| {
        if let Some(marker) = marker {
            envelope.text.push_str("\n\n");
            envelope.text.push_str(marker);
        }
        (cairn_common::delivery::delivered_text_bytes(&envelope.text, &envelope.images) <= ceiling)
            .then_some(envelope)
    };
    let share = FairShare::new(segments, carried, meter, ReadComposition::Current);
    let at_budget =
        |budget| compose_at_budget(segments, carried, &share, include_bodies, meter, budget);

    let full_budget = share.full_budget();
    if let Some(first) = finish(at_budget(full_budget)) {
        return Some(first);
    }

    // Recompose at progressively tighter token budgets rather than slicing the
    // finished text. That keeps fair-share representation of every target and
    // lets the canonical renderer regenerate truthful headers and continuations.
    let mut low = 0;
    let mut high = full_budget.saturating_sub(1);
    let mut best = None;
    while low <= high {
        let budget = low + (high - low) / 2;
        if let Some(candidate) = finish(at_budget(budget)) {
            best = Some(candidate);
            low = budget + 1;
        } else {
            if budget == 0 {
                break;
            }
            high = budget.saturating_sub(1);
        }
    }

    best
}

fn assemble_at_budget(
    segments: Vec<ReadSegment>,
    include_bodies: bool,
    meter: &dyn TokenMeter,
    batch_budget: u32,
    composition: ReadComposition,
) -> ReadBatchEnvelope {
    let meter = Metering::new(meter);
    let share = FairShare::new(&segments, Carried::ALL, &meter, composition);
    compose_at_budget(
        &segments,
        Carried::ALL,
        &share,
        include_bodies,
        &meter,
        batch_budget,
    )
}

fn compose_at_budget<'t>(
    segments: &'t [ReadSegment],
    carried: Carried,
    share: &FairShare,
    include_bodies: bool,
    meter: &Metering<'t, '_>,
    batch_budget: u32,
) -> ReadBatchEnvelope {
    let budgets = fair_share_budgets(&share.lengths, batch_budget.saturating_sub(share.reserved));
    compose(
        segments,
        carried,
        include_bodies,
        &share.affordances,
        |segment, index| render_with(segment, carried.history(segment), budgets[index], meter),
    )
}

/// Compose code reads through the same segment renderer without a context or
/// byte bound: this response is parsed by code rather than delivered through
/// an agent client. Resource producers still honor the caller's explicit windows.
fn assemble_whole(segments: &[ReadSegment], include_bodies: bool) -> ReadBatchEnvelope {
    let meter = Metering::new(&ByteMeter);
    let affordances = distinct_affordances(segments, Carried::ALL);
    compose(
        segments,
        Carried::ALL,
        include_bodies,
        &affordances,
        |segment, _| render_with(segment, segment.history.as_deref(), u32::MAX, &meter),
    )
}

/// The affordance blocks a pass carries, deduped by `(kind, block)` in
/// first-seen order: what the composed text appends once after all content.
fn distinct_affordances(segments: &[ReadSegment], carried: Carried) -> Vec<Affordance> {
    let mut affordances: Vec<Affordance> = Vec::new();
    for affordance in segments
        .iter()
        .filter_map(|segment| carried.affordance(segment))
    {
        if !affordances
            .iter()
            .any(|existing| existing.kind == affordance.kind && existing.block == affordance.block)
        {
            affordances.push(affordance.clone());
        }
    }
    affordances
}

/// Join rendered segments into one envelope: sections in input order, then
/// the deduped affordance blocks. `render` turns the segment at an index into
/// its final section; how much of it survives is the caller's budget.
///
/// Each segment's images are placed in the batch text after their own
/// segment's references, so an image read between two other targets arrives
/// between them. The last segment's images arrive after everything — the
/// affordance blocks, and whatever the transport edge appends — which is
/// where every read's images arrived before they had places.
fn compose<'t>(
    segments: &'t [ReadSegment],
    carried: Carried,
    include_bodies: bool,
    affordances: &[Affordance],
    mut render: impl FnMut(&'t ReadSegment, usize) -> RenderedSegment,
) -> ReadBatchEnvelope {
    let structured_affordances: Vec<Affordance> = segments
        .iter()
        .filter_map(|segment| carried.affordance(segment).cloned())
        .collect();
    let mut text = String::new();
    let mut images = Vec::new();
    let mut metas: Vec<SegmentMeta> = Vec::new();
    let mut bodies = include_bodies.then(|| Vec::with_capacity(segments.len()));
    let last = segments.len().saturating_sub(1);
    for (index, segment) in segments.iter().enumerate() {
        let mut rendered = render(segment, index);
        if !text.is_empty() {
            text.push('\n');
        }
        let start = text.len();
        rendered.meta.frame_lines = Some(rendered.text.split('\n').count());
        text.push_str(&rendered.text);
        for image in &mut rendered.images {
            image.at = image.at.filter(|_| index != last).map(|at| start + at);
        }
        rendered.meta.image_count = rendered.images.len();
        if let Some(bodies) = &mut bodies {
            let body = rendered
                .text
                .split_once('\n')
                .map_or("", |(_, body)| body)
                .to_string();
            bodies.push(body);
        }
        images.extend(rendered.images);
        metas.push(rendered.meta);
    }

    for affordance in affordances {
        text.push_str("\n\n");
        text.push_str(&affordance.block);
    }

    ReadBatchEnvelope {
        text,
        images,
        segments: metas,
        affordances: structured_affordances,
        bodies,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::token_meter::Cut;

    /// A producer's stated time rides the bracketed suffix after its counts,
    /// and its notes follow the adjustments under the fence.
    #[test]
    fn a_stated_time_and_notes_ride_the_header() {
        let mut meta = SegmentMeta::new(
            "cairn://db?sql=x",
            SegmentKind::Resource,
            NaturalUnit::Record,
            cairn_common::read::BodyFormat::Rows,
        );
        meta.unit_noun = Some("rows".into());
        meta.total_units = Some(3201);
        meta.elapsed_ms = Some(41);
        meta.adjustments = vec!["Adjusted: a".into()];
        meta.notes = vec!["Interrupted at 1.0s".into()];
        assert_eq!(
            header(&meta, 100, false),
            "=== cairn://db?sql=x [100 of 3201 rows · 41 ms] ===\nAdjusted: a\nInterrupted at 1.0s"
        );
        meta.elapsed_ms = Some(43_012);
        meta.unit_noun = None;
        meta.adjustments.clear();
        meta.notes.clear();
        assert_eq!(
            header(&meta, 100, false),
            "=== cairn://db?sql=x [43.0 s] ==="
        );
    }

    static BYTE_METER: ByteMeter = ByteMeter;
    const TEST_DELIVERY_BYTES: usize = 40_000;
    const CONTEXT: ReadBudget = ReadBudget::Context {
        byte_ceiling: TEST_DELIVERY_BYTES,
    };

    fn render_segment(seg: ReadSegment, budget: usize) -> RenderedSegment {
        super::render_segment(seg, budget.try_into().unwrap(), &BYTE_METER)
    }

    fn file_seg(uri: &str, numbered_body: &str, total: usize, offset: usize) -> ReadSegment {
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::File,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(total);
        meta.offset = offset;
        ReadSegment::text(numbered_body, meta)
    }

    #[test]
    fn body_format_is_only_metadata() {
        let mut segment = ReadSegment::text(
            "id\tstatus\n1\tactive",
            SegmentMeta::new(
                "cairn://db?sql=SELECT id, status FROM issues",
                SegmentKind::Resource,
                NaturalUnit::Record,
                cairn_common::read::BodyFormat::Rows,
            ),
        );
        let tagged = assemble(vec![segment.clone()], ReadBudget::Whole, &BYTE_METER);
        segment.meta.body_format = cairn_common::read::BodyFormat::Text;
        let old = assemble(vec![segment], ReadBudget::Whole, &BYTE_METER);
        assert_eq!(tagged.text, old.text);
        assert_eq!(
            tagged.segments[0].body_format,
            cairn_common::read::BodyFormat::Rows
        );
        assert_eq!(
            old.segments[0].body_format,
            cairn_common::read::BodyFormat::Text
        );
    }

    /// An offset past the end of a short body is said in words, never as an
    /// inverted range like `[lines 2–1 of 1]`.
    #[test]
    fn an_offset_past_the_end_says_how_long_the_body_is() {
        let window = window_text_lines("only line", Some(1470), Some(14));
        let mut meta = SegmentMeta::new(
            "cairn://p/X/vcs/ancestry?offset=1470&limit=14",
            SegmentKind::Resource,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(window.total);
        meta.offset = window.offset;
        meta.limit = Some(14);
        let out = render_segment(ReadSegment::text(window.body, meta), 10_000);
        assert_eq!(
            out.text,
            "=== cairn://p/X/vcs/ancestry?offset=1470&limit=14 [1 line; offset 1470 is past the end] ===\nThe body has 1 line, so offset=1470 is past its end; offset=0 reads from the start and offset=-N the last N lines."
        );
        assert!(out.meta.continuation.is_none());
    }

    /// The shown-line count a composed batch's `[lines 1–N of M — ...]`
    /// footer names for `uri`.
    fn footer_lines(text: &str, uri: &str) -> usize {
        let section = &text[text.find(&format!("=== {uri}")).unwrap()..];
        let section = &section[..section[4..]
            .find("\n=== ")
            .map_or(section.len(), |end| end + 4)];
        assert!(
            section.contains("output truncated to fit budget"),
            "{section}"
        );
        // The footer, not the header that leads with the same words.
        let footer =
            &section[section.rfind("[lines 1\u{2013}").unwrap() + "[lines 1\u{2013}".len()..];
        footer[..footer.find(' ').unwrap()].parse().unwrap()
    }

    /// The Summer 2026 fair share (cairn/6792): a short target takes exactly
    /// that era's character estimate and a long one gets what is left, so
    /// the long one is cut at a different line under each composition. This is
    /// the shape of the two-file specimen that cut at 537 lines then and 538
    /// now.
    #[test]
    fn the_summer_2026_estimate_moves_where_a_long_target_is_cut() {
        let small = file_seg("file:small.rs", "1\tfn small() {}", 1, 0);
        // Lines shorter than the gap between the two estimates, so the gap
        // moves the cut.
        let long_body = (1..=20_000)
            .map(|line| format!("{line}\tx"))
            .collect::<Vec<_>>()
            .join("\n");
        let long = file_seg("file:bash.rs", &long_body, 20_000, 0);
        // "=== file:small.rs ===" (21) + 28, the body and its newline (16),
        // and the 220-character footer allowance.
        assert_eq!(summer2026_estimate_len(&small, None), 21 + 28 + 16 + 220);

        let cut = |composition| {
            let text =
                assemble_legacy_chars(vec![small.clone(), long.clone()], &BYTE_METER, composition)
                    .text;
            assert!(text.starts_with("=== file:small.rs"), "{text}");
            footer_lines(&text, "file:bash.rs")
        };
        let (current, summer) = (
            cut(ReadComposition::Current),
            cut(ReadComposition::Summer2026),
        );
        // The older estimate is the larger, so the long target kept one line
        // fewer then, as the specimen did.
        assert_eq!((current, summer), (6_526, 6_525));
    }

    /// Summer 2026 appended affordance blocks after the budgeted sections
    /// without reserving room for them, so the same lone target keeps more of
    /// its body under that composition.
    #[test]
    fn the_summer_2026_composer_reserves_nothing_for_affordances() {
        let body = (1..=6_178)
            .map(|line| format!("{line}\t{}", "x".repeat(70)))
            .collect::<Vec<_>>()
            .join("\n");
        let mut segment = file_seg("file:bash.rs", &body, 6_178, 0);
        segment.affordance = Some(Affordance {
            full_ref: String::new(),
            full_requested: false,
            kind: SegmentKind::File,
            block: format!("## File affordance\n{}", "y".repeat(900)),
            spec: None,
        });
        let cut = |composition| {
            let text = assemble_legacy_chars(vec![segment.clone()], &BYTE_METER, composition).text;
            footer_lines(&text, "file:bash.rs")
        };
        assert!(
            cut(ReadComposition::Summer2026) > cut(ReadComposition::Current),
            "the reservation is what the current composition subtracts"
        );
    }

    fn image_seg(uri: &str, stored: Option<&str>) -> ReadSegment {
        let mut seg = ReadSegment::text(
            String::new(),
            SegmentMeta::new(
                uri,
                SegmentKind::Image,
                NaturalUnit::Line,
                cairn_common::read::BodyFormat::Image,
            ),
        );
        let mut image = ImageBlock::inline("image/png", "b64");
        image.uri = stored.map(str::to_string);
        seg.images.push(image);
        seg
    }

    const STORED_IMAGE: &str =
        "cairn://p/CAIRN/images/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    /// The text blocks of `envelope` joined the way a model client keeps them.
    fn joined_blocks(envelope: &ReadBatchEnvelope) -> String {
        let anchored =
            cairn_common::read::AnchoredText::new(envelope.text.clone(), envelope.images.clone());
        anchored
            .blocks()
            .into_iter()
            .filter_map(|block| match block {
                cairn_common::read::OrderedBlock::Text(text) => Some(text.to_string()),
                cairn_common::read::OrderedBlock::Image(_) => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn an_image_read_between_two_targets_arrives_between_them() {
        let envelope = assemble(
            vec![
                image_seg("cairn:~/browser?screenshot", Some(STORED_IMAGE)),
                file_seg("file:a.rs", "     1\tfn main() {}", 1, 0),
                image_seg("file:last.png", Some(STORED_IMAGE)),
            ],
            CONTEXT,
            &BYTE_METER,
        );
        assert_eq!(envelope.images.len(), 2);
        let at = envelope.images[0].at.expect("the first image is placed");
        assert!(
            envelope.text[..at].ends_with(&format!("![browser]({STORED_IMAGE})")),
            "{}",
            envelope.text
        );
        assert!(envelope.text[at..].starts_with("\n=== file:a.rs"));
        // The last segment's image arrives after everything, as every read's did.
        assert_eq!(envelope.images[1].at, None);
        let counts: Vec<usize> = envelope
            .segments
            .iter()
            .map(|meta| meta.image_count)
            .collect();
        assert_eq!(counts, [1, 0, 1]);
        assert_eq!(joined_blocks(&envelope), envelope.text);
    }

    #[test]
    fn a_single_image_read_composes_exactly_as_before() {
        let envelope = assemble(
            vec![image_seg("file:plots/fig.png", Some(STORED_IMAGE))],
            CONTEXT,
            &BYTE_METER,
        );
        assert_eq!(envelope.images[0].at, None);
        // Serialized exactly as an un-anchored block: no `at` on the wire.
        assert!(!serde_json::to_string(&envelope).unwrap().contains("\"at\""));
    }

    #[test]
    fn unpromoted_image_renders_exactly_as_before() {
        // Archival reconstruction rebuilds blocks from bytes alone and can carry
        // no durable URI; those reads must still compose byte-for-byte as they
        // originally did.
        let r = render_segment(image_seg("file:logo.png", None), 10_000);
        assert_eq!(r.text, "=== file:logo.png ===");
    }

    #[test]
    fn image_reference_follows_a_body_and_its_continue_footer() {
        // A browser screenshot carries a status banner; the reference is a
        // trailer after everything the body and footer say, like issue history.
        let mut seg = image_seg("cairn:~/browser?screenshot", Some(STORED_IMAGE));
        seg.body = "Browser: https://example.com".to_string();
        seg.meta.kind = SegmentKind::Resource;
        seg.meta.total_units = Some(1);
        let r = render_segment(seg, 10_000);
        assert_eq!(
            r.text,
            format!(
                "=== cairn:~/browser?screenshot [lines 1\u{2013}1 of 1] ===\nBrowser: https://example.com\n![browser]({STORED_IMAGE})"
            )
        );
    }

    #[test]
    fn image_reference_survives_a_budget_that_truncates_the_body() {
        // The reference is budgeted like history: a tight budget cuts body lines,
        // never the one line that makes the image visible at all.
        let mut seg = image_seg("cairn:~/browser?screenshot", Some(STORED_IMAGE));
        seg.body = (1..=200)
            .map(|i| format!("line {i} {}", "x".repeat(80)))
            .collect::<Vec<_>>()
            .join("\n");
        seg.meta.kind = SegmentKind::Resource;
        seg.meta.total_units = Some(200);
        let r = render_segment(seg, 1_500);
        assert!(r.text.len() <= 1_500);
        assert!(r.meta.truncated);
        assert!(r.text.ends_with(&format!("![browser]({STORED_IMAGE})")));
    }

    /// A `head_limit` window that elided matches must be visible in the
    /// composed text alone — header and footer — because that text is all an
    /// agent reading an enumeration ever sees. The counts stay the whole
    /// result's; the window says how much of it is here; the continue advances
    /// `head_offset` past it, so the next read holds the next matches only.
    #[test]
    fn a_windowed_grep_says_so_in_its_header_and_footer() {
        let uri = "file:src?grep=needle&head_limit=8";
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Grep,
            NaturalUnit::Match,
            cairn_common::read::BodyFormat::Matches,
        );
        meta.match_count = Some(23);
        meta.file_count = Some(6);
        meta.total_units = Some(23);
        meta.unit_noun = Some("matches".to_string());
        meta.grep_shown = Some(8);
        let r = render_segment(ReadSegment::text("src/a.rs:1:needle", meta), 10_000);

        assert!(
            r.text.starts_with(
                "=== file:src?grep=needle&head_limit=8 [23 matches in 6 files; 8 of 23 matches shown] ==="
            ),
            "{}",
            r.text
        );
        assert!(
            r.text.ends_with(
                "[matches 1\u{2013}8 of 23 \u{2014} continue: file:src?grep=needle&head_limit=8&head_offset=8]"
            ),
            "{}",
            r.text
        );
        // A partial read is a truncated read, for consumers that read metadata
        // rather than text.
        assert!(r.meta.truncated);
    }

    /// The same segment with nothing elided keeps the plain header and grows no
    /// footer: the marker means something precisely because a complete read does
    /// not carry it.
    #[test]
    fn a_complete_grep_carries_no_window_marker() {
        let mut meta = SegmentMeta::new(
            "file:src?grep=needle",
            SegmentKind::Grep,
            NaturalUnit::Match,
            cairn_common::read::BodyFormat::Matches,
        );
        meta.match_count = Some(23);
        meta.file_count = Some(6);
        meta.total_units = Some(23);
        meta.unit_noun = Some("matches".to_string());
        let r = render_segment(ReadSegment::text("src/a.rs:1:needle", meta), 10_000);

        assert_eq!(
            r.text,
            "=== file:src?grep=needle [23 matches in 6 files] ===\nsrc/a.rs:1:needle"
        );
        assert!(!r.meta.truncated);
    }

    #[test]
    fn full_small_read_emits_line_suffix_and_no_footer() {
        let body = "     1\ta\n     2\tb\n     3\tc";
        let r = render_segment(file_seg("file:x.rs", body, 3, 0), 10_000);
        assert!(!r.meta.truncated);
    }

    /// `meta.continuation` is the URI the rendered footer names, for every
    /// footer shape, and absent whenever no footer names one. The record case
    /// carries a verbatim multi-line `sql=` value, whose footer spans two
    /// physical lines and so cannot be recovered line by line.
    #[test]
    fn continuation_metadata_is_the_uri_the_footer_names() {
        let sql_uri = "cairn://db?limit=1&format=json&sql=SELECT id -- first\nFROM posts";
        let record = render_segment(
            record_seg(
                sql_uri,
                r#"{"type":"row","values":[1]}"#,
                Some(2),
                1,
                Some("rows"),
                0,
            ),
            10_000,
        );
        let target = record.meta.continuation.clone().unwrap();
        assert!(target.contains("-- first\nFROM posts"), "{target}");
        assert!(target.ends_with("offset=1"), "{target}");
        assert!(record.text.ends_with(&format!("continue: {target}]")));

        let line = render_segment(file_seg("file:x.rs", "     1\ta\n     2\tb", 9, 0), 10_000);
        assert_eq!(
            line.meta.continuation.as_deref(),
            Some("file:x.rs?offset=2")
        );
        assert_eq!(line.meta.continuation, continuation(&line.text));

        let grep_meta = |uri: &str| {
            let mut meta = SegmentMeta::new(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(200);
            meta.file_count = Some(1);
            meta.total_units = Some(200);
            meta.unit_noun = Some("matches".to_string());
            meta
        };
        let mut window = grep_meta("file:src?grep=needle&head_limit=8");
        window.grep_shown = Some(8);
        let windowed = render_segment(ReadSegment::text("src/a.rs:1:needle", window), 10_000);
        assert_eq!(
            windowed.meta.continuation.as_deref(),
            Some("file:src?grep=needle&head_limit=8&head_offset=8")
        );
        assert_eq!(windowed.meta.continuation, continuation(&windowed.text));

        let matches: Vec<String> = (1..=200)
            .map(|n| format!("src/a.rs:{n}:needle {}", "x".repeat(40)))
            .collect();
        let mut cut_meta = grep_meta("file:src?grep=needle");
        cut_meta.unit_ends = Some((1..=200).collect());
        let cut = render_segment(ReadSegment::text(matches.join("\n"), cut_meta), 400);
        assert!(cut
            .meta
            .continuation
            .as_deref()
            .unwrap()
            .contains("head_offset="));
        assert_eq!(cut.meta.continuation, continuation(&cut.text));

        let whole = render_segment(file_seg("file:x.rs", "     1\ta", 1, 0), 10_000);
        assert!(!whole.text.contains("continue:"));
        assert_eq!(whole.meta.continuation, None);
        let last_page = render_segment(
            record_seg(
                "cairn://p/CAIRN/issues?offset=140&limit=10",
                "- tail",
                Some(142),
                2,
                Some("issues"),
                140,
            ),
            10_000,
        );
        assert_eq!(last_page.meta.continuation, None);
        let complete = render_segment(
            ReadSegment::text("src/a.rs:1:needle", grep_meta("file:src?grep=needle")),
            10_000,
        );
        assert_eq!(complete.meta.continuation, None);
    }

    #[test]
    fn budget_truncates_on_line_boundary_with_footer() {
        let mut body = String::new();
        for i in 1..=200 {
            body.push_str(&format!("{:>6}\t{}\n", i, "x".repeat(80)));
        }
        let body = body.trim_end().to_string();
        let r = render_segment(file_seg("file:big.rs", &body, 200, 0), 1_500);
        assert!(r.text.len() <= 1_500);
        assert!(r.meta.truncated);
        // The continue URI advances past the shown lines.
        assert!(r.text.contains("offset="));
    }

    #[test]
    fn single_huge_line_uses_char_offset_and_advances() {
        // One numbered line far larger than the budget: the dead-end case.
        let line = format!("{:>6}\t🦀{}", 1, "y".repeat(5_000));
        let minimum = render_segment(file_seg("file:huge.rs", &line, 1, 0), 0);
        assert!(minimum.text.contains("\t🦀\n"));
        assert!(minimum.text.contains("char_offset=1"));
        let r = render_segment(file_seg("file:huge.rs", &line, 1, 0), 500);
        assert!(r.text.len() <= 500);
        assert!(r.meta.char_continuation);
        assert!(r.text.contains("char_offset="));
        // The reported char_offset is > 0 so re-reading strictly advances.
        let marker = "char_offset=";
        let idx = r.text.find(marker).unwrap() + marker.len();
        let digits: String = r.text[idx..]
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        assert!(digits.parse::<usize>().unwrap() >= 1);
    }

    #[test]
    fn char_continuation_preserves_projection_and_accumulates_offset() {
        let target = line_continue_target(
            "cairn://p/CAIRN/1/1/builder/chat/raw?format=json&offset=0&char_offset=120",
            0,
            1,
            None,
            Some(80),
        );
        assert_eq!(
            target,
            "cairn://p/CAIRN/1/1/builder/chat/raw?format=json&offset=0&char_offset=200"
        );
    }

    #[test]
    fn completed_char_fragment_drops_char_offset_before_next_line() {
        let target = line_continue_target(
            "cairn://p/CAIRN/1/1/builder/chat/raw?format=json&offset=0&char_offset=200",
            0,
            1,
            Some(1),
            None,
        );
        assert_eq!(
            target,
            "cairn://p/CAIRN/1/1/builder/chat/raw?format=json&offset=1&limit=1"
        );
    }

    #[test]
    fn grep_single_file_suffix_omits_files() {
        let mut meta = SegmentMeta::new(
            "file:a.rs?grep=foo",
            SegmentKind::Grep,
            NaturalUnit::Match,
            cairn_common::read::BodyFormat::Matches,
        );
        meta.match_count = Some(3);
        meta.file_count = None;
        let r = render_segment(ReadSegment::text("a.rs:1:foo", meta), 10_000);
        assert!(r.text.starts_with("=== file:a.rs?grep=foo [3 matches] ==="));
    }

    #[test]
    fn empty_file_has_bare_header() {
        let r = render_segment(file_seg("file:empty.rs", "", 0, 0), 10_000);
        assert_eq!(r.text, "=== file:empty.rs ===");
    }

    /// The label is composed from metadata alone, so a transcript rebuilt from
    /// the archived envelope renders the same header the live read did; and a
    /// segment without one serializes exactly as it did before the field
    /// existed.
    #[test]
    fn revision_round_trips_through_the_archived_envelope() {
        let mut seg = file_seg("file:x.rs?branch=main", "     1\ta", 1, 0);
        seg.meta.revision = Some("main@9e77a275 committed 2m ago".into());
        let live = render_segment(seg.clone(), 10_000);
        let archived: ReadSegment =
            serde_json::from_str(&serde_json::to_string(&seg).unwrap()).unwrap();
        assert_eq!(render_segment(archived, 10_000).text, live.text);

        let plain = file_seg("file:x.rs", "     1\ta", 1, 0);
        assert!(!serde_json::to_string(&plain.meta)
            .unwrap()
            .contains("revision"));
        let legacy: SegmentMeta =
            serde_json::from_str(&serde_json::to_string(&plain.meta).unwrap()).unwrap();
        assert_eq!(legacy.revision, None);
    }

    #[test]
    fn glob_uri_with_brackets_is_not_mistaken_for_suffix() {
        // A glob URI legitimately contains brackets; the suffix is appended after
        // a space and the URI's own brackets stay intact.
        let mut meta = SegmentMeta::new(
            "file:src?glob=**/[abc].rs",
            SegmentKind::Glob,
            NaturalUnit::File,
            cairn_common::read::BodyFormat::Text,
        );
        meta.file_count = Some(2);
        let r = render_segment(ReadSegment::text("a.rs", meta), 10_000);
        assert!(r
            .text
            .starts_with("=== file:src?glob=**/[abc].rs [2 files] ==="));
    }

    fn record_seg(
        uri: &str,
        body: &str,
        total: Option<usize>,
        shown: usize,
        noun: Option<&str>,
        offset: usize,
    ) -> ReadSegment {
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Resource,
            NaturalUnit::Record,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = total;
        meta.shown_units = shown;
        meta.unit_noun = noun.map(str::to_string);
        meta.offset = offset;
        ReadSegment::text(body, meta)
    }

    #[test]
    fn record_segment_emits_item_suffix_and_paging_footer() {
        let r = record_seg(
            "cairn://p/CAIRN/issues?limit=10",
            "- issue one\n- issue two",
            Some(142),
            10,
            Some("issues"),
            0,
        );
        let out = render_segment(r, 10_000);
        assert!(out.meta.truncated);
    }

    /// A zero-unit page cannot advance: its continue would be its own URI.
    #[test]
    fn record_segment_with_zero_shown_reports_total_without_continuation() {
        let mut r = record_seg(
            "cairn://p/CAIRN/issues?limit=0",
            "",
            Some(142),
            0,
            Some("issues"),
            0,
        );
        r.meta.limit = Some(0);
        let out = render_segment(r, 10_000);
        assert!(!out.text.contains("continue:"));
        assert!(!out.meta.truncated);
    }

    #[test]
    fn line_framed_record_budget_keeps_truthful_row_continuation() {
        let schema = r#"{"type":"columns","columns":["value"]}"#;
        let row = |value: char| {
            format!(
                r#"{{"type":"row","values":["{}"]}}"#,
                value.to_string().repeat(180)
            )
        };
        let body = format!("{schema}\n{}\n{}\n{}", row('a'), row('b'), row('c'));
        let mut segment = record_seg(
            "cairn://db?sql=SELECT value&format=json&limit=3",
            &body,
            Some(3),
            3,
            Some("rows"),
            0,
        );
        segment.meta.limit = Some(3);
        segment.meta.record_prelude_lines = Some(1);

        let out = render_segment(segment, 500);

        assert!(out.meta.truncated);
        assert_eq!(out.meta.shown_units, 1);
        assert!(out.text.lines().any(|line| line == schema));
        for line in out.text.lines().filter(|line| line.starts_with('{')) {
            serde_json::from_str::<serde_json::Value>(line).unwrap();
        }
    }

    /// The TSV projection's prelude is its column-name row. A cut that keeps it
    /// and two rows reports two rows and continues at the third.
    #[test]
    fn tsv_record_budget_cut_counts_rendered_rows() {
        let rows: Vec<String> = (1..=40)
            .map(|id| format!("{id}\t{}", "title words ".repeat(6)))
            .collect();
        let body = format!("id\ttitle\n{}", rows.join("\n"));
        let uri = "cairn://db?sql=SELECT id, title FROM issues&limit=40&offset=0";
        let mut segment = record_seg(uri, &body, Some(6581), 40, Some("rows"), 0);
        segment.meta.limit = Some(40);
        segment.meta.record_prelude_lines = Some(1);

        let out = render_segment(segment, 300);

        let rendered_rows = out
            .text
            .lines()
            .filter(|line| {
                line.split('\t')
                    .next()
                    .is_some_and(|id| id.parse::<usize>().is_ok())
            })
            .count();
        assert!(rendered_rows > 0 && rendered_rows < 40, "{}", out.text);
        assert_eq!(out.meta.shown_units, rendered_rows);
        assert!(out
            .text
            .starts_with(&format!("=== {uri} [{rendered_rows} of 6581 rows] ===")));
        assert!(out.text.contains(&format!(
            "[rows 1\u{2013}{rendered_rows} of 6581 \u{2014} continue: cairn://db?sql=SELECT id, title FROM issues&limit=40&offset={rendered_rows}]"
        )));
    }

    /// A producer that declares no framing cannot have its cut counted, so the
    /// page claims no count and its continuation re-reads the same start under a
    /// smaller limit: it may repeat records but can never skip one.
    #[test]
    fn unframed_record_budget_cut_claims_no_count_and_never_skips() {
        let entries: Vec<String> = (1..=50)
            .map(|n| {
                format!(
                    "- [CAIRN-{n}] issue title {}\n  - held: waiting",
                    "x".repeat(40)
                )
            })
            .collect();
        let body = format!(
            "# Issues \u{2014} CAIRN\n\n50 issue(s)\n\n{}",
            entries.join("\n")
        );
        let uri = "cairn://p/CAIRN/issues?limit=50&offset=100";
        let mut segment = record_seg(uri, &body, Some(6581), 50, Some("issues"), 100);
        segment.meta.limit = Some(50);

        let out = render_segment(segment, 400);

        assert!(out.meta.truncated);
        assert_eq!(out.meta.shown_units, 0);
        assert!(!out.text.contains("50 of 6581"), "{}", out.text);
        assert!(!out.text.contains("offset=150"), "{}", out.text);
        let marker = "continue: ";
        let start = out.text.find(marker).unwrap() + marker.len();
        let end = out.text[start..].find(']').unwrap() + start;
        let continuation = &out.text[start..end];
        let params = split_target_query(continuation).unwrap().params;
        let value = |key: &str| {
            params
                .iter()
                .find(|param| param.key == key)
                .map(|param| param.value.parse::<usize>().unwrap())
        };
        assert_eq!(value("offset"), Some(100));
        let limit = value("limit").unwrap();
        assert!((1..50).contains(&limit), "{continuation}");
    }

    /// An uncounted cut of a single-record page has no smaller page to offer.
    #[test]
    fn unframed_single_record_budget_cut_offers_no_continuation() {
        let body = format!("## Turn 1\n{}", "word ".repeat(400));
        let mut segment = record_seg(
            "cairn://p/CAIRN/1/1/builder/chat?limit=1",
            &body,
            Some(9),
            1,
            Some("turns"),
            0,
        );
        segment.meta.natural_unit = NaturalUnit::Turn;
        segment.meta.limit = Some(1);

        let out = render_segment(segment, 200);

        assert!(out.meta.truncated);
        assert_eq!(out.meta.shown_units, 0);
        assert!(!out.text.contains("continue:"), "{}", out.text);
        assert_eq!(out.meta.continuation, None);
    }

    /// A zero-line prelude whose first record alone exceeds the budget keeps
    /// only a prefix of that record, which is no complete record at all.
    #[test]
    fn line_framed_record_char_fallback_counts_no_rows() {
        let body = format!("{}\nshort", "x".repeat(4_000));
        let mut segment = record_seg(
            "cairn://db?sql=SELECT v&limit=2",
            &body,
            Some(2),
            2,
            Some("rows"),
            0,
        );
        segment.meta.record_prelude_lines = Some(0);

        let out = render_segment(segment, 200);

        assert_eq!(out.meta.shown_units, 0);
        assert!(!out.text.contains("continue:"), "{}", out.text);
    }

    #[test]
    fn line_framed_record_oversized_row_returns_parseable_error_without_loop() {
        let schema = r#"{"type":"columns","columns":["value"]}"#;
        let row = format!(r#"{{"type":"row","values":["{}"]}}"#, "x".repeat(2_000));
        let body = format!("{schema}\n{row}");
        let mut segment = record_seg(
            "cairn://db?sql=SELECT value&format=json&limit=1",
            &body,
            Some(1),
            1,
            Some("rows"),
            0,
        );
        segment.meta.record_prelude_lines = Some(1);

        let out = render_segment(segment, 300);

        assert!(out.meta.truncated);
        assert_eq!(out.meta.shown_units, 0);
        assert!(!out.text.contains("continue:"));
        let error_line = out.text.lines().find(|line| line.starts_with('{')).unwrap();
        let error: serde_json::Value = serde_json::from_str(error_line).unwrap();
        assert_eq!(error["type"], "error");
    }

    #[test]
    fn line_framed_record_oversized_prelude_returns_parseable_error() {
        let schema = serde_json::json!({
            "type": "columns",
            "columns": ["x".repeat(2_000)],
        })
        .to_string();
        let mut segment = record_seg(
            "cairn://db?sql=SELECT value&format=json",
            &schema,
            Some(0),
            0,
            Some("rows"),
            0,
        );
        segment.meta.record_prelude_lines = Some(1);

        let out = render_segment(segment, 300);

        assert!(out.meta.truncated);
        assert_eq!(out.meta.shown_units, 0);
        assert!(!out.meta.char_continuation);
        assert!(!out.text.contains("continue:"));
        let error_line = out.text.lines().find(|line| line.starts_with('{')).unwrap();
        let error: serde_json::Value = serde_json::from_str(error_line).unwrap();
        assert_eq!(error["type"], "error");
    }

    /// A `?sql=` row over the budget is refused with what a reader needs to
    /// get it anyway: the record's size, the budget, the column that makes it
    /// large, and each way out (code, a slice, a field) as text to copy.
    #[test]
    fn an_oversized_sql_row_names_its_column_the_budget_and_the_routes() {
        let report = serde_json::json!({ "summary": "s", "rows": "x".repeat(3_000) }).to_string();
        let body = format!(
            "{}\n{}",
            serde_json::json!({ "type": "columns", "columns": ["id", "report_json"] }),
            serde_json::json!({ "type": "row", "values": [26, report] }),
        );
        let sql = "SELECT id, report_json FROM storage_census WHERE id = 26";
        let mut segment = record_seg(
            &format!("cairn://db?sql={sql}&format=json"),
            &body,
            Some(1),
            1,
            Some("rows"),
            0,
        );
        segment.meta.record_prelude_lines = Some(1);

        let out = render_segment(segment, 400);

        let line = out.text.lines().find(|line| line.starts_with('{')).unwrap();
        let error: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(error["type"], "error");
        assert_eq!(error["largestColumns"][0]["name"], "report_json");
        assert_eq!(error["largestColumns"][0]["bytes"], report.len());
        assert!(error["budgetTokens"].as_u64().unwrap() < 400);
        let message = error["error"].as_str().unwrap();
        for needle in [
            format!("`report_json` ({} bytes)", report.len()),
            "-token budget".to_string(),
            "db(\"cairn://db\").query(".to_string(),
            format!("{:?}", sql),
            "substr(report_json, 1, ".to_string(),
            "json_extract(report_json, '$.".to_string(),
        ] {
            assert!(message.contains(&needle), "{needle} missing: {message}");
        }

        // Without format=json the same account is one line of text, and a
        // thread database's code route opens the thread, not `<db>/db`.
        let tsv = format!("id\treport_json\n26\t{report}");
        let mut segment = record_seg(
            &format!("cairn://p/proj/notes/db?sql={sql}"),
            &tsv,
            Some(1),
            1,
            Some("rows"),
            0,
        );
        segment.meta.record_prelude_lines = Some(1);
        let out = render_segment(segment, 400);
        let line = out
            .text
            .lines()
            .find(|line| line.starts_with("record 1 is "))
            .unwrap_or_else(|| panic!("{}", out.text));
        assert!(line.contains("`report_json`"), "{line}");
        assert!(line.contains("db(\"cairn://p/proj/notes\")"), "{line}");
    }

    #[test]
    fn record_segment_last_page_has_no_footer() {
        let r = record_seg(
            "cairn://p/CAIRN/issues?offset=140&limit=10",
            "- tail issue",
            Some(142),
            2,
            Some("issues"),
            140,
        );
        let out = render_segment(r, 10_000);
        assert!(out
            .text
            .starts_with("=== cairn://p/CAIRN/issues?offset=140&limit=10 [2 of 142 issues] ==="));
        assert!(!out.text.contains("continue:"));
    }

    #[test]
    fn record_segment_without_total_has_bare_header() {
        // Messages: total is not cheaply knowable, so the suffix and footer are
        // both omitted and the header stays bare.
        let r = record_seg(
            "cairn://p/CAIRN/1/messages?limit=5",
            "[ts] sender: hello",
            None,
            3,
            Some("messages"),
            0,
        );
        let out = render_segment(r, 10_000);
        assert_eq!(
            out.text,
            "=== cairn://p/CAIRN/1/messages?limit=5 ===\n[ts] sender: hello"
        );
    }

    /// A collection of `total` records behind a two-line prelude, paged the way
    /// a self-paging renderer pages it: `offset` skips records and `limit` caps
    /// the page. `counted` reports the total or only whether more remain.
    /// `framing` is what the page declares: [`Framing::OneLine`] renders one
    /// line per record behind a declared prelude, [`Framing::Ends`] renders
    /// two lines per record and declares where each ends, and
    /// [`Framing::Undeclared`] renders two lines per record and declares
    /// nothing, like one JSON document.
    fn paged_records(uri: &str, total: usize, counted: bool, framing: Framing) -> ReadSegment {
        let framed = framing == Framing::OneLine;
        let offset = target_query_usize(uri, "offset").unwrap_or(0);
        let limit = target_query_usize(uri, "limit").unwrap_or(40);
        let end = (offset + limit).min(total);
        let records: Vec<String> = (offset..end)
            .map(|n| {
                let filler = "x".repeat(60);
                if framed {
                    format!("unit-{n:04} {filler}")
                } else {
                    format!("unit-{n:04}\n  {filler}")
                }
            })
            .collect();
        let body = format!("# Collection\n\n{}", records.join("\n"));
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Resource,
            NaturalUnit::Record,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = counted.then_some(total);
        meta.more_records = !counted && end < total;
        meta.shown_units = end - offset;
        meta.unit_noun = Some("records".to_string());
        meta.offset = offset;
        meta.limit = Some(limit);
        match framing {
            Framing::OneLine => meta.record_prelude_lines = Some(2),
            Framing::Ends => {
                meta.unit_ends = Some((1..=records.len()).map(|n| 2 + 2 * n).collect())
            }
            Framing::Undeclared => {}
        }
        ReadSegment::text(body, meta)
    }

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Framing {
        OneLine,
        Ends,
        Undeclared,
    }

    /// A grep over `total` matches, each under one context line with `--`
    /// between groups, windowed the way the grep finalizer windows:
    /// `head_offset` skips matches and `head_limit` caps the ones shown.
    fn paged_grep(uri: &str, total: usize) -> ReadSegment {
        let skipped = target_query_usize(uri, "head_offset")
            .unwrap_or(0)
            .min(total);
        let end = target_query_usize(uri, "head_limit")
            .map_or(total, |limit| (skipped + limit).min(total));
        let mut rows: Vec<String> = Vec::new();
        let mut ends = Vec::new();
        for n in skipped..end {
            if !rows.is_empty() {
                rows.push("--".to_string());
            }
            rows.push(format!("{}-context {}", 10 * n + 1, "y".repeat(40)));
            rows.push(format!(
                "{}:needle unit-{n:04} {}",
                10 * n + 2,
                "x".repeat(40)
            ));
            ends.push(rows.len());
        }
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Grep,
            NaturalUnit::Match,
            cairn_common::read::BodyFormat::Matches,
        );
        meta.match_count = Some(total);
        meta.total_units = Some(total);
        meta.unit_noun = Some("matches".to_string());
        meta.grep_shown = (end - skipped < total).then_some(end - skipped);
        meta.unit_ends = Some(ends);
        ReadSegment::text(rows.join("\n"), meta)
    }

    /// A log of `total` lines, line-windowed by `offset`/`limit` the way the
    /// read view windows a resource body.
    fn paged_lines(uri: &str, total: usize) -> ReadSegment {
        let raw: Vec<String> = (0..total)
            .map(|n| format!("unit-{n:04} {}", "z".repeat(60)))
            .collect();
        let limit = target_query_usize(uri, "limit");
        let window = window_text_lines(
            &raw.join("\n"),
            target_query_usize(uri, "offset").map(|offset| offset as i64),
            limit,
        );
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Resource,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(window.total);
        meta.shown_units = window.shown;
        meta.offset = window.offset;
        meta.limit = limit;
        ReadSegment::text(window.body, meta)
    }

    fn continuation(text: &str) -> Option<String> {
        let start = text.rfind("continue: ")? + "continue: ".len();
        let end = start + text[start..].find(']')?;
        Some(text[start..end].to_string())
    }

    /// Follows every `continue:` from `first` until a page names none,
    /// producing each page from the URI it was asked for, and returns the
    /// units delivered (read off each body line's `unit-NNNN`) and the reads
    /// it took.
    fn walk(
        first: &str,
        budget: usize,
        produce: &dyn Fn(&str) -> ReadSegment,
    ) -> (Vec<usize>, usize) {
        let mut uri = first.to_string();
        let mut seen = Vec::new();
        let mut reads = 0;
        loop {
            reads += 1;
            assert!(reads < 500, "continuations from {first} never converged");
            let out = render_segment(produce(&uri), budget);
            for line in out.text.lines() {
                let number = line.find("unit-").and_then(|at| {
                    line.get(at + 5..at + 9)
                        .and_then(|digits| digits.parse::<usize>().ok())
                });
                seen.extend(number);
            }
            assert_eq!(
                out.meta.continuation,
                continuation(&out.text),
                "{}",
                out.text
            );
            match out.meta.continuation {
                Some(next) => uri = next,
                None => break,
            }
        }
        (seen, reads)
    }

    /// The invariant every footer keeps (see [`Footer`]): following every
    /// `continue:` from a first page the budget or a window cuts delivers
    /// each unit exactly once, in order, with nothing missing. Records with
    /// and without a countable total and with one-line or multi-line framing,
    /// a grep paged by its `head_limit` window and one cut by the budget, and
    /// a line-windowed log. A continuation that advanced `offset` by rendered
    /// lines instead of records skips most of a collection here; one that
    /// widened a grep's `head_limit`, or re-read a cut page from its own
    /// start under a smaller limit, delivers units twice.
    #[test]
    fn following_every_continuation_delivers_every_unit_exactly_once() {
        const TOTAL: usize = 100;
        type Produce = Box<dyn Fn(&str) -> ReadSegment>;
        let mut cases: Vec<(String, &str, Produce)> = Vec::new();
        for counted in [true, false] {
            for framing in [Framing::OneLine, Framing::Ends, Framing::Undeclared] {
                cases.push((
                    format!("records (counted {counted}, framing {framing:?})"),
                    "cairn://p/X/vcs/log?to=main",
                    Box::new(move |uri| paged_records(uri, TOTAL, counted, framing)),
                ));
            }
        }
        cases.push((
            "grep paged by head_limit".into(),
            "file:src?grep=needle&-B=1&head_limit=5",
            Box::new(|uri| paged_grep(uri, TOTAL)),
        ));
        cases.push((
            "grep cut by the budget".into(),
            "file:src?grep=needle&-B=1",
            Box::new(|uri| paged_grep(uri, TOTAL)),
        ));
        cases.push((
            "log lines".into(),
            "cairn://p/X/services/api/log",
            Box::new(|uri| paged_lines(uri, TOTAL)),
        ));
        for (name, first, produce) in &cases {
            let (seen, reads) = walk(first, 1_200, produce.as_ref());
            assert_eq!(
                seen,
                (0..TOTAL).collect::<Vec<_>>(),
                "{name} did not deliver every unit exactly once, in order"
            );
            assert!(reads > 1, "{name}: the first page was meant to be cut");
        }
    }

    /// A final page whose producer names a continuation address (a search
    /// continuing in its kept record) continues there when the budget cuts
    /// it, from the first record it did not deliver, never at the read
    /// address.
    #[test]
    fn a_budget_cut_final_page_continues_at_the_address_its_producer_names() {
        let mut segment = paged_records(
            "cairn://p/X/search?q=quill&limit=20",
            15,
            false,
            Framing::OneLine,
        );
        assert!(!segment.meta.more_records, "the page holds every record");
        segment.meta.continue_at = Some("cairn://searches/7?limit=20".to_string());
        let out = render_segment(segment, 250);
        let next = out.meta.continuation.expect("the cut page continues");
        let delivered = out.text.matches("unit-").count();
        assert!(delivered > 0 && delivered < 15, "{}", out.text);
        assert_eq!(
            next,
            format!("cairn://searches/7?limit=20&offset={delivered}"),
            "{}",
            out.text
        );
    }

    /// A unit larger than the whole budget is shown in part, named as
    /// partial, and the page continues from the unit after it instead of
    /// offering itself again.
    #[test]
    fn a_unit_larger_than_the_budget_is_shown_in_part_and_passed() {
        let body = format!(
            "# Messages\n\nunit-0000 begins\n{}\nunit-0001 short",
            "word ".repeat(2_000)
        );
        let mut meta = SegmentMeta::new(
            "cairn://p/X/messages",
            SegmentKind::Resource,
            NaturalUnit::Record,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(2);
        meta.shown_units = 2;
        meta.unit_noun = Some("messages".to_string());
        meta.limit = Some(50);
        meta.unit_ends = Some(vec![4, 5]);

        let out = render_segment(ReadSegment::text(body, meta), 300);

        assert!(out.text.contains("unit-0000 begins"), "{}", out.text);
        assert!(!out.text.contains("unit-0001"), "{}", out.text);
        assert!(
            out.text.ends_with(
                "[messages 1 of 2: this one alone exceeds the read budget, so it is shown only in part; continue reads from the next — continue: cairn://p/X/messages?offset=1]"
            ),
            "{}",
            out.text
        );
        assert_eq!(
            out.meta.continuation.as_deref(),
            Some("cairn://p/X/messages?offset=1")
        );
    }

    #[test]
    fn turn_segment_emits_turn_suffix_and_paging_footer() {
        let mut meta = SegmentMeta::new(
            "cairn://p/CAIRN/1/1/builder/chat?offset=1&limit=1",
            SegmentKind::Resource,
            NaturalUnit::Turn,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(3);
        meta.shown_units = 1;
        meta.unit_noun = Some("turns".to_string());
        meta.offset = 1;
        meta.limit = Some(1);

        let out = render_segment(ReadSegment::text("# chat\n\n## Turn 2\nbody", meta), 10_000);

        assert!(out.text.starts_with(
            "=== cairn://p/CAIRN/1/1/builder/chat?offset=1&limit=1 [1 of 3 turns] ==="
        ));
        assert!(out
            .text
            .contains("continue: cairn://p/CAIRN/1/1/builder/chat?limit=1&offset=2"));
    }

    #[test]
    fn window_text_lines_tails_on_negative_offset() {
        let w = window_text_lines("a\nb\nc\nd", Some(-2), None);
        assert_eq!(w.body, "c\nd");
        assert_eq!(w.total, 4);
        assert_eq!(w.offset, 2);
        assert_eq!(w.shown, 2);
    }

    #[test]
    fn window_text_lines_does_not_count_trailing_format_newlines() {
        let w = window_text_lines("# Question\n\n## Response\n\nanswer\n\n", None, None);
        assert_eq!(w.body, "# Question\n\n## Response\n\nanswer");
        assert_eq!(w.total, 5);
        assert_eq!(w.offset, 0);
        assert_eq!(w.shown, 5);
    }

    #[test]
    fn internal_blank_line_window_counts_as_one_line_and_terminates() {
        let w = window_text_lines("first\n\nthird", Some(1), Some(1));
        assert_eq!(w.body, "");
        assert_eq!(w.total, 3);
        assert_eq!(w.offset, 1);
        assert_eq!(w.shown, 1);

        let mut meta = SegmentMeta::new(
            "cairn://p/CAIRN/1/1/planner/questions/q-1?offset=1&limit=1",
            SegmentKind::Resource,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(w.total);
        meta.shown_units = w.shown;
        meta.offset = w.offset;
        meta.limit = Some(1);

        let out = render_segment(ReadSegment::text(w.body, meta), 10_000);

        assert_eq!(
            out.text,
            "=== cairn://p/CAIRN/1/1/planner/questions/q-1?offset=1&limit=1 [lines 2\u{2013}2 of 3] ===\n[lines 2\u{2013}2 of 3 — continue: cairn://p/CAIRN/1/1/planner/questions/q-1?offset=2&limit=1]"
        );
        assert_eq!(out.meta.shown_units, 1);
        assert!(out.meta.truncated);
    }

    struct DensityMeter;

    impl TokenMeter for DensityMeter {
        fn count(&self, text: &str) -> u32 {
            let dense = text.bytes().filter(|byte| *byte == b'!').count() as u32;
            let sparse = text.len() as u32 - dense;
            dense + sparse.div_ceil(4)
        }

        fn cut(&self, text: &str, budget: u32) -> Cut {
            let mut byte_offset = 0;
            let mut dense = 0_u32;
            let mut sparse = 0_u32;
            for (end, ch) in text
                .char_indices()
                .map(|(start, ch)| (start + ch.len_utf8(), ch))
            {
                if ch == '!' {
                    dense += 1;
                } else {
                    sparse += ch.len_utf8() as u32;
                }
                if dense + sparse.div_ceil(4) > budget {
                    break;
                }
                byte_offset = end;
            }
            Cut {
                byte_offset,
                tokens: self.count(&text[..byte_offset]),
            }
        }
    }

    #[test]
    fn equal_token_budgets_cut_different_byte_lengths_by_density() {
        let (dense_body, sparse_body) = ("!".repeat(100), "a".repeat(100));
        let meter = Metering::new(&DensityMeter);
        let dense = cut_body(&dense_body, 10, false, None, &meter);
        let sparse = cut_body(&sparse_body, 10, false, None, &meter);

        assert_eq!(dense.body.len(), 10);
        assert_eq!(sparse.body.len(), 40);
        assert!(dense.char_offset.is_some());
        assert!(sparse.char_offset.is_some());
    }

    #[test]
    fn batch_budget_preserves_continue_footer_and_affordance() {
        let body = (1..=1_000)
            .map(|line| format!("{line}: {}", "x".repeat(80)))
            .collect::<Vec<_>>()
            .join("\n");
        let mut segment = file_seg("file:large", &body, 1_000, 0);
        segment.affordance = Some(Affordance {
            full_ref: String::new(),
            full_requested: false,
            kind: SegmentKind::File,
            block: "## File affordance\nUse `offset` to continue.".to_string(),
            spec: None,
        });

        let envelope = assemble(vec![segment], CONTEXT, &BYTE_METER);

        assert!(envelope.text.contains("continue: file:large?offset="));
        assert!(envelope
            .text
            .ends_with("## File affordance\nUse `offset` to continue."));
        assert!(BYTE_METER.count(&envelope.text) <= TEST_DELIVERY_BYTES as u32);
    }

    #[test]
    fn a_requested_full_block_survives_every_shedding_pass() {
        let block = |name: &str| format!("## {name}\n{}", "k(str, a note) ".repeat(150));
        let segment = |uri: &str, name: &str, requested: bool| {
            let mut segment = file_seg(uri, "one line", 1, 0);
            segment.affordance = Some(Affordance {
                full_ref: "cairn://help?kind=issue".to_string(),
                full_requested: requested,
                kind: SegmentKind::Resource,
                block: block(name),
                spec: None,
            });
            segment
        };
        let batch = || {
            vec![
                segment("file:a.txt", "Shown contract", false),
                segment("file:b.txt", "Asked contract", true),
            ]
        };
        // Room for one block beside the headers, not for both: the first pass
        // fails, and the pass that sheds affordances keeps the asked-for one.
        let ceiling = block("Asked contract").len() + 600;
        assert!(2 * block("Asked contract").len() > ceiling);
        let envelope = assemble(
            batch(),
            ReadBudget::Context {
                byte_ceiling: ceiling,
            },
            &DensityMeter,
        );
        assert!(envelope.text.len() <= ceiling);
        assert!(
            envelope.text.contains(&block("Asked contract")),
            "{}",
            envelope.text
        );
        assert!(
            !envelope.text.contains("## Shown contract"),
            "{}",
            envelope.text
        );

        // Too tight to carry the asked-for block at all: refused, naming why.
        let refused = assemble(
            batch(),
            ReadBudget::Context {
                byte_ceiling: block("Asked contract").len() / 2,
            },
            &DensityMeter,
        );
        assert!(refused.text.contains("affordance=full"), "{}", refused.text);
        assert!(!refused.text.contains("## Asked contract"));
    }

    #[test]
    fn byte_ceiling_preserves_every_target_through_fair_share() {
        let affordance = Affordance {
            full_ref: String::new(),
            full_requested: false,
            kind: SegmentKind::File,
            block: "## Read affordance\nUse the continuation URI.".to_string(),
            spec: None,
        };
        let segments = (0..3)
            .map(|index| {
                let body = (1..=1_000)
                    .map(|line| format!("{line}: {}", "payload ".repeat(20)))
                    .collect::<Vec<_>>()
                    .join("\n");
                let mut segment = file_seg(&format!("file:large-{index}.txt"), &body, 1_000, 0);
                segment.affordance = Some(affordance.clone());
                segment
            })
            .collect::<Vec<_>>();

        let uncapped = assemble_at_budget(
            segments.clone(),
            false,
            &DensityMeter,
            TEST_DELIVERY_BYTES as u32,
            ReadComposition::Current,
        );
        let naive = &uncapped.text[..safe_char_boundary(&uncapped.text, TEST_DELIVERY_BYTES)];
        assert!(!naive.contains("=== file:large-2.txt"));

        let envelope = assemble(segments, CONTEXT, &DensityMeter);
        assert!(envelope.text.len() <= TEST_DELIVERY_BYTES);
        for index in 0..3 {
            let header = format!("=== file:large-{index}.txt");
            assert_eq!(envelope.text.matches(&header).count(), 1, "{header}");
        }
        assert_eq!(envelope.text.matches("continue:").count(), 3);
        assert!(envelope
            .text
            .ends_with("## Read affordance\nUse the continuation URI."));
    }

    #[test]
    fn oversized_distinct_affordances_preserve_every_target() {
        let segments = (0..20)
            .map(|index| {
                let body = format!("content for target {index}");
                let mut segment = file_seg(&format!("file:target-{index}"), &body, 1, 0);
                segment.affordance = Some(Affordance {
                    full_ref: String::new(),
                    full_requested: false,
                    kind: SegmentKind::File,
                    block: format!("affordance {index} {}", "x".repeat(2_400)),
                    spec: None,
                });
                segment
            })
            .collect::<Vec<_>>();

        let envelope = assemble(segments, CONTEXT, &BYTE_METER);

        assert!(envelope.text.len() <= TEST_DELIVERY_BYTES);
        assert_eq!(envelope.segments.len(), 20);
        assert!(envelope.affordances.is_empty());
        assert!(envelope.text.contains(&metadata_elision(
            "affordance metadata",
            TEST_DELIVERY_BYTES
        )));
        for index in 0..20 {
            assert!(envelope
                .text
                .contains(&format!("content for target {index}")));
        }
    }

    #[test]
    fn irreducible_standalone_history_is_omitted_in_band() {
        let mut segment = file_seg("file:large", "", 1, 0);
        segment.history = Some("x".repeat(TEST_DELIVERY_BYTES + 1));

        let rendered = render_segment_bounded(segment, &BYTE_METER, TEST_DELIVERY_BYTES);

        assert!(rendered.text.len() <= TEST_DELIVERY_BYTES);
        assert!(rendered.text.contains("=== file:large"));
        assert!(rendered
            .text
            .contains(&metadata_elision("issue history", TEST_DELIVERY_BYTES)));
        assert!(!rendered.text.contains(&"x".repeat(100)));
        assert_eq!(rendered.meta.uri, "file:large");
    }

    #[test]
    fn oversized_standalone_uri_returns_a_bounded_targeted_refusal() {
        let uri = format!("file:{}", "x".repeat(TEST_DELIVERY_BYTES + 1));
        let segment = file_seg(&uri, "content", 1, 0);

        let rendered = render_segment_bounded(segment, &BYTE_METER, TEST_DELIVERY_BYTES);

        assert!(rendered.text.len() <= TEST_DELIVERY_BYTES);
        assert_eq!(rendered.meta.uri, uri);
        assert!(rendered.meta.truncated);
    }

    /// A caller that frames segments itself labels each one exactly as the
    /// composed read framed it, truncation suffix and all.
    #[test]
    fn segment_label_reproduces_each_composed_frame() {
        let long = (1..=4_000)
            .map(|line| format!("{line:>6}\tline {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let segments = vec![
            file_seg("file:small.rs", "     1\tone", 1, 0),
            file_seg("file:big.rs", &long, 4_000, 0),
            error_segment("file:missing.rs", "Entered path does not exist"),
        ];
        let envelope = assemble_with_bodies(segments, CONTEXT, &BYTE_METER);
        let bodies = envelope.bodies.as_ref().unwrap();
        for (meta, body) in envelope.segments.iter().zip(bodies) {
            let frame = format!("=== {} ===", segment_label(meta));
            let section = if body.is_empty() {
                frame.clone()
            } else {
                format!("{frame}\n{body}")
            };
            assert!(
                envelope.text.contains(&section),
                "{frame} must frame its body in the composed text"
            );
        }
        assert!(envelope.segments[1].truncated);
    }

    /// A framed composition leaves its caller's framing room under the client
    /// ceiling, where an unframed one fills to the ceiling itself.
    #[test]
    fn framed_context_reserves_the_callers_framing_bytes() {
        let body = (1..=20_000)
            .map(|line| format!("{line:>6}\tline {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        let segment = || file_seg("file:big.rs", &body, 20_000, 0);
        let frame_bytes = 30_000;
        let ceiling = TEST_DELIVERY_BYTES - frame_bytes;
        let unframed = assemble(vec![segment()], CONTEXT, &BYTE_METER);
        let framed = assemble(
            vec![segment()],
            ReadBudget::FramedContext {
                byte_ceiling: TEST_DELIVERY_BYTES,
                frame_bytes,
            },
            &BYTE_METER,
        );
        assert!(unframed.text.len() > ceiling);
        assert!(framed.text.len() <= ceiling);
        assert!(framed.segments[0].truncated);
        assert!(framed.text.contains("continue:"));
    }

    #[test]
    fn aggregate_header_refusal_keeps_segments_and_terminal_bodies_consistent() {
        let segments = (0..1_000)
            .map(|index| {
                file_seg(
                    &format!("file:target-{index}-{}", "x".repeat(40)),
                    "content",
                    1,
                    0,
                )
            })
            .collect::<Vec<_>>();

        let envelope = assemble_with_bodies(segments, CONTEXT, &BYTE_METER);

        assert!(envelope.text.len() <= TEST_DELIVERY_BYTES);
        assert_eq!(envelope.segments.len(), 1_000);
        let bodies = envelope.bodies.as_ref().unwrap();
        assert_eq!(bodies.len(), envelope.segments.len());
        assert_eq!(bodies[0], envelope.text);
        assert!(bodies[1..].iter().all(String::is_empty));
        assert!(envelope.images.is_empty());
        assert!(envelope.segments.iter().all(|meta| meta.truncated));
    }

    /// A pretty-printed JSON resource body well past both the context budget
    /// and the client byte ceiling, as a resource producer hands it over.
    fn large_json_segment(uri: &str) -> (ReadSegment, String) {
        let commits: Vec<serde_json::Value> = (0..400)
            .map(|index| {
                serde_json::json!({
                    "commit": format!("{index:040}"),
                    "description": format!("commit {index}\n\n{}", "body text ".repeat(40)),
                })
            })
            .collect();
        let json = serde_json::to_string_pretty(&serde_json::json!({
            "more": false,
            "commits": commits,
        }))
        .unwrap();
        let mut meta = SegmentMeta::new(
            uri,
            SegmentKind::Resource,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(json.lines().count());
        (ReadSegment::text(json.clone(), meta), json)
    }

    #[test]
    fn a_whole_read_carries_a_body_the_context_budget_would_cut() {
        let (segment, json) = large_json_segment("cairn://p/X/vcs/log?format=json");
        assert!(json.len() > 3 * TEST_DELIVERY_BYTES);

        // Read for a model, the same body is cut mid-document.
        let context = assemble_with_bodies(vec![segment.clone()], CONTEXT, &BYTE_METER);
        assert!(context.segments[0].truncated);
        assert!(serde_json::from_str::<serde_json::Value>(
            context.bodies.as_ref().unwrap()[0].as_str()
        )
        .is_err());

        let whole = assemble_with_bodies(vec![segment], ReadBudget::Whole, &BYTE_METER);
        let meta = &whole.segments[0];
        assert_eq!(meta.kind, SegmentKind::Resource);
        assert!(!meta.truncated);
        assert!(!meta.char_continuation);
        assert!(!whole.text.contains("continue:"));
        let body = &whole.bodies.as_ref().unwrap()[0];
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            serde_json::from_str::<serde_json::Value>(&json).unwrap()
        );
    }

    #[test]
    fn a_whole_read_carries_targets_past_the_command_output_ceiling() {
        let json = format!(
            "{{\"body\":\"{}\"}}",
            "x".repeat(WHOLE_RUN_ITEM_BYTE_CEILING + 1)
        );
        let mut meta = SegmentMeta::new(
            "cairn://p/X/1",
            SegmentKind::Resource,
            NaturalUnit::Line,
            cairn_common::read::BodyFormat::Text,
        );
        meta.total_units = Some(1);
        let big = ReadSegment::text(json.clone(), meta.clone());
        let small = ReadSegment::text("small body", meta);
        let envelope = assemble_with_bodies(vec![big, small], ReadBudget::Whole, &BYTE_METER);
        assert_eq!(envelope.segments[0].kind, SegmentKind::Resource);
        assert!(!envelope.segments[0].truncated);
        let bodies = envelope.bodies.as_ref().unwrap();
        assert_eq!(bodies[0], json);
        assert_eq!(bodies[1], "small body");
        assert!(!envelope.text.contains("continue:"));
    }

    /// Records the length of every text its inner meter is asked about.
    struct Recording<'a> {
        inner: &'a dyn TokenMeter,
        counts: std::sync::Mutex<Vec<usize>>,
        cuts: std::sync::Mutex<Vec<usize>>,
    }

    impl<'a> Recording<'a> {
        fn new(inner: &'a dyn TokenMeter) -> Self {
            Self {
                inner,
                counts: Default::default(),
                cuts: Default::default(),
            }
        }
    }

    impl TokenMeter for Recording<'_> {
        fn count(&self, text: &str) -> u32 {
            self.counts.lock().unwrap().push(text.len());
            self.inner.count(text)
        }

        fn cut(&self, text: &str, budget: u32) -> Cut {
            self.cuts.lock().unwrap().push(text.len());
            self.inner.cut(text, budget)
        }
    }

    fn numbered_lines(lines: usize, width: usize) -> String {
        (1..=lines)
            .map(|line| format!("{line:>6}\t{}", "x".repeat(width)))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn a_bounded_read_counts_its_body_once_and_never_cuts_it_whole() {
        let body = numbered_lines(20_000, 60);
        let meter = Recording::new(&DensityMeter);

        let rendered = render_segment_bounded(
            file_seg("file:big.rs", &body, 20_000, 0),
            &meter,
            TEST_DELIVERY_BYTES,
        );

        // Token density guides the search but the declared byte limit binds.
        assert!(DensityMeter.count(&body[..TEST_DELIVERY_BYTES]) < TEST_DELIVERY_BYTES as u32);
        assert!(rendered.text.len() <= TEST_DELIVERY_BYTES);
        assert!(rendered.text.contains("continue: file:big.rs?offset="));
    }

    #[test]
    fn a_windowed_cut_is_the_meters_cut_of_the_whole_text() {
        let text: String = (0..5_000)
            .map(|i| match i % 7 {
                0 => "!!!!!!!!\n".to_string(),
                _ => format!("line {i} of sparse text\n"),
            })
            .collect();
        for meter in [&BYTE_METER as &dyn TokenMeter, &DensityMeter] {
            let metering = Metering::new(meter);
            for budget in (0..meter.count(&text) + 10).step_by(97) {
                assert_eq!(
                    metering.body_cut(&text, budget),
                    meter.cut(&text, budget),
                    "budget {budget}"
                );
            }
        }
    }

    /// The premise of [`skip_passes_keeping_lines`]: for these meters, every
    /// smaller budget that still covers the prefix through the cut's newline
    /// keeps exactly the same lines.
    #[test]
    fn a_smaller_budget_that_covers_the_kept_lines_cuts_the_same_lines() {
        let body = "short\na somewhat longer line\n\n!!!!\nx\n".repeat(30);
        for meter in [&BYTE_METER as &dyn TokenMeter, &DensityMeter] {
            let metering = Metering::new(meter);
            for budget in 1..metering.body_tokens(&body) {
                let cut = cut_body(&body, budget, false, None, &metering);
                let Some(through) = cut.through_newline else {
                    continue;
                };
                for smaller in metering.body_tokens(&body[..through])..=budget {
                    assert_eq!(
                        cut_body(&body, smaller, false, None, &metering).body,
                        cut.body,
                        "budget {budget}, smaller {smaller}"
                    );
                }
            }
        }
    }

    #[test]
    fn skipping_passes_lands_where_shrinking_one_pass_at_a_time_would() {
        for budget in 0..120 {
            for step in 1..9 {
                for keeps_lines_from in 1..130 {
                    let mut one_at_a_time = budget;
                    while one_at_a_time >= keeps_lines_from {
                        one_at_a_time = u32::saturating_sub(one_at_a_time, step);
                    }
                    assert_eq!(
                        skip_passes_keeping_lines(budget, step, keeps_lines_from),
                        one_at_a_time,
                        "budget {budget}, step {step}, keeps lines from {keeps_lines_from}"
                    );
                }
            }
        }
    }
}
