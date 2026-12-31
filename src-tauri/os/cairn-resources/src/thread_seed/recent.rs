use std::collections::HashSet;

use cairn_core::internal::resource_support::values::seed_tokens;
use cairn_models::continuation::DigestOptions;
use cairn_tokenize::Family;

use crate::transcript::{format_transcript_digest_with, DigestMeta, EventRow, TurnBlock};

pub(super) fn seed_cut(text: &str, budget: usize) -> usize {
    let mut content = budget.saturating_sub(seed_tokens(""));
    // WHY: tokenization is not additive at the message-framing boundary, so the
    // cut is measured and retreated until it fits.
    loop {
        let offset = cairn_tokenize::cut(text, content.min(u32::MAX as usize) as u32, Family::V5)
            .byte_offset;
        let tokens = seed_tokens(&text[..offset]);
        if tokens <= budget || offset == 0 {
            return offset;
        }
        content = content.saturating_sub((tokens - budget).max(1));
    }
}

pub(super) fn render_gap_markers(selected: &[usize], total: usize, chat_uri: &str) -> String {
    let selected: HashSet<usize> = selected.iter().copied().collect();
    let mut out = String::new();
    let mut start = None;
    for index in 0..total {
        if selected.contains(&index) {
            if let Some(gap_start) = start.take() {
                out.push_str(&omitted_range_marker(gap_start, index, chat_uri));
            }
        } else if start.is_none() {
            start = Some(index);
        }
    }
    if let Some(gap_start) = start {
        out.push_str(&omitted_range_marker(gap_start, total, chat_uri));
    }
    out
}

pub(super) fn omitted_range_marker(start: usize, end: usize, chat_uri: &str) -> String {
    let count = end - start;
    let noun = if count == 1 { "turn" } else { "turns" };
    format!("_{count} {noun} omitted → `{chat_uri}?offset={start}&limit={count}`._\n\n")
}

pub(super) fn recent_section_tokens(
    blocks: &[TurnBlock<'_>],
    selected: &[usize],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> usize {
    let mut section = String::from("## Recent\n\n");
    section.push_str(&render_gap_markers(selected, blocks.len(), chat_uri));
    section.push_str(&render_blocks(blocks, selected, chat_uri, meta));
    seed_tokens(&section)
}

pub(super) fn render_blocks(
    blocks: &[TurnBlock<'_>],
    selected: &[usize],
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> String {
    if selected.is_empty() {
        return String::new();
    }
    let events: Vec<EventRow> = selected
        .iter()
        .flat_map(|index| blocks[*index].events.iter())
        .map(|event| (*event).clone())
        .collect();
    let labels: std::collections::HashMap<String, i32> = selected
        .iter()
        .filter_map(|index| {
            let block = &blocks[*index];
            Some((block.turn_id?.to_string(), block.number?))
        })
        .collect();
    format_transcript_digest_with(
        &events,
        chat_uri,
        meta,
        &labels,
        cairn_core::internal::clock::host(),
        &DigestOptions {
            latest: false,
            turn_offset: None,
            turn_limit: None,
            unabridged: true,
            inline_diffs: true,
            ..DigestOptions::default()
        },
    )
}

pub(super) struct BoundedRecent {
    pub(super) section: String,
    pub(super) selected: Vec<usize>,
}

pub(super) fn bounded_recent(
    blocks: &[TurnBlock<'_>],
    candidates: &[usize],
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> BoundedRecent {
    let Some(&newest) = candidates.last() else {
        return BoundedRecent {
            section: String::from("## Recent\n\n"),
            selected: Vec::new(),
        };
    };

    let window = |count: usize| &candidates[candidates.len() - count..];
    let count = largest_fitting(1, candidates.len(), |count| {
        recent_section_tokens(blocks, window(count), chat_uri, meta) <= budget
    });
    let selected = window(count).to_vec();

    let mut section = String::from("## Recent\n\n");
    section.push_str(&render_gap_markers(&selected, blocks.len(), chat_uri));
    section.push_str(&render_blocks(blocks, &selected, chat_uri, meta));
    if seed_tokens(&section) <= budget {
        return BoundedRecent { section, selected };
    }

    BoundedRecent {
        section: cut_newest_turn(blocks, newest, budget, chat_uri, meta),
        selected: vec![newest],
    }
}

pub(super) fn largest_fitting(
    floor: usize,
    ceiling: usize,
    mut fits: impl FnMut(usize) -> bool,
) -> usize {
    let (mut fit, mut step) = (floor, 1usize);
    while fit < ceiling {
        let probe = fit.saturating_add(step).min(ceiling);
        if !fits(probe) {
            let mut misfit = probe;
            while misfit - fit > 1 {
                let mid = fit + (misfit - fit) / 2;
                if fits(mid) {
                    fit = mid;
                } else {
                    misfit = mid;
                }
            }
            break;
        }
        fit = probe;
        step = step.saturating_mul(2);
    }
    fit
}

fn cut_newest_turn(
    blocks: &[TurnBlock<'_>],
    index: usize,
    budget: usize,
    chat_uri: &str,
    meta: &DigestMeta<'_>,
) -> String {
    let mut head = String::from("## Recent\n\n");
    head.push_str(&render_gap_markers(&[index], blocks.len(), chat_uri));
    let marker = format!("\n_This turn continues → `{chat_uri}?offset={index}&limit=1`._\n\n");
    let rendered = render_blocks(blocks, &[index], chat_uri, meta);

    // WHY: a cut prefix does not tokenize as the same text does mid-document,
    // so the allowance is re-measured against the assembled section.
    let mut allowance = budget.saturating_sub(seed_tokens(&head) + seed_tokens(&marker));
    loop {
        let section = format!(
            "{head}{}{marker}",
            &rendered[..seed_cut(&rendered, allowance)]
        );
        let tokens = seed_tokens(&section);
        if tokens <= budget || allowance == 0 {
            return section;
        }
        allowance = allowance.saturating_sub((tokens - budget).max(1));
    }
}

pub(super) fn block_text(block: &TurnBlock<'_>) -> String {
    let mut text = String::new();
    for event in block.events.iter() {
        text.push_str(&event.data);
        text.push('\n');
    }
    text
}
