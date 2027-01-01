use cairn_core_base::resource_support::values::seed_tokens;

use super::recent::block_text;
use crate::transcript::TurnBlock;

pub(super) const ERA_MIN_SOURCE_TOKENS: usize = 8_000;

const NO_HISTORY_NOTICE: &str =
    "_Nothing has been compacted yet; the whole session so far is below._";

pub(super) fn render_era_section(
    eras: &[cairn_core_base::threads::eras::ThreadEra],
    inline: usize,
    chat_uri: &str,
) -> String {
    let mut era_text = String::from("## Eras\n\n");
    let inline_count = inline.min(eras.len());
    if eras.len() > inline_count {
        era_text.push_str(&format!(
            "_{} older eras → `cairn:~/eras`._\n\n",
            eras.len() - inline_count
        ));
    }
    for era in eras.iter().take(inline_count).rev() {
        let range_uri = format!(
            "{chat_uri}?offset={}&limit={}",
            era.start_block,
            era.end_block - era.start_block + 1
        );
        era_text.push_str(&format!(
            "- **Era {}.** {} → {}\n",
            era.seq,
            era.summary.trim(),
            range_uri
        ));
    }
    if eras.is_empty() {
        era_text.push_str(NO_HISTORY_NOTICE);
        era_text.push('\n');
    }
    era_text.push('\n');
    era_text
}

pub(super) struct SourceWeights<'a, 'b> {
    blocks: &'a [TurnBlock<'b>],
    measured: Vec<Option<usize>>,
}

impl<'a, 'b> SourceWeights<'a, 'b> {
    pub(super) fn new(blocks: &'a [TurnBlock<'b>]) -> Self {
        Self {
            blocks,
            measured: vec![None; blocks.len()],
        }
    }

    pub(super) fn of(&mut self, index: usize) -> usize {
        let blocks = self.blocks;
        *self.measured[index].get_or_insert_with(|| seed_tokens(&block_text(&blocks[index])))
    }
}

pub(super) fn era_fold_end(
    len: usize,
    live_start: usize,
    floor_start: usize,
    verbatim_budget: usize,
    mut weight: impl FnMut(usize) -> usize,
) -> Option<usize> {
    if live_start >= floor_start {
        return None;
    }
    let keep = verbatim_budget / 2;
    let decisive = verbatim_budget.max(ERA_MIN_SOURCE_TOKENS + keep);
    let (mut newest, mut kept_from, mut index) = (0usize, len, len);
    while index > live_start {
        index -= 1;
        newest += weight(index);
        if newest <= keep {
            kept_from = index;
        }
        if newest > decisive {
            return Some(kept_from.min(floor_start));
        }
    }

    let live = newest;
    if live <= verbatim_budget {
        return None;
    }
    let target = ERA_MIN_SOURCE_TOKENS.max(live.saturating_sub(keep));
    let (mut taken, mut end) = (0usize, live_start);
    while end < floor_start && taken < target {
        taken += weight(end);
        end += 1;
    }
    (end > live_start).then_some(end)
}

pub(super) fn collapsed_eras(count: usize) -> String {
    let mut out = String::from("## Eras\n\n");
    match count {
        0 => out.push_str(NO_HISTORY_NOTICE),
        1 => out.push_str("_1 era → `cairn:~/eras`._"),
        count => out.push_str(&format!("_{count} eras → `cairn:~/eras`._")),
    }
    out.push_str("\n\n");
    out
}
