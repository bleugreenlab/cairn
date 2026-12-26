use std::collections::BTreeSet;
use std::ops::Range;

use cairn_symbols::symbols::lists::{rust_lists, RustList};

#[doc(hidden)]
pub fn ordered_set_merge(base: &str, ours: &str, theirs: &str) -> Option<String> {
    if let Ok(clean) = diffy::merge(base, ours, theirs) {
        if rust_lists(&clean).is_some() {
            return Some(clean);
        }
    }
    let (base_lists, ours_lists, theirs_lists) =
        (rust_lists(base)?, rust_lists(ours)?, rust_lists(theirs)?);
    let ours_hunks = hunks(base, ours);
    let theirs_hunks = hunks(base, theirs);
    let base_lines = LineIndex::new(base);

    let mut chosen: BTreeSet<usize> = BTreeSet::new();
    for interval in conflicted_intervals(&ours_hunks, &theirs_hunks) {
        chosen.insert(smallest_enclosing(&base_lines, &base_lists, &interval)?);
    }
    let chosen: Vec<usize> = chosen.into_iter().collect();
    let nested = chosen.iter().any(|&outer| {
        chosen.iter().any(|&inner| {
            outer != inner && contains(&base_lists[outer].content, &base_lists[inner].content)
        })
    });
    if chosen.is_empty() || nested {
        return None;
    }

    let ours_lines = LineIndex::new(ours);
    let theirs_lines = LineIndex::new(theirs);
    let mut substitutions = Vec::new();
    for &index in &chosen {
        let list = &base_lists[index];
        let ours_list = corresponding(&base_lines, list, &ours_hunks, &ours_lines, &ours_lists)?;
        let theirs_list = corresponding(
            &base_lines,
            list,
            &theirs_hunks,
            &theirs_lines,
            &theirs_lists,
        )?;
        let merged = merge_list((base, list), (ours, ours_list), (theirs, theirs_list))?;
        substitutions.push((
            list.content.clone(),
            ours_list.content.clone(),
            theirs_list.content.clone(),
            merged,
        ));
    }

    let placeholder = |index: usize| format!("/*@@cairn-ordered-set-{index}@@*/");
    if [base, ours, theirs]
        .iter()
        .any(|text| text.contains("@@cairn-ordered-set-"))
    {
        return None;
    }
    let stand_in = |text: &str, ranges: Vec<Range<usize>>| {
        let mut ordered: Vec<(usize, Range<usize>)> = ranges.into_iter().enumerate().collect();
        ordered.sort_by_key(|(_, range)| std::cmp::Reverse(range.start));
        let mut out = text.to_string();
        for (index, range) in ordered {
            out.replace_range(range, &placeholder(index));
        }
        out
    };
    let base_stood = stand_in(
        base,
        substitutions.iter().map(|(b, _, _, _)| b.clone()).collect(),
    );
    let ours_stood = stand_in(
        ours,
        substitutions.iter().map(|(_, o, _, _)| o.clone()).collect(),
    );
    let theirs_stood = stand_in(
        theirs,
        substitutions.iter().map(|(_, _, t, _)| t.clone()).collect(),
    );
    let mut merged = diffy::merge(&base_stood, &ours_stood, &theirs_stood).ok()?;
    for (index, (_, _, _, content)) in substitutions.iter().enumerate() {
        let marker = placeholder(index);
        if merged.matches(&marker).count() != 1 {
            return None;
        }
        merged = merged.replacen(&marker, content, 1);
    }
    rust_lists(&merged).map(|_| merged)
}

#[derive(Debug, Clone)]
struct Hunk {
    old: Range<usize>,
    new_len: usize,
}

fn hunks(base: &str, side: &str) -> Vec<Hunk> {
    let mut options = diffy::DiffOptions::new();
    options.set_context_len(0);
    options
        .create_patch(base, side)
        .hunks()
        .iter()
        .map(|hunk| {
            let old = hunk.old_range();
            // WHY: Diffy's empty ranges name the preceding line; nonempty ranges are one-based.
            let start = if old.is_empty() {
                old.start()
            } else {
                old.start() - 1
            };
            Hunk {
                old: start..start + old.len(),
                new_len: hunk.new_range().len(),
            }
        })
        .collect()
}

fn conflicted_intervals(ours: &[Hunk], theirs: &[Hunk]) -> Vec<Range<usize>> {
    let mut intervals: Vec<Range<usize>> = Vec::new();
    for o in ours {
        for t in theirs {
            if o.old.start <= t.old.end && t.old.start <= o.old.end {
                intervals.push(o.old.start.min(t.old.start)..o.old.end.max(t.old.end));
            }
        }
    }
    intervals.sort_by_key(|interval| interval.start);
    let mut merged: Vec<Range<usize>> = Vec::new();
    for interval in intervals {
        match merged.last_mut() {
            Some(last) if interval.start <= last.end => last.end = last.end.max(interval.end),
            _ => merged.push(interval),
        }
    }
    merged
}

struct LineIndex {
    starts: Vec<usize>,
}

impl LineIndex {
    fn new(text: &str) -> Self {
        let mut starts = vec![0];
        starts.extend(text.match_indices('\n').map(|(at, _)| at + 1));
        Self { starts }
    }

    fn line_of(&self, offset: usize) -> usize {
        self.starts.partition_point(|&start| start <= offset) - 1
    }

    fn column_of(&self, offset: usize) -> usize {
        offset - self.starts[self.line_of(offset)]
    }
}

fn contains(outer: &Range<usize>, inner: &Range<usize>) -> bool {
    outer.start <= inner.start && inner.end <= outer.end
}

fn smallest_enclosing(
    lines: &LineIndex,
    lists: &[RustList],
    interval: &Range<usize>,
) -> Option<usize> {
    lists
        .iter()
        .enumerate()
        .filter(|(_, list)| match list.open {
            Some(open) => {
                let close = lines.line_of(list.content.end);
                lines.line_of(open) < interval.start
                    && if interval.is_empty() {
                        interval.start <= close
                    } else {
                        interval.end <= close + 1
                    }
            }
            None => {
                let first = lines.line_of(list.content.start);
                let last = lines.line_of(list.content.end.saturating_sub(1));
                first <= interval.start && interval.end <= last + 1
            }
        })
        .min_by_key(|(_, list)| list.content.len())
        .map(|(index, _)| index)
}

fn map_line(line: usize, hunks: &[Hunk]) -> Option<usize> {
    let mut shift: isize = 0;
    for hunk in hunks {
        if hunk.old.contains(&line) {
            return None;
        }
        if hunk.old.start <= line {
            shift += hunk.new_len as isize - hunk.old.len() as isize;
        }
    }
    usize::try_from(line as isize + shift).ok()
}

fn corresponding<'l>(
    base_lines: &LineIndex,
    list: &RustList,
    hunks: &[Hunk],
    side_lines: &LineIndex,
    side_lists: &'l [RustList],
) -> Option<&'l RustList> {
    let Some(open) = list.open else {
        let anchor = list.elements.first()?.body.start;
        let line = map_line(base_lines.line_of(anchor), hunks)?;
        return side_lists.iter().find(|candidate| {
            candidate.open.is_none()
                && candidate.kind == list.kind
                && side_lines.line_of(candidate.content.start) <= line
                && line <= side_lines.line_of(candidate.content.end.saturating_sub(1))
        });
    };
    let line = map_line(base_lines.line_of(open), hunks)?;
    let column = base_lines.column_of(open);
    side_lists.iter().find(|candidate| {
        candidate.kind == list.kind
            && candidate.open.is_some_and(|candidate_open| {
                side_lines.line_of(candidate_open) == line
                    && side_lines.column_of(candidate_open) == column
            })
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Element<'a> {
    key: String,
    lead: &'a str,
    text: &'a str,
    after: &'a str,
}

fn elements<'a>(src: &'a str, list: &RustList) -> Option<(Vec<Element<'a>>, &'a str)> {
    let comma = list.kind.comma_separated();
    let mut cursor = list.content.start;
    let mut out = Vec::with_capacity(list.elements.len());
    for (index, element) in list.elements.iter().enumerate() {
        let lead = src.get(cursor..element.span.start)?;
        let text = &src[element.span.clone()];
        let key = src[element.body.clone()]
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let has_comma = comma && (index + 1 < list.elements.len() || list.trailing_comma);
        let after = if has_comma {
            let comma_at = element.body.end + src[element.body.end..].find(',')?;
            cursor = comma_at + 1;
            match &element.trailing {
                Some(trailing) => {
                    cursor = trailing.end;
                    &src[comma_at + 1..trailing.end]
                }
                None => "",
            }
        } else {
            cursor = element.span.end;
            ""
        };
        out.push(Element {
            key,
            lead,
            text,
            after,
        });
    }
    Some((out, src.get(cursor..list.content.end)?))
}

struct Alignment {
    kept: Vec<Option<usize>>,
    inserted: Vec<(Option<usize>, usize)>,
}

fn align(base: &[Element<'_>], side: &[Element<'_>]) -> Alignment {
    let (n, m) = (base.len(), side.len());
    let mut lcs = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i][j] = if base[i].key == side[j].key {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let mut kept = vec![None; n];
    let mut inserted = Vec::new();
    let (mut i, mut j) = (0, 0);
    let mut anchor: Option<usize> = None;
    while i < n || j < m {
        if i < n && j < m && base[i].key == side[j].key {
            kept[i] = Some(j);
            anchor = Some(i);
            i += 1;
            j += 1;
        } else if j < m && (i == n || lcs[i][j + 1] >= lcs[i + 1][j]) {
            inserted.push((anchor, j));
            j += 1;
        } else {
            i += 1;
        }
    }
    Alignment { kept, inserted }
}

fn gap_anchor(kept: &[Option<usize>], position: usize) -> Option<usize> {
    (0..position).rev().find(|&i| kept[i].is_some())
}

fn pick<T: PartialEq + Copy>(base: T, ours: T, theirs: T) -> Option<T> {
    if ours == base || ours == theirs {
        Some(theirs)
    } else if theirs == base {
        Some(ours)
    } else {
        None
    }
}

fn merge_list<'a>(
    (base_src, base_list): (&'a str, &RustList),
    (ours_src, ours_list): (&'a str, &RustList),
    (theirs_src, theirs_list): (&'a str, &RustList),
) -> Option<String> {
    let (base, base_closing) = elements(base_src, base_list)?;
    let (ours, ours_closing) = elements(ours_src, ours_list)?;
    let (theirs, theirs_closing) = elements(theirs_src, theirs_list)?;
    let ours_alignment = align(&base, &ours);
    let theirs_alignment = align(&base, &theirs);
    let insertions_at = |alignment: &Alignment, side: &[Element<'a>], anchor: Option<usize>| {
        alignment
            .inserted
            .iter()
            .filter(|(at, _)| *at == anchor)
            .map(|(_, index)| (side[*index].key.clone(), side[*index].text))
            .collect::<Vec<_>>()
    };

    for (position, base_element) in base.iter().enumerate() {
        let edited = |kept: Option<usize>, side: &[Element<'a>]| {
            kept.is_some_and(|index| {
                (side[index].text, side[index].after) != (base_element.text, base_element.after)
            })
        };
        let (ours_kept, theirs_kept) = (
            ours_alignment.kept[position],
            theirs_alignment.kept[position],
        );
        if ours_kept.is_some() != theirs_kept.is_some()
            && (edited(ours_kept, &ours) || edited(theirs_kept, &theirs))
        {
            return None;
        }
    }

    for position in 0..base.len() {
        if ours_alignment.kept[position].is_some() || theirs_alignment.kept[position].is_some() {
            continue;
        }
        let ours_in_place = insertions_at(
            &ours_alignment,
            &ours,
            gap_anchor(&ours_alignment.kept, position),
        );
        let theirs_in_place = insertions_at(
            &theirs_alignment,
            &theirs,
            gap_anchor(&theirs_alignment.kept, position),
        );
        if ours_in_place != theirs_in_place {
            return None;
        }
    }

    let theirs_inserted: Vec<&Element<'a>> = theirs_alignment
        .inserted
        .iter()
        .map(|(_, index)| &theirs[*index])
        .collect();
    let mut result: Vec<Element<'a>> = Vec::new();
    let emit_insertions = |result: &mut Vec<Element<'a>>, anchor: Option<usize>| -> Option<()> {
        for (at, index) in &theirs_alignment.inserted {
            if *at == anchor {
                result.push(theirs[*index].clone());
            }
        }
        for (at, index) in &ours_alignment.inserted {
            if *at != anchor {
                continue;
            }
            let element = &ours[*index];
            match theirs_inserted
                .iter()
                .find(|landed| landed.key == element.key)
            {
                Some(landed) if landed.text == element.text && landed.after == element.after => {}
                Some(_) => return None,
                None => result.push(element.clone()),
            }
        }
        Some(())
    };
    emit_insertions(&mut result, None)?;
    for (position, base_element) in base.iter().enumerate() {
        if let (Some(o), Some(t)) = (
            ours_alignment.kept[position],
            theirs_alignment.kept[position],
        ) {
            let (ours_element, theirs_element) = (&ours[o], &theirs[t]);
            let (text, after) = pick(
                (base_element.text, base_element.after),
                (ours_element.text, ours_element.after),
                (theirs_element.text, theirs_element.after),
            )?;
            result.push(Element {
                key: base_element.key.clone(),
                lead: theirs_element.lead,
                text,
                after,
            });
        }
        emit_insertions(&mut result, Some(position))?;
    }
    let closing = pick(base_closing, ours_closing, theirs_closing)?;

    let comma = base_list.kind.comma_separated();
    let trailing_comma = if theirs.is_empty() {
        ours_list.trailing_comma
    } else {
        theirs_list.trailing_comma
    };
    let mut out = String::new();
    for (index, element) in result.iter().enumerate() {
        out.push_str(element.lead);
        out.push_str(element.text);
        if comma && (index + 1 < result.len() || trailing_comma) {
            out.push(',');
            out.push_str(element.after);
        }
    }
    out.push_str(closing);
    Some(out)
}

#[doc(hidden)]
pub fn version_paragraphs_merge(
    base: &str,
    ours: &str,
    theirs: &str,
    anchor: &str,
) -> Option<String> {
    if let Ok(clean) = diffy::merge(base, ours, theirs) {
        return Some(clean);
    }
    const PLACEHOLDER: &str = "/*@@cairn-version-paragraphs@@*/\n";
    if [base, ours, theirs]
        .iter()
        .any(|text| text.contains("@@cairn-version-paragraphs@@"))
    {
        return None;
    }
    let (base_rest, base_paragraphs, _) = split_doc_block(base, anchor, PLACEHOLDER)?;
    let (ours_rest, ours_paragraphs, _) = split_doc_block(ours, anchor, PLACEHOLDER)?;
    let (theirs_rest, theirs_paragraphs, separator) = split_doc_block(theirs, anchor, PLACEHOLDER)?;
    let rest = diffy::merge(&base_rest, &ours_rest, &theirs_rest).ok()?;
    if rest.matches(PLACEHOLDER).count() != 1 {
        return None;
    }
    let paragraphs = merge_sequence(&base_paragraphs, &ours_paragraphs, &theirs_paragraphs)?;
    let mut block = paragraphs.join(&format!("\n{separator}\n"));
    if !block.is_empty() {
        block.push('\n');
    }
    Some(rest.replacen(PLACEHOLDER, &block, 1))
}

fn split_doc_block(
    text: &str,
    anchor: &str,
    placeholder: &str,
) -> Option<(String, Vec<String>, String)> {
    use cairn_common::executor_protocol_ledger::{doc_block, doc_paragraphs};
    let block = doc_block(text, anchor)?;
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let separator = lines[block.clone()]
        .iter()
        .map(|line| line.trim_end_matches(['\n', '\r']))
        .find(|line| {
            line.trim_start()
                .strip_prefix("///")
                .is_some_and(|rest| rest.trim().is_empty())
        })
        .unwrap_or("///")
        .to_string();
    let mut rest = lines[..block.start].concat();
    rest.push_str(placeholder);
    rest.push_str(&lines[block.end..].concat());
    Some((rest, doc_paragraphs(text, anchor)?, separator))
}

fn merge_sequence<T: Clone + Eq>(base: &[T], ours: &[T], theirs: &[T]) -> Option<Vec<T>> {
    let ours_alignment = align_values(base, ours);
    let theirs_alignment = align_values(base, theirs);
    let in_place = |alignment: &Alignment, side: &[T], anchor: Option<usize>| -> Vec<T> {
        alignment
            .inserted
            .iter()
            .filter(|(at, _)| *at == anchor)
            .map(|(_, index)| side[*index].clone())
            .collect()
    };
    for position in 0..base.len() {
        if ours_alignment.kept[position].is_some() || theirs_alignment.kept[position].is_some() {
            continue;
        }
        let ours_in_place = in_place(
            &ours_alignment,
            ours,
            gap_anchor(&ours_alignment.kept, position),
        );
        let theirs_in_place = in_place(
            &theirs_alignment,
            theirs,
            gap_anchor(&theirs_alignment.kept, position),
        );
        if ours_in_place != theirs_in_place {
            return None;
        }
    }
    let mut result = Vec::new();
    let emit = |result: &mut Vec<T>, anchor: Option<usize>| {
        let theirs_here = in_place(&theirs_alignment, theirs, anchor);
        for element in &theirs_here {
            result.push(element.clone());
        }
        for element in in_place(&ours_alignment, ours, anchor) {
            if !theirs_here.contains(&element) {
                result.push(element);
            }
        }
    };
    emit(&mut result, None);
    for (position, element) in base.iter().enumerate() {
        if ours_alignment.kept[position].is_some() && theirs_alignment.kept[position].is_some() {
            result.push(element.clone());
        }
        emit(&mut result, Some(position));
    }
    Some(result)
}

fn align_values<T: Eq>(base: &[T], side: &[T]) -> Alignment {
    let (n, m) = (base.len(), side.len());
    let mut lcs = vec![vec![0u32; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            lcs[i][j] = if base[i] == side[j] {
                lcs[i + 1][j + 1] + 1
            } else {
                lcs[i + 1][j].max(lcs[i][j + 1])
            };
        }
    }
    let mut kept = vec![None; n];
    let mut inserted = Vec::new();
    let (mut i, mut j) = (0, 0);
    let mut anchor: Option<usize> = None;
    while i < n || j < m {
        if i < n && j < m && base[i] == side[j] {
            kept[i] = Some(j);
            anchor = Some(i);
            i += 1;
            j += 1;
        } else if j < m && (i == n || lcs[i][j + 1] >= lcs[i + 1][j]) {
            inserted.push((anchor, j));
            j += 1;
        } else {
            i += 1;
        }
    }
    Alignment { kept, inserted }
}
