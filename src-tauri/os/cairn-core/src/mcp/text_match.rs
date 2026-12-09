//! Why a literal `old_string` did not match: the one reply every text
//! replacement gives when its `old_string` is absent, for file patches and for
//! resource text fields alike.
//!
//! The reply always opens with [`NOT_FOUND`], so failures keep one stable
//! leading sentence to be counted by (`error_shape LIKE '<NOT_FOUND>%'`).
//! What follows says what was found instead, in a few lines:
//!
//! - old_string matches once if runs of whitespace compare loosely: where, and
//!   what kind of whitespace differs (tabs against spaces, indentation width,
//!   trailing whitespace, CRLF, a missing final newline);
//! - it matches loosely in several places: their lines, and to add context;
//! - otherwise the nearest text: the window of lines that agrees with most of
//!   old_string's lines, and the first line and column where it differs, with
//!   both texts shown aligned at that column. With no agreeing line at all,
//!   the single most similar line stands in; with none similar, it says so.
//!
//! A loose match is a diagnosis only, never applied: measured over 14 days of
//! failures (`bench/edit-misses`), whitespace-only misses were about 3% of
//! them, too few to justify editing text the caller did not send verbatim.

use std::collections::HashMap;

use crate::mcp::wildcard::WILDCARD_TOKEN;

/// The leading sentence of every literal miss.
pub const NOT_FOUND: &str = "old_string not found; make sure the text matches exactly.";

/// How many of old_string's lines are scored when looking for the nearest
/// window; a longer old_string is placed by its head.
const MAX_SCORED_LINES: usize = 64;
/// Characters shown before the first difference.
const CONTEXT_CHARS: usize = 48;
/// Characters shown from the first difference on.
const TAIL_CHARS: usize = 64;
/// Most characters of a line shown whole (whitespace made visible).
const MAX_SHOWN_CHARS: usize = 120;
/// Least bigram similarity for a lone line to be offered as the nearest.
const MIN_RESEMBLANCE: f64 = 0.5;
/// Most candidate line numbers listed.
const MAX_LISTED: usize = 5;

/// One text an edit was matched against: a file, or a resource's field.
#[derive(Debug, Clone, Copy)]
pub struct Searched<'a> {
    /// How the reply names it (`content`); `None` for the edit's one target.
    pub name: Option<&'a str>,
    pub text: &'a str,
}

impl<'a> Searched<'a> {
    pub fn whole(text: &'a str) -> Self {
        Self { name: None, text }
    }

    fn of(&self) -> String {
        match self.name {
            Some(name) => format!(" of `{name}`"),
            None => String::new(),
        }
    }
}

/// The reply for a literal `old_string` (wildcard markers already unescaped)
/// that occurs in none of `searched`.
pub fn not_found(old: &str, new: &str, searched: &[Searched<'_>]) -> String {
    let mut reply = String::from(NOT_FOUND);
    // A tilde run that isn't a valid `~~*~~` marker is almost always a typo.
    if old.contains("~~") && !old.contains(WILDCARD_TOKEN) {
        reply.push_str(
            "\nThat `~~` looks like a wildcard marker — use `~~*~~` to punch a hole between two anchors, or escape a literal with `\\~~*~~`.",
        );
        return reply;
    }
    let miss = diagnose(old, searched);
    if let Some((text, miss)) = &miss {
        reply.push('\n');
        reply.push_str(&miss.render(&text.of()));
    }
    let whitespace_only = matches!(miss, Some((_, Miss::Loose { .. })));
    if !whitespace_only {
        if let Some((prefix, suffix)) = shared_affixes(old, new) {
            reply.push_str(&format!(
                "\nold_string and new_string share a head (`{}`) and tail (`{}`) — you can collapse the differing middle with `~~*~~`, keeping just the shared head and tail as anchors.",
                truncate_for_hint(prefix),
                truncate_for_hint(suffix),
            ));
        }
    }
    reply
}

/// The most telling miss among `searched`: a whitespace-only match first,
/// then the window agreeing with most lines, then the most similar line.
fn diagnose<'s, 'a>(old: &str, searched: &'s [Searched<'a>]) -> Option<(&'s Searched<'a>, Miss)> {
    let old_lines = Lines::of(old);
    if old_lines.squashed.iter().all(String::is_empty) {
        return None;
    }
    searched
        .iter()
        .map(|text| (text, Miss::find(&Lines::of(text.text), &old_lines)))
        .max_by(|(_, a), (_, b)| {
            a.rank()
                .total_cmp(&b.rank())
                .then(std::cmp::Ordering::Greater)
        })
}

/// A text split into lines, each without its `\r`.
struct Lines<'a> {
    raw: Vec<&'a str>,
    squashed: Vec<String>,
    crlf: bool,
}

impl<'a> Lines<'a> {
    fn of(text: &'a str) -> Self {
        let mut crlf = false;
        let raw: Vec<&str> = text
            .split('\n')
            .map(|line| match line.strip_suffix('\r') {
                Some(stripped) => {
                    crlf = true;
                    stripped
                }
                None => line,
            })
            .collect();
        let squashed = raw.iter().map(|line| squash(line)).collect();
        Self {
            raw,
            squashed,
            crlf,
        }
    }

    fn len(&self) -> usize {
        self.raw.len()
    }
}

/// A line with every run of whitespace one space and none at either end.
fn squash(line: &str) -> String {
    line.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Whether old_string's line `i` agrees, whitespace aside, with a target line.
/// Its first line may end a target line and its last begin one, the way an
/// exact match may start and stop mid-line.
fn agrees(old: &Lines<'_>, i: usize, target: &str) -> bool {
    let want = old.squashed[i].as_str();
    let last = old.len() - 1;
    match i {
        _ if last == 0 => target.contains(want),
        0 => target.ends_with(want),
        i if i == last => target.starts_with(want),
        _ => target == want,
    }
}

/// Every target line where old_string starts a match once whitespace runs
/// compare loosely (a line holding it twice is listed twice).
fn loose_matches(target: &Lines<'_>, old: &Lines<'_>) -> Vec<usize> {
    let (n, k) = (target.len(), old.len());
    if k == 1 {
        let want = old.squashed[0].as_str();
        return (0..n)
            .flat_map(|line| std::iter::repeat_n(line, target.squashed[line].matches(want).count()))
            .collect();
    }
    (0..n)
        .filter(|&start| {
            (0..k).all(|i| match target.squashed.get(start + i) {
                Some(line) => agrees(old, i, line),
                // old_string's final newline where the target has none.
                None => start + i == n && i == k - 1 && old.raw[i].is_empty(),
            })
        })
        .collect()
}

enum Miss {
    /// old_string matches loosely at these start lines (0-based).
    Loose {
        starts: Vec<usize>,
        end: usize,
        why: String,
        shown: Option<(usize, String, String)>,
    },
    /// The window at `start` agrees with `agreeing` of old_string's lines and
    /// first differs at `diff`.
    Near {
        start: usize,
        end: usize,
        agreeing: usize,
        others: Vec<usize>,
        diff: Difference,
    },
    /// No window agrees with any line; this target line resembles old_string's
    /// first line.
    Resembles { similarity: f64, diff: Difference },
    /// Nothing in the target resembles old_string.
    Unrelated { first: String },
}

/// Where a target line and one of old_string's lines first differ.
struct Difference {
    line: usize,
    target_col: usize,
    old_col: usize,
    target_text: String,
    old_text: String,
}

impl Miss {
    fn find(target: &Lines<'_>, old: &Lines<'_>) -> Self {
        let starts = loose_matches(target, old);
        if let Some(&first) = starts.first() {
            let (why, shown) = whitespace_difference(target, old, first);
            return Miss::Loose {
                end: (first + old.len() - 1).min(target.len() - 1),
                starts,
                why,
                shown,
            };
        }
        nearest_window(target, old)
            .or_else(|| most_similar_line(target, old))
            .unwrap_or_else(|| Miss::Unrelated {
                first: old
                    .raw
                    .iter()
                    .find(|line| !line.trim().is_empty())
                    .map(|line| truncate_for_hint(line.trim()))
                    .unwrap_or_default(),
            })
    }

    fn rank(&self) -> f64 {
        match self {
            Miss::Loose { starts, .. } if starts.len() == 1 => 3000.0,
            Miss::Loose { .. } => 2000.0,
            Miss::Near { agreeing, .. } => 1000.0 + *agreeing as f64,
            Miss::Resembles { similarity, .. } => *similarity,
            Miss::Unrelated { .. } => 0.0,
        }
    }

    fn render(&self, of: &str) -> String {
        match self {
            Miss::Loose {
                starts,
                end,
                why,
                shown,
            } if starts.len() == 1 => {
                let mut out = format!(
                    "It matches {}{of} if whitespace is ignored: {why}. Resend old_string with the target's exact whitespace.",
                    line_span(starts[0], *end),
                );
                if let Some((line, target, old)) = shown {
                    let label = format!("line {}", line + 1);
                    let width = label.len().max("old_string".len());
                    out.push_str(&format!(
                        "\n  {label:<width$} | {}\n  {:<width$} | {}",
                        visible(target),
                        "old_string",
                        visible(old),
                    ));
                }
                out
            }
            Miss::Loose { starts, why, .. } => format!(
                "It matches {} places{of} if whitespace is ignored (lines {}) and none exactly; {why} there. Copy the one you mean with its exact whitespace and enough surrounding lines to be unique.",
                starts.len(),
                list_lines(starts),
            ),
            Miss::Near {
                start,
                end,
                others,
                diff,
                ..
            } => {
                let also = if others.is_empty() {
                    String::new()
                } else {
                    format!(
                        " (as far as {} other place{}: line {})",
                        others.len(),
                        if others.len() == 1 { "" } else { "s" },
                        list_lines(others)
                    )
                };
                format!(
                    "The nearest text is {}{of}{also}; it first differs from old_string at line {}, column {}:\n{}",
                    line_span(*start, *end),
                    diff.line + 1,
                    diff.target_col + 1,
                    diff.render(),
                )
            }
            Miss::Resembles { diff, .. } => format!(
                "No lines{of} agree with old_string; the most similar is line {}, which first differs at column {}:\n{}",
                diff.line + 1,
                diff.target_col + 1,
                diff.render(),
            ),
            Miss::Unrelated { first } => format!(
                "No line{of} resembles old_string's first line (`{first}`); it may be in another target, or not exist yet."
            ),
        }
    }
}

impl Difference {
    /// Both lines, aligned so their first difference sits under one caret.
    fn render(&self) -> String {
        let reach = CONTEXT_CHARS.min(self.target_col.max(self.old_col));
        let target = aligned(&self.target_text, self.target_col, reach);
        let old = aligned(&self.old_text, self.old_col, reach);
        let label = format!("line {}", self.line + 1);
        let width = label.len().max("old_string".len());
        format!(
            "  {label:<width$} | {target}\n  {:<width$} | {old}\n  {:<width$}   {}^",
            "old_string",
            "",
            " ".repeat(reach)
        )
    }
}

/// `text` shown from `reach` characters before `col` (left-padded when it has
/// fewer) to [`TAIL_CHARS`] after it, so `col` lands at offset `reach`.
fn aligned(text: &str, col: usize, reach: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    let col = col.min(chars.len());
    let from = col.saturating_sub(reach);
    let mut head: String = chars[from..col].iter().collect();
    if from > 0 {
        head = format!("…{}", chars[from + 1..col].iter().collect::<String>());
    }
    let pad = reach - (col - from);
    let to = (col + TAIL_CHARS).min(chars.len());
    let mut tail: String = chars[col..to].iter().collect();
    if to < chars.len() {
        tail.push('…');
    }
    format!("{}{head}{tail}", " ".repeat(pad))
}

/// The window of target lines agreeing (whitespace aside) with the most of
/// old_string's non-blank lines, and where it first differs.
fn nearest_window(target: &Lines<'_>, old: &Lines<'_>) -> Option<Miss> {
    let (n, k) = (target.len(), old.len());
    let scored: Vec<usize> = (0..k.min(MAX_SCORED_LINES))
        .filter(|&i| !old.squashed[i].is_empty())
        .collect();
    let score = |start: usize| {
        scored
            .iter()
            .filter(|&&i| {
                target
                    .squashed
                    .get(start + i)
                    .is_some_and(|line| agrees(old, i, line))
            })
            .count()
    };
    let scores: Vec<usize> = (0..n).map(score).collect();
    let best = *scores.iter().max()?;
    if best == 0 {
        return None;
    }
    let mut tied = (0..n).filter(|&start| scores[start] == best);
    let start = tied.next()?;
    let others: Vec<usize> = tied.collect();
    let first_differing = (0..k)
        .find(|&i| {
            !target
                .squashed
                .get(start + i)
                .is_some_and(|line| agrees(old, i, line))
        })
        .unwrap_or(k - 1);
    let line = (start + first_differing).min(n - 1);
    let diff = difference(target, old, line, first_differing.min(k - 1));
    Some(Miss::Near {
        start,
        end: (start + k - 1).min(n - 1),
        agreeing: best,
        others,
        diff,
    })
}

/// The target line most similar (character bigrams, whitespace aside) to
/// old_string's first non-blank line, when similar enough to be worth showing.
fn most_similar_line(target: &Lines<'_>, old: &Lines<'_>) -> Option<Miss> {
    let first = old.squashed.iter().position(|line| !line.is_empty())?;
    let want = bigrams(&old.squashed[first]);
    let (line, similarity) = target
        .squashed
        .iter()
        .enumerate()
        .map(|(line, text)| (line, dice(&want, &bigrams(text))))
        .max_by(|a, b| a.1.total_cmp(&b.1).then(std::cmp::Ordering::Greater))?;
    (similarity >= MIN_RESEMBLANCE).then(|| Miss::Resembles {
        similarity,
        diff: difference(target, old, line, first),
    })
}

fn bigrams(text: &str) -> HashMap<(char, char), usize> {
    let chars: Vec<char> = text.chars().collect();
    let mut counts = HashMap::new();
    for pair in chars.windows(2) {
        *counts.entry((pair[0], pair[1])).or_insert(0) += 1;
    }
    counts
}

fn dice(a: &HashMap<(char, char), usize>, b: &HashMap<(char, char), usize>) -> f64 {
    let total: usize = a.values().sum::<usize>() + b.values().sum::<usize>();
    if total == 0 {
        return 0.0;
    }
    let shared: usize = a
        .iter()
        .map(|(pair, count)| (*count).min(b.get(pair).copied().unwrap_or(0)))
        .sum();
    2.0 * shared as f64 / total as f64
}

/// Where target line `line` and old_string's line `old_line` first differ
/// once whitespace runs compare loosely. old_string's first line may start
/// mid-line, so it is aligned at the first occurrence of its first word.
fn difference(target: &Lines<'_>, old: &Lines<'_>, line: usize, old_line: usize) -> Difference {
    let target_text = target.raw[line];
    let old_text = old.raw[old_line];
    let t: Vec<char> = target_text.chars().collect();
    let o: Vec<char> = old_text.chars().collect();
    let mut i = t.iter().take_while(|c| c.is_whitespace()).count();
    let mut j = o.iter().take_while(|c| c.is_whitespace()).count();
    if old_line == 0 && old.len() > 1 {
        let word: String = o[j..].iter().take_while(|c| !c.is_whitespace()).collect();
        if let Some(byte) = (!word.is_empty())
            .then(|| target_text.find(&word))
            .flatten()
        {
            i = target_text[..byte].chars().count();
        }
    }
    loop {
        let target_space = t.get(i).is_some_and(|c| c.is_whitespace());
        let old_space = o.get(j).is_some_and(|c| c.is_whitespace());
        if target_space && old_space {
            while t.get(i).is_some_and(|c| c.is_whitespace()) {
                i += 1;
            }
            while o.get(j).is_some_and(|c| c.is_whitespace()) {
                j += 1;
            }
            continue;
        }
        match (t.get(i), o.get(j)) {
            (Some(a), Some(b)) if a == b => {
                i += 1;
                j += 1;
            }
            _ => break,
        }
    }
    Difference {
        line,
        target_col: i,
        old_col: j,
        target_text: target_text.to_string(),
        old_text: old_text.to_string(),
    }
}

/// What kind of whitespace keeps a loose match at `start` from being exact,
/// and the first differing pair of lines (target line, target text, old text).
fn whitespace_difference(
    target: &Lines<'_>,
    old: &Lines<'_>,
    start: usize,
) -> (String, Option<(usize, String, String)>) {
    let k = old.len();
    if k > 1 && target.crlf != old.crlf {
        let (target_ends, old_ends) = if target.crlf {
            ("CRLF", "LF")
        } else {
            ("LF", "CRLF")
        };
        return (
            format!("the target ends its lines with {target_ends}; old_string uses {old_ends}"),
            None,
        );
    }
    for i in 0..k {
        let line = start + i;
        let Some(&have) = target.raw.get(line) else {
            return (
                format!(
                    "old_string ends with a newline, but line {line} is the target's last and has none"
                ),
                None,
            );
        };
        let want = old.raw[i];
        let same = match i {
            _ if k == 1 => have.contains(want),
            0 => have.ends_with(want),
            i if i == k - 1 => have.starts_with(want),
            _ => have == want,
        };
        if same {
            continue;
        }
        let shown = Some((line, have.to_string(), want.to_string()));
        let have_indent = leading_whitespace(have);
        let want_indent = leading_whitespace(want);
        // old_string's first line may start mid-line, where it has no indent.
        let compares_indent = !(i == 0 && k > 1 && want_indent.is_empty());
        let why = if compares_indent && have_indent != want_indent {
            match (have_indent.contains('\t'), want_indent.contains('\t')) {
                (true, false) => "the target indents with tabs; old_string uses spaces".to_string(),
                (false, true) => "the target indents with spaces; old_string uses tabs".to_string(),
                _ => format!(
                    "line {} is indented {} characters in the target and {} in old_string",
                    line + 1,
                    have_indent.chars().count(),
                    want_indent.chars().count()
                ),
            }
        } else if have.trim_end() != have && want.trim_end() == want {
            format!(
                "line {} ends with whitespace that old_string lacks",
                line + 1
            )
        } else if want.trim_end() != want && have.trim_end() == have {
            format!(
                "old_string has whitespace at the end of a line where line {} has none",
                line + 1
            )
        } else {
            format!("the spacing within line {} differs", line + 1)
        };
        return (why, shown);
    }
    ("whitespace differs".to_string(), None)
}

fn leading_whitespace(line: &str) -> &str {
    &line[..line.len() - line.trim_start().len()]
}

/// A line with its whitespace made visible (tabs as `\t`), cut when long.
fn visible(line: &str) -> String {
    let shown: String = line.chars().take(MAX_SHOWN_CHARS).collect();
    let cut = if shown.len() < line.len() { "…" } else { "" };
    format!("{shown:?}{cut}")
}

fn line_span(start: usize, end: usize) -> String {
    if start == end {
        format!("line {}", start + 1)
    } else {
        format!("lines {}–{}", start + 1, end + 1)
    }
}

fn list_lines(lines: &[usize]) -> String {
    let mut listed: Vec<String> = lines
        .iter()
        .take(MAX_LISTED)
        .map(|line| (line + 1).to_string())
        .collect();
    if lines.len() > MAX_LISTED {
        listed.push("…".to_string());
    }
    listed.join(", ")
}

/// Shorten a hint fragment so diagnostics stay readable.
fn truncate_for_hint(s: &str) -> String {
    const MAX: usize = 40;
    let first_line = s.lines().next().unwrap_or("");
    if first_line.chars().count() > MAX {
        let truncated: String = first_line.chars().take(MAX).collect();
        format!("{truncated}…")
    } else if first_line.len() < s.len() {
        format!("{first_line}…")
    } else {
        first_line.to_string()
    }
}

/// If `old` and `new` share a nontrivial common prefix and suffix with a
/// differing middle, return the shared prefix and suffix (a replace-the-middle
/// edit that a wildcard could express more robustly).
fn shared_affixes<'a>(old: &'a str, new: &'a str) -> Option<(&'a str, &'a str)> {
    if old == new {
        return None;
    }

    // Common prefix (char-aligned).
    let mut prefix_end = 0;
    for ((oi, oc), (_, nc)) in old.char_indices().zip(new.char_indices()) {
        if oc != nc {
            break;
        }
        prefix_end = oi + oc.len_utf8();
    }

    // Common suffix (char-aligned), not overlapping the prefix on either side.
    let mut suffix_len = 0;
    let old_rest = &old[prefix_end..];
    let new_rest = &new[prefix_end..];
    for (oc, nc) in old_rest.chars().rev().zip(new_rest.chars().rev()) {
        if oc != nc {
            break;
        }
        suffix_len += oc.len_utf8();
    }

    let prefix = &old[..prefix_end];
    let suffix = &old[old.len() - suffix_len..];

    // Require a meaningful shared head and tail, and an actually-differing middle.
    let nontrivial = prefix.trim().len() >= 4 && suffix.trim().len() >= 4;
    let differing_middle =
        prefix_end < old.len() - suffix_len || prefix_end < new.len() - suffix_len;
    (nontrivial && differing_middle).then_some((prefix, suffix))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn miss(text: &str, old: &str) -> String {
        not_found(old, "replacement", &[Searched::whole(text)])
    }

    #[test]
    fn every_miss_opens_with_the_stable_sentence() {
        for (text, old) in [
            ("fn a() {}\n", "fn b() {}"),
            ("\tx\n", "    x\n"),
            ("", "anything"),
        ] {
            let reply = miss(text, old);
            assert!(reply.starts_with(NOT_FOUND), "{reply}");
        }
    }

    #[test]
    fn tabs_against_spaces_are_named_with_the_one_loose_match() {
        let text = "fn main() {\n\tlet a = 1;\n\tlet b = 2;\n}\n";
        let reply = miss(text, "    let a = 1;\n    let b = 2;\n");
        assert!(
            reply.contains("It matches lines 2–4 if whitespace is ignored: the target indents with tabs; old_string uses spaces."),
            "{reply}"
        );
        assert!(reply.contains(r#"line 2     | "\tlet a = 1;""#), "{reply}");
        assert!(
            reply.contains(r#"old_string | "    let a = 1;""#),
            "{reply}"
        );
    }

    #[test]
    fn trailing_whitespace_in_the_target_is_named() {
        let text = "alpha\nbeta  \ngamma\n";
        let reply = miss(text, "alpha\nbeta\ngamma");
        assert!(
            reply.contains("It matches lines 1–3 if whitespace is ignored: line 2 ends with whitespace that old_string lacks."),
            "{reply}"
        );
    }

    #[test]
    fn crlf_line_endings_are_named() {
        let text = "one\r\ntwo\r\nthree\r\n";
        let reply = miss(text, "one\ntwo\n");
        assert!(
            reply.contains("It matches lines 1–3 if whitespace is ignored: the target ends its lines with CRLF; old_string uses LF."),
            "{reply}"
        );
    }

    #[test]
    fn a_final_newline_the_target_lacks_is_named() {
        let reply = miss("first\nlast", "last\n");
        assert!(
            reply.contains("It matches line 2 if whitespace is ignored: old_string ends with a newline, but line 2 is the target's last and has none."),
            "{reply}"
        );
    }

    #[test]
    fn two_loose_matches_are_refused_naming_both_lines() {
        let text = "if x {\n    go();\n}\nif x {\n    go();\n}\n";
        let reply = miss(text, "if x {\n\tgo();\n}");
        assert!(
            reply.contains(
                "It matches 2 places if whitespace is ignored (lines 1, 4) and none exactly;"
            ),
            "{reply}"
        );
        assert!(
            reply.contains("enough surrounding lines to be unique"),
            "{reply}"
        );
    }

    #[test]
    fn a_non_whitespace_difference_shows_the_nearest_line_and_first_differing_column() {
        let text =
            "fn total(items: &[u32]) -> u32 {\n    let sum = items.iter().sum();\n    sum\n}\n";
        let reply = miss(
            text,
            "fn total(items: &[u32]) -> u32 {\n    let sum = items.iter().copied().sum();\n    sum\n",
        );
        assert!(
            reply.contains("The nearest text is lines 1–4; it first differs from old_string at line 2, column 28:"),
            "{reply}"
        );
        let lines: Vec<&str> = reply.lines().collect();
        let target = lines.iter().find(|l| l.starts_with("  line 2 ")).unwrap();
        let old = lines
            .iter()
            .find(|l| l.starts_with("  old_string"))
            .unwrap();
        let caret = lines.last().unwrap();
        let at = caret.find('^').unwrap();
        assert_eq!(&target[at..at + 4], "sum(", "{reply}");
        assert_eq!(&old[at..at + 6], "copied", "{reply}");
        assert!(!reply.contains("whitespace is ignored"), "{reply}");
    }

    /// The loose comparison only diagnoses; an edit that changes nothing but
    /// whitespace is never reported as found, and the reply points at the
    /// target's own whitespace rather than offering to apply it.
    #[test]
    fn a_whitespace_only_edit_is_never_loosely_matched_into_success() {
        let text = "\tindented\n";
        let reply = not_found("    indented", "\tindented", &[Searched::whole(text)]);
        assert!(reply.starts_with(NOT_FOUND), "{reply}");
        assert!(
            reply.contains("Resend old_string with the target's exact whitespace"),
            "{reply}"
        );
        assert!(!reply.contains("share a head"), "{reply}");
    }

    #[test]
    fn a_line_like_nothing_in_the_target_says_so() {
        let reply = miss("alpha\nbeta\n", "completely different words here");
        assert!(
            reply.contains(
                "No line resembles old_string's first line (`completely different words here`)"
            ),
            "{reply}"
        );
    }

    #[test]
    fn a_single_resembling_line_is_offered_when_no_line_agrees() {
        let reply = miss(
            "let answer = compute(1, 2);\n",
            "let answer = compute(1, 3);",
        );
        assert!(
            reply.contains("No lines agree with old_string; the most similar is line 1, which first differs at column 25:"),
            "{reply}"
        );
    }

    #[test]
    fn several_fields_name_the_one_holding_the_nearest_text() {
        let reply = not_found(
            "Ship the fix today",
            "x",
            &[
                Searched {
                    name: Some("title"),
                    text: "Unrelated",
                },
                Searched {
                    name: Some("content"),
                    text: "intro\nShip  the fix today\n",
                },
            ],
        );
        assert!(
            reply.contains("It matches line 2 of `content` if whitespace is ignored: the spacing within line 2 differs."),
            "{reply}"
        );
    }

    #[test]
    fn a_malformed_wildcard_marker_keeps_its_hint() {
        let reply = miss("a b c", "a ~~ c");
        assert!(reply.contains("looks like a wildcard marker"), "{reply}");
    }
}
