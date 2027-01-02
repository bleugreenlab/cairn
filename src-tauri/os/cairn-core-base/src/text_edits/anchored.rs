use super::syntax::Syntax;
use super::wildcard::WildcardError;
use super::{text_match, wildcard};

pub fn apply(
    target: &str,
    content: &str,
    old: &str,
    new: &str,
    replace_all: bool,
    readable_source_matches_snapshot: impl FnOnce() -> bool,
) -> Result<String, String> {
    if let Some(anchors) = wildcard::parse_wildcard(old) {
        return match wildcard::wildcard_span(content, &anchors, Syntax::for_path(target)) {
            Ok(span) => Ok(format!(
                "{}{new}{}",
                &content[..span.start],
                &content[span.end..]
            )),
            Err(WildcardError::AmbiguousHead { head, sites }) => {
                let count = sites.len();
                let path = target.strip_prefix("file:").unwrap_or(target);
                Err(non_unique_match_diagnostic(
                    &format!(
                        "Wildcard edit failed: the head anchor (the text before the first `~~*~~`) \
                         matched {count} sites in {path}; refusing to edit just the first one. \
                         Lengthen the head until it names the one site you mean; replace_all does \
                         not apply to a repeated head."
                    ),
                    target,
                    content,
                    &head,
                    &sites,
                    readable_source_matches_snapshot(),
                ))
            }
            Err(error) => Err(format!("Wildcard edit failed: {error}")),
        };
    }
    let literal_old = wildcard::unescape_literal(old);
    let matches = content.matches(literal_old.as_str()).count();
    if matches == 0 {
        Err(text_match::not_found(
            &literal_old,
            new,
            &[text_match::Searched::whole(content)],
        ))
    } else if matches > 1 && !replace_all {
        let path = target.strip_prefix("file:").unwrap_or(target);
        Err(non_unique_match_diagnostic(
            &format!(
                "old_string matched {matches} sites in {path}; refusing to edit just the first one. \
                 Add surrounding context so old_string uniquely identifies the one site you mean, \
                 or pass replace_all:true to rewrite all {matches} matches."
            ),
            target,
            content,
            &literal_old,
            &content
                .match_indices(literal_old.as_str())
                .map(|(offset, _)| offset)
                .collect::<Vec<_>>(),
            readable_source_matches_snapshot(),
        ))
    } else if replace_all {
        Ok(content.replace(literal_old.as_str(), new))
    } else {
        Ok(content.replacen(literal_old.as_str(), new, 1))
    }
}

pub fn note_edited_away(
    error: &mut String,
    old: &str,
    original_contains: impl FnOnce(&str) -> bool,
) {
    if error.starts_with(text_match::NOT_FOUND)
        && wildcard::parse_wildcard(old).is_none()
        && original_contains(&wildcard::unescape_literal(old))
    {
        error.push_str(
            "\nold_string is in the file as it stood before this write: an earlier change in the same write edited it away.",
        );
    }
}

const MAX_AMBIGUOUS_MATCH_EXCERPTS: usize = 10;
const AMBIGUOUS_MATCH_CONTEXT_LINES: usize = 2;
const AMBIGUOUS_MATCH_CONTINUATION_LINES: usize = 40;
const MAX_AMBIGUOUS_EXCERPT_LINES: usize = 8;
const MAX_DIAGNOSTIC_LINE_CHARS: usize = 180;

fn non_unique_match_diagnostic(
    refusal: &str,
    target: &str,
    content: &str,
    matched: &str,
    locations: &[usize],
    readable_source_matches_snapshot: bool,
) -> String {
    let path = target.strip_prefix("file:").unwrap_or(target);
    let line_starts = line_starts(content);
    let lines: Vec<&str> = content.split('\n').collect();
    let count = locations.len();
    let shown = count.min(MAX_AMBIGUOUS_MATCH_EXCERPTS);

    let mut message = format!("{refusal}\n\nMatching locations (showing {shown} of {count}):");

    for (index, &match_start) in locations.iter().take(shown).enumerate() {
        let start_line = line_index_for_byte(&line_starts, match_start, content.len());
        let end_probe = matched
            .char_indices()
            .last()
            .map(|(offset, _)| match_start + offset)
            .unwrap_or(match_start);
        let end_line = line_index_for_byte(&line_starts, end_probe, content.len());
        let start_column = char_column(&line_starts, content, start_line, match_start);
        let end_column = char_column(&line_starts, content, end_line, end_probe);
        let excerpt_start = start_line.saturating_sub(AMBIGUOUS_MATCH_CONTEXT_LINES);
        let excerpt_end = (end_line + AMBIGUOUS_MATCH_CONTEXT_LINES + 1).min(lines.len());
        let location = if start_line == end_line {
            format!("{}:{start_column}-{end_column}", start_line + 1)
        } else {
            format!(
                "{}:{start_column}-{}:{end_column}",
                start_line + 1,
                end_line + 1
            )
        };

        message.push_str(&format!("\n\nMatch {} — {path}:{location}\n", index + 1));
        let excerpt_lines = bounded_excerpt_lines(excerpt_start, excerpt_end);
        let mut previous_line = None;
        for line_index in excerpt_lines {
            if let Some(previous) = previous_line {
                if line_index > previous + 1 {
                    message.push_str(&format!(
                        "  ..... | … {} lines omitted …\n",
                        line_index - previous - 1
                    ));
                }
            }
            let marker = if (start_line..=end_line).contains(&line_index) {
                '>'
            } else {
                ' '
            };
            let focus = match line_index {
                line if line == start_line && line == end_line => {
                    Some((start_column - 1, end_column))
                }
                line if line == start_line => Some((start_column - 1, lines[line].chars().count())),
                line if line == end_line => Some((0, end_column)),
                line if (start_line..=end_line).contains(&line) => {
                    Some((0, lines[line].chars().count()))
                }
                _ => None,
            };
            let rendered = diagnostic_line_excerpt(
                lines[line_index],
                focus,
                start_line == end_line && line_index == start_line,
            );
            message.push_str(&format!(
                "{marker} {:>5} | {}\n",
                line_index + 1,
                rendered.text
            ));
            if let Some(focus_marker) = rendered.focus_marker {
                message.push_str(&format!("        | {focus_marker}\n"));
            }
            previous_line = Some(line_index);
        }
        message.pop();
    }

    if count > shown {
        if readable_source_matches_snapshot {
            let next_match_start = locations[shown];
            let next_line = line_index_for_byte(&line_starts, next_match_start, content.len());
            let offset = next_line.saturating_sub(AMBIGUOUS_MATCH_CONTEXT_LINES);
            message.push_str(&format!(
                "\n\n{} more matches omitted. Continue at the next omitted match with:\n\
                 `{target}?offset={offset}&limit={AMBIGUOUS_MATCH_CONTINUATION_LINES}`",
                count - shown
            ));
        } else {
            message.push_str(&format!(
                "\n\n{} more matches omitted. These locations exist only in the rejected batch's \
                 in-flight snapshot, so a file read URI would be stale. Apply the preceding changes \
                 in a separate write, then retry this patch to receive a continuation URI for the \
                 committed file.",
                count - shown
            ));
        }
    }

    message
}

fn line_starts(content: &str) -> Vec<usize> {
    std::iter::once(0)
        .chain(content.match_indices('\n').map(|(index, _)| index + 1))
        .collect()
}

fn line_index_for_byte(line_starts: &[usize], byte_offset: usize, content_len: usize) -> usize {
    let offset = byte_offset.min(content_len);
    line_starts
        .partition_point(|&line_start| line_start <= offset)
        .saturating_sub(1)
}

fn char_column(
    line_starts: &[usize],
    content: &str,
    line_index: usize,
    byte_offset: usize,
) -> usize {
    content[line_starts[line_index]..byte_offset]
        .chars()
        .count()
        + 1
}

fn bounded_excerpt_lines(start: usize, end: usize) -> Vec<usize> {
    let count = end.saturating_sub(start);
    if count <= MAX_AMBIGUOUS_EXCERPT_LINES {
        return (start..end).collect();
    }

    let head = MAX_AMBIGUOUS_EXCERPT_LINES / 2;
    let tail = MAX_AMBIGUOUS_EXCERPT_LINES - head;
    (start..start + head).chain(end - tail..end).collect()
}

struct DiagnosticLineExcerpt {
    text: String,
    focus_marker: Option<String>,
}

fn diagnostic_line_excerpt(
    line: &str,
    focus: Option<(usize, usize)>,
    show_focus_marker: bool,
) -> DiagnosticLineExcerpt {
    let chars: Vec<char> = line.chars().collect();
    let mut start = 0;
    let mut end = chars.len();
    if chars.len() > MAX_DIAGNOSTIC_LINE_CHARS {
        start = focus
            .map(|(focus_start, focus_end)| {
                let midpoint = focus_start.saturating_add(focus_end).saturating_div(2);
                midpoint.saturating_sub(MAX_DIAGNOSTIC_LINE_CHARS / 2)
            })
            .unwrap_or(0);
        start = start.min(chars.len() - MAX_DIAGNOSTIC_LINE_CHARS);
        if let Some((_, focus_end)) = focus {
            start = start.max(focus_end.saturating_sub(MAX_DIAGNOSTIC_LINE_CHARS));
        }
        end = (start + MAX_DIAGNOSTIC_LINE_CHARS).min(chars.len());
    }

    let has_prefix_ellipsis = start > 0;
    let mut text = chars[start..end].iter().collect::<String>();
    if has_prefix_ellipsis {
        text.insert(0, '…');
    }
    if end < chars.len() {
        text.push('…');
    }

    let focus_marker = if show_focus_marker {
        focus.and_then(|(focus_start, focus_end)| {
            let visible_start = focus_start.clamp(start, end);
            let visible_end = focus_end.clamp(start, end);
            (visible_end > visible_start).then(|| {
                let marker_start = visible_start - start + usize::from(has_prefix_ellipsis);
                let visible_len = visible_end - visible_start;
                let marker_len = visible_len.min(20);
                let mut marker = format!("{}{}", " ".repeat(marker_start), "^".repeat(marker_len));
                if visible_len > marker_len {
                    marker.push('…');
                }
                marker
            })
        })
    } else {
        None
    };

    DiagnosticLineExcerpt { text, focus_marker }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(target: &str, content: &str, old: &str, replace_all: bool) -> Result<String, String> {
        apply(target, content, old, "NEW", replace_all, || true)
    }

    #[test]
    fn a_repeated_wildcard_head_is_refused_showing_every_site() {
        let content = "start {\n  a\n}\nstart {\n  b\n}\n";
        for replace_all in [false, true] {
            for old in ["start {~~*~~}", "start {\n~~*~~\n}", "start {~~*~~"] {
                let error = edit("file:a.txt", content, old, replace_all).unwrap_err();
                assert!(
                    error.starts_with("Wildcard edit failed: the head anchor"),
                    "{error}"
                );
                assert!(error.contains("matched 2 sites in a.txt"), "{error}");
                assert!(error.contains("Match 1 — a.txt:1:1-7"), "{error}");
                assert!(error.contains("Match 2 — a.txt:4:1-7"), "{error}");
                assert!(!error.contains("replace_all:true"), "{error}");
            }
        }
    }

    #[test]
    fn ruby_division_before_a_comment_keeps_the_real_closer() {
        assert_eq!(
            edit(
                "file:a.rb",
                "values = [8 /2 # / ]\n]\np values\n",
                "values = [~~*~~]",
                false
            )
            .unwrap(),
            "NEW\np values\n"
        );
    }

    #[test]
    fn overlapping_wildcard_heads_are_each_shown() {
        let error = edit("file:a.txt", "aaaa tail", "aaa~~*~~tail", false).unwrap_err();
        assert!(error.contains("Match 1 — a.txt:1:1-3"), "{error}");
        assert!(error.contains("Match 2 — a.txt:1:2-4"), "{error}");
    }

    #[test]
    fn replace_all_leaves_a_unique_wildcard_head_editable() {
        assert_eq!(
            edit("file:a.txt", "x start { a } y", "start {~~*~~}", true).unwrap(),
            "x NEW y"
        );
    }

    #[test]
    fn the_target_extension_chooses_the_balancing_rules() {
        let content = "d = {\n  # }\n}\n";
        assert_eq!(
            edit("file:a.py", content, "d = {~~*~~}", false).unwrap(),
            "NEW\n"
        );
        assert_eq!(
            edit("file:a.c", content, "d = {~~*~~}", false).unwrap(),
            "NEW\n}\n"
        );
    }
}
